import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from .config import DATABASE_PATH, DEFAULT_BATCH_SIZE, DEFAULT_INTERVAL_MINUTES, SOURCE_IDS
from . import schedule

# A batch this late at start-up is skipped to its next slot, so channels are not all posted at once.
LATE_GRACE_MINUTES = 10

# In-memory copies of two small tables, so hot paths never need a database call.
_SOURCES: set = set(SOURCE_IDS)
_EXTRA_ADMINS: set = set()


def is_source(chat_id) -> bool:
    """Source channels are only read from, never posted to."""
    try:
        return int(chat_id) in _SOURCES
    except (TypeError, ValueError):
        return False


def source_ids() -> set:
    return set(_SOURCES)


def extra_admin_ids() -> set:
    return set(_EXTRA_ADMINS)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _ago(**delta) -> str:
    return (datetime.now(timezone.utc) - timedelta(**delta)).isoformat()


def _connect():
    parent = os.path.dirname(DATABASE_PATH)
    if parent:
        os.makedirs(parent, exist_ok=True)
    db = sqlite3.connect(DATABASE_PATH, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    return db


@contextmanager
def connection():
    db = _connect()
    try:
        yield db
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


NOT_SOURCE = "chat_id NOT IN (SELECT chat_id FROM sources)"


def _add_missing_columns(db, table: str, columns):
    existing = {r["name"] for r in db.execute(f"PRAGMA table_info({table})")}
    for name, ddl in columns:
        if name not in existing:
            db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}")


def _refresh_caches(db):
    global _SOURCES, _EXTRA_ADMINS
    _SOURCES = {int(r["chat_id"]) for r in db.execute("SELECT chat_id FROM sources")}
    _EXTRA_ADMINS = {int(r["user_id"]) for r in db.execute("SELECT user_id FROM admins")}


def init_db():
    with connection() as db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS channels (
            chat_id INTEGER PRIMARY KEY,
            title TEXT NOT NULL,
            interval_minutes INTEGER NOT NULL DEFAULT 200,
            next_run TEXT,
            kind TEXT NOT NULL DEFAULT 'channel',
            thread_id INTEGER,
            paused INTEGER NOT NULL DEFAULT 0,
            batch_size INTEGER,
            force_now INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_chat_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            caption TEXT,
            entities_json TEXT,
            reply_markup_json TEXT,
            created_at TEXT NOT NULL,
            content_type TEXT,
            file_id TEXT,
            media_group_id TEXT,
            imported INTEGER NOT NULL DEFAULT 0,
            UNIQUE(source_chat_id, message_id)
        );
        CREATE TABLE IF NOT EXISTS channel_queue (
            channel_id INTEGER NOT NULL,
            queue_id INTEGER NOT NULL,
            position INTEGER NOT NULL,
            PRIMARY KEY(channel_id, queue_id),
            UNIQUE(channel_id, position)
        );
        CREATE TABLE IF NOT EXISTS channel_sent (
            channel_id INTEGER NOT NULL,
            queue_id INTEGER NOT NULL,
            sent_at TEXT NOT NULL,
            PRIMARY KEY(channel_id, queue_id)
        );
        CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS sources (chat_id INTEGER PRIMARY KEY, title TEXT NOT NULL, added_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS admins (user_id INTEGER PRIMARY KEY, added_by INTEGER, added_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS send_log (chat_id INTEGER NOT NULL, sent_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS inflight (
            channel_id INTEGER NOT NULL,
            queue_id INTEGER NOT NULL,
            PRIMARY KEY(channel_id, queue_id)
        );
        CREATE INDEX IF NOT EXISTS idx_send_log ON send_log(chat_id, sent_at);
        """)
        # Upgrade databases created by older versions.
        _add_missing_columns(db, "channels", (
            ("kind", "TEXT NOT NULL DEFAULT 'channel'"),
            ("thread_id", "INTEGER"),
            ("paused", "INTEGER NOT NULL DEFAULT 0"),
            ("batch_size", "INTEGER"),
            ("force_now", "INTEGER NOT NULL DEFAULT 0"),
            ("slot", "INTEGER"),
        ))
        _add_missing_columns(db, "queue", (
            ("content_type", "TEXT"),
            ("file_id", "TEXT"),
            ("media_group_id", "TEXT"),
            ("imported", "INTEGER NOT NULL DEFAULT 0"),
        ))
        # Posts added by an ID-range import carry no content at all (older databases did not mark them).
        db.execute("UPDATE queue SET imported=1 WHERE imported=0 AND content_type IS NULL AND entities_json IS NULL")
        # The watermark feature was removed: forget any old watermark text.
        db.execute("DELETE FROM settings WHERE key LIKE 'watermark:%'")
        # Sources from the environment variables are always present.
        for cid in SOURCE_IDS:
            db.execute("INSERT OR IGNORE INTO sources(chat_id,title,added_at) VALUES(?,?,?)", (cid, str(cid), _now()))
        # A source can never also be a destination (older versions could register it by mistake).
        for r in db.execute("SELECT chat_id FROM sources").fetchall():
            _delete_destination(db, int(r["chat_id"]))
        _refresh_caches(db)
        _upgrade(db)
        _recover_inflight(db)
        _assign_missing_slots(db)
        _reschedule(db, "all", _ago(minutes=LATE_GRACE_MINUTES))


def _upgrade(db):
    """One-time migration from the previous version. Nothing in the library is touched."""
    if _setting(db, "schema_slots"):
        return
    db.execute("UPDATE channels SET batch_size=NULL WHERE batch_size=10")  # old default -> new default (12)
    db.execute("DELETE FROM settings WHERE key IN ('backup_chat','snapshot_at','snapshot_msg','snapshot_fp','report_date')")
    _assign_missing_slots(db)
    _reschedule(db, "all")
    _put(db, "schema_slots", 1)


def _recover_inflight(db):
    """A restart hit in the middle of a send: it may have arrived, so count it as sent (never post twice)."""
    for r in db.execute("SELECT channel_id, queue_id FROM inflight").fetchall():
        _mark_sent(db, r["channel_id"], r["queue_id"])


# ------------------------------------------------------- slots and settings

def _default_interval(db) -> int:
    return int(_setting(db, "interval", DEFAULT_INTERVAL_MINUTES))


def _default_batch(db) -> int:
    return int(_setting(db, "batch_size", DEFAULT_BATCH_SIZE))


def default_interval() -> int:
    with connection() as db:
        return _default_interval(db)


def default_batch() -> int:
    with connection() as db:
        return _default_batch(db)


def _free_slot(db) -> int:
    """Lowest unused slot; with more channels than slots, the least shared one."""
    used = [0] * schedule.SLOT_COUNT
    for r in db.execute("SELECT slot FROM channels WHERE slot IS NOT NULL"):
        used[r["slot"] % schedule.SLOT_COUNT] += 1
    return used.index(min(used))


def _natural(row):
    return row["kind"], [int(p) if p.isdigit() else p.lower() for p in re.split(r"(\d+)", row["title"])], row["chat_id"]


def _assign_missing_slots(db):
    rows = db.execute("SELECT chat_id, title, kind FROM channels WHERE slot IS NULL").fetchall()
    for r in sorted(rows, key=_natural):
        db.execute("UPDATE channels SET slot=? WHERE chat_id=?", (_free_slot(db), r["chat_id"]))


def _next_run(db, row) -> str:
    now = datetime.now(timezone.utc)
    for key in (f"times:{row['chat_id']}", "times:all"):
        times = _setting(db, key)
        if times is not None:
            fixed = None if times == "-" else schedule.next_fixed_run(times, now)
            if fixed:
                return fixed
            break
    return schedule.next_slot_run(row["slot"] % schedule.SLOT_COUNT, row["interval_minutes"], now)


def _reschedule(db, target, only_before=None):
    """Put destinations on their next posting time. only_before: just those overdue since before that moment."""
    for row in db.execute("SELECT * FROM channels").fetchall():
        if target != "all" and row["chat_id"] != int(target):
            continue
        if only_before and row["next_run"] and row["next_run"] >= only_before:
            continue
        db.execute("UPDATE channels SET next_run=? WHERE chat_id=?", (_next_run(db, row), row["chat_id"]))


def reschedule(target="all"):
    with connection() as db:
        _reschedule(db, target)


def reschedule_overdue():
    """Outside the posting window nothing is sent: move everything overdue to its next posting time."""
    with connection() as db:
        _reschedule(db, "all", _now())


def set_interval(target, minutes: int) -> int:
    with connection() as db:
        if target == "all":
            _put(db, "interval", minutes)
        n = _update_all_or_one(db, "interval_minutes=?", (minutes,), target)
        _reschedule(db, target)
        return n


def set_batch_size(target, size: int) -> int:
    with connection() as db:
        if target != "all":
            return _update_all_or_one(db, "batch_size=?", (size,), target)
        _put(db, "batch_size", size)
        return _update_all_or_one(db, "batch_size=?", (None,), "all")


def reset_settings() -> int:
    """Interval, batch size, fixed times and slots back to defaults. Posts, footer, button, pause stay."""
    with connection() as db:
        db.execute("DELETE FROM settings WHERE key IN ('interval','batch_size') OR key LIKE 'times:%'")
        db.execute("UPDATE channels SET interval_minutes=?, batch_size=NULL, slot=NULL", (DEFAULT_INTERVAL_MINUTES,))
        _assign_missing_slots(db)
        _reschedule(db, "all")
        return db.execute("SELECT COUNT(*) FROM channels").fetchone()[0]


def set_paused(target, paused: bool) -> int:
    with connection() as db:
        n = _update_all_or_one(db, "paused=?", (1 if paused else 0,), target)
        if not paused:  # a batch missed while paused waits for its next posting time
            for row in db.execute("SELECT chat_id FROM channels WHERE next_run<?", (_now(),)).fetchall():
                if target == "all" or row["chat_id"] == int(target):
                    _reschedule(db, row["chat_id"])
        return n


def next_due_channel(now_iso: str, window_open: bool = True):
    """A forced batch (/sendnow) goes first at any hour; normal batches only inside the posting window."""
    with connection() as db:
        row = db.execute(
            f"SELECT * FROM channels WHERE force_now<>0 AND {NOT_SOURCE} ORDER BY slot, chat_id LIMIT 1"
        ).fetchone()
        if row or not window_open:
            return row
        return db.execute(
            f"SELECT * FROM channels WHERE paused=0 AND {NOT_SOURCE} AND (next_run IS NULL OR next_run<=?) "
            "ORDER BY COALESCE(next_run,''), slot LIMIT 1",
            (now_iso,),
        ).fetchone()


def earliest_run():
    """When the scheduler next has something to do (None: nothing scheduled)."""
    with connection() as db:
        return db.execute(f"SELECT MIN(next_run) FROM channels WHERE paused=0 AND {NOT_SOURCE}").fetchone()[0]


def claim_post(channel_id: int, queue_id: int) -> bool:
    """Recorded BEFORE sending. False if this post is already being sent to this destination."""
    with connection() as db:
        return db.execute("INSERT OR IGNORE INTO inflight VALUES(?,?)", (channel_id, queue_id)).rowcount == 1


def release_post(channel_id: int, queue_id: int):
    """The send definitely failed: the post may be tried again."""
    with connection() as db:
        db.execute("DELETE FROM inflight WHERE channel_id=? AND queue_id=?", (channel_id, queue_id))


# ------------------------------------------------------------------ sources

def add_source(chat_id: int, title: str):
    with connection() as db:
        db.execute(
            "INSERT INTO sources(chat_id,title,added_at) VALUES(?,?,?) "
            "ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title",
            (chat_id, title, _now()),
        )
        _delete_destination(db, chat_id)
        _refresh_caches(db)


def remove_source(chat_id: int) -> bool:
    with connection() as db:
        cur = db.execute("DELETE FROM sources WHERE chat_id=?", (chat_id,))
        _refresh_caches(db)
        return cur.rowcount > 0


def list_sources():
    with connection() as db:
        return db.execute(
            """SELECT s.chat_id, s.title, (SELECT COUNT(*) FROM queue q WHERE q.source_chat_id=s.chat_id) AS posts
               FROM sources s ORDER BY s.title"""
        ).fetchall()


# ------------------------------------------------------------------- admins

def add_admin(user_id: int, added_by: int):
    with connection() as db:
        db.execute("INSERT OR IGNORE INTO admins(user_id,added_by,added_at) VALUES(?,?,?)", (user_id, added_by, _now()))
        _refresh_caches(db)


def remove_admin(user_id: int) -> bool:
    with connection() as db:
        cur = db.execute("DELETE FROM admins WHERE user_id=?", (user_id,))
        _refresh_caches(db)
        return cur.rowcount > 0


# ----------------------------------------------- destinations (channels + groups)

def register_channel_if_missing(chat_id: int, title: str, kind: str = "channel", thread_id=None):
    if is_source(chat_id):
        return
    with connection() as db:
        if db.execute("SELECT 1 FROM channels WHERE chat_id=?", (chat_id,)).fetchone():
            return
        _insert_destination(db, chat_id, title or str(chat_id), None, kind, thread_id)


def _insert_destination(db, chat_id, title, interval, kind, thread_id):
    db.execute(
        "INSERT INTO channels(chat_id,title,interval_minutes,kind,thread_id,slot) VALUES(?,?,?,?,?,?)",
        (chat_id, title, interval or _default_interval(db), kind, thread_id, _free_slot(db)),
    )
    _reschedule(db, chat_id)


def add_channel(chat_id: int, title: str, interval_minutes=None, kind: str = "channel", thread_id=None):
    """Add or update a destination. A known one keeps its slot, and its interval unless one is given."""
    if is_source(chat_id):
        return
    with connection() as db:
        if not db.execute("SELECT 1 FROM channels WHERE chat_id=?", (chat_id,)).fetchone():
            return _insert_destination(db, chat_id, title, interval_minutes, kind, thread_id)
        db.execute(
            "UPDATE channels SET title=?, interval_minutes=COALESCE(?,interval_minutes), kind=?, thread_id=? "
            "WHERE chat_id=?",
            (title, interval_minutes, kind, thread_id, chat_id),
        )
        if interval_minutes:
            _reschedule(db, chat_id)


def _update_all_or_one(db, assignments: str, values: tuple, target) -> int:
    if target == "all":
        return db.execute(f"UPDATE channels SET {assignments}", values).rowcount
    return db.execute(f"UPDATE channels SET {assignments} WHERE chat_id=?", values + (int(target),)).rowcount


def send_now(target, count=None) -> int:
    """Start a batch right away, even outside the posting window. count=None -> the normal batch size."""
    with connection() as db:
        return _update_all_or_one(
            db, "next_run=?, paused=0, force_now=?", (_now(), int(count) if count else -1), target
        )


def clear_force(chat_id: int):
    with connection() as db:
        db.execute("UPDATE channels SET force_now=0 WHERE chat_id=?", (chat_id,))


def list_channels():
    with connection() as db:
        return db.execute(
            f"""SELECT c.*, (SELECT COUNT(*) FROM channel_queue cq WHERE cq.channel_id=c.chat_id) AS pending
                FROM channels c WHERE c.{NOT_SOURCE} ORDER BY c.slot, c.chat_id"""
        ).fetchall()


def library_size() -> int:
    with connection() as db:
        return db.execute("SELECT COUNT(*) FROM queue").fetchone()[0]


def _delete_destination(db, chat_id: int):
    db.execute("DELETE FROM channels WHERE chat_id=?", (chat_id,))
    db.execute("DELETE FROM channel_queue WHERE channel_id=?", (chat_id,))
    db.execute("DELETE FROM channel_sent WHERE channel_id=?", (chat_id,))
    db.execute("DELETE FROM inflight WHERE channel_id=?", (chat_id,))
    keys = ("cycle", "usedalert", "usedalert_at", "lowalert", "footer", "button", "times", "fail", "failalert")
    db.execute(f"DELETE FROM settings WHERE key IN ({','.join('?' * len(keys))})", tuple(f"{k}:{chat_id}" for k in keys))


def remove_channel(chat_id: int):
    with connection() as db:
        _delete_destination(db, chat_id)


def migrate_channel(old_id: int, new_id: int):
    """A group was upgraded to a supergroup, so Telegram gave it a new chat ID."""
    with connection() as db:
        exists = db.execute("SELECT 1 FROM channels WHERE chat_id=?", (new_id,)).fetchone()
        if exists:
            _delete_destination(db, old_id)
            return
        db.execute("UPDATE channels SET chat_id=?, kind='supergroup' WHERE chat_id=?", (new_id, old_id))
        db.execute("UPDATE channel_queue SET channel_id=? WHERE channel_id=?", (new_id, old_id))
        db.execute("UPDATE channel_sent SET channel_id=? WHERE channel_id=?", (new_id, old_id))
        db.execute("UPDATE send_log SET chat_id=? WHERE chat_id=?", (new_id, old_id))


# ------------------------------------------------------------------- posts

def _next_round_robin_channel(db):
    ids = [
        int(r["chat_id"])
        for r in db.execute(f"SELECT chat_id FROM channels WHERE paused=0 AND {NOT_SOURCE} ORDER BY chat_id")
    ]
    if not ids:
        return None
    row = db.execute("SELECT value FROM settings WHERE key='rr_last'").fetchone()
    last = int(row["value"]) if row else None
    chosen = next((c for c in ids if last is None or c > last), ids[0])
    db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('rr_last',?)", (str(chosen),))
    return chosen


def _append_to_channel_queue(db, channel_id: int, queue_id: int):
    pos = db.execute(
        "SELECT COALESCE(MAX(position),0)+1 AS p FROM channel_queue WHERE channel_id=?", (channel_id,)
    ).fetchone()["p"]
    db.execute(
        "INSERT OR IGNORE INTO channel_queue(channel_id,queue_id,position) VALUES(?,?,?)",
        (channel_id, queue_id, pos),
    )


def add_post(source_chat_id: int, message_id: int, caption, entities_json, reply_markup_json,
             content_type=None, file_id=None, media_group_id=None, assign: bool = True, imported: bool = False):
    """Save a post in the library. With assign=True it is also given to ONE active destination (round-robin).
    Returns the new queue id, or None if this exact post was already saved."""
    with connection() as db:
        cur = db.execute(
            """INSERT OR IGNORE INTO queue(source_chat_id,message_id,caption,entities_json,reply_markup_json,
                                           created_at,content_type,file_id,media_group_id,imported)
               VALUES(?,?,?,?,?,?,?,?,?,?)""",
            (source_chat_id, message_id, caption, entities_json, reply_markup_json, _now(),
             content_type, file_id, media_group_id, 1 if imported else 0),
        )
        if cur.rowcount == 0:
            return None
        queue_id = cur.lastrowid
        if assign:
            channel_id = _next_round_robin_channel(db)
            if channel_id is not None:
                _append_to_channel_queue(db, channel_id, queue_id)
        return queue_id


def add_posts_range(source_chat_id: int, first_id: int, last_id: int):
    """Add message IDs first..last of a source channel to the library.
    IDs that do not exist (deleted posts, service messages) are cleaned up automatically when a send fails.
    Returns (added, already_present)."""
    rows = [(source_chat_id, mid, _now()) for mid in range(first_id, last_id + 1)]
    with connection() as db:
        cur = db.executemany(
            "INSERT OR IGNORE INTO queue(source_chat_id,message_id,created_at,imported) VALUES(?,?,?,1)", rows
        )
        added = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
    return added, len(rows) - added


def delete_post(queue_id: int):
    """Remove a post everywhere (used when the source message no longer exists)."""
    with connection() as db:
        db.execute("DELETE FROM queue WHERE id=?", (queue_id,))
        db.execute("DELETE FROM channel_queue WHERE queue_id=?", (queue_id,))
        db.execute("DELETE FROM channel_sent WHERE queue_id=?", (queue_id,))
        db.execute("DELETE FROM inflight WHERE queue_id=?", (queue_id,))


def _pick_random(db, channel_id: int, exclude_id=None):
    sql = """SELECT q.* FROM queue q
             WHERE q.id NOT IN (SELECT queue_id FROM channel_sent WHERE channel_id=?)
               AND q.id NOT IN (SELECT queue_id FROM channel_queue WHERE channel_id=?)"""
    params = [channel_id, channel_id]
    if exclude_id is not None:
        sql += " AND q.id<>?"
        params.append(exclude_id)
    sql += " ORDER BY RANDOM() LIMIT 1"
    return db.execute(sql, params).fetchone()


def _setting(db, key: str, default=None):
    row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row else default


def _put(db, key: str, value):
    db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (key, str(value)))


def get_next_post(channel_id: int):
    """Next post for a destination.
    1) its own pending queue, in order;
    2) when empty: a random post it has NOT sent yet in the current cycle;
    3) when every post has been sent: start a new cycle (never the same post twice in a row)."""
    with connection() as db:
        row = db.execute(
            """SELECT q.* FROM queue q JOIN channel_queue cq ON cq.queue_id=q.id
               WHERE cq.channel_id=? ORDER BY cq.position LIMIT 1""",
            (channel_id,),
        ).fetchone()
        if row:
            return row

        row = _pick_random(db, channel_id)
        if row is None:
            total = db.execute("SELECT COUNT(*) FROM queue").fetchone()[0]
            if total == 0:
                return None
            last = db.execute(
                "SELECT queue_id FROM channel_sent WHERE channel_id=? ORDER BY sent_at DESC LIMIT 1",
                (channel_id,),
            ).fetchone()
            db.execute("DELETE FROM channel_sent WHERE channel_id=?", (channel_id,))
            _put(db, f"cycle:{channel_id}", int(_setting(db, f"cycle:{channel_id}", 0)) + 1)
            exclude = int(last["queue_id"]) if (last and total > 1) else None
            row = _pick_random(db, channel_id, exclude)
        if row is None:
            return None
        _append_to_channel_queue(db, channel_id, int(row["id"]))
        return row


def _mark_sent(db, channel_id: int, queue_id: int):
    db.execute("DELETE FROM inflight WHERE channel_id=? AND queue_id=?", (channel_id, queue_id))
    db.execute("DELETE FROM channel_queue WHERE channel_id=? AND queue_id=?", (channel_id, queue_id))
    db.execute(
        "INSERT OR REPLACE INTO channel_sent(channel_id,queue_id,sent_at) VALUES(?,?,?)",
        (channel_id, queue_id, _now()),
    )


def finish_channel_post(channel_id: int, queue_id: int, count_as_sent: bool = True):
    with connection() as db:
        _mark_sent(db, channel_id, queue_id)
        if count_as_sent:
            db.execute("INSERT INTO send_log(chat_id,sent_at) VALUES(?,?)", (channel_id, _now()))


# --------------------------------------------------------------- scheduling


def postpone_channel(channel_id: int, next_run: str):
    with connection() as db:
        db.execute("UPDATE channels SET next_run=? WHERE chat_id=?", (next_run, channel_id))


# ----------------------------------------------------- footer / button / fixed-time settings

def set_branding(kind: str, target, value: str):
    with connection() as db:
        _put(db, f"{kind}:{target}", value)


def clear_branding(kind: str, target):
    with connection() as db:
        db.execute("DELETE FROM settings WHERE key=?", (f"{kind}:{target}",))


def get_branding(kind: str, chat_id: int):
    """Per-destination text wins over the global one. A stored '-' means 'none for this destination'."""
    with connection() as db:
        for key in (f"{kind}:{chat_id}", f"{kind}:all"):
            value = _setting(db, key)
            if value is not None:
                return None if value == "-" else value
    return None


def list_branding():
    with connection() as db:
        return db.execute(
            "SELECT key, value FROM settings WHERE key LIKE 'footer:%' OR key LIKE 'button:%' OR key LIKE 'times:%' ORDER BY key"
        ).fetchall()


# -------------------------------------------------------- counts and alerts

def pop_alerts(chat_id: int, threshold: int):
    """Alerts to show now for a destination, each at most once per situation:
    ('low', remaining)  - only a few unsent posts are left in the current cycle;
    ('all_used', cycles_done) - every post has been sent once; random repeats follow."""
    out = []
    with connection() as db:
        total = db.execute("SELECT COUNT(*) FROM queue").fetchone()[0]
        sent = db.execute("SELECT COUNT(*) FROM channel_sent WHERE channel_id=?", (chat_id,)).fetchone()[0]
        remaining = max(0, total - sent)

        used_key = f"usedalert:{chat_id}"
        if total > 0 and remaining == 0:
            if _setting(db, used_key) is None:
                _put(db, used_key, _now())
                last_at = _setting(db, f"usedalert_at:{chat_id}")
                if last_at is None or last_at < _ago(hours=6):  # tiny libraries cycle often; do not spam
                    _put(db, f"usedalert_at:{chat_id}", _now())
                    out.append(("all_used", int(_setting(db, f"cycle:{chat_id}", 0)) + 1))
        elif remaining > 0:
            db.execute("DELETE FROM settings WHERE key=?", (used_key,))

        low_key = f"lowalert:{chat_id}"
        if threshold > 0 and total > 0 and 0 < remaining <= threshold:
            if _setting(db, low_key) is None:
                _put(db, low_key, _now())
                out.append(("low", remaining))
        elif remaining > threshold:
            db.execute("DELETE FROM settings WHERE key=?", (low_key,))
    return out


def stats():
    with connection() as db:
        total = db.execute("SELECT COUNT(*) FROM queue").fetchone()[0]
        sources = db.execute(
            """SELECT s.chat_id, s.title, (SELECT COUNT(*) FROM queue q WHERE q.source_chat_id=s.chat_id) AS posts
               FROM sources s ORDER BY s.title"""
        ).fetchall()
        manual = db.execute(
            "SELECT COUNT(*) FROM queue WHERE source_chat_id NOT IN (SELECT chat_id FROM sources)"
        ).fetchone()[0]
        cutoff = _ago(hours=24)
        destinations = []
        for c in db.execute(f"SELECT * FROM channels WHERE {NOT_SOURCE} ORDER BY kind, title").fetchall():
            cid = int(c["chat_id"])
            sent = db.execute("SELECT COUNT(*) FROM channel_sent WHERE channel_id=?", (cid,)).fetchone()[0]
            destinations.append({
                "chat_id": cid, "title": c["title"], "kind": c["kind"], "paused": bool(c["paused"]),
                "pending": db.execute("SELECT COUNT(*) FROM channel_queue WHERE channel_id=?", (cid,)).fetchone()[0],
                "used": sent, "remaining": max(0, total - sent),
                "sent_24h": db.execute(
                    "SELECT COUNT(*) FROM send_log WHERE chat_id=? AND sent_at>=?", (cid, cutoff)
                ).fetchone()[0],
                "cycles": int(_setting(db, f"cycle:{cid}", 0)),
            })
        return {"total": total, "sources": sources, "manual": manual, "destinations": destinations}


def prune_send_log():
    with connection() as db:
        db.execute("DELETE FROM send_log WHERE sent_at<?", (_ago(days=14),))


def get_setting(key: str, default=None):
    with connection() as db:
        return _setting(db, key, default)


def set_setting(key: str, value):
    with connection() as db:
        _put(db, key, value)


def delete_settings(*keys: str):
    with connection() as db:
        for key in keys:
            db.execute("DELETE FROM settings WHERE key=?", (key,))
