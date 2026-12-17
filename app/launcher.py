"""Run several bots from ONE Railway service.

Each bot is a separate process of `python -m app.main` with its own token, its own SQLite database
and its own sources / destinations / settings / scheduler, so the bots never mix their data.

Variables (Railway -> Variables):
  BOT_TOKEN            bot 1 (the existing one; keeps using DATABASE_PATH, nothing changes for it)
  BOT_TOKEN_2, _3 ...  extra bots

Per-bot variables (put the bot number at the end; they are NOT shared between bots):
  SOURCE_CHANNEL_IDS_2, DESTINATION_CHAT_IDS_2, DATABASE_PATH_2

Everything else is shared by all bots unless you add the same variable with _2 / _3 at the end
(ADMIN_IDS, TIMEZONE, DEFAULT_INTERVAL_MINUTES, WINDOW_START_HOUR, ...). Batch size: /batch in that bot.

If only BOT_TOKEN is set, this behaves exactly like the old single-bot setup.
"""
import asyncio
import logging
import os
import re
import signal
import sys

logging.basicConfig(level=logging.ERROR, format="%(asctime)s %(levelname)s [launcher] %(message)s")

# Never inherited from bot 1: they describe ONE bot's own channels and database.
PER_BOT_ONLY = ("SOURCE_CHANNEL_ID", "SOURCE_CHANNEL_IDS", "DESTINATION_CHAT_IDS", "DATABASE_PATH")
# Can be overridden per bot with a _N suffix (otherwise the shared value is used).
OVERRIDABLE = (
    "ADMIN_IDS", "LOW_POST_THRESHOLD", "DEFAULT_INTERVAL_MINUTES", "POST_DELAY_SECONDS", "FAIL_ALERT_AFTER",
    "TIMEZONE", "WINDOW_START_HOUR", "WINDOW_END_HOUR",
)
RESTART_MIN, RESTART_MAX = 5, 120


def find_bots() -> list:
    """Return the bot suffixes: '' for plain BOT_TOKEN, then '2', '3', ... for BOT_TOKEN_2, BOT_TOKEN_3 ..."""
    suffixes = []
    if os.getenv("BOT_TOKEN", "").strip():
        suffixes.append("")
    numbered = sorted(
        (m.group(1) for k in os.environ if (m := re.fullmatch(r"BOT_TOKEN_(\d+)", k)) and os.environ[k].strip()),
        key=int,
    )
    for n in numbered:
        if n == "1" and "" in suffixes:
            logging.error("BOT_TOKEN and BOT_TOKEN_1 are both set; BOT_TOKEN_1 is ignored (use BOT_TOKEN as bot 1).")
            continue
        suffixes.append(n)
    # The same token twice would run two schedulers for one bot and post everything twice.
    seen, unique = set(), []
    for suffix in suffixes:
        token = os.environ[f"BOT_TOKEN_{suffix}" if suffix else "BOT_TOKEN"].strip()
        if token in seen:
            logging.error("BOT_TOKEN_%s repeats another bot's token; ignored.", suffix)
            continue
        seen.add(token)
        unique.append(suffix)
    return unique


def build_env(suffix: str) -> dict:
    env = dict(os.environ)
    if not suffix:
        env["BOT_NAME"] = "bot1"
        env["BOT_VAR_SUFFIX"] = ""
        return env
    env["BOT_NAME"] = f"bot{suffix}"
    env["BOT_VAR_SUFFIX"] = f"_{suffix}"
    env["BOT_TOKEN"] = os.environ[f"BOT_TOKEN_{suffix}"].strip()
    for name in PER_BOT_ONLY:
        env.pop(name, None)  # do not inherit another bot's channels / database
    for name in PER_BOT_ONLY + OVERRIDABLE:
        value = os.environ.get(f"{name}_{suffix}")
        if value is not None and value.strip():
            env[name] = value.strip()
    if "DATABASE_PATH" not in env:  # /data/bot.db -> /data/bot_2.db
        base = os.environ.get("DATABASE_PATH", "./data/bot.db")
        stem, ext = os.path.splitext(base)
        env["DATABASE_PATH"] = f"{stem}_{suffix}{ext or '.db'}"
    return env


def fix_shared_databases(suffixes: list) -> dict:
    """Build every bot's env; if two bots would share one database file, give the later bot its own file."""
    envs, used = {}, {}
    for suffix in suffixes:
        env = build_env(suffix)
        path = os.path.normpath(env.get("DATABASE_PATH", "./data/bot.db"))
        if path in used:
            base = os.environ.get("DATABASE_PATH", "./data/bot.db")
            stem, ext = os.path.splitext(base)
            fixed = f"{stem}_{suffix or '1'}{ext or '.db'}"
            logging.error(
                "%s and %s would share the database %s; %s uses %s instead. Remove DATABASE_PATH_%s from Variables.",
                env["BOT_NAME"], used[path], path, env["BOT_NAME"], fixed, suffix,
            )
            env["DATABASE_PATH"] = fixed
            path = os.path.normpath(fixed)
        used[path] = env["BOT_NAME"]
        envs[suffix] = env
    return envs


async def pump(name: str, stream):
    while True:
        line = await stream.readline()
        if not line:
            return
        sys.stdout.write(f"[{name}] {line.decode(errors='replace')}")
        sys.stdout.flush()


async def run_bot(suffix: str, env: dict, stop: asyncio.Event):
    name = env["BOT_NAME"]
    delay = RESTART_MIN
    while not stop.is_set():
        started = asyncio.get_running_loop().time()
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "app.main", env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        )
        pumper = asyncio.create_task(pump(name, proc.stdout))
        waiter = asyncio.create_task(proc.wait())
        stopper = asyncio.create_task(stop.wait())
        await asyncio.wait({waiter, stopper}, return_when=asyncio.FIRST_COMPLETED)
        if stop.is_set():
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), 10)
                except asyncio.TimeoutError:
                    proc.kill()
            await pumper
            return
        stopper.cancel()
        await pumper
        ran = asyncio.get_running_loop().time() - started
        delay = RESTART_MIN if ran > 300 else min(delay * 2, RESTART_MAX)  # a long healthy run resets the back-off
        logging.error("%s stopped (exit code %s); restarting in %ss", name, proc.returncode, delay)
        try:
            await asyncio.wait_for(stop.wait(), delay)
        except asyncio.TimeoutError:
            pass


async def main():
    suffixes = find_bots()
    if not suffixes:
        raise SystemExit("No bot token found. Set BOT_TOKEN (and BOT_TOKEN_2, BOT_TOKEN_3 ... for more bots) in Railway Variables.")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    envs = fix_shared_databases(suffixes)
    await asyncio.gather(*(run_bot(s, envs[s], stop) for s in suffixes))


if __name__ == "__main__":
    asyncio.run(main())
