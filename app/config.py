import os
import re


def _int(name: str, default: int, minimum: int | None = None, maximum: int | None = None) -> int:
    raw = os.getenv(name, "").strip()
    try:
        value = int(raw) if raw else default
    except ValueError:
        value = default
    if minimum is not None:
        value = max(minimum, value)
    if maximum is not None:
        value = min(maximum, value)
    return value


BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = {int(x.strip()) for x in os.getenv("ADMIN_IDS", "").split(",") if x.strip().isdigit()}
SOURCE_CHANNEL_ID = _int("SOURCE_CHANNEL_ID", 0)
# One or more source channels. SOURCE_CHANNEL_ID (single) and SOURCE_CHANNEL_IDS (comma separated) both work.
SOURCE_IDS = {int(x) for x in re.findall(r"-?\d+", os.getenv("SOURCE_CHANNEL_IDS", "") + "," + os.getenv("SOURCE_CHANNEL_ID", ""))}
SOURCE_IDS.discard(0)
DATABASE_PATH = os.getenv("DATABASE_PATH", "./data/bot.db")

# Posts per batch. Change it at runtime with /batch (saved in the bot's own database).
DEFAULT_BATCH_SIZE = 12
DEFAULT_INTERVAL_MINUTES = _int("DEFAULT_INTERVAL_MINUTES", 200, minimum=1)  # change with /setinterval
POST_DELAY_SECONDS = _int("POST_DELAY_SECONDS", 3, minimum=0)

# Posting window (local time). Default 09:00 - 24:00 India time.
TIMEZONE = os.getenv("TIMEZONE", "Asia/Kolkata").strip() or "Asia/Kolkata"
WINDOW_START_HOUR = _int("WINDOW_START_HOUR", 9, minimum=0, maximum=23)
WINDOW_END_HOUR = _int("WINDOW_END_HOUR", 24, minimum=1, maximum=24)
if WINDOW_END_HOUR <= WINDOW_START_HOUR:
    WINDOW_START_HOUR, WINDOW_END_HOUR = 9, 24

LOW_POST_THRESHOLD = _int("LOW_POST_THRESHOLD", 10, minimum=0)  # 0 = no low-post alert

# Chats that /detect (and each start) adds if the bot can post there
DESTINATION_IDS = {int(x) for x in re.findall(r"-?\d+", os.getenv("DESTINATION_CHAT_IDS", ""))}
DESTINATION_IDS.discard(0)

# Failure alert: DM the admins after this many failed sends in a row for one destination (reminder at most every 6 h)
FAIL_ALERT_AFTER = _int("FAIL_ALERT_AFTER", 3, minimum=1)
