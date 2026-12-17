"""Posting-time rules (pure logic, no database).

Every destination gets a slot: slot 0 = 09:00, slot 1 = 09:15, slot 2 = 09:30 ... It posts at its slot time,
then every `interval` minutes until the window closes (midnight), and starts again at its slot the next day.
"""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from .config import TIMEZONE, WINDOW_START_HOUR, WINDOW_END_HOUR

TZ = ZoneInfo(TIMEZONE)
GAP_MINUTES = 15
SLOT_COUNT = (WINDOW_END_HOUR - WINDOW_START_HOUR) * 60 // GAP_MINUTES  # 60 slots for 09:00-24:00


def _hhmm(minutes: int) -> str:
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def window_label() -> str:
    return f"{WINDOW_START_HOUR:02d}:00-{WINDOW_END_HOUR % 24:02d}:00 {TIMEZONE}"


def slot_label(slot: int) -> str:
    return _hhmm(WINDOW_START_HOUR * 60 + GAP_MINUTES * slot)


def in_window(moment: datetime) -> bool:
    return WINDOW_START_HOUR <= moment.astimezone(TZ).hour < WINDOW_END_HOUR


def time_in_window(hhmm: str) -> bool:
    return WINDOW_START_HOUR <= int(hhmm.split(":")[0]) < WINDOW_END_HOUR


def _day_start(local: datetime, day: int) -> datetime:
    return local.replace(hour=WINDOW_START_HOUR, minute=0, second=0, microsecond=0) + timedelta(days=day)


def next_slot_run(slot: int, interval: int, after: datetime) -> str:
    """UTC ISO time of the first posting time of this slot strictly after `after`."""
    local = after.astimezone(TZ)
    step = timedelta(minutes=max(1, interval))
    for day in (0, 1, 2):
        start = _day_start(local, day)
        end = start + timedelta(hours=WINDOW_END_HOUR - WINDOW_START_HOUR)
        moment = start + timedelta(minutes=GAP_MINUTES * slot)
        if moment <= local:
            moment += step * ((local - moment) // step + 1)
        if moment < end:
            return moment.astimezone(timezone.utc).isoformat()
    raise ValueError(f"slot {slot} is outside the posting window")


def next_fixed_run(times: str, after: datetime):
    """Next /settimes time after `after`, ignoring times outside the window. None if none is inside it."""
    local = after.astimezone(TZ)
    slots = [t for t in times.split(",") if time_in_window(t)]
    for day in (0, 1):
        for slot in slots:
            hour, minute = (int(x) for x in slot.split(":"))
            moment = (local + timedelta(days=day)).replace(hour=hour, minute=minute, second=0, microsecond=0)
            if moment > local:
                return moment.astimezone(timezone.utc).isoformat()
    return None
