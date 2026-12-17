import asyncio
import json
import logging
import os
import re
from html import escape
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    BotCommand, BotCommandScopeAllChatAdministrators, BotCommandScopeChat, BotCommandScopeDefault,
    CallbackQuery, ChatMemberUpdated, InlineKeyboardButton, InlineKeyboardMarkup,
    Message, MessageEntity,
)
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramMigrateToChat,
    TelegramNetworkError,
    TelegramRetryAfter,
)
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode

from .config import (
    BOT_TOKEN, ADMIN_IDS, DEFAULT_BATCH_SIZE, DEFAULT_INTERVAL_MINUTES, POST_DELAY_SECONDS,
    TIMEZONE, LOW_POST_THRESHOLD, DESTINATION_IDS, FAIL_ALERT_AFTER,
)
from . import schedule, storage
from .schedule import TZ

# Errors only, to keep Railway logs and CPU use small.
logging.basicConfig(level=logging.ERROR, format="%(asctime)s %(levelname)s %(message)s")

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN is missing. Set it in Railway Variables.")

bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()

DEST_TYPES = {"channel", "group", "supergroup"}
GROUP_TYPES = {"group", "supergroup"}
CAPTION_TYPES = {"photo", "video", "animation", "audio", "document", "voice"}
MAX_BATCH = 100
MAX_SLEEP_SECONDS = 3600  # safety wake-up; commands wake the scheduler immediately
LONG_POLL_SECONDS = 50  # one idle request to Telegram per 50 s; updates still arrive instantly

WAKE = asyncio.Event()  # set when a command may have changed the schedule


async def wake_scheduler(handler, event, data):
    """Runs after handlers, so the sleeping scheduler re-reads the schedule."""
    try:
        return await handler(event, data)
    finally:
        text = getattr(event, "text", None) or getattr(event, "caption", None)
        if text is None or text.startswith("/"):
            WAKE.set()


for _observer in (dp.message, dp.callback_query, dp.my_chat_member, dp.channel_post):
    _observer.outer_middleware(wake_scheduler)


# ------------------------------------------------------------------ helpers

async def db(fn, *args):
    """Run a (blocking) storage function in a thread so the bot never freezes."""
    return await asyncio.to_thread(fn, *args)


def utc_in(**delta) -> str:
    return (datetime.now(timezone.utc) + timedelta(**delta)).isoformat()


def fmt_local(iso) -> str:
    if not iso:
        return "now"
    try:
        return datetime.fromisoformat(iso).astimezone(TZ).strftime("%d %b, %H:%M")
    except ValueError:
        return "?"


def status_of(member) -> str:
    return str(getattr(member.status, "value", member.status))


def icon(kind: str) -> str:
    return "📢" if kind == "channel" else "👥"


def bot_can_post(chat_type: str, member) -> bool:
    """Can the bot post in this chat, judging by its own membership record?"""
    status = status_of(member)
    if chat_type == "channel":
        return status in {"administrator", "creator"} and getattr(member, "can_post_messages", None) is not False
    if status in {"administrator", "creator", "member"}:
        return True
    if status == "restricted":
        return bool(getattr(member, "can_send_messages", False))
    return False


# ---- who is allowed: owners (ADMIN_IDS variable) + admins added with /addadmin
def all_admin_ids() -> set:
    return set(ADMIN_IDS) | storage.extra_admin_ids()


def is_admin(message: Message) -> bool:
    return bool(message.from_user and message.from_user.id in all_admin_ids())


def is_owner(message: Message) -> bool:
    return bool(message.from_user and message.from_user.id in ADMIN_IDS)


async def deny(message: Message):
    if message.chat.type != "private":
        return  # stay silent in groups
    uid = message.from_user.id if message.from_user else "?"
    await message.answer(f"Not authorized. Your Telegram user ID: <code>{uid}</code>")


async def notify_admins(text: str):
    for admin_id in all_admin_ids():
        try:
            await bot.send_message(admin_id, text)
        except TelegramAPIError:
            logging.error("Could not notify admin %s; they may need to start the bot first.", admin_id)


# Errors that mean "the bot can no longer post in this chat" -> remove it, never retry.
LOST_ACCESS_HINTS = (
    "not enough rights to send text", "have no rights to send a message", "need administrator rights",
    "chat_write_forbidden", "chat not found", "bot is not a member", "bot was kicked",
    "channel_private", "chat was deleted", "group chat was deleted",
)


def lost_access(exc: Exception) -> bool:
    text = str(exc).lower()
    return any(hint in text for hint in LOST_ACCESS_HINTS)


async def drop_channel(chat_id: int, title: str, reason: str):
    """Remove a destination completely (no more scheduling, no retries) and tell the admins once."""
    await db(storage.remove_channel, chat_id)
    logging.error("Destination %s (%s) removed: %s", chat_id, title, reason)
    await notify_admins(
        "<b>Destination removed automatically</b>\n\n"
        f"<b>Chat:</b> {escape(title)}\n"
        f"<b>ID:</b> <code>{chat_id}</code>\n"
        f"<b>Reason:</b> {escape(reason)}\n\n"
        "The bot will not post or retry there. To use it again, add the bot back with permission "
        "to post (channel: admin with 'Post messages')."
    )


def markup_json(message: Message):
    if not message.reply_markup:
        return None
    try:
        return message.reply_markup.model_dump_json(exclude_none=True)
    except Exception:
        return None


def origin_ref(message: Message):
    """Where to copy a saved post from. A post forwarded from one of our source channels is referenced by
    its ORIGINAL channel and ID (no duplicates, survives deleting the chat message); anything else is
    referenced by this private chat."""
    origin = getattr(message, "forward_origin", None)
    if origin is not None and getattr(origin, "type", None) == "channel":
        chat = getattr(origin, "chat", None)
        if chat is not None and storage.is_source(chat.id):
            return chat.id, origin.message_id
    return message.chat.id, message.message_id


def queue_post(message: Message, assign: bool = True, imported: bool = False):
    entities = [e.model_dump(exclude_none=True) for e in (message.entities or [])]
    caption_entities = [e.model_dump(exclude_none=True) for e in (message.caption_entities or [])]
    payload = json.dumps({"text": entities, "caption": caption_entities}, ensure_ascii=False)
    content_type = str(getattr(message.content_type, "value", message.content_type))
    file_id = message.photo[-1].file_id if message.photo else None
    source_chat, source_message = origin_ref(message)
    return storage.add_post(
        source_chat, source_message, message.caption or message.text, payload, markup_json(message),
        content_type, file_id, message.media_group_id, assign, imported,
    )


def parse_target(raw: str):
    """'all' -> 'all', number -> int, anything else -> ValueError."""
    raw = raw.strip()
    return "all" if raw.lower() == "all" else int(raw)


def target_from(message: Message, raw: str):
    """Target from the command argument; inside a group the chat itself is the default."""
    if raw.strip():
        return parse_target(raw)
    if message.chat.type in GROUP_TYPES:
        return message.chat.id
    raise ValueError


def command_args(message: Message) -> str:
    return (message.text or "").partition(" ")[2].strip()


# --------------------------------------------- bot added to / removed from chats

@dp.my_chat_member()
async def detect_bot_membership(update: ChatMemberUpdated):
    chat = update.chat
    if chat.type not in DEST_TYPES or storage.is_source(chat.id):
        return  # private chats and source channels are never destinations
    title = chat.title or str(chat.id)
    registered = any(int(c["chat_id"]) == chat.id for c in await db(storage.list_channels))

    if not bot_can_post(chat.type, update.new_chat_member):
        if registered:
            await drop_channel(chat.id, title, "bot was removed or can no longer post there")
        return
    if registered:
        return  # some other permission changed; nothing to do

    adder = update.from_user.id if update.from_user else None
    if adder not in all_admin_ids():
        return

    await db(storage.register_channel_if_missing, chat.id, title, chat.type)
    await notify_admins(
        f"<b>{'Channel' if chat.type == 'channel' else 'Group'} added</b>\n\n"
        f"<b>Name:</b> {escape(title)}\n"
        f"<b>ID:</b> <code>{chat.id}</code>\n"
        "A posting time was assigned automatically.\n\n"
        "Nothing else to do. Use /channels to see it or /removechannel to remove it."
    )


@dp.message(F.migrate_to_chat_id)
async def group_upgraded(message: Message):
    """Telegram gave an upgraded group a new chat ID; keep its schedule."""
    await db(storage.migrate_channel, message.chat.id, message.migrate_to_chat_id)


# ------------------------------------------------------------------ command menu

# The "Menu" button next to the message box. Admins see everything; other people only see /start.
ADMIN_MENU = [
    ("help", "Show all commands and how they work"),
    ("channels", "Destinations: schedule, pending, next run"),
    ("stats", "Post counts: library, used, remaining"),
    ("addchannel", "Add a channel/group by ID or @username"),
    ("addmany", "Add many channels/groups at once (IDs or @usernames)"),
    ("removechannel", "Remove a destination (tap to choose)"),
    ("setinterval", "Set wait time between batches"),
    ("batch", "Posts per batch: /batch 12 or /batch reset"),
    ("setbatch", "Set posts per batch for one chat"),
    ("reset", "Reset posting settings to defaults"),
    ("pause", "Pause a destination"),
    ("resume", "Resume a paused destination"),
    ("sendnow", "Send a batch now (at any hour)"),
    ("broadcast", "Reply to a post: send to all now"),
    ("sources", "List source channels"),
    ("addsource", "Add a source channel"),
    ("removesource", "Remove a source channel"),
    ("detect", "Add chats from DESTINATION_CHAT_IDS"),
    ("railway_vars", "IDs to paste into Railway variables"),
    ("setfooter", "Set footer text under posts"),
    ("clearfooter", "Remove footer"),
    ("setbutton", "Button under the last post of each batch"),
    ("clearbutton", "Remove that button"),
    ("settimes", "Fixed posting times instead of automatic slots"),
    ("cleartimes", "Back to automatic slots"),
    ("branding", "Show footer, button and fixed-time settings"),
    ("addadmin", "Give someone admin access (owner only)"),
    ("removeadmin", "Remove an admin (owner only)"),
    ("admins", "List owners and admins"),
]
GROUP_MENU = [
    ("addhere", "Send scheduled posts to this group/topic"),
    ("removehere", "Stop scheduled posts here"),
    ("pause", "Pause posting here"),
    ("resume", "Resume posting here"),
    ("sendnow", "Send a batch here now"),
    ("setinterval", "Set minutes between batches here"),
    ("setbatch", "Set posts per batch here"),
    ("settimes", "Set fixed posting times here"),
]
PUBLIC_MENU = [("start", "Start the bot")]


def _commands(items):
    return [BotCommand(command=name, description=text) for name, text in items]


async def set_admin_menu(user_id: int):
    """Show the full command menu in one admin's private chat."""
    try:
        await bot.set_my_commands(_commands(ADMIN_MENU), scope=BotCommandScopeChat(chat_id=user_id))
    except TelegramAPIError:
        pass


async def clear_admin_menu(user_id: int):
    try:
        await bot.delete_my_commands(scope=BotCommandScopeChat(chat_id=user_id))
    except TelegramAPIError:
        pass


async def setup_command_menu():
    try:
        await bot.set_my_commands(_commands(PUBLIC_MENU), scope=BotCommandScopeDefault())
        await bot.set_my_commands(_commands(GROUP_MENU), scope=BotCommandScopeAllChatAdministrators())
    except TelegramAPIError:
        logging.exception("Could not set the default command menu")
    for admin_id in all_admin_ids():
        await set_admin_menu(admin_id)


# ------------------------------------------------------------------ help

def help_text() -> str:
    return (
        "<b>Auto Forward Scheduler — Help</b>\n"
        "Tap the <b>Menu</b> button to see every command.\n\n"
        "<b>Destinations</b>\n"
        "Add the bot with an admin account (channel: admin with 'Post messages'; group: member) and it registers "
        "itself. Or: /addchannel -100… | @name, /addmany, or /addhere inside a group/topic.\n"
        "/channels · /removechannel · /removehere · /pause · /resume\n\n"
        "<b>Schedule</b>\n"
        f"Each destination gets its own time from {schedule.slot_label(0)}, {schedule.GAP_MINUTES} minutes apart, "
        f"then repeats every interval. Window: {schedule.window_label()}.\n"
        "/setinterval 120 (all) · /setinterval CHAT_ID | 120\n"
        "/batch 12 (all) · /batch reset · /batch CHAT_ID | 15\n"
        "/reset — default interval, batch and times\n"
        "/sendnow all|CHAT_ID [count] — send now, at any hour · /broadcast (reply to a post)\n\n"
        "<b>Sources</b>\n"
        "/sources · /addsource -100… · /removesource -100…\n\n"
        "<b>Counts &amp; alerts</b>\n"
        f"/stats. Alerts when {LOW_POST_THRESHOLD} posts are left and when all are used.\n\n"
        "<b>Footer, button &amp; fixed times</b>\n"
        "/setfooter all | text\n"
        "/setbutton all | Join Channel | https://t.me/yourchannel — under the last post of each batch\n"
        "/settimes all | 09:00,14:00,21:00 — these times instead of the automatic ones\n"
        "/clearfooter · /clearbutton · /cleartimes · /branding\n\n"
        "<b>Admins</b> (owner only)\n"
        "/addadmin USER_ID · /removeadmin USER_ID · /admins"
    )


@dp.message(CommandStart())
async def start(message: Message):
    if not is_admin(message):
        return await deny(message)
    if message.chat.type == "private":
        await set_admin_menu(message.from_user.id)
    await message.answer(help_text())


@dp.message(Command("help"))
async def help_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    if message.chat.type == "private":
        await set_admin_menu(message.from_user.id)
    await message.answer(help_text())


# ------------------------------------------------------------------ broadcast

async def direct_broadcast(message: Message):
    target = message.reply_to_message
    if not target:
        await message.answer("Reply to the post you want to broadcast, then send /broadcast.")
        return
    channels = await db(storage.list_channels)
    if not channels:
        await message.answer("No destinations registered.")
        return

    async def send(channel):
        kwargs = {"chat_id": int(channel["chat_id"]), "from_chat_id": message.chat.id, "message_id": target.message_id}
        if channel["thread_id"]:
            kwargs["message_thread_id"] = channel["thread_id"]
        await bot.copy_message(**kwargs)

    succeeded, failed = [], []
    for channel in channels:
        chat_id = int(channel["chat_id"])
        try:
            await send(channel)
            succeeded.append(chat_id)
        except TelegramForbiddenError:
            await drop_channel(chat_id, channel["title"], "bot has no access to post there")
            failed.append(chat_id)
        except TelegramRetryAfter as exc:
            await asyncio.sleep(int(exc.retry_after) + 1)
            try:
                await send(channel)
                succeeded.append(chat_id)
            except TelegramAPIError:
                logging.exception("Direct broadcast failed for %s", chat_id)
                failed.append(chat_id)
        except TelegramAPIError:
            logging.exception("Direct broadcast failed for %s", chat_id)
            failed.append(chat_id)
        await asyncio.sleep(0.5)

    summary = f"Direct broadcast: sent to {len(succeeded)}/{len(channels)} destination(s)."
    if failed:
        summary += "\nFailed IDs: " + ", ".join(str(c) for c in failed)
    await message.answer(summary)


# ------------------------------------------------------- destinations: add / remove

async def resolve_chat(ref: str):
    """Chat from a numeric ID or @username, or None."""
    try:
        return await bot.get_chat(ref if ref.startswith("@") else int(ref))
    except (ValueError, TelegramAPIError):
        return None


@dp.message(Command("addchannel"))
async def add_channel_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    tokens = [t for t in re.split(r"[|\s]+", command_args(message)) if t]
    if not tokens:
        return await message.answer(
            "Format: <code>/addchannel -1001234567890</code> or <code>/addchannel @name</code>\n"
            f"Optional at the end: minutes (default {await db(storage.default_interval)}) and <code>topic=ID</code> "
            "for a group topic. The bot must already be in that chat."
        )
    interval, thread_id = None, None
    for token in tokens[1:]:
        topic = re.fullmatch(r"topic[=:]?(\d+)", token.lower())
        if topic:
            thread_id = int(topic.group(1))
        elif token.isdigit():
            interval = max(1, int(token))

    chat = await resolve_chat(tokens[0])
    if chat is None:
        return await message.answer("I cannot access that chat. Send a valid ID (-100…) or @username, and add the bot there first.")
    if chat.type not in DEST_TYPES:
        return await message.answer("That is not a channel or group.")
    if storage.is_source(chat.id):
        return await message.answer("That is one of your SOURCE channels. Posts are collected from it, never sent to it.")
    try:
        me = await bot.get_chat_member(chat.id, (await bot.me()).id)
    except TelegramAPIError:
        return await message.answer("I cannot check my permissions there. Add the bot first.")
    if not bot_can_post(chat.type, me):
        return await message.answer("The bot is there but cannot post. Channel: make it admin with 'Post messages'.")

    title = chat.title or str(chat.id)
    await db(storage.add_channel, chat.id, title, interval, chat.type, thread_id)
    topic_note = f", topic {thread_id}" if thread_id else ""
    await message.answer(
        f"Added {icon(chat.type)} <b>{escape(title)}</b> (<code>{chat.id}</code>{topic_note}): "
        f"a posting time was assigned (see /channels)."
    )


@dp.message(Command("addmany"))
async def add_many_cmd(message: Message):
    """Add several destinations in one message: IDs (-100...) and/or @usernames, separated by lines/spaces/commas."""
    if not is_admin(message):
        return await deny(message)
    parts = (message.text or "").split(maxsplit=1)
    raw = parts[1] if len(parts) > 1 else ""
    interval = None
    refs: list = []
    for token in [t for t in re.split(r"[,;|\s]+", raw) if t]:
        timing = re.fullmatch(r"(?:interval|min|minutes)[=:]?(\d+)", token.lower())
        if timing:
            interval = max(1, int(timing.group(1)))
        elif token.startswith("@") or re.fullmatch(r"-\d{5,}", token):
            if token not in refs:
                refs.append(token)
        elif token.isdigit() and len(token) <= 5:
            interval = max(1, int(token))
    if not refs:
        return await message.answer(
            "Paste many chats in one message, one per line:\n"
            "<code>/addmany\n-1001234567890\n-1009876543210\n@publicchannel</code>\n"
            f"Optional: <code>interval=200</code> (minutes between batches, default {await db(storage.default_interval)}). "
            "The bot must already be in each chat (channel: admin with 'Post messages')."
        )

    existing = {int(c["chat_id"]) for c in await db(storage.list_channels)}
    me_id = (await bot.me()).id
    added, skipped, failed = [], [], []
    for ref in refs:
        await asyncio.sleep(0.2)  # stay clear of Telegram flood limits
        chat = await resolve_chat(ref)
        if chat is None:
            failed.append(f"❌ <code>{escape(ref)}</code> — cannot access it (wrong ID, or the bot is not there)")
            continue
        title = chat.title or str(chat.id)
        if chat.type not in DEST_TYPES:
            failed.append(f"❌ <b>{escape(title)}</b> <code>{chat.id}</code> — not a channel or group")
            continue
        if storage.is_source(chat.id):
            failed.append(f"❌ <b>{escape(title)}</b> <code>{chat.id}</code> — this is a SOURCE channel")
            continue
        if chat.id in existing:
            skipped.append(f"↩️ <b>{escape(title)}</b> <code>{chat.id}</code>")
            continue
        try:
            me = await bot.get_chat_member(chat.id, me_id)
        except TelegramAPIError:
            failed.append(f"❌ <b>{escape(title)}</b> <code>{chat.id}</code> — cannot check my permissions there")
            continue
        if not bot_can_post(chat.type, me):
            failed.append(f"❌ <b>{escape(title)}</b> <code>{chat.id}</code> — bot cannot post (make it admin with 'Post messages')")
            continue
        await db(storage.add_channel, chat.id, title, interval, chat.type, None)
        existing.add(chat.id)
        added.append(f"✅ {icon(chat.type)} <b>{escape(title)}</b> <code>{chat.id}</code>")

    lines = [
        f"<b>/addmany</b>: {len(added)} added · {len(skipped)} already there · {len(failed)} failed "
        f"(posting times assigned automatically, see /channels)"
    ]
    if added:
        lines += [""] + added
    if skipped:
        lines += ["", "Already added (unchanged):"] + skipped
    if failed:
        lines += ["", "Not added:"] + failed
    chunk = ""
    for line in lines:
        if len(chunk) + len(line) + 1 > 3500:
            await message.answer(chunk)
            chunk = ""
        chunk += line + "\n"
    if chunk.strip():
        await message.answer(chunk)


@dp.message(Command("addhere"), F.chat.type.in_(GROUP_TYPES))
async def add_here_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    args = command_args(message).split()
    interval = max(1, int(args[0])) if args and args[0].isdigit() else None
    chat = message.chat
    try:
        me = await bot.get_chat_member(chat.id, (await bot.me()).id)
    except TelegramAPIError:
        return await message.answer("I cannot check my permissions here.")
    if not bot_can_post(chat.type, me):
        return await message.answer("I do not have permission to send messages here. Fix that and try again.")
    thread_id = message.message_thread_id if message.is_topic_message else None
    await db(storage.add_channel, chat.id, chat.title or str(chat.id), interval, chat.type, thread_id)
    where = f"this topic (#{thread_id})" if thread_id else "this group"
    await message.answer(f"Added: posts will go to {where}. A posting time was assigned.")


@dp.message(Command("removehere"), F.chat.type.in_(GROUP_TYPES))
async def remove_here_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    await db(storage.remove_channel, message.chat.id)
    await message.answer("Removed. No more scheduled posts here.")


@dp.message(Command("removechannel"))
async def remove_channel_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    args = command_args(message)
    if args:
        try:
            chat_id = int(args)
        except ValueError:
            return await message.answer("Send /removechannel alone and tap a chat, or /removechannel CHAT_ID.")
        await db(storage.remove_channel, chat_id)
        return await message.answer(f"Removed <code>{chat_id}</code>. No more posts will be sent there.")

    channels = await db(storage.list_channels)
    if not channels:
        return await message.answer("No destinations registered.")
    rows = [
        [InlineKeyboardButton(text=f"🗑 {icon(c['kind'])} {c['title'][:36]}", callback_data=f"rm:{c['chat_id']}")]
        for c in channels
    ]
    await message.answer("Tap the one you want to remove:", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@dp.callback_query(F.data.startswith("rm"))
async def remove_channel_buttons(query: CallbackQuery):
    if query.from_user.id not in all_admin_ids():
        return await query.answer("Not authorized", show_alert=True)
    action, _, raw_id = (query.data or "").partition(":")
    if action == "rmn":
        await query.message.edit_text("Cancelled.")
        return await query.answer()
    try:
        chat_id = int(raw_id)
    except ValueError:
        return await query.answer()
    if action == "rm":
        title = next((c["title"] for c in await db(storage.list_channels) if int(c["chat_id"]) == chat_id), str(chat_id))
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Yes, remove", callback_data=f"rmy:{chat_id}"),
            InlineKeyboardButton(text="Cancel", callback_data="rmn"),
        ]])
        await query.message.edit_text(f"Remove <b>{escape(title)}</b>?", reply_markup=keyboard)
    elif action == "rmy":
        await db(storage.remove_channel, chat_id)
        await query.message.edit_text(f"Removed <code>{chat_id}</code>. No more posts will be sent there.")
    await query.answer()


# ------------------------------------------------------- schedule settings

@dp.message(Command("setinterval"))
async def set_interval_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    parts = [p.strip() for p in command_args(message).split("|")]
    try:
        if len(parts) == 2:
            target, minutes = parse_target(parts[0]), int(parts[1])
        elif len(parts) == 1 and parts[0].isdigit():
            # in a group a bare number means this group; in private it means every destination
            target = message.chat.id if message.chat.type in GROUP_TYPES else "all"
            minutes = int(parts[0])
        else:
            raise ValueError
        if minutes < 1:
            raise ValueError
    except ValueError:
        return await message.answer("Format: /setinterval 120   (all)  or  /setinterval CHAT_ID | 120")
    count = await db(storage.set_interval, target, minutes)
    await message.answer(f"Updated {count} destination(s): batches every {minutes} minute(s)." if count
                         else "Saved as the default for new destinations." if target == "all"
                         else "Destination not found. Check /channels.")


@dp.message(Command("setbatch"))
async def set_batch_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    parts = [p.strip() for p in command_args(message).split("|")]
    try:
        if len(parts) == 2:
            target, size = parse_target(parts[0]), int(parts[1])
        elif len(parts) == 1 and parts[0].isdigit() and message.chat.type in GROUP_TYPES:
            target, size = message.chat.id, int(parts[0])
        else:
            raise ValueError
        if size < 1:
            raise ValueError
    except ValueError:
        return await message.answer("Format: /setbatch CHAT_ID | POSTS   (or: /setbatch all | POSTS)")
    count = await db(storage.set_batch_size, target, size)
    await message.answer(f"Updated {count} destination(s): {size} post(s) per batch." if count
                         else "Destination not found. Check /channels.")


def _simple_target_command(name: str, action, done: str):
    @dp.message(Command(name))
    async def handler(message: Message):
        if not is_admin(message):
            return await deny(message)
        try:
            target = target_from(message, command_args(message))
        except ValueError:
            return await message.answer(f"Format: /{name} CHAT_ID   (or: /{name} all)")
        count = await db(action, target)
        await message.answer(f"{done}: {count} destination(s)." if count else "Destination not found. Check /channels.")
    return handler


_simple_target_command("pause", lambda t: storage.set_paused(t, True), "Paused")
_simple_target_command("resume", lambda t: storage.set_paused(t, False), "Resumed")


@dp.message(Command("sendnow"))
async def send_now_cmd(message: Message):
    """Start a batch immediately, even outside the posting window. Optional post count: /sendnow all 3"""
    if not is_admin(message):
        return await deny(message)
    target, count = None, None
    for token in command_args(message).replace("|", " ").split():
        if token.lower() == "all" or token.lstrip("-").isdigit() and token.startswith("-"):
            target = parse_target(token)
        elif token.isdigit():
            count = max(1, int(token))
    if target is None and message.chat.type in GROUP_TYPES:
        target = message.chat.id
    if target is None:
        return await message.answer("Format: /sendnow CHAT_ID [posts]   or   /sendnow all [posts]")
    n = await db(storage.send_now, target, count)
    if not n:
        return await message.answer("Destination not found. Check /channels.")
    await message.answer(
        f"Sending now to {n} destination(s)"
        + (f": {count} post(s) each" if count else ": a full batch each")
        + ". Works outside the posting window too."
    )


# ------------------------------------------------------- list and counts

def build_stats_text(title: str = "Statistics") -> str:
    data = storage.stats()
    lines = [f"<b>📊 {title}</b>", f"Library: <b>{data['total']}</b> post(s)"]
    for s in data["sources"]:
        lines.append(f"  • source {escape(s['title'])} <code>{s['chat_id']}</code>: {s['posts']}")
    if data["manual"]:
        lines.append(f"  • added manually / forwarded: {data['manual']}")
    lines.append("")
    if not data["destinations"]:
        lines.append("No destinations registered.")
    for d in data["destinations"]:
        flag = " ⏸ paused" if d["paused"] else ""
        lines.append(
            f"{icon(d['kind'])} <b>{escape(d['title'])}</b> <code>{d['chat_id']}</code>{flag}\n"
            f"   sent 24h: {d['sent_24h']} · used {d['used']}/{data['total']} · "
            f"remaining {d['remaining']} · pending {d['pending']} · cycles {d['cycles']}"
        )
    return "\n".join(lines)


@dp.message(Command("stats"))
async def stats_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    await message.answer(await db(build_stats_text))


@dp.message(Command("channels"))
async def channels_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    channels = await db(storage.list_channels)
    library = await db(storage.library_size)
    batch = await db(storage.default_batch)
    if not channels:
        return await message.answer("No destinations registered. Add the bot to a channel or group.")
    lines = []
    for c in channels:
        extras = []
        if c["paused"]:
            extras.append("⏸ paused")
        if c["thread_id"]:
            extras.append(f"topic {c['thread_id']}")
        times = await db(storage.get_branding, "times", int(c["chat_id"]))
        when = (f"at {times.replace(',', ', ')}" if times
                else f"slot {schedule.slot_label(c['slot'] % schedule.SLOT_COUNT)}, every {c['interval_minutes']} min")
        lines.append(
            f"{icon(c['kind'])} <b>{escape(c['title'])}</b> <code>{c['chat_id']}</code>"
            + (f" ({', '.join(extras)})" if extras else "")
            + f"\n   {when} · batch {c['batch_size'] or batch} · "
              f"pending {c['pending']} · next {fmt_local(c['next_run'])}"
        )
    await message.answer(
        f"<b>Destinations</b> ({len(channels)})\nLibrary: {library} post(s)\n"
        f"Window: {schedule.window_label()}\n\n" + "\n".join(lines)
    )


# ------------------------------------------------------- sources and old posts

@dp.message(Command("sources"))
async def sources_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    sources = await db(storage.list_sources)
    if not sources:
        return await message.answer("No source channels yet. Use /addsource -100… (the bot must be admin there).")
    lines = [f"📥 <b>{escape(s['title'])}</b> <code>{s['chat_id']}</code> — {s['posts']} post(s)" for s in sources]
    await message.answer("<b>Source channels</b>\n" + "\n".join(lines))


@dp.message(Command("addsource"))
async def add_source_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    ref = command_args(message).split()[0] if command_args(message) else ""
    if not ref:
        return await message.answer(
            "Format: <code>/addsource -1001234567890</code> or <code>/addsource @name</code>\n"
            "Make the bot admin in that channel first. New posts there are collected automatically."
        )
    chat = await resolve_chat(ref)
    if chat is None or chat.type != "channel":
        return await message.answer("I cannot access that channel. Add the bot as admin there and try again.")
    try:
        me = await bot.get_chat_member(chat.id, (await bot.me()).id)
    except TelegramAPIError:
        return await message.answer("I cannot check my permissions there. Make the bot admin first.")
    if status_of(me) not in {"administrator", "creator"}:
        return await message.answer("The bot must be an admin of that channel to read its posts.")
    title = chat.title or str(chat.id)
    await db(storage.add_source, chat.id, title)
    await message.answer(
        f"Source added: <b>{escape(title)}</b> (<code>{chat.id}</code>). New posts are collected automatically.\n"
        "It is no longer a destination, if it was one."
    )


@dp.message(Command("removesource"))
async def remove_source_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    try:
        chat_id = int(command_args(message))
    except ValueError:
        return await message.answer("Format: /removesource CHAT_ID   (see /sources)")
    if await db(storage.remove_source, chat_id):
        await message.answer(
            "Source removed: its new posts are no longer collected. Posts already in the library stay.\n"
            "Note: a source listed in the SOURCE_CHANNEL_ID(S) variable comes back after a restart."
        )
    else:
        await message.answer("That ID is not a source. Check /sources.")


def post_markup(post):
    if not post["reply_markup_json"]:
        return None
    try:
        return InlineKeyboardMarkup.model_validate_json(post["reply_markup_json"])
    except Exception:
        return None


# ------------------------------------------------------- automatic detection after a reset


def is_missing_message(text: str) -> bool:
    return "message to copy not found" in text or "message_id_invalid" in text or "can't be copied" in text


def maybe_delivered(exc: Exception) -> bool:
    """A timeout or dropped connection: Telegram may have posted it already, so it must not be re-sent."""
    text = str(exc).lower()
    return isinstance(exc, TelegramNetworkError) and ("timeout" in text or "disconnected" in text)


async def can_post_in(chat_id: int):
    """True / False if the bot can / cannot post in that chat; None when Telegram could not be reached."""
    try:
        chat = await bot.get_chat(chat_id)
        me = await bot.get_chat_member(chat_id, (await bot.me()).id)
    except (TelegramForbiddenError, TelegramBadRequest):
        return False
    except TelegramAPIError:
        return None
    return bot_can_post(chat.type, me)


async def source_unreachable(post, destination_id: int):
    """The bot cannot read a post's source channel: pause that destination a while, warn once in 12 hours."""
    await db(storage.postpone_channel, destination_id, utc_in(minutes=30))
    source = post["source_chat_id"]
    key = f"srcalert:{source}"
    last = await db(storage.get_setting, key)
    if last is None or last < (datetime.now(timezone.utc) - timedelta(hours=12)).isoformat():
        await db(storage.set_setting, key, datetime.now(timezone.utc).isoformat())
        await notify_admins(
            f"⚠️ <b>Cannot read posts from</b> <code>{source}</code>\n"
            "The bot was removed from that channel or the channel is gone. Sending of posts from it is paused "
            "(will retry). Add the bot back there as admin."
        )


def post_markup(post):
    if not post["reply_markup_json"]:
        return None
    try:
        return InlineKeyboardMarkup.model_validate_json(post["reply_markup_json"])
    except Exception:
        return None


async def detect_destinations(extra_ids=()) -> list:
    """Add chats from DESTINATION_CHAT_IDS (+ extra_ids) where the bot can post. Returns report lines."""
    lines = []
    registered = {int(c["chat_id"]) for c in await db(storage.list_channels)}
    for chat_id in sorted(DESTINATION_IDS | set(extra_ids)):
        if chat_id in registered or storage.is_source(chat_id):
            continue
        if await can_post_in(chat_id):
            try:
                chat = await bot.get_chat(chat_id)
                title, kind = chat.title or str(chat_id), chat.type
            except TelegramAPIError:
                title, kind = str(chat_id), "channel"
            await db(storage.add_channel, chat_id, title, None, kind, None)
            lines.append(f"• Found and added: {icon(kind)} {escape(title)} (<code>{chat_id}</code>)")
        else:
            lines.append(f"⚠️ <code>{chat_id}</code>: the bot cannot post there (not admin / removed)")
    return lines


# ------------------------------------------------------- batch, reset

@dp.message(Command("batch"))
async def batch_cmd(message: Message):
    """/batch 15 (whole bot) | /batch reset | /batch CHAT_ID | 15 | /batch (show)."""
    if not is_admin(message):
        return await deny(message)
    parts = [p for p in re.split(r"[|\s]+", command_args(message)) if p]
    if not parts:
        return await message.answer(
            f"Batch size: <b>{await db(storage.default_batch)}</b> posts.\n"
            "Change: <code>/batch 15</code> · one chat: <code>/batch CHAT_ID | 15</code> · "
            f"default ({DEFAULT_BATCH_SIZE}): <code>/batch reset</code>"
        )
    try:
        target = parse_target(parts[0]) if len(parts) == 2 else "all"
        word = parts[-1].lower()
        size = DEFAULT_BATCH_SIZE if word in {"reset", "default"} else int(word)
        if len(parts) > 2 or not 1 <= size <= MAX_BATCH:
            raise ValueError
    except ValueError:
        return await message.answer(f"Format: /batch 12   (1-{MAX_BATCH}, or /batch reset)")
    count = await db(storage.set_batch_size, target, size)
    if target != "all" and not count:
        return await message.answer("Destination not found. Check /channels.")
    where = "all destinations" if target == "all" else f"<code>{target}</code>"
    await message.answer(f"Batch size for {where}: <b>{size}</b> posts.")


@dp.message(Command("reset"))
async def reset_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    count = await db(storage.reset_settings)
    await message.answer(
        f"Posting settings reset: batch {DEFAULT_BATCH_SIZE}, every {DEFAULT_INTERVAL_MINUTES} minutes, "
        f"fixed times cleared, {count} destination(s) re-assigned from {schedule.slot_label(0)} in "
        f"{schedule.GAP_MINUTES}-minute steps."
    )


@dp.message(Command("detect"))
async def detect_cmd(message: Message):
    """Look for channels/groups where the bot is already admin. Optional: extra chat IDs to check."""
    if not is_admin(message):
        return await deny(message)
    extra = [int(t) for t in command_args(message).replace(",", " ").split() if t.lstrip("-").isdigit()]
    lines = await detect_destinations(extra)
    if not lines:
        lines = ["Nothing new found."]
    await message.answer(
        "🔎 <b>Detect</b>\n" + "\n".join(lines)
        + "\n\nThe bot cannot list its own chats. For a missing one use /addchannel, <code>/detect -100…</code> "
          "or DESTINATION_CHAT_IDS (see /railway_vars)."
    )


@dp.message(Command("railway_vars"))
async def railway_vars_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    destinations = await db(storage.list_channels)
    sources = sorted(storage.source_ids())
    sfx = os.getenv("BOT_VAR_SUFFIX", "")  # "_2" for the second bot of a multi-bot deploy, "" for bot 1
    lines = []
    lines.append(f"DESTINATION_CHAT_IDS{sfx}=" + ",".join(str(c["chat_id"]) for c in destinations))
    if sources:
        lines.append(f"SOURCE_CHANNEL_IDS{sfx}=" + ",".join(str(s) for s in sources))
    await message.answer(
        "<b>Paste these into Railway → Variables</b> once. At every start the bot re-adds these chats if it "
        "can still post there.\n\n<code>" + "\n".join(lines) + "</code>"
    )


# ---- a chat the bot belongs to but does not know yet


# ------------------------------------------------------- footer, button, fixed times

MAX_FOOTER = 300
MAX_BUTTONS = 3


def _branding_setter(kind: str, command: str, limit: int, label: str):
    @dp.message(Command(command))
    async def handler(message: Message):
        if not is_admin(message):
            return await deny(message)
        head, sep, body = command_args(message).partition("|")
        body = body.strip()
        try:
            target = parse_target(head) if head.strip() else None
        except ValueError:
            target = None
        if target is None and message.chat.type in GROUP_TYPES and not sep:
            target, body = message.chat.id, head.strip()
        if target is None or not body:
            return await message.answer(
                f"Format: <code>/{command} all | your text</code>\n"
                f"or <code>/{command} CHAT_ID | your text</code>  (use <code>-</code> as text to switch it off there)."
            )
        if len(body) > limit:
            return await message.answer(f"Too long: {len(body)} characters, maximum {limit}.")
        await db(storage.set_branding, kind, target, body)
        where = "every destination" if target == "all" else f"<code>{target}</code>"
        shown = "switched off" if body == "-" else f"set to:\n{escape(body)}"
        await message.answer(f"{label} for {where} {shown}")
    return handler


def _branding_clearer(kind: str, command: str, label: str, extra: str = ""):
    @dp.message(Command(command))
    async def handler(message: Message):
        if not is_admin(message):
            return await deny(message)
        try:
            target = target_from(message, command_args(message))
        except ValueError:
            return await message.answer(f"Format: /{command} all   or   /{command} CHAT_ID")
        await db(storage.clear_branding, kind, target)
        if kind == "times":
            await db(storage.reschedule, target)
        await message.answer(f"{label} cleared for {'every destination' if target == 'all' else target}.{extra}")
    return handler


_branding_setter("footer", "setfooter", MAX_FOOTER, "Footer")
_branding_clearer("footer", "clearfooter", "Footer")
_branding_clearer("button", "clearbutton", "Button")
_branding_clearer("times", "cleartimes", "Fixed times", " Destinations without their own setting go back to automatic slots.")


# ---- button under the last post of each batch

def parse_buttons(parts: list) -> list:
    """['Join', 'https://t.me/x', 'More', 't.me/y'] -> [['Join', url], ['More', url]]; ValueError when invalid."""
    if not parts or len(parts) % 2 or len(parts) > MAX_BUTTONS * 2:
        raise ValueError
    pairs = []
    for i in range(0, len(parts), 2):
        text, url = parts[i].strip(), parts[i + 1].strip()
        if not text or len(text) > 60:
            raise ValueError
        if url.startswith("@"):
            url = "https://t.me/" + url[1:]
        elif url.lower().startswith(("t.me/", "telegram.me/")):
            url = "https://" + url
        if not re.match(r"^(https?://|tg://)\S+$", url):
            raise ValueError
        pairs.append([text, url])
    return pairs


@dp.message(Command("setbutton"))
async def set_button_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    parts = [p.strip() for p in command_args(message).split("|")]
    target, rest = None, parts
    try:
        target, rest = parse_target(parts[0]), parts[1:]
    except ValueError:
        if message.chat.type in GROUP_TYPES:
            target = message.chat.id
    usage = (
        "Format: <code>/setbutton all | Join Channel | https://t.me/yourchannel</code>\n"
        "One destination: <code>/setbutton CHAT_ID | Text | link</code> (in a group: <code>/setbutton Text | link</code>)\n"
        "Up to 3 buttons: <code>/setbutton all | Text 1 | link 1 | Text 2 | link 2</code>\n"
        "Switch off for one destination: <code>/setbutton CHAT_ID | -</code>\n\n"
        "The button is added under the <b>last post of every batch</b>."
    )
    if target is None:
        return await message.answer(usage)
    if rest == ["-"]:
        value = "-"
    else:
        try:
            value = json.dumps(parse_buttons(rest), ensure_ascii=False)
        except ValueError:
            return await message.answer("Could not read the button text/link.\n\n" + usage)
    await db(storage.set_branding, "button", target, value)
    where = "every destination" if target == "all" else f"<code>{target}</code>"
    await message.answer(
        f"Button for {where} switched off." if value == "-"
        else f"Button for {where} saved. It appears under the last post of each batch (from the next batch)."
    )


def button_pairs(raw):
    if not raw:
        return []
    try:
        return [(str(t), str(u)) for t, u in json.loads(raw)]
    except (ValueError, TypeError):
        return []


async def add_button_to_last(chat_id: int, message_id: int, post, pairs: list):
    """Put the 'Join Channel' style button under the last message of a batch (keeps the post's own buttons)."""
    rows = []
    existing = post_markup(post)
    if existing:
        rows = [list(r) for r in existing.inline_keyboard]
    rows += [[InlineKeyboardButton(text=t, url=u)] for t, u in pairs]
    markup = InlineKeyboardMarkup(inline_keyboard=rows)
    for _ in range(2):
        try:
            await bot.edit_message_reply_markup(chat_id=chat_id, message_id=message_id, reply_markup=markup)
            return
        except TelegramRetryAfter as exc:
            await asyncio.sleep(int(exc.retry_after) + 1)
        except TelegramAPIError as exc:
            logging.error("Could not add the button in %s: %s", chat_id, exc)
            return


# ---- fixed posting times

TIME_RE = re.compile(r"^(\d{1,2})(?::(\d{2}))?$")


def parse_times(raw: str) -> list:
    """'9:00, 14:00 21' -> ['09:00', '14:00', '21:00'] (sorted, no duplicates); ValueError when invalid."""
    items = [p for p in re.split(r"[,\s;]+", raw.strip()) if p]
    if not items or len(items) > 24:
        raise ValueError
    found = set()
    for item in items:
        m = TIME_RE.match(item)
        if not m:
            raise ValueError
        hour, minute = int(m.group(1)), int(m.group(2) or 0)
        if hour > 23 or minute > 59:
            raise ValueError
        found.add(f"{hour:02d}:{minute:02d}")
    return sorted(found)


@dp.message(Command("settimes"))
async def set_times_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    head, sep, body = command_args(message).partition("|")
    body = body.strip()
    try:
        target = parse_target(head) if head.strip() else None
    except ValueError:
        target = None
    if target is None and message.chat.type in GROUP_TYPES and not sep:
        target, body = message.chat.id, head.strip()
    usage = (
        "Format: <code>/settimes all | 09:00,14:00,21:00</code>\n"
        "One destination: <code>/settimes CHAT_ID | 09:00,21:00</code> (in a group: <code>/settimes 09:00,21:00</code>)\n"
        "Back to the interval for one destination: <code>/settimes CHAT_ID | -</code>\n"
        f"Times are in {TIMEZONE}. At every time one batch is sent (see /setbatch)."
    )
    if target is None or not body:
        return await message.answer(usage)
    if body == "-":
        value = "-"
    else:
        try:
            value = ",".join(parse_times(body))
        except ValueError:
            return await message.answer("Could not read those times. Use 24-hour HH:MM.\n\n" + usage)
    outside = [] if value == "-" else [t for t in value.split(",") if not schedule.time_in_window(t)]
    if outside:
        return await message.answer(f"Times must be inside {schedule.window_label()}. Not saved: {', '.join(outside)}")
    await db(storage.set_branding, "times", target, value)
    where = "every destination" if target == "all" else f"<code>{target}</code>"
    if value == "-":
        await db(storage.reschedule, target)
        return await message.answer(f"Fixed times switched off for {where}: automatic slots are used.")
    await db(storage.reschedule, target)
    await message.answer(
        f"Fixed times for {where}: <b>{value.replace(',', ', ')}</b> ({TIMEZONE}).\n"
        f"Next batch: {fmt_local(schedule.next_fixed_run(value, datetime.now(timezone.utc)))}."
    )


@dp.message(Command("branding"))
async def branding_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    rows = await db(storage.list_branding)
    if not rows:
        return await message.answer("Nothing set. Use /setfooter, /setbutton and /settimes.")
    lines = []
    for r in rows:
        kind, _, target = r["key"].partition(":")
        where = "all destinations" if target == "all" else target
        if kind == "button":
            shown = "off" if r["value"] == "-" else " · ".join(f"{escape(t)} → {escape(u)}" for t, u in button_pairs(r["value"]))
        elif kind == "times":
            shown = "off (interval)" if r["value"] == "-" else r["value"].replace(",", ", ")
        else:
            shown = escape(r["value"])
        lines.append(f"<b>{kind}</b> ({where}): {shown}")
    await message.answer(
        "\n".join(lines)
        + "\n\nFooter works on text posts and on photo/video/file captions. The button goes under the last post "
          "of each batch. A destination's own setting beats the 'all' one."
    )


# ------------------------------------------------------- admin management (owner only)

@dp.message(Command("addadmin"))
async def add_admin_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    if not is_owner(message):
        return await message.answer("Only the owner (ADMIN_IDS) can add admins.")
    raw = command_args(message)
    user_id = None
    if raw.isdigit():
        user_id = int(raw)
    elif message.reply_to_message and message.reply_to_message.from_user and not raw:
        user_id = message.reply_to_message.from_user.id
    if not user_id:
        return await message.answer(
            "Format: <code>/addadmin USER_ID</code>, or reply to the person's message with /addadmin.\n"
            "Anyone can find their own ID by sending /start to this bot."
        )
    if user_id in ADMIN_IDS or user_id in storage.extra_admin_ids():
        return await message.answer("That user is already an admin.")
    await db(storage.add_admin, user_id, message.from_user.id)
    await set_admin_menu(user_id)
    await message.answer(
        f"Admin added: <code>{user_id}</code>. They must open this bot and send /start once to receive alerts."
    )


@dp.message(Command("removeadmin"))
async def remove_admin_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    if not is_owner(message):
        return await message.answer("Only the owner (ADMIN_IDS) can remove admins.")
    raw = command_args(message)
    if not raw.isdigit():
        return await message.answer("Format: /removeadmin USER_ID   (see /admins)")
    if int(raw) in ADMIN_IDS:
        return await message.answer("Owners are set in the ADMIN_IDS variable and cannot be removed here.")
    if await db(storage.remove_admin, int(raw)):
        await clear_admin_menu(int(raw))
        await message.answer(f"Admin removed: <code>{raw}</code>.")
    else:
        await message.answer("That user is not an added admin.")


@dp.message(Command("admins"))
async def admins_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    owners = "\n".join(f"👑 <code>{i}</code>" for i in sorted(ADMIN_IDS)) or "none"
    extra = "\n".join(f"🛠 <code>{i}</code>" for i in sorted(storage.extra_admin_ids())) or "none"
    await message.answer(f"<b>Owners</b>\n{owners}\n\n<b>Added admins</b>\n{extra}")


# ------------------------------------------------------- collecting posts

@dp.channel_post()
async def capture_source_channel_post(message: Message):
    if not storage.is_source(message.chat.id):
        return

    content = (message.text or message.caption or "").strip()
    entities = message.entities or message.caption_entities or []
    command_entity = any(
        e.type == "bot_command" and content[e.offset:e.offset + e.length].split("@")[0] == "/broadcast"
        for e in entities
    )
    command_text = content.split(maxsplit=1)[0].split("@")[0] if content else ""
    if command_text == "/broadcast" or command_entity:
        await direct_broadcast(message)
        return

    qid = await db(queue_post, message)
    if qid:
        WAKE.set()


@dp.message(Command("broadcast"), F.chat.type == "private")
async def broadcast_private_cmd(message: Message):
    if not is_admin(message):
        return await deny(message)
    await direct_broadcast(message)


@dp.message(F.chat.type == "private")
async def capture_admin_direct_post(message: Message):
    if not is_admin(message) or (message.text and message.text.startswith("/")):
        return
    document = message.document
    if document and (document.file_name or "").startswith("scheduler-backup"):
        # Old data dumps hold IDs and settings: never publish one to the channels by accident.
        return await message.reply("That is an old data file; it was not saved as a post.")
    qid = await db(queue_post, message)
    if qid:
        await message.reply("Post saved to the library and queued for one destination.")
    else:
        await message.reply("This post was already saved earlier.")


# ----------------------------------------------------------------- sending

def load_entities(post, kind: str):
    try:
        payload = json.loads(post["entities_json"] or "{}")
    except ValueError:
        return None
    result = []
    for raw in payload.get(kind) or []:
        try:
            result.append(MessageEntity.model_validate(raw))
        except Exception:
            continue
    return result or None


async def deliver(chat_id: int, thread_id, post, footer) -> int:
    """Send one saved post and return the new message id. Plain copy by default; with a footer the post is
    rebuilt: text posts are re-sent with the footer, media gets a new caption."""
    markup = None
    if post["reply_markup_json"]:
        try:
            markup = InlineKeyboardMarkup.model_validate_json(post["reply_markup_json"])
        except Exception:
            logging.error("Could not restore inline keyboard; sending without it")

    ctype = post["content_type"]
    text = post["caption"] or ""
    base = {"chat_id": chat_id}
    if thread_id:
        base["message_thread_id"] = thread_id

    # Text post + footer: a text message cannot be edited while copying, so send it again with the footer.
    if ctype == "text" and footer and text and len(text) + 2 + len(footer) <= 4096:
        sent = await bot.send_message(
            **base, text=f"{text}\n\n{footer}", entities=load_entities(post, "text"), parse_mode=None,
            reply_markup=markup,
        )
        return sent.message_id

    new_caption = None
    if ctype in CAPTION_TYPES:
        # Album items usually have no caption of their own: no footer there, so it is not repeated per photo.
        if footer and (text or not post["media_group_id"]):
            candidate = f"{text}\n\n{footer}" if text else footer
            if len(candidate) <= 1024:
                new_caption = candidate

    kwargs = {**base, "from_chat_id": post["source_chat_id"], "message_id": post["message_id"]}
    if markup:
        kwargs["reply_markup"] = markup
    if new_caption is not None:
        kwargs.update(caption=new_caption, caption_entities=load_entities(post, "caption"), parse_mode=None)
    sent = await bot.copy_message(**kwargs)
    return sent.message_id


# ---- failure alert: DM the admins when a destination keeps failing

FAIL_REMIND_HOURS = 6


async def record_failure(chat_id: int, title: str, reason: str):
    count = int(await db(storage.get_setting, f"fail:{chat_id}", 0) or 0) + 1
    await db(storage.set_setting, f"fail:{chat_id}", count)
    if count < FAIL_ALERT_AFTER:
        return
    last = await db(storage.get_setting, f"failalert:{chat_id}")
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=FAIL_REMIND_HOURS)).isoformat()
    if last and str(last) > cutoff:
        return
    await db(storage.set_setting, f"failalert:{chat_id}", datetime.now(timezone.utc).isoformat())
    await notify_admins(
        "⚠️ <b>Posting keeps failing</b>\n\n"
        f"<b>Chat:</b> {escape(title)}\n"
        f"<b>ID:</b> <code>{chat_id}</code>\n"
        f"<b>Failed in a row:</b> {count}\n"
        f"<b>Last error:</b> {escape(reason[:300])}\n\n"
        "Check that the bot is still admin there with 'Post messages'. It keeps trying; "
        f"you get a reminder at most every {FAIL_REMIND_HOURS} hours."
    )


async def record_success(chat_id: int):
    if await db(storage.get_setting, f"fail:{chat_id}") is not None:
        await db(storage.delete_settings, f"fail:{chat_id}", f"failalert:{chat_id}")


async def run_alerts(chat_id: int, title: str):
    try:
        alerts = await db(storage.pop_alerts, chat_id, LOW_POST_THRESHOLD)
    except Exception:
        logging.exception("Could not check alerts for %s", chat_id)
        return
    for kind, value in alerts:
        if kind == "low":
            await notify_admins(
                f"⚠️ <b>Low posts</b> for {escape(title)} (<code>{chat_id}</code>)\n"
                f"Only <b>{value}</b> unused post(s) left before it starts repeating. "
                "Add more posts (forward them to me or post in a source channel)."
            )
        elif kind == "all_used":
            await notify_admins(
                f"🔁 <b>All posts used</b> on {escape(title)} (<code>{chat_id}</code>)\n"
                f"Every post has been sent once. It now repeats posts randomly (cycle #{value}). "
                "Add or import new posts for fresh content."
            )


async def process_channel(channel):
    chat_id = int(channel["chat_id"])
    if storage.is_source(chat_id):
        await db(storage.remove_channel, chat_id)
        return
    forced = int(channel["force_now"] or 0)
    batch = forced if forced > 0 else int(channel["batch_size"] or await db(storage.default_batch))
    if forced:
        await db(storage.clear_force, chat_id)  # /sendnow handled: do it once
    thread_id = channel["thread_id"]
    footer = await db(storage.get_branding, "footer", chat_id)
    buttons = button_pairs(await db(storage.get_branding, "button", chat_id))
    last_sent = None  # (message id, post) of the newest message of this batch
    ran_dry = False
    sent = attempts = 0
    max_attempts = batch * 3 + 50  # posts that no longer exist are skipped without counting as sent

    while sent < batch and attempts < max_attempts:
        attempts += 1
        post = await db(storage.get_next_post, chat_id)
        if not post:
            ran_dry = True
            break

        if not await db(storage.claim_post, chat_id, post["id"]):
            # Left over from a send whose result is unknown: count it as sent rather than risk a duplicate.
            await db(storage.finish_channel_post, chat_id, post["id"], False)
            continue
        try:
            new_id = await deliver(chat_id, thread_id, post, footer)
        except TelegramRetryAfter as exc:
            await db(storage.release_post, chat_id, post["id"])
            wait = int(exc.retry_after) + 1
            await db(storage.postpone_channel, chat_id, utc_in(seconds=wait))
            return
        except TelegramMigrateToChat as exc:
            await db(storage.release_post, chat_id, post["id"])
            await db(storage.migrate_channel, chat_id, int(exc.migrate_to_chat_id))
            return
        except (TelegramForbiddenError, TelegramBadRequest) as exc:
            await db(storage.release_post, chat_id, post["id"])
            text = str(exc).lower()
            if is_missing_message(text):
                await db(storage.delete_post, post["id"])
                continue
            if "thread not found" in text or ("topic" in text and "closed" in text):
                await drop_channel(chat_id, channel["title"], "the target topic no longer exists or is closed")
                return
            if isinstance(exc, TelegramForbiddenError) or lost_access(exc):
                # "chat not found" / "bot is not a member" can mean the DESTINATION or the SOURCE of this post.
                verdict = await can_post_in(chat_id)
                if verdict is False:
                    await drop_channel(chat_id, channel["title"], "bot lost access or permission to post")
                    return
                if verdict is None:
                    await record_failure(chat_id, channel["title"], "Telegram could not be reached to check permissions")
                    await db(storage.postpone_channel, chat_id, utc_in(minutes=1))
                    return
                await source_unreachable(post, chat_id)
                return
            logging.exception("Post %s rejected for %s; skipping it", post["id"], chat_id)
            await record_failure(chat_id, channel["title"], f"Telegram rejected a post: {exc}")
            await db(storage.finish_channel_post, chat_id, post["id"], False)
            continue
        except TelegramAPIError as exc:
            if maybe_delivered(exc):
                await db(storage.finish_channel_post, chat_id, post["id"], False)
            else:
                await db(storage.release_post, chat_id, post["id"])
            logging.exception("Send failed for %s; retrying in 1 minute", chat_id)
            await record_failure(chat_id, channel["title"], f"Send failed: {exc}")
            await db(storage.postpone_channel, chat_id, utc_in(minutes=1))
            return

        await db(storage.finish_channel_post, chat_id, post["id"])
        last_sent = (new_id, post)
        sent += 1
        if sent < batch and POST_DELAY_SECONDS:
            await asyncio.sleep(POST_DELAY_SECONDS)

    if sent:
        await record_success(chat_id)
        if buttons and last_sent:
            await add_button_to_last(chat_id, last_sent[0], last_sent[1], buttons)
    if sent or ran_dry:
        await db(storage.reschedule, chat_id)  # reads the settings again, so changes made mid-batch apply
    else:
        await db(storage.postpone_channel, chat_id, utc_in(seconds=60))
    await run_alerts(chat_id, channel["title"])


async def scheduler():
    """Sleeps until the next posting time (or until a command changes something) instead of polling."""
    pruned = None
    while True:
        WAKE.clear()
        try:
            now = datetime.now(timezone.utc)
            window_open = schedule.in_window(now)
            if not window_open:
                await db(storage.reschedule_overdue)
            channel = await db(storage.next_due_channel, now.isoformat(), window_open)
            if channel:
                await process_channel(channel)
                await asyncio.sleep(1)  # another destination may be due right now
                continue
            if pruned != now.date():
                await db(storage.prune_send_log)
                pruned = now.date()
            upcoming = await db(storage.earliest_run)
            delay = MAX_SLEEP_SECONDS
            if upcoming:
                delay = (datetime.fromisoformat(upcoming) - datetime.now(timezone.utc)).total_seconds()
                delay = min(MAX_SLEEP_SECONDS, max(1, delay))
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception("Scheduler error; continuing in 30 seconds")
            delay = 30
        try:
            await asyncio.wait_for(WAKE.wait(), delay)
        except asyncio.TimeoutError:
            pass


async def main():
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=2))  # SQLite calls only
    await db(storage.init_db)
    await setup_command_menu()
    try:
        lines = await detect_destinations()  # once per start, only for DESTINATION_CHAT_IDS
        if lines:
            await notify_admins("🔎 <b>Added at start</b>\n" + "\n".join(lines))
    except Exception:
        logging.exception("Could not check DESTINATION_CHAT_IDS")
    if not ADMIN_IDS:
        logging.error("ADMIN_IDS is empty: nobody can use admin commands or auto-register chats.")
    if not storage.source_ids():
        logging.error("No source channel yet: set SOURCE_CHANNEL_ID(S) or use /addsource.")
    await asyncio.gather(
        dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types(), polling_timeout=LONG_POLL_SECONDS),
        scheduler(),
    )


if __name__ == "__main__":
    asyncio.run(main())
