# Telegram Auto Forward Scheduler Bot (Railway)

Saves every post from one source channel into a library and copies posts to your destination channels in timed batches. When a channel's queue runs out, it keeps going with **random posts from the library, without repeating until every post has been sent once**, then starts a new cycle.

## Deploy on Railway
1. Connect this GitHub repository to Railway.
2. **Add a Volume mounted at `/data` and set `DATABASE_PATH=/data/bot.db`** — otherwise the queue and channel list are lost on every redeploy.
3. Add Railway Variables (see below).
4. Add the bot to the source channel (admin recommended) and as admin (post permission) in every destination channel.

## Variables
| Variable | Default | Meaning |
|---|---|---|
| `BOT_TOKEN` | – | Token from BotFather |
| `ADMIN_IDS` | – | Comma-separated Telegram user IDs allowed to use commands |
| `SOURCE_CHANNEL_IDS` | – | Source channel IDs, comma separated (`SOURCE_CHANNEL_ID` also works) |
| `LOW_POST_THRESHOLD` | `10` | Low-post alert level (0 = off) |
| `DESTINATION_CHAT_IDS` | – | Destinations checked and added at start |
| `DATABASE_PATH` | `./data/bot.db` | Use `/data/bot.db` with a Railway volume |
| `DEFAULT_INTERVAL_MINUTES` | `200` | Interval used by `/reset` and before `/setinterval` |
| `POST_DELAY_SECONDS` | `3` | Pause between posts inside a batch |
| `FAIL_ALERT_AFTER` | `3` | DM the admins after this many failed sends in a row |
| `TIMEZONE` | `Asia/Kolkata` | Time zone of the posting window |
| `WINDOW_START_HOUR` / `WINDOW_END_HOUR` | `9` / `24` | Posting window |

More bots: add `BOT_TOKEN_2`, `BOT_TOKEN_3`… Each has its own database, settings and scheduler.

## Destinations: channels AND groups
The source channel (`SOURCE_CHANNEL_ID`) is never a destination: the bot only collects posts from it.
Posts can go to channels, groups and supergroups (including a specific **topic** of a forum group).

**Add**
- **Easiest:** add the bot with an account listed in `ADMIN_IDS` — channel: as admin with *Post messages*; group: as a member. It registers itself and messages the admins. (If someone else adds the bot, it is ignored, so strangers cannot make it post in their groups.)
- **Many at once:** `/addmany` and paste all IDs / @usernames in one message, one per line (optional `interval=200`). The bot must already be in each chat; it reports what was added and what failed.
- **Inside a group/topic:** send `/addhere` (optional minutes). Posts go to that topic. If the command is not delivered, use `/addhere@YourBotUsername` or make the bot admin.
- **By ID/username:** `/addchannel -1001234567890`, `/addchannel @name`, optional minutes and `topic=ID` (e.g. `/addchannel -1001234567890 200 topic=7`).

**Remove**
- `/removechannel` -> tap the chat -> confirm, or `/removehere` inside a group, or `/removechannel CHAT_ID`.
- **Automatic:** if the bot is removed, demoted, loses the permission to post, or the chat/topic is gone, the destination is removed immediately. No retries; the admins get one notice. A group upgraded to a supergroup keeps its schedule (ID is moved automatically).

## Schedule
- Each destination gets its own start time: 09:00, 09:15, 09:30… (saved in the database). New chats take the lowest free one. With more than 60 chats, times are shared.
- It posts a batch at that time, then every interval until midnight, and starts again at its time the next day. Later slots therefore fit fewer batches per day.
- A batch missed by more than 10 minutes (bot was down) waits for the next time, so chats are not all posted at once.

| Command | Effect |
|---|---|
| `/batch 15` · `/batch reset` · `/batch` | Set, reset to 12, or show the batch size (whole bot) |
| `/batch CHAT_ID \| 15` or `/setbatch` | Batch size for one chat |
| `/setinterval 120` or `CHAT_ID \| 120` | Interval (in a group, a bare number means that group) |
| `/reset` | Interval, batch, fixed times and slots back to defaults |
| `/pause` `/resume` `CHAT_ID\|all` | Stop / restart |
| `/sendnow CHAT_ID\|all [count]` | Send now, at any hour |
| `/channels` | Slot, interval, batch, pending, next run |

## Duplicate protection
A post is marked before it is sent. If the bot stops mid-send or Telegram times out, it counts as sent: one post may be skipped rather than posted twice.

## Multiple sources
- Sources: set `SOURCE_CHANNEL_IDS` (comma separated) or use `/addsource -100…` (bot must be admin there), `/removesource`, `/sources`. New posts of every source are collected automatically and sent in the random rotation (no repeats until all were used).
- Old posts are not imported: the library holds the posts the bot saw while it was in the channel (plus any post an admin forwards to the bot, which is queued for one destination).

## Counts and alerts
- `/stats` — library size per source, and per destination: sent in 24h, used, remaining, pending, cycles.
- **Low-post alert** when `LOW_POST_THRESHOLD` (default 10) unused posts are left; **all-posts-used alert** when every post has been sent and repeating starts.

## Footer, button and fixed times
- `/setfooter all | text` or `/setfooter CHAT_ID | text` — added under every post (text posts and captions). Use `-` as text to switch it off for one destination. `/clearfooter`, `/branding`.
- `/setbutton all | Join Channel | https://t.me/yourchannel` — an inline button under the **last post of every batch** (the bot adds it after the batch). Up to 3 buttons: `/setbutton all | Text 1 | link 1 | Text 2 | link 2`. One destination: use its chat ID instead of `all`; switch it off there with `/setbutton CHAT_ID | -`. `/clearbutton all|CHAT_ID`. Buttons the source post already has are kept.
- `/settimes all | 09:00,14:00,21:00` — post at fixed times (24-hour, `TIMEZONE`) instead of every N minutes. At each time one batch is sent (`/setbatch`). Different times per destination: `/settimes CHAT_ID | 09:00,21:00`; back to the interval for one destination: `/settimes CHAT_ID | -`; `/cleartimes all|CHAT_ID`. In a group, `/settimes 09:00,21:00` works without an ID. Times must be inside the posting window. `/channels` shows the times.

## Admins
Owners (`ADMIN_IDS`) can run `/addadmin USER_ID` (or reply to the person's message), `/removeadmin USER_ID`, `/admins`. Added admins can use everything except managing admins. A person finds their user ID by sending /start to the bot.

## How posting works
1. A new source post is given to **one** destination (true round-robin).
2. Each channel sends its pending posts first, in order.
3. When its queue is empty it picks random posts it has not sent yet in the current cycle. After every post has been sent, a new cycle starts (never the same post twice in a row).
4. After a batch, the channel waits for its next slot time (or fixed time). Scheduled posts stay inside the window.
5. If a source post was deleted, it is removed from the library automatically.

## Limitations
- Albums are handled as separate messages, not as grouped albums.
- Edited source posts are not re-synced.
- Protected content cannot be copied.
- One destination per chat (a forum group can target one topic).
- Never commit bot tokens; use Railway Variables.

## Failure alerts
When a destination fails several times in a row (`FAIL_ALERT_AFTER`, default 3: network errors, rejected posts, permission checks that cannot finish), every admin gets a DM with the chat, the number of failures and the last error; a reminder follows at most every 6 hours, and the counter resets after the next successful batch. If the bot is removed or loses the right to post, the destination is dropped and the admins are told as before. Admins must have opened the bot once (send it /start), otherwise Telegram does not let it message them.
