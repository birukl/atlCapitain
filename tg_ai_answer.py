"""
tg_ai_answer.py  -  Telethon userbot
Channel post -> AI bot -> REAL answer (skips "processing" + ads) -> send to target

    pip install telethon

Switch ARMED:
    False = only LISTEN (prints every post it sees, never answers)
    True  = listen AND answer
You can flip it while running:
    - type  on / off / status  in the terminal, or
    - send  on / off / status  to your "Saved Messages" (works on server/Colab/GitHub too)
"""
import asyncio
import io
import os
import re
import time

from telethon import TelegramClient, events, utils
from telethon.errors import FloodWaitError
from telethon.tl import types
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.types import PeerChannel, MessageEntityBlockquote
from telethon.sessions import StringSession

# ====================== SETTINGS ======================
# On GitHub these come from Secrets / env. Locally the fallbacks after the comma are used.
API_ID = int(os.environ.get("API_ID", "123456"))
API_HASH = os.environ.get("API_HASH", "your_api_hash")
SESSION_STRING = os.environ.get("SESSION_STRING")          # from gen_session.py
SESSION = StringSession(SESSION_STRING) if SESSION_STRING else "tg_ai_answer"

def peer(v):
    """'@name' and 'name' both work; a numeric id like -1001234567890 becomes an int."""
    v = (v or "").strip()
    return int(v) if re.fullmatch(r"-?\d+", v) else (v or None)

CHANNEL = peer(os.environ.get("CHANNEL", "@channel_username"))   # channel to watch (with or without @, or -100xxxxxxxxxx)
AI_BOT = peer(os.environ.get("AI_BOT", "@chat_bot_username"))    # the AI bot that answers
TARGET = peer(os.environ.get("TARGET"))                          # "@someone" -> send there | None -> comment under the post

ARMED = os.environ.get("ARMED", "false").lower() == "true" # False = listen only | True = answer
# --- BACKUP MODE ---
# Primary account: BACKUP_DELAY = 0  (answers at once)
# Backup account : BACKUP_DELAY = 6  (gets its answer ready too, but waits until 6s after the post;
#                  if one of OTHER_ACCOUNTS already commented, it stays quiet, if not, it answers)
BACKUP_DELAY = float(os.environ.get("BACKUP_DELAY", "0"))
OTHER_ACCOUNTS = {int(x) for x in os.environ.get("OTHER_ACCOUNTS", "").replace(" ", "").split(",") if x}  # numeric user ids
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "1.5"))   # safety net: also check the channel every N sec (0 = off)
ANSWER_TIMEOUT = 40              # seconds to wait for the bot's real answer
DEBUG_ALL_CHATS = False          # True = print chat id of EVERY incoming message (to find the right id)

PROMPT = (
    "Answer like a real person typing fast in a chat. Reply with ONLY the answer: "
    "a few words or one short sentence, casual, no markdown, no explanation, no reasoning. "
    "If it has options (A/B/C/D), give just the letter and short text. "
    "Same language as the question. If unsure, give your best short guess."
)

# "processing" style messages from the bot (short messages containing these are skipped)
PROCESSING_WORDS = (   # skipped on their own (also when the message is long, up to 200 chars)
    "processing", "please wait", "one moment", "just a moment", "working on",
    "in progress", "image recognition", "processes your request",
    "⏳", "🤔", "⌛", "⌨",
)
WEAK_WORDS = ("wait", "thinking", "typing", "generating", "loading")   # skipped only together with "..."
# ad words (ads are ALSO skipped if they have image/media or url buttons)
AD_WORDS = ("http", "t.me/", "www.", "sponsor", "promo", "advert")
# =====================================================

client = TelegramClient(SESSION, API_ID, API_HASH)
S = {"channel": None, "channel_id": None, "bot_id": None,
     "fut": None, "sent_id": 0, "seen": set(), "last_id": 0}


# ---------- helpers ----------
def set_armed(value: bool):
    global ARMED
    ARMED = value
    print(f"[MODE] ARMED = {ARMED}  ->  {'ANSWERING' if ARMED else 'listening only'}")


def is_processing(text: str) -> bool:
    t = text.strip().lower()
    if not t:
        return True
    if re.fullmatch(r"[\W_]+", t):          # only dots / emoji / symbols
        return True
    if len(t) < 200 and any(w in t for w in PROCESSING_WORDS):
        return True
    if len(t) >= 80:                         # long text = a real answer
        return False
    return ("..." in t or "…" in t) and any(w in t for w in WEAK_WORDS)


def is_ad(m) -> bool:
    if m.media:                              # image / video / file / link preview = ad
        return True
    if m.buttons:                            # url buttons = ad
        for row in m.buttons:
            for b in row:
                if getattr(b, "url", None):
                    return True
    t = (m.raw_text or "").lower()
    return any(w in t for w in AD_WORDS)


def strip_quotes(m) -> str:
    """Bot text WITHOUT quote blocks (the 'Reasoning...' part)."""
    text = m.raw_text or ""
    ents = [e for e in (m.entities or []) if isinstance(e, MessageEntityBlockquote)]
    if not ents:
        return text
    u16 = text.encode("utf-16-le")            # Telegram offsets are UTF-16 units
    out, pos = bytearray(), 0
    for e in sorted(ents, key=lambda e: e.offset):
        out += u16[pos * 2:e.offset * 2]
        pos = max(pos, e.offset + e.length)
    out += u16[pos * 2:]
    return out.decode("utf-16-le").strip()


def clean(text: str) -> str:
    text = text.strip()
    return text[:500]


# ---------- 1) watch the channel (live events + polling safety net) ----------
@client.on(events.NewMessage())
async def on_any_message(event):
    if DEBUG_ALL_CHATS:
        print(f"[DEBUG] chat_id={event.chat_id} msg={event.id}")
    if event.chat_id == S["channel_id"]:
        await handle_post(event.message, "event")


async def handle_post(msg, via):
    text = msg.raw_text or ""
    if msg.id in S["seen"]:                   # already handled (event + poll can both see it)
        return
    if not text and not msg.photo:            # service message / empty post
        return
    S["seen"].add(msg.id)
    S["last_id"] = max(S["last_id"], msg.id)

    lag = time.time() - msg.date.timestamp()  # how late Telegram delivered the post to us
    print(f"[LISTEN] post #{msg.id} via={via} | lag={lag:.1f}s | photo={bool(msg.photo)} | text={text[:60]!r}")

    if not ARMED:
        return                                # listening only
    await ask_and_answer(msg)


async def poller():
    """Safety net: if Telegram does not push the post to us, we still find it by asking."""
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        try:
            msgs = await client.get_messages(S["channel"], limit=3, min_id=S["last_id"])
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds + 1)
            continue
        except Exception as e:
            print(f"[POLL] error: {e!r}")
            continue
        for m in sorted(msgs, key=lambda x: x.id):
            if m.id > S["last_id"] and m.id not in S["seen"]:
                asyncio.create_task(handle_post(m, "poll"))


async def ask_and_answer(msg):
    # new post replaces any old waiting one
    old = S["fut"]
    if old and not old.done():
        old.cancel()

    caption = f"{PROMPT}\n\nQUESTION:\n{msg.raw_text or ''}".strip()
    t0 = time.perf_counter()

    if msg.photo:
        try:                                  # re-uses the photo, no download = fast
            sent = await client.send_file(S["bot_id"], msg.photo, caption=caption)
        except Exception as e:                # e.g. channel with "restrict saving content"
            print(f"[PHOTO] send by reference failed ({e.__class__.__name__}) -> download + upload")
            buf = io.BytesIO(await msg.download_media(file=bytes))
            buf.name = "question.jpg"
            sent = await client.send_file(S["bot_id"], buf, caption=caption)
    else:
        sent = await client.send_message(S["bot_id"], caption)

    fut = client.loop.create_future()         # set right after send, no await between
    S["fut"], S["sent_id"] = fut, sent.id
    t_sent = time.perf_counter()

    try:
        answer = await asyncio.wait_for(fut, ANSWER_TIMEOUT)
    except asyncio.TimeoutError:
        print(f"[TIMEOUT] no real answer for post #{msg.id}")
        return
    except asyncio.CancelledError:
        print(f"[SKIP] post #{msg.id} replaced by a newer post")
        return

    t_got = time.perf_counter()

    # backup logic: wait until BACKUP_DELAY (counted from the post), then see if someone already answered
    if BACKUP_DELAY > 0:
        wait = BACKUP_DELAY - (time.perf_counter() - t0)
        if wait > 0:
            await asyncio.sleep(wait)
        if not TARGET and await already_answered(msg.id):
            print(f"[BACKUP] another account already answered post #{msg.id} -> staying quiet")
            return
        print(f"[BACKUP] nobody answered post #{msg.id} -> answering now")

    t_ready = time.perf_counter()
    if TARGET:
        await client.send_message(TARGET, answer)
    else:
        await client.send_message(S["channel"], answer, comment_to=msg.id)
    t_end = time.perf_counter()
    print(f"[ANSWER] {answer!r}")
    print(f"[TIME] send_to_bot={t_sent - t0:.2f}s | bot_reply={t_got - t_sent:.2f}s | "
          f"backup_wait={t_ready - t_got:.2f}s | post_answer={t_end - t_ready:.2f}s | total={t_end - t0:.2f}s")


async def already_answered(post_id) -> bool:
    """True if one of OTHER_ACCOUNTS already commented under this post."""
    if not OTHER_ACCOUNTS:
        return False
    try:
        async for m in client.iter_messages(S["channel"], reply_to=post_id, limit=30):
            if m.sender_id in OTHER_ACCOUNTS:
                return True
    except Exception as e:
        print(f"[BACKUP] could not read comments: {e!r}")
    return False


# ---------- 2) read the bot's replies (new messages AND edits) ----------
async def on_bot_message(event):
    if not event.is_private or event.sender_id != S["bot_id"]:
        return
    fut = S["fut"]
    m = event.message
    if not fut or fut.done() or m.id <= S["sent_id"]:
        return

    if is_ad(m):
        print("[BOT] ad skipped")
        return
    text = strip_quotes(m)
    if is_processing(text):
        print(f"[BOT] processing skipped: {text[:30]!r}")
        return                                # if it is edited later, MessageEdited catches it

    fut.set_result(clean(text))


client.add_event_handler(on_bot_message, events.NewMessage())
client.add_event_handler(on_bot_message, events.MessageEdited())


# ---------- 3) ON/OFF from Saved Messages ----------
@client.on(events.NewMessage(chats="me", outgoing=True))
async def on_saved(event):
    t = (event.raw_text or "").strip().lower()
    if t in ("on", "/on"):
        set_armed(True)
        await event.respond("ARMED = True")
    elif t in ("off", "/off"):
        set_armed(False)
        await event.respond("ARMED = False")
    elif t in ("status", "/status"):
        await event.respond(f"ARMED = {ARMED}")


# ---------- 4) ON/OFF from terminal ----------
async def console():
    loop = asyncio.get_running_loop()
    while True:
        try:
            cmd = (await loop.run_in_executor(None, input)).strip().lower()
        except (EOFError, OSError):           # no terminal (server/Colab) -> use Saved Messages
            return
        if cmd in ("on", "1", "true"):
            set_armed(True)
        elif cmd in ("off", "0", "false"):
            set_armed(False)
        elif cmd == "status":
            print(f"[MODE] ARMED = {ARMED}")


# ---------- main ----------
def fmt_status(st) -> str:
    if isinstance(st, types.UserStatusOnline):
        return "online now"
    if isinstance(st, types.UserStatusOffline):
        return f"last seen {st.was_online:%Y-%m-%d %H:%M} UTC"
    if isinstance(st, types.UserStatusRecently):
        return "last seen recently"
    if isinstance(st, types.UserStatusLastWeek):
        return "last seen within a week"
    if isinstance(st, types.UserStatusLastMonth):
        return "last seen within a month"
    return "last seen hidden/unknown"


async def show_target():
    """Prints who TARGET really is (name, username, bio, last seen) so you can confirm it."""
    if not TARGET:
        print("[TARGET] none -> answers are posted as a COMMENT under the post")
        return
    try:
        ent = await client.get_entity(TARGET)
        if isinstance(ent, types.User):
            full = await client(GetFullUserRequest(ent))
            name = " ".join(x for x in (ent.first_name, ent.last_name) if x)
            print(f"[TARGET] {'bot' if ent.bot else 'user'}: {name} (@{ent.username})  id={ent.id}")
            print(f"[TARGET] bio    : {full.full_user.about or '-'}")
            print(f"[TARGET] status : {'bot (no last seen)' if ent.bot else fmt_status(ent.status)}")
        else:
            about = "-"
            if isinstance(ent, types.Channel):
                about = (await client(GetFullChannelRequest(ent))).full_chat.about or "-"
            print(f"[TARGET] chat/channel: {getattr(ent, 'title', TARGET)}  id={utils.get_peer_id(ent)}")
            print(f"[TARGET] about  : {about}")
    except Exception as e:
        print(f"[TARGET] WARNING: could not look up {TARGET!r} ({e.__class__.__name__}) -> check the TARGET secret")


async def resolve(v):
    if isinstance(v, int) and v > 0:          # bare channel id without -100
        try:
            return await client.get_entity(PeerChannel(v))
        except Exception:
            pass
    return await client.get_entity(v)


async def main():
    await client.start()
    me = await client.get_me()
    await client.get_dialogs()                # fills the cache so ids/usernames resolve

    S["channel"] = await resolve(CHANNEL)
    S["channel_id"] = utils.get_peer_id(S["channel"])
    bot = await client.get_entity(AI_BOT)
    S["bot_id"] = bot.id

    print(f"[START] account : {me.first_name} (@{me.username})  id={me.id}")
    print(f"[START] channel : {getattr(S['channel'], 'title', CHANNEL)}  id={S['channel_id']}")
    print(f"[START] ai bot  : @{bot.username}")
    print(f"[START] backup  : delay={BACKUP_DELAY}s  others={sorted(OTHER_ACCOUNTS) or '-'}")
    await show_target()

    # ---- self-check: proves the channel is the right one and readable ----
    try:
        await client.get_permissions(S["channel"], me)
        print("[CHECK] this account is a member of the channel: OK")
    except Exception as e:
        print(f"[CHECK] WARNING: cannot confirm membership ({e.__class__.__name__}) -> JOIN the channel with this account!")
    last = await client.get_messages(S["channel"], limit=1)
    if last:
        S["last_id"] = last[0].id
        print(f"[CHECK] latest post in channel: #{last[0].id} {(last[0].raw_text or '[photo]')[:50]!r}  <- is this the right channel?")
    else:
        print("[CHECK] WARNING: no readable posts in this channel (wrong channel, or not a member?)")

    set_armed(ARMED)
    print(f"[READY] listening...  (type on / off / status)  poll={POLL_INTERVAL}s")

    asyncio.create_task(console())
    if POLL_INTERVAL > 0:
        asyncio.create_task(poller())
    await client.run_until_disconnected()


client.loop.run_until_complete(main())
