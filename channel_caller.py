"""
channel_caller.py
-----------------
When CHANNEL posts something new, this rings TARGET on Telegram.
It rings again every 12 minutes until TARGET answers (or you stop the bot).

Env vars (your GitHub secrets):
    API_ID, API_HASH, SESSION_STRING, CHANNEL, TARGET
Optional env vars:
    CALL_EVERY_MIN=12   minutes between rings
    RING_SECONDS=75     how long one ring lasts before it is hung up
    POLL_SECONDS=20     backup check for posts the live feed could miss
    MAX_RUN_MIN=330     after this long the script exits when no alert is active (GitHub jobs stop at 6 h)
    STATE_FILE=state.json
    TZ_NAME=Africa/Addis_Ababa

How "never miss a post" works:
  * live event handler  +  a poll every POLL_SECONDS (min_id based), both feed the same de-duplicated list
  * state.json keeps the last post you ANSWERED for. A post counts as handled only when the call is answered.
    After a restart, every newer post is caught up and rung for again.
"""
import asyncio
import json
import os
import random
import re
import sys
import time
from datetime import datetime

from telethon import TelegramClient, events, functions, types
from telethon.errors import RPCError
from telethon.sessions import StringSession

try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo(os.getenv("TZ_NAME", "Africa/Addis_Ababa"))
except Exception:
    TZ = None

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
SESSION = os.environ["SESSION_STRING"]
CHANNEL = os.environ["CHANNEL"].strip()
TARGET = os.environ["TARGET"].strip()

EVERY = float(os.getenv("CALL_EVERY_MIN", "12")) * 60
RING = float(os.getenv("RING_SECONDS", "75"))
POLL = float(os.getenv("POLL_SECONDS", "20"))
MAX_RUN = float(os.getenv("MAX_RUN_MIN", "330")) * 60
STATE_FILE = os.getenv("STATE_FILE", "state.json")

PROTOCOL = types.PhoneCallProtocol(
    min_layer=65, max_layer=92, udp_p2p=True, udp_reflector=True, library_versions=["3.0.0"]
)


def log(*a):
    now = datetime.now(TZ) if TZ else datetime.now()
    print(f"[{now:%Y-%m-%d %H:%M:%S}]", *a, flush=True)


def as_peer(v):
    return int(v) if re.fullmatch(r"-?\d+", v) else v


# ---------------- state (saved only when a call is answered) ----------------
def load_state():
    try:
        with open(STATE_FILE, encoding="utf8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_state(st):
    try:
        with open(STATE_FILE + ".tmp", "w", encoding="utf8") as f:
            json.dump(st, f)
        os.replace(STATE_FILE + ".tmp", STATE_FILE)
    except Exception as e:
        log("could not save state:", e)


def describe(msg):
    kind = type(msg.media).__name__.replace("MessageMedia", "") if msg.media else "text only"
    text = (msg.message or "").strip().replace("\n", " ")
    return f"#{msg.id} | {msg.date.astimezone(TZ) if TZ else msg.date:%Y-%m-%d %H:%M} | {kind} | {text[:300] or '(no text)'}"


async def get_entity(client, ref):
    try:
        return await client.get_entity(as_peer(ref))
    except ValueError:                      # numeric id not in the session cache yet
        await client.get_dialogs()
        return await client.get_entity(as_peer(ref))


# ---------------- ringing ----------------
CALLS = {}      # call id -> future that gets the result


async def ring_once(client, target):
    """Rings the target once. Returns 'answered', 'declined', 'no_answer' or 'error: ...'."""
    loop = asyncio.get_running_loop()
    try:
        res = await client(functions.phone.RequestCallRequest(
            user_id=await client.get_input_entity(target),
            random_id=random.randrange(2 ** 31),
            g_a_hash=os.urandom(32),
            protocol=PROTOCOL,
            video=False,
        ))
    except RPCError as e:
        return f"error: {type(e).__name__} ({e})"
    call = res.phone_call
    fut = loop.create_future()
    CALLS[call.id] = fut
    outcome = "no_answer"
    try:
        try:
            outcome = await asyncio.wait_for(fut, RING)
        except asyncio.TimeoutError:
            outcome = "no_answer"
    finally:
        CALLS.pop(call.id, None)
        try:                                 # hang up (also ends the half-open call after an answer)
            reason = types.PhoneCallDiscardReasonHangup() if outcome == "answered" else types.PhoneCallDiscardReasonMissed()
            await client(functions.phone.DiscardCallRequest(
                peer=types.InputPhoneCall(id=call.id, access_hash=call.access_hash),
                duration=0, reason=reason, connection_id=0))
        except Exception:
            pass
    return outcome


async def main():
    client = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
    await client.connect()
    if not await client.is_user_authorized():
        log("SESSION_STRING is not logged in (expired or wrong). Make a new one.")
        sys.exit(2)

    channel = await get_entity(client, CHANNEL)
    target = await get_entity(client, TARGET)
    if not isinstance(target, types.User):
        log("TARGET must be a user account.")
        sys.exit(2)

    # ---- show what we are watching / calling, for you to confirm ----
    last = (await client.get_messages(channel, limit=1))
    full = await client(functions.users.GetFullUserRequest(target))
    name = " ".join(x for x in (target.first_name, target.last_name) if x) or "(no name)"
    print("=" * 70)
    print(f"CHANNEL : {getattr(channel, 'title', CHANNEL)}  "
          f"({'@' + channel.username if getattr(channel, 'username', None) else 'private'}, id {channel.id})")
    print(f"LAST POST: {describe(last[0]) if last else '(channel is empty)'}")
    print("-" * 70)
    print(f"CALLING : {name}  ({'@' + target.username if target.username else 'no username'}, id {target.id})")
    print(f"BIO     : {full.full_user.about or '(empty)'}")
    print(f"RING    : every {EVERY / 60:g} min until answered")
    print("=" * 70, flush=True)

    state = load_state()
    acked = state.get("acked_id")
    pending = {}                 # post id -> message
    seen = set()
    top = {"id": 0}              # highest post id seen so far

    def add_post(msg, tag):
        if msg.id <= (acked or 0) or msg.id in seen:
            return
        seen.add(msg.id)
        top["id"] = max(top["id"], msg.id)
        pending[msg.id] = msg
        log(f"NEW POST ({tag}): {describe(msg)}")
        wake.set()

    wake = asyncio.Event()

    if acked is None:            # first run ever: do not ring for the old post
        acked = last[0].id if last else 0
        state["acked_id"] = acked
        save_state(state)
        log(f"First start: the current last post (#{acked}) is the starting point, no call for it.")
    top["id"] = acked
    async for m in client.iter_messages(channel, min_id=acked, reverse=True, limit=200):
        add_post(m, "catch-up")

    # ---- live feed ----
    @client.on(events.NewMessage(chats=channel))
    async def _(ev):
        add_post(ev.message, "live")

    # ---- answer / hang-up info from Telegram ----
    @client.on(events.Raw(types.UpdatePhoneCall))
    async def _(upd):
        pc = upd.phone_call
        fut = CALLS.get(getattr(pc, "id", None))
        if not fut or fut.done():
            return
        if isinstance(pc, types.PhoneCallAccepted):
            fut.set_result("answered")
        elif isinstance(pc, types.PhoneCallDiscarded):
            why = type(pc.reason).__name__.replace("PhoneCallDiscardReason", "") if pc.reason else "?"
            fut.set_result("declined" if why in ("Busy", "Hangup") else "no_answer")
        elif isinstance(pc, types.PhoneCallWaiting) and pc.receive_date:
            log("   ringing on the target's phone ...")

    # ---- backup check: never trust the live feed alone ----
    async def poller():
        while True:
            await asyncio.sleep(POLL)
            try:
                async for m in client.iter_messages(channel, min_id=top["id"], reverse=True, limit=100):
                    add_post(m, "poll")
            except Exception as e:
                log("poll failed (will retry):", type(e).__name__, e)

    # ---- the caller ----
    async def caller():
        nonlocal acked
        while True:
            await wake.wait()
            wait = state.get("last_call", 0) + EVERY - time.time()      # keep the 12-min rhythm after a restart
            if wait > 0:
                log(f"Next ring in {wait / 60:.1f} min (the 12-min rhythm goes on).")
                await asyncio.sleep(wait)
            n = 0
            while pending:
                n += 1
                upto = max(pending)
                log(f"CALL #{n} -> {name}  ({len(pending)} unanswered post(s), newest #{upto})")
                state["last_call"] = time.time()
                save_state(state)
                outcome = await ring_once(client, target)
                log(f"   result: {outcome}")
                if outcome == "answered":
                    acked = upto
                    for i in [i for i in pending if i <= upto]:
                        pending.pop(i)
                    state["acked_id"] = acked
                    state["last_call"] = 0
                    save_state(state)
                    log("Answered - alert cleared.")
                    break
                await asyncio.sleep(max(1, EVERY - (time.time() - state["last_call"])))
            if not pending:
                wake.clear()

    async def deadline():
        await asyncio.sleep(MAX_RUN)
        while pending:                    # never stop in the middle of an alert
            await asyncio.sleep(5)
        log("Time limit reached and no alert is active: stopping so the next job can take over.")

    tasks = [asyncio.create_task(t()) for t in (poller, caller, deadline)]
    tasks.append(asyncio.ensure_future(client.disconnected))
    log("Watching the channel ...")
    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    for t in tasks:
        t.cancel()
    for t in done:
        if t.exception():
            raise t.exception()
    await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
