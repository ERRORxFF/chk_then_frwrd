#!/usr/bin/env python3
# listener.py — Telethon user that reads groups and notifies actor
import os, re, time, json, requests, asyncio
from telethon import TelegramClient, events
from telethon.tl.types import MessageService

# load config
API_ID = int(os.environ.get("TG_API_ID") or 0)
API_HASH = os.environ.get("TG_API_HASH")
SESSION = os.environ.get("LISTENER_SESSION", "listener_session")
GROUPS = [g.strip() for g in (os.environ.get("GROUPS","")).split(",") if g.strip()]
SCRAP_LIST = [g.strip() for g in (os.environ.get("SCRAP_WATCH","")).split(",") if g.strip()]
BOT_A = (os.environ.get("BOT_A_USERNAME") or "").lower().lstrip("@")
BOT_B = (os.environ.get("BOT_B_USERNAME") or "").lower().lstrip("@")
SCRAP_BOT = (os.environ.get("SCRAP_BOT_USERNAME") or "").lower().lstrip("@")
ACTOR_URL = os.environ.get("ACTOR_URL") or f"http://127.0.0.1:{os.environ.get('ACTOR_PORT','8080')}/command"
ACTOR_SECRET = os.environ.get("ACTOR_SECRET","secret")
WAIT_AFTER_CHK = int(os.environ.get("WAIT_AFTER_CHK","15") or 15)
EXTENDED_WINDOW_SECONDS = int(os.environ.get("EXTENDED_WINDOW_SECONDS","120") or 120)

if not (API_ID and API_HASH):
    raise SystemExit("Set TG_API_ID and TG_API_HASH in config.env")

client = TelegramClient(SESSION, API_ID, API_HASH)

def extract_cc(text):
    if not text: return None
    # attempt to find CC block like digits|MM|YY|CVV either after CC label or standalone backtick block
    m = re.search(r'(?:\bCC\b|𝗖𝗖|ＣＣ)\s*[:：]?\s*`?\s*([0-9]{12,19}\|\d{2}\|\d{2}\|\d{3,4})`?', text, flags=re.IGNORECASE)
    if m:
        return m.group(1)
    m2 = re.search(r'`?([0-9]{12,19}\|\d{2}\|\d{2}\|\d{3,4})`?', text)
    if m2:
        return m2.group(1)
    return None

def contains_approval(text):
    if not text: return False
    low = text.lower()
    if any(sym in text for sym in ("✅","✔","✔️")): return True
    for kw in ("approved","approve","card added","added"):
        if kw in low: return True
    return False

def contains_negative(text):
    if not text: return False
    low = text.lower()
    for kw in ("declin","declined","❌","error","incorrect","invalid"):
        if kw in low:
            return True
    return False

def notify_actor(payload):
    headers = {"Content-Type":"application/json", "X-ACTOR-SECRET": ACTOR_SECRET}
    try:
        r = requests.post(ACTOR_URL, json=payload, headers=headers, timeout=8)
        try:
            return r.json()
        except:
            return {"ok": False, "status": r.status_code, "text": r.text}
    except Exception as e:
        print("notify_actor error:", e)
        return {"ok": False, "error": str(e)}

@client.on(events.NewMessage(incoming=True))
async def handler(event):
    msg = event.message
    if not msg or isinstance(msg, MessageService) or getattr(msg,"out",False):
        return
    chat_id = event.chat_id
    sender = await event.get_sender()
    is_bot = getattr(sender, "bot", False)
    sname = (getattr(sender,"username","") or "").lower()

    # SCRAP watch behaviour
    if str(chat_id) in SCRAP_LIST or any(g.lstrip("@").replace("-100","") in str(chat_id) for g in SCRAP_LIST):
        # ensure message from scrap bot (optional)
        if SCRAP_BOT and sname != SCRAP_BOT:
            return
        text = msg.message or ""
        cc = extract_cc(text)
        if cc:
            cc_text = f"CC: {cc}"
            payload = {"action":"post_cc", "cc_text": cc_text}
            res = notify_actor(payload)
            print("[LISTENER] sent CC to actor:", cc_text, "resp:", res)
        else:
            # fallback: notify actor to copy full message text
            payload = {"action":"post_cc", "cc_text": (msg.message or "")}
            res = notify_actor(payload)
            print("[LISTENER] no CC found; sent full to actor resp:", res)
        return

    # Bot A main flow: if msg comes from BOT_A, queue .chk by notifying actor? depends on flow
    if is_bot and sname == BOT_A:
        # If this message itself looks like an approval, skip
        text = msg.message or ""
        if contains_approval(text):
            print("[LISTENER] botA message looks approval; skipping .chk.")
            return
        # Otherwise, extract orig info and tell actor to post .chk? Here we let actor post .chk in original group is not possible
        # We'll instruct actor to send a .chk to SCRAP_TARGET only during scrap flow. For Bot A original flow, we keep it read-only.
        print("[LISTENER] Bot A message seen; no actor action by default.")
        return

    # Approvals detection (from BOT_B) — match approvals and instruct actor to forward to TARGET_CHANNEL
    if is_bot and sname == BOT_B:
        text = msg.message or ""
        # ignore processing messages
        if "processing" in text.lower():
            return
        if contains_approval(text) and not contains_negative(text):
            # send the whole text to actor for forwarding
            payload = {"action":"forward_text", "text": text, "to": os.environ.get("TARGET_CHANNEL")}
            res = notify_actor(payload)
            print("[LISTENER] approval found; asked actor to forward. resp:", res)
        else:
            print("[LISTENER] botB message not positive/approved; ignoring.")
        return

async def main():
    await client.start()
    me = await client.get_me()
    print("Listener started as", me.username or me.first_name, "id:", me.id)
    await client.run_until_disconnected()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("exiting")