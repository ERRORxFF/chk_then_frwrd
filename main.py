#!/usr/bin/env python3
"""
main.py - cleaned, working version of chk_then_forward_user script.

Features:
- load config.env
- watch BOT_A in GROUPS (queue .chk replies)
- watch SCRAP_WATCH for SCRAP_BOT_USERNAME, extract CC block if present and copy to SCRAP_TARGET (hides username)
- enqueue .chk to be posted inside SCRAP_TARGET (obeys CHK_SPACING_SECONDS)
- delayed_check scans both original chat and SCRAP_TARGET for approvals and forwards to TARGET_CHANNEL
- persists pending and forwarded ids to files
"""
import os
import time
import json
import asyncio
import traceback
import re
from pathlib import Path

from telethon import TelegramClient, events
from telethon.tl.types import MessageService
from telethon.errors import FloodWaitError, RPCError

# ---- load config.env if present ----
def load_env_file(path: Path):
    if not path.exists():
        return
    try:
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
    except Exception:
        pass

CFG_PATH = Path(__file__).with_name("config.env")
load_env_file(CFG_PATH)

def _int_env(k, d):
    try:
        return int(os.environ.get(k, str(d)))
    except Exception:
        return d

# ---- config ----
API_ID = _int_env("TG_API_ID", 0)
API_HASH = os.environ.get("TG_API_HASH")
TARGET_CHANNEL = os.environ.get("TARGET_CHANNEL")
GROUPS = os.environ.get("GROUPS", "")
BOT_A_USERNAME = (os.environ.get("BOT_A_USERNAME") or "").lower().lstrip("@")
BOT_B_USERNAME = (os.environ.get("BOT_B_USERNAME") or "").lower().lstrip("@")
TG_SESSION = os.environ.get("TG_SESSION", "session")
WAIT_WINDOW_SECONDS = _int_env("WAIT_WINDOW_SECONDS", 20)
EXTENDED_WINDOW_SECONDS = _int_env("EXTENDED_WINDOW_SECONDS", 120)
CHK_SPACING_SECONDS = _int_env("CHK_SPACING_SECONDS", 11)
WAIT_AFTER_CHK = _int_env("WAIT_AFTER_CHK", 15)

# scrap settings
SCRAP_WATCH_RAW = os.environ.get("SCRAP_WATCH", "").strip() or "-1003138622984,@approvedscrapper2"
SCRAP_TARGET = os.environ.get("SCRAP_TARGET", "").strip() or "@errorxscrap"
SCRAP_BOT_USERNAME = (os.environ.get("SCRAP_BOT_USERNAME") or "").lower().lstrip("@") or "scrapper2050_bot"

# blocking rules
_BLOCK_PATTERNS_RAW = os.environ.get("BLOCK_PATTERNS", "").strip()
BLOCK_PATTERNS = [p.strip().lower() for p in _BLOCK_PATTERNS_RAW.split(",") if p.strip()]
_BLOCK_REGEX_RAW = os.environ.get("BLOCK_REGEX", "").strip()
BLOCK_REGEX = None
if _BLOCK_REGEX_RAW:
    try:
        BLOCK_REGEX = re.compile(_BLOCK_REGEX_RAW)
    except Exception as e:
        print("[BLOCK_RULES] invalid BLOCK_REGEX:", _BLOCK_REGEX_RAW, "error:", e)
        BLOCK_REGEX = None

if not (API_ID and API_HASH and TARGET_CHANNEL and GROUPS and BOT_A_USERNAME):
    print("Missing required config: set TG_API_ID, TG_API_HASH, TARGET_CHANNEL, GROUPS, BOT_A_USERNAME in config.env")
    raise SystemExit(1)

def expand_csv(csv: str):
    out = []
    for g in [gg.strip() for gg in (csv or "").split(",") if gg.strip()]:
        out.append(g)
        if g.startswith("-100"):
            out.append(g[4:])
        elif g.isdigit():
            out.append("-100" + g)
    return out

GROUP_LIST = expand_csv(GROUPS)
SCRAP_LIST = expand_csv(SCRAP_WATCH_RAW)

# persistence
BASE = Path(__file__).parent
PENDING_FILE = BASE / "chk_pending.json"
FORWARDED_FILE = BASE / "forwarded_ids.json"

pending = {}
_forwarded_ids = set()

def load_pending():
    global pending
    try:
        if PENDING_FILE.exists():
            pending = json.loads(PENDING_FILE.read_text(encoding="utf-8") or "{}")
            for ck, arr in list(pending.items()):
                for e in arr:
                    e["orig"] = int(e.get("orig", 0))
                    e["chk"] = int(e.get("chk")) if e.get("chk") else None
                    e["ts"] = float(e.get("ts", time.time()))
                    e["fwd"] = bool(e.get("fwd", False))
                    e["approver_replied"] = bool(e.get("approver_replied", False))
    except Exception:
        pending = {}

def save_pending():
    try:
        PENDING_FILE.write_text(json.dumps(pending, indent=2), encoding="utf-8")
    except Exception as e:
        print("save_pending error:", e)

def load_forwarded_ids():
    global _forwarded_ids
    try:
        if FORWARDED_FILE.exists():
            arr = json.loads(FORWARDED_FILE.read_text(encoding="utf-8") or "[]")
            _forwarded_ids = set(int(x) for x in arr if x)
    except Exception:
        _forwarded_ids = set()

def save_forwarded_ids():
    try:
        FORWARDED_FILE.write_text(json.dumps(sorted(list(_forwarded_ids))), encoding="utf-8")
    except Exception as e:
        print("save_forwarded_ids error:", e)

load_pending()
load_forwarded_ids()

# Telethon client and queues
client = TelegramClient(TG_SESSION, API_ID, API_HASH)
chk_queue = asyncio.Queue()
delayed_tasks = {}
forward_in_progress = set()

# text helpers
def normalize_msg_text(msg):
    for a in ("raw_text", "message", "text"):
        t = getattr(msg, a, None)
        if t:
            return str(t)
    try:
        return str(msg.to_dict())
    except Exception:
        return ""

def contains_negative(msg):
    try:
        text = normalize_msg_text(msg)
        if not text:
            return False
        low = text.lower()
        low = re.sub(r'checked by[:\s].*$', '', low, flags=re.IGNORECASE|re.M).strip()
        neg_tokens = ("❌","✖","declin","declined","deny","denied","rejected","reject","fail","failed","error","incorrect","invalid","insufficient")
        if any(tok in low for tok in neg_tokens):
            return True
        m = re.search(r'(?m)^status\s*:\s*(.+)$', low)
        if m:
            status = m.group(1).strip()
            if any(tok in status for tok in neg_tokens):
                return True
            return False
        return False
    except Exception:
        return False

def contains_approval_msgobj(msg):
    try:
        text = normalize_msg_text(msg)
        if not text:
            return False
        if any(sym in text for sym in ("✅","✔","✔️","🟢")):
            return True
        low = text.lower()
        positive_kw = ("approved","approve","confirm","confirmed","ok","okay","accepted","accept","done","completed","success","successful","succeeded","added","card added")
        for kw in positive_kw:
            if kw in low:
                return True
        ents = getattr(msg, "entities", None) or []
        for ent in ents:
            try:
                offset = int(getattr(ent, "offset", 0))
                length = int(getattr(ent, "length", 0))
                seg = low[offset: offset+length]
                for kw in ("approved","confirm","ok","accepted","done","success","added"):
                    if kw in seg:
                        return True
            except Exception:
                continue
        if getattr(msg, "fwd_from", None):
            ft = low
            for kw in ("approved","confirm","ok","accepted","done","success"):
                if kw in ft:
                    return True
    except Exception:
        pass
    return False

def contains_blocked_text(msg):
    try:
        text = normalize_msg_text(msg) or ""
        low = text.lower()
        for pat in BLOCK_PATTERNS:
            if pat and pat in low:
                return True
        if BLOCK_REGEX:
            try:
                if BLOCK_REGEX.search(text):
                    return True
            except Exception:
                pass
        return False
    except Exception:
        return False

# forwarding helpers
async def try_forward_with_fallback(target, msg):
    try:
        await client.forward_messages(target, msg)
        print(f"[FORWARD] forwarded msg.id={getattr(msg,'id',None)} to {target}")
        return True
    except FloodWaitError as fe:
        print(f"[FORWARD] FloodWait {fe.seconds}s; sleeping then retry")
        await asyncio.sleep(fe.seconds + 1)
        return await try_forward_with_fallback(target, msg)
    except RPCError as e:
        print("[FORWARD] RPCError:", e)
    except Exception as e:
        print("[FORWARD] forward failed:", type(e).__name__, e)
    try:
        txt = normalize_msg_text(msg) or f"(original id {getattr(msg,'id',None)})"
        await client.send_message(target, txt)
        print(f"[FORWARD] fallback sent text of msg.id={getattr(msg,'id',None)} to {target}")
        return True
    except Exception as e:
        print("[FORWARD] fallback send failed:", e)
    return False

async def safe_forward(chat_key, chosen, msg, target=None):
    if target is None:
        target = TARGET_CHANNEL
    mid = getattr(msg, "id", None)
    key = f"{chat_key}:{chosen.get('orig')}"
    try:
        if chosen.get("fwd", False):
            print("[SAFE_FORWARD] pending already marked forwarded for orig", chosen.get("orig"))
            return False
        try:
            if mid is not None and int(mid) in _forwarded_ids:
                print("[SAFE_FORWARD] msg.id", mid, "already forwarded (persisted). skipping")
                chosen["fwd"] = True
                try:
                    save_pending()
                except Exception:
                    pass
                return False
        except Exception:
            pass
        if key in forward_in_progress:
            print("[SAFE_FORWARD] forward already in progress for", key)
            return False
        forward_in_progress.add(key)
        chosen["fwd"] = True
        try:
            save_pending()
        except Exception:
            pass
        ok = await try_forward_with_fallback(target, msg)
        if not ok:
            try:
                chosen["fwd"] = False
                save_pending()
            except Exception:
                pass
            print("[SAFE_FORWARD] forward failed; reverted fwd flag for orig", chosen.get("orig"))
            forward_in_progress.discard(key)
            return False
        try:
            if mid is not None:
                _forwarded_ids.add(int(mid))
                save_forwarded_ids()
        except Exception:
            pass
        forward_in_progress.discard(key)
        print("[SAFE_FORWARD] success forwarded msg.id", mid, "for orig", chosen.get("orig"))
        return True
    except Exception as e:
        try:
            forward_in_progress.discard(key)
        except Exception:
            pass
        print("[SAFE_FORWARD] exception:", e)
        return False

# watched checks
def is_watched_chat(chat_id):
    ck = str(chat_id)
    for g in GROUP_LIST:
        gcmp = g[1:] if g.startswith("@") else g
        if gcmp and (gcmp in ck or gcmp == ck):
            return True
    return False

def is_scrap_chat(chat_id):
    if not SCRAP_LIST:
        return False
    ck = str(chat_id)
    for g in SCRAP_LIST:
        gcmp = g[1:] if g.startswith("@") else g
        if gcmp and (gcmp in ck or gcmp == ck):
            return True
    return False

# CHK worker
async def chk_worker():
    while True:
        item = await chk_queue.get()
        send_to_override = None
        reply_to_override = None
        try:
            if isinstance(item, (list, tuple)) and len(item) >= 3:
                chat_key = item[0]
                orig_id = item[1]
                event_info = item[2]
                if len(item) >= 5:
                    send_to_override = item[3]
                    reply_to_override = item[4]
            else:
                print("[CHK] malformed queue item:", item)
                await asyncio.sleep(CHK_SPACING_SECONDS)
                chk_queue.task_done()
                continue

            chk_id = None
            try:
                if send_to_override:
                    if reply_to_override:
                        rep = await client.send_message(send_to_override, ".chk", reply_to=reply_to_override)
                    else:
                        rep = await client.send_message(send_to_override, ".chk")
                    chk_id = getattr(rep, "id", None)
                else:
                    if event_info and hasattr(event_info, "reply"):
                        rep = await event_info.reply(".chk")
                        chk_id = getattr(rep, "id", None)
                    else:
                        await client.send_message(int(chat_key), ".chk", reply_to=orig_id)
                # register pending
            except Exception as e:
                print("[CHK] send failed:", e)

            pending.setdefault(str(chat_key), [])
            if not any(e.get("orig") == int(orig_id) for e in pending.get(str(chat_key), [])):
                pending[str(chat_key)].append({"orig": int(orig_id), "chk": chk_id, "ts": time.time(), "fwd": False, "approver_replied": False})
            else:
                for e in pending.get(str(chat_key), []):
                    if e.get("orig") == int(orig_id):
                        if chk_id:
                            e["chk"] = chk_id
                            e["ts"] = time.time()
            save_pending()
            print(f"[CHK] Sent .chk in {send_to_override or chat_key} for orig {orig_id}; chk_id={chk_id}")
        finally:
            await asyncio.sleep(CHK_SPACING_SECONDS)
            chk_queue.task_done()

# delayed_check
async def delayed_check(chat_key, orig_msg_id):
    key = f"{chat_key}:{orig_msg_id}"
    print(f"[DELAYED_CHECK START] orig={orig_msg_id} chat={chat_key} wait={WAIT_AFTER_CHK}s")
    try:
        await asyncio.sleep(WAIT_AFTER_CHK)
        recent = []
        try:
            recent += await client.get_messages(int(chat_key), limit=80, min_id=int(orig_msg_id))
        except Exception as e:
            print("delayed_check: get_messages original failed:", e)
        try:
            recent += await client.get_messages(SCRAP_TARGET, limit=80)
        except Exception as e:
            print("delayed_check: get_messages SCRAP_TARGET failed:", e)
        seen = set()
        uniq = []
        for m in recent:
            mid = getattr(m, "id", None)
            if mid in seen: continue
            seen.add(mid)
            uniq.append(m)
        recent = uniq
        print("[DELAYED_CHECK] fetched", len(recent), "messages (combined). Scanning for positives...")
        positive = [m for m in recent if contains_approval_msgobj(m) and not contains_negative(m)]
        if positive:
            chosen = sorted(positive, key=lambda x: getattr(x, "id", 0))[-1]
            if contains_blocked_text(chosen):
                print(f"[DELAYED_CHECK] candidate msg.id={getattr(chosen,'id',None)} blocked; skipping.")
            else:
                arr = pending.get(str(chat_key), [])
                matched = None
                for e in arr:
                    if e.get("orig") == int(orig_msg_id) and not e.get("fwd", False):
                        matched = e
                        break
                if matched:
                    ok = await safe_forward(chat_key, matched, chosen)
                    if ok:
                        matched["fwd"] = True
                        save_pending()
                        print(f"[DELAYED_CHECK] marked pending orig={orig_msg_id} forwarded")
                else:
                    dummy = {"orig": int(orig_msg_id), "chk": None, "ts": time.time(), "fwd": False, "approver_replied": False}
                    ok = await safe_forward(chat_key, dummy, chosen)
                    if ok:
                        print(f"[DELAYED_CHECK] forwarded positive candidate id={getattr(chosen,'id',None)}")
        else:
            print("[DELAYED_CHECK] no positive messages found after chk for orig", orig_msg_id)
    except Exception as ex:
        print("delayed_check EX:", ex)
        traceback.print_exc()
    finally:
        delayed_tasks.pop(key, None)
        print(f"[DELAYED_CHECK END] orig={orig_msg_id} chat={chat_key}")

# event handlers
@client.on(events.NewMessage(incoming=True))
async def on_new_message(event):
    try:
        msg = event.message
        if not msg or isinstance(msg, MessageService) or getattr(msg, "out", False):
            return
        chat_id = event.chat_id

        # SCRAP watcher: copy message into SCRAP_TARGET (hide username) and enqueue .chk in SCRAP_TARGET
        if is_scrap_chat(chat_id) and SCRAP_TARGET:
            try:
                sender = await event.get_sender()
                sname = (getattr(sender, "username", "") or "").lower()
            except Exception:
                sname = ""
            if SCRAP_BOT_USERNAME and sname != SCRAP_BOT_USERNAME.lower().lstrip("@"):
                pass
            else:
                text = normalize_msg_text(msg) or ""
                # Pattern: match CC block variants
                cc_pat = re.compile(r'(?:\bCC\b|𝗖𝗖|ＣＣ)\s*[:：]\s*`?\s*([0-9]{12,19}\|[0-9]{2}\|[0-9]{2}\|[0-9]{3,4})\s*`?', re.IGNORECASE)
                m = cc_pat.search(text)
                cc_line = None
                if m:
                    cc_line = f"CC: {m.group(1)}"
                else:
                    alt = re.search(r'`?([0-9]{12,19}\|\d{2}\|\d{2}\|\d{3,4})`?', text)
                    if alt:
                        cc_line = f"CC: {alt.group(1)}"

                forwarded_msg_obj = None
                if cc_line:
                    try:
                        forwarded_msg_obj = await client.send_message(SCRAP_TARGET, cc_line)
                        print(f"[SCRAP-CC] sent CC-only to {SCRAP_TARGET}; id={getattr(forwarded_msg_obj,'id',None)}")
                    except Exception as e:
                        print("[SCRAP-CC] send CC-only failed:", type(e).__name__, e)
                        try:
                            if getattr(msg, "media", None):
                                forwarded_msg_obj = await client.send_file(SCRAP_TARGET, msg.media, caption=normalize_msg_text(msg) or None)
                            else:
                                forwarded_msg_obj = await client.send_message(SCRAP_TARGET, normalize_msg_text(msg))
                            print(f"[SCRAP-CC] fallback copied full message to {SCRAP_TARGET}; id={getattr(forwarded_msg_obj,'id',None)}")
                        except Exception as e2:
                            print("[SCRAP-CC] fallback copy failed:", type(e2).__name__, e2)
                else:
                    try:
                        if getattr(msg, "media", None):
                            forwarded_msg_obj = await client.send_file(SCRAP_TARGET, msg.media, caption=normalize_msg_text(msg) or None)
                        else:
                            forwarded_msg_obj = await client.send_message(SCRAP_TARGET, normalize_msg_text(msg))
                        print(f"[SCRAP] copied full message to {SCRAP_TARGET}; id={getattr(forwarded_msg_obj,'id',None)}")
                    except Exception as e:
                        print("[SCRAP] copy full message failed:", type(e).__name__, e)
                        try:
                            await try_forward_with_fallback(SCRAP_TARGET, msg)
                            print("[SCRAP] fallback forwarded to SCRAP_TARGET")
                        except Exception as e2:
                            print("[SCRAP] fallback also failed:", e2)

                # ensure pending under original chat
                chat_key = str(chat_id)
                if not any(e.get("orig") == msg.id for e in pending.get(chat_key, [])):
                    pending.setdefault(chat_key, []).append({"orig": int(msg.id), "chk": None, "ts": time.time(), "fwd": False, "approver_replied": False})
                    save_pending()
                # enqueue .chk to be posted inside SCRAP_TARGET
                reply_to_id = getattr(forwarded_msg_obj, "id", None) if forwarded_msg_obj else None
                await chk_queue.put((chat_key, msg.id, None, SCRAP_TARGET, reply_to_id))
                print(f"[SCRAP] queued .chk to be posted in {SCRAP_TARGET} replying_to {reply_to_id}; queue_size ~ {chk_queue.qsize()}")
                return

        # Bot A main flow
        if not is_watched_chat(chat_id):
            return
        sender = await event.get_sender()
        if not getattr(sender, "bot", False):
            return
        sname = (getattr(sender, "username", "") or "").lower()
        if sname != BOT_A_USERNAME:
            return
        if contains_approval_msgobj(msg):
            print("[NEW] Bot A message looks like approval itself; skipping .chk.")
            return
        chat_key = str(chat_id)
        if any(e.get("orig") == msg.id for e in pending.get(chat_key, [])):
            print("[NEW] duplicate orig detected; skipping enqueue for id", msg.id)
            return
        await chk_queue.put((chat_key, msg.id, event))
        print(f"[NEW] queued .chk for orig={msg.id} in chat {chat_key} (queue size ~ {chk_queue.qsize()})")
    except Exception as e:
        print("on_new_message EX:", e)
        traceback.print_exc()

@client.on(events.NewMessage(incoming=True))
async def on_approval(event):
    try:
        msg = event.message
        if not msg or isinstance(msg, MessageService) or getattr(msg, "out", False):
            return
        chat_id = event.chat_id
        # match approvals in either original groups or in the SCRAP_TARGET
        if not (is_watched_chat(chat_id) or (str(chat_id) == str(SCRAP_TARGET) or (str(chat_id).lstrip('@') == SCRAP_TARGET.lstrip('@')))):
            return
        sender = await event.get_sender()
        if not getattr(sender, "bot", False):
            return
        sname = (getattr(sender, "username", "") or "").lower()
        if BOT_B_USERNAME and sname != BOT_B_USERNAME:
            return

        print("---- APPROVAL CANDIDATE ----")
        print("msg.id:", getattr(msg, "id", None))
        print("from_username:", sname, "from_id:", getattr(sender, "id", None))
        print("is_forwarded:", bool(getattr(msg, "fwd_from", None)))
        print("reply_to_msg_id:", getattr(msg, "reply_to_msg_id", None))
        print("raw_text repr:", repr(normalize_msg_text(msg)))
        print("entities:", [type(e).__name__ for e in (getattr(msg,"entities",None) or [])])
        print("---- END CANDIDATE ----")

        now = time.time()
        reply_to = getattr(msg, "reply_to_msg_id", None)
        for ck, arr in pending.items():
            for e in arr:
                if e.get("chk") and reply_to and int(e.get("chk")) == int(reply_to) and not e.get("fwd", False):
                    e["approver_replied"] = True
                    e["ts"] = time.time()
                    save_pending()

        if not (contains_approval_msgobj(msg) and not contains_negative(msg)):
            print("[APPROVAL] not positive; ignoring msg.id", getattr(msg, "id", None))
            return
        if contains_blocked_text(msg):
            print("[APPROVAL] msg.id=%s matched BLOCK rules; skipping forward." % getattr(msg,"id",None))
            return

        matched = None
        chat_key_found = None
        for ck, arr in pending.items():
            for e in arr:
                if not e.get("fwd", False) and ((reply_to and e.get("chk") and int(e.get("chk")) == int(reply_to)) or (now - e.get("ts", 0) <= EXTENDED_WINDOW_SECONDS)):
                    matched = e
                    chat_key_found = ck
                    break
            if matched:
                break

        if not matched:
            print("[APPROVAL] no matching pending to attach approval to; ignoring.")
            return

        print(f"[APPROVAL] forwarding chosen approval msg.id={getattr(msg,'id',None)} for pending orig={matched.get('orig')}")
        ok = await safe_forward(chat_key_found, matched, msg)
        if ok:
            matched["fwd"] = True
            save_pending()
            print("[APPROVAL] forwarded and marked pending forwarded for orig", matched.get("orig"))
        else:
            print("[APPROVAL] forward failed for msg.id", getattr(msg, "id", None))
    except Exception as e:
        print("on_approval EX:", e)
        traceback.print_exc()

@client.on(events.MessageEdited)
async def on_edit(event):
    try:
        msg = event.message
        if not msg:
            return
        chat_id = event.chat_id
        if not (is_watched_chat(chat_id) or (str(chat_id) == str(SCRAP_TARGET) or (str(chat_id).lstrip('@') == SCRAP_TARGET.lstrip('@')))):
            return
        sender = await event.get_sender()
        if not getattr(sender, "bot", False):
            return
        sname = (getattr(sender, "username", "") or "").lower()
        if BOT_B_USERNAME and sname != BOT_B_USERNAME:
            return
        try:
            full = await client.get_messages(int(chat_id), ids=msg.id)
            if isinstance(full, (list, tuple)):
                msg_full = full[0] if full else msg
            elif full is None:
                msg_full = msg
            else:
                msg_full = full
        except Exception:
            msg_full = msg
        print("[EDIT] msg.id", getattr(msg_full, "id", None), "raw_text repr:", repr(normalize_msg_text(msg_full)))
        if not (contains_approval_msgobj(msg_full) and not contains_negative(msg_full)):
            print("[EDIT] not positive after edit; ignoring")
            return
        if contains_blocked_text(msg_full):
            print(f"[EDIT] msg.id={getattr(msg_full,'id',None)} matched BLOCK rules; skipping forward.")
            return
        now = time.time()
        arr = pending.get(str(chat_id), [])
        reply_to = getattr(msg_full, "reply_to_msg_id", None)
        chk_matches = []
        if reply_to:
            chk_matches = [e for e in arr if e.get("chk") == int(reply_to) and not e.get("fwd",False)]
        if not chk_matches:
            followups = [e for e in arr if not e.get("fwd",False) and e.get("approver_replied") and (now - e.get("ts",0) <= EXTENDED_WINDOW_SECONDS)]
            if followups:
                chk_matches = sorted(followups, key=lambda x: x.get("ts",0), reverse=True)
        if not chk_matches:
            print("[EDIT] no pending matched edited approval; ignoring.")
            return
        chosen = chk_matches[0]
        ok = await safe_forward(str(chat_id), chosen, msg_full)
        if ok:
            chosen["fwd"] = True
            save_pending()
            print("[EDIT] forwarded edited approval and marked pending forwarded for orig", chosen.get("orig"))
    except Exception as e:
        print("on_edit EX:", e)
        traceback.print_exc()

# cleaner
async def cleaner():
    while True:
        now = time.time()
        changed = False
        for ck in list(pending.keys()):
            arr = [e for e in pending[ck] if not e.get("fwd",False) and ((e.get("approver_replied") and now - e.get("ts",0) <= EXTENDED_WINDOW_SECONDS) or (not e.get("approver_replied") and now - e.get("ts",0) <= WAIT_WINDOW_SECONDS))]
            if arr:
                pending[ck] = arr
            else:
                pending.pop(ck, None); changed = True
        if changed:
            save_pending()
        await asyncio.sleep(5)

# startup
async def main():
    load_pending()
    load_forwarded_ids()
    await client.start()
    me = await client.get_me()
    print("Logged in as:", me.username or me.first_name, "(id:", me.id, ")")
    print("Watching groups:", GROUP_LIST)
    print("Scrap watch:", SCRAP_LIST, "SCRAP_TARGET:", SCRAP_TARGET, "SCRAP_BOT_USERNAME:", SCRAP_BOT_USERNAME)
    print("BOT_A_USERNAME:", BOT_A_USERNAME, "BOT_B_USERNAME filter:", BOT_B_USERNAME)
    print("CHK_SPACING_SECONDS:", CHK_SPACING_SECONDS, "WAIT_AFTER_CHK:", WAIT_AFTER_CHK)
    asyncio.create_task(chk_worker())
    asyncio.create_task(cleaner())
    await client.run_until_disconnected()

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Exiting; saving pending and forwarded ids.")
        save_pending()
        save_forwarded_ids()