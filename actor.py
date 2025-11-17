#!/usr/bin/env python3
# actor.py — HTTP actor service using Bot API
import os, time, threading, queue, requests, json
from flask import Flask, request, jsonify, abort

BOT_TOKEN = os.environ.get("BOT_TOKEN")
SCRAP_TARGET = os.environ.get("SCRAP_TARGET")
TARGET_CHANNEL = os.environ.get("TARGET_CHANNEL")
CHK_SPACING = int(os.environ.get("CHK_SPACING_SECONDS", "11") or 11)
ACTOR_SECRET = os.environ.get("ACTOR_SECRET", "secret")
HOST = os.environ.get("ACTOR_HOST", "0.0.0.0")
PORT = int(os.environ.get("ACTOR_PORT", "8080"))

if not BOT_TOKEN:
    raise SystemExit("BOT_TOKEN required")

API_BASE = f"https://api.telegram.org/bot{BOT_TOKEN}"
app = Flask(__name__)

# Simple queue for .chk messages; items are dicts: {'type': 'chk', 'target': chat, 'reply_to': id}
chk_q = queue.Queue()

# worker thread: pop a job then sleep CHK_SPACING
def chk_worker():
    while True:
        job = chk_q.get()
        try:
            if job.get("type") == "chk":
                tgt = job.get("target")
                reply_id = job.get("reply_to")
                if reply_id:
                    send_api("sendMessage", {"chat_id": tgt, "text": ".chk", "reply_to_message_id": reply_id})
                else:
                    send_api("sendMessage", {"chat_id": tgt, "text": ".chk"})
                print("[ACTOR] Posted .chk to", tgt, "reply_to", reply_id)
        except Exception as e:
            print("chk_worker exception:", e)
        finally:
            time.sleep(CHK_SPACING)
            chk_q.task_done()

t = threading.Thread(target=chk_worker, daemon=True)
t.start()

def send_api(method, data):
    url = f"{API_BASE}/{method}"
    r = requests.post(url, data=data, timeout=20)
    try:
        return r.json()
    except Exception:
        return {"ok": False, "status": r.status_code, "text": r.text}

@app.route("/command", methods=["POST"])
def command():
    # Simple auth by secret in header or json
    sec = request.headers.get("X-ACTOR-SECRET") or request.json.get("secret")
    if sec != ACTOR_SECRET:
        abort(403)
    j = request.json or {}
    action = j.get("action")
    if action == "post_cc":
        # payload: {'cc_text': 'CC: 418...', 'reply': True/False}
        cc = j.get("cc_text")
        reply = j.get("reply", False)
        # post cc as new message to SCRAP_TARGET
        resp = send_api("sendMessage", {"chat_id": SCRAP_TARGET, "text": cc})
        # get message id if ok
        mid = None
        try:
            if resp.get("ok"):
                mid = resp["result"]["message_id"]
        except Exception:
            mid = None
        # enqueue .chk to be posted in SCRAP_TARGET replying to mid
        chk_q.put({"type": "chk", "target": SCRAP_TARGET, "reply_to": mid})
        return jsonify({"ok": True, "mid": mid})
    elif action == "forward_text":
        # payload: {'text': '...', 'to': TARGET_CHANNEL}
        text = j.get("text") or ""
        tgt = j.get("to") or TARGET_CHANNEL
        resp = send_api("sendMessage", {"chat_id": tgt, "text": text})
        return jsonify({"ok": resp.get("ok", False), "resp": resp})
    else:
        return jsonify({"ok": False, "error": "unknown action"}), 400

if __name__ == "__main__":
    print("Actor starting on", HOST, PORT)
    app.run(host=HOST, port=PORT)