import os, re, asyncio, threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError

API_ID = int(os.environ["API_ID"]); API_HASH = os.environ["API_HASH"]
SESSION = os.environ["SESSION"]
DST = int(os.environ["DEST"])                      # private channel id, e.g. -100123...
DELAY = float(os.environ.get("DELAY", "4"))        # seconds between sends
RECHECK = float(os.environ.get("RECHECK", "30"))   # minutes between re-checks
SEED = os.environ.get("SOURCE", "")                # optional starting channel(s)

channels = {}          # name -> last processed message id
sent = 0
wake = None            # asyncio.Event, created inside run()


def norm(x):
    x = x.strip().lower()
    x = re.sub(r"^(https?://)?(t\.me/|telegram\.me/)", "", x)
    return x.lstrip("@").split("/")[0]


def fname(d):
    return next((a.file_name for a in d.attributes if hasattr(a, "file_name")), "") or ""


def is_flac(m):
    d = m.document
    return bool(d) and (d.mime_type in ("audio/flac", "audio/x-flac")
                        or fname(d).lower().endswith(".flac"))


def keys(m):
    d = m.document
    return {("id", d.id), ("ns", fname(d).lower(), d.size)}


def apply_cmd(text):
    """Apply /add or /remove; returns (action, names)."""
    parts = text.split()
    if not parts:
        return None, []
    cmd = parts[0].lower().split("@")[0]
    names = [norm(p) for p in parts[1:] if norm(p)]
    if cmd == "/add":
        for n in names:
            channels.setdefault(n, 0)
        return "add", names
    if cmd == "/remove":
        for n in names:
            channels.pop(n, None)
        return "remove", names
    return None, []


async def run():
    global sent, wake
    wake = asyncio.Event()
    c = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
    await c.start()
    await c.get_dialogs()
    dst = await c.get_entity(DST)

    for n in SEED.split():
        channels.setdefault(norm(n), 0)
    async for m in c.iter_messages("me", reverse=True):      # rebuild channel list
        if m.raw_text and m.raw_text.startswith("/"):
            apply_cmd(m.raw_text.strip())

    seen = set()
    async for m in c.iter_messages(dst):
        if is_flac(m):
            seen |= keys(m)
    print("channels:", list(channels), "| already in destination:", len(seen), flush=True)

    @c.on(events.NewMessage(chats="me"))
    async def on_cmd(e):
        t = (e.raw_text or "").strip()
        if not t.startswith("/"):
            return
        if t.split()[0].lower() in ("/list", "/status"):
            lst = "\n".join(f"• @{n}" for n in channels) or "(none)"
            extra = f"\nSent this session: {sent}" if t.lower().startswith("/status") else ""
            await e.reply(f"Channels:\n{lst}{extra}")
            return
        action, names = apply_cmd(t)
        if action == "add":
            ok = []
            for n in names:
                try:
                    await c.get_entity(n)
                    ok.append(n)
                except Exception:
                    channels.pop(n, None)
            bad = set(names) - set(ok)
            msg = f"Added: {', '.join('@' + n for n in ok) or 'none'}"
            if bad:
                msg += f"\nCould not find: {', '.join(bad)}"
            await e.reply(msg)
            wake.set()
        elif action == "remove":
            await e.reply(f"Removed: {', '.join('@' + n for n in names)}")
        else:
            await e.reply("Commands: /add @ch, /remove @ch, /list, /status")

    while True:
        for name in list(channels):
            try:
                src = await c.get_entity(name)
                newlast = channels.get(name, 0)
                async for m in c.iter_messages(src, reverse=True, min_id=newlast):
                    if name not in channels:                  # removed mid-run
                        break
                    newlast = max(newlast, m.id)
                    if not is_flac(m) or (keys(m) & seen):
                        continue
                    while True:
                        try:
                            await c.send_message(dst, m)
                            break
                        except FloodWaitError as fw:
                            await asyncio.sleep(fw.seconds + 5)
                    seen |= keys(m)
                    sent += 1
                    await asyncio.sleep(DELAY)
                if name in channels:
                    channels[name] = newlast
                print("finished pass:", name, flush=True)
            except Exception as ex:
                print("error on", name, ex, flush=True)
        try:
            await asyncio.wait_for(wake.wait(), RECHECK * 60)
        except asyncio.TimeoutError:
            pass
        wake.clear()


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")

    def log_message(self, *a):
        pass


threading.Thread(target=lambda: asyncio.run(run()), daemon=True).start()
HTTPServer(("0.0.0.0", int(os.environ.get("PORT", 10000))), H).serve_forever()
