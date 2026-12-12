import os, re, asyncio, threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from telethon import TelegramClient, events
from telethon.sessions import StringSession
from telethon.errors import FloodWaitError, AuthKeyDuplicatedError
from telethon.errors.common import TypeNotFoundError
from telethon.tl.functions.messages import ImportChatInviteRequest, CheckChatInviteRequest
from telethon.tl.types import ChatInviteAlready

API_ID = int(os.environ["API_ID"]); API_HASH = os.environ["API_HASH"]
SESSION = os.environ["SESSION"]
DST = int(os.environ["DEST"])                      # private channel id, e.g. -100123...
DELAY = float(os.environ.get("DELAY", "4"))        # seconds between sends
RECHECK = float(os.environ.get("RECHECK", "30"))   # minutes between re-checks
SEED = os.environ.get("SOURCE", "")                # optional starting channel(s)
CHUNK = 100                                        # message ids fetched per request
STARTUP_WAIT = float(os.environ.get("STARTUP_WAIT", "75"))  # lets the old instance stop first

channels = {}          # name -> last processed message id
titles = {}            # name -> channel title (for display)
skipped = {}           # name -> ids Telethon could not read yet (retried every pass)
seen = set()           # keys of FLAC files already in the destination
sent = 0
wake = None            # asyncio.Event, created inside run()
client = None


def norm(x):
    """@username, t.me links, invite links, post links of private channels,
    numeric ids (-100...) or a small list number (returned as 'idx:N')."""
    x = x.strip()
    m = re.match(r"^(?:https?://)?(?:t|telegram)\.me/(?:joinchat/|\+)([A-Za-z0-9_-]+)", x, re.I)
    if m:
        return "+" + m.group(1)
    m = re.match(r"^(?:https?://)?(?:t|telegram)\.me/c/(\d+)", x, re.I)
    if m:
        return "-100" + m.group(1)
    if re.fullmatch(r"\d{1,5}", x):
        return "idx:" + x
    x = re.sub(r"^(https?://)?(t\.me/|telegram\.me/)", "", x, flags=re.I)
    x = x.lstrip("@").split("/")[0]
    return x if re.fullmatch(r"-?\d{6,}", x) else x.lower()


def label(n):
    if n in titles:
        return titles[n]
    return n if (n.startswith("+") or re.fullmatch(r"-?\d+", n)) else "@" + n


async def resolve(name):
    c = client
    if name.startswith("+"):                       # private invite link
        h = name[1:]
        info = await c(CheckChatInviteRequest(h))
        if isinstance(info, ChatInviteAlready):
            ent = info.chat
        else:
            ent = (await c(ImportChatInviteRequest(h))).chats[0]
    elif re.fullmatch(r"-?\d+", name):             # numeric id (you must be a member)
        try:
            ent = await c.get_entity(int(name))
        except ValueError:
            await c.get_dialogs()
            ent = await c.get_entity(int(name))
    else:                                          # public username
        ent = await c.get_entity(name)
    titles[name] = getattr(ent, "title", name)
    return ent


def fname(d):
    return next((a.file_name for a in d.attributes if hasattr(a, "file_name")), "") or ""


def is_flac(m):
    d = m.document
    return bool(d) and (d.mime_type in ("audio/flac", "audio/x-flac")
                        or fname(d).lower().endswith(".flac"))


def keys(m):
    d = m.document
    return {("id", d.id), ("ns", fname(d).lower(), d.size)}


# ---- reading messages in a way that survives Telegram layer changes -------------------
# If Telegram sends a message type this Telethon version doesn't know, the whole batch
# fails with TypeNotFoundError. We fetch by id, and on failure split the batch in halves
# until the unreadable message is isolated; it is skipped now and retried on later passes.

async def fetch(src, ids):
    while True:
        try:
            res = await client.get_messages(src, ids=ids)
            return [m for m in res if m], []
        except FloodWaitError as fw:
            await asyncio.sleep(fw.seconds + 5)
        except TypeNotFoundError:
            if len(ids) == 1:
                return [], list(ids)
            h = len(ids) // 2
            a, ba = await fetch(src, ids[:h])
            b, bb = await fetch(src, ids[h:])
            return a + b, ba + bb


async def top_id(src):
    for off in range(6):
        try:
            ms = await client.get_messages(src, limit=1, add_offset=off)
            return (ms[0].id + off) if ms else 0
        except TypeNotFoundError:
            continue
    raise RuntimeError("could not read the newest messages of this channel")


async def scan(src, name, start=0):
    """Yield readable messages with id > start, oldest first. Records unreadable ids."""
    top = await top_id(src)
    i = start + 1
    while i <= top:
        ids = list(range(i, min(i + CHUNK, top + 1)))
        ms, bad = await fetch(src, ids)
        if bad and name:
            skipped.setdefault(name, set()).update(bad)
        for m in ms:
            yield m
        i += CHUNK
        await asyncio.sleep(0.3)
    scan.last_top = top


async def handle(m):
    """Copy one message if it is a new FLAC file."""
    global sent
    if not is_flac(m) or (keys(m) & seen):
        return
    while True:
        try:
            await client.send_message(dst_entity, m)
            break
        except FloodWaitError as fw:
            await asyncio.sleep(fw.seconds + 5)
    seen.update(keys(m))
    sent += 1
    await asyncio.sleep(DELAY)


dst_entity = None


def apply_cmd(text):
    """Replay helper: apply /add or /remove (list numbers are ignored here)."""
    parts = text.split()
    if not parts:
        return
    cmd = parts[0].lower().split("@")[0]
    names = [norm(p) for p in parts[1:] if norm(p) and not norm(p).startswith("idx:")]
    if cmd == "/add":
        for n in names:
            channels.setdefault(n, 0)
    elif cmd == "/remove":
        for n in names:
            channels.pop(n, None)


def expand(names, table):
    """Turn 'idx:N' tokens into real names using the last shown list."""
    out, bad, converted = [], [], []
    for n in names:
        if n.startswith("idx:"):
            i = int(n[4:])
            if 1 <= i <= len(table):
                out.append(table[i - 1]); converted.append(table[i - 1])
            else:
                bad.append(str(i))
        else:
            out.append(n)
    return out, bad, converted


async def reply_long(e, text):
    chunk = ""
    for line in text.split("\n"):
        if len(chunk) + len(line) > 3500:
            await e.reply(chunk); chunk = ""
        chunk += line + "\n"
    if chunk.strip():
        await e.reply(chunk)


async def run():
    global sent, wake, client, dst_entity
    wake = asyncio.Event()
    # During a Render deploy the old and new instance overlap for a short time. Two instances
    # using the same Telegram session at once permanently kills the session, so wait first.
    await asyncio.sleep(STARTUP_WAIT)
    c = client = TelegramClient(StringSession(SESSION), API_ID, API_HASH)
    try:
        await c.start()
    except AuthKeyDuplicatedError:
        print('SESSION DEAD: it was used by two places at once. Generate a new session string.', flush=True)
        return
    await c.get_dialogs()
    dst_entity = dst = await c.get_entity(DST)

    for n in SEED.split():
        channels.setdefault(norm(n), 0)
    async for m in c.iter_messages("me", reverse=True):      # rebuild channel list
        if m.raw_text and m.raw_text.startswith("/"):
            apply_cmd(m.raw_text.strip())

    async for m in scan(dst, None):                          # what is already copied
        if is_flac(m):
            seen.update(keys(m))
    print("channels:", list(channels), "| already in destination:", len(seen), flush=True)

    pick, srclist, pending = [], [], set()

    async def record(cmd, names):
        # saves a replayable command (real channel id) so the list survives restarts
        for n in names:
            t = f"{cmd} {n}"
            pending.add(t)
            await c.send_message("me", t)

    @c.on(events.NewMessage(chats="me"))
    async def on_cmd(e):
        t = (e.raw_text or "").strip()
        if not t.startswith("/"):
            return
        if t in pending:                       # our own record message
            pending.discard(t); return
        parts = t.split()
        word = parts[0].lower().split("@")[0]
        raw = [norm(p) for p in parts[1:] if norm(p)]

        if word == "/channels":
            pick.clear(); rows = []
            async for d in c.iter_dialogs():
                if d.is_channel and getattr(d.entity, "broadcast", False) and d.id != DST:
                    pick.append(str(d.id)); titles[str(d.id)] = d.name
                    mark = "  ✅" if str(d.id) in channels else ""
                    rows.append(f"{len(pick)}. {d.name}{mark}")
            if not rows:
                await e.reply("No channels found. Join the channel in Telegram first.")
                return
            await reply_long(e, "Your channels (✅ = already copying):\n" + "\n".join(rows)
                             + "\n\nChoose with: /add 3   or   /add 1 4 7")
        elif word in ("/list", "/status"):
            srclist[:] = list(channels)
            rows = [f"{i}. {label(n)}" for i, n in enumerate(srclist, 1)] or ["(none)"]
            extra = ""
            if word == "/status":
                bad = sum(len(v) for v in skipped.values())
                extra = f"\n\nSent this session: {sent}\nUnreadable messages waiting for retry: {bad}"
            await reply_long(e, "Copying from:\n" + "\n".join(rows) + extra)
        elif word == "/add":
            names, bad, conv = expand(raw, pick)
            if raw and not pick and any(n.startswith("idx:") for n in raw):
                await e.reply("Send /channels first, then /add <number>."); return
            lines, done = [], []
            for n in names:
                channels.setdefault(n, 0)
                try:
                    await resolve(n)
                    lines.append(f"Added: {label(n)}"); done.append(n)
                except Exception as ex:
                    channels.pop(n, None)
                    lines.append(f"Could not add {label(n)}: {type(ex).__name__}")
            lines += [f"No channel number {b} in the list" for b in bad]
            await record("/add", [n for n in conv if n in done])
            await e.reply("\n".join(lines) or "Usage: /channels, then /add <number>")
            wake.set()
        elif word == "/remove":
            names, bad, conv = expand(raw, srclist)
            for n in names:
                channels.pop(n, None)
                skipped.pop(n, None)
            await record("/remove", conv)
            await e.reply("Removed: " + (", ".join(label(n) for n in names) or "nothing"))
        else:
            await e.reply("Commands:\n/channels - show channels you joined\n/add <number or link>\n"
                          "/list - channels being copied\n/remove <number>\n/status")

    while True:
        for name in list(channels):
            try:
                src = await resolve(name)
                # 1) retry messages that were unreadable on earlier passes
                old = sorted(skipped.get(name, ()))
                for k in range(0, len(old), CHUNK):
                    ms, bad = await fetch(src, old[k:k + CHUNK])
                    skipped[name] = (skipped.get(name, set()) - set(old[k:k + CHUNK])) | set(bad)
                    for m in ms:
                        await handle(m)
                # 2) read everything new since the last pass
                start = channels.get(name, 0)
                scan.last_top = start
                async for m in scan(src, name, start):
                    if name not in channels:                  # removed mid-run
                        break
                    await handle(m)
                if name in channels:
                    channels[name] = max(start, scan.last_top)
                print("finished pass:", label(name),
                      "| unreadable:", len(skipped.get(name, ())), flush=True)
            except Exception as ex:
                print("error on", label(name), type(ex).__name__, ex, flush=True)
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
