#!/usr/bin/env python3
"""Relay shim v3: reliable byte-stream tunnel over Supabase Realtime broadcast.

Same roles/CLI as shim2, but broadcast is treated as an unreliable datagram
transport underneath a small reliable layer:
- sender coalesces bytes (flush every 50 ms or per 16 KB chunk) to keep the
  broadcast message rate low,
- every chunk carries a per-session sequence number,
- receiver ACKs every chunk and delivers bytes strictly in order,
- sender retransmits unacked chunks every 700 ms until acked (incl. FIN).

--role browser : ws server for local GOST client (listen port), per conn = session
--role device  : per session, ws client to local GOST server (--gost-url)
Only the sandbox side (browser) listens; the device side (Termux) only
makes outbound connections.
"""
import argparse, asyncio, base64, json, time, uuid
from websockets.asyncio.client import connect as ws_connect
from websockets.asyncio.server import serve as ws_serve

CHUNK = 16384
FLUSH_S = 0.05
RESEND_S = 0.7

ap = argparse.ArgumentParser()
ap.add_argument("--role", choices=["browser", "device"], required=True)
ap.add_argument("--ref", required=True, help="Supabase project ref (<ref>.supabase.co)")
ap.add_argument("--apikey", required=True)
ap.add_argument("--room", required=True)
ap.add_argument("--port", type=int, default=18091, help="browser role: listen port")
ap.add_argument("--gost-url", default="ws://127.0.0.1:8080/ws", help="device role: local GOST ws URL")
args = ap.parse_args()

TOPIC = f"relay-{args.room}"
RT_URL = f"wss://{args.ref}.supabase.co/realtime/v1/websocket?apikey={args.apikey}&vsn=1.0.0"
MYDIR = args.role

class Realtime:
    def __init__(self):
        self.ws = None
        self.ref = 0
        self.send_lock = asyncio.Lock()

    async def connect(self):
        # faster ping/pong so a half-open (stale) realtime socket is
        # detected and reconnected within ~20s instead of hanging forever
        self.ws = await ws_connect(RT_URL, max_size=None, ping_interval=10, ping_timeout=10)
        self.ref += 1
        join = {
            "topic": f"realtime:{TOPIC}",
            "event": "phx_join",
            "payload": {"config": {"broadcast": {"ack": False, "self": False},
                                   "presence": {"key": ""}, "postgres_changes": []},
                        "access_token": args.apikey},
            "ref": str(self.ref),
            "join_ref": str(self.ref),
        }
        await self.ws.send(json.dumps(join))
        while True:
            msg = json.loads(await self.ws.recv())
            if msg.get("event") == "phx_reply" and msg.get("ref") == str(self.ref):
                status = msg.get("payload", {}).get("status")
                print(f"[rt] join reply status={status}", flush=True)
                if status != "ok":
                    raise RuntimeError(f"join failed: {msg}")
                break
        asyncio.create_task(self._heartbeat())
        print("[rt] connected + joined", TOPIC, flush=True)

    async def _heartbeat(self):
        ws = self.ws
        while self.ws is ws and ws is not None:
            await asyncio.sleep(15)
            try:
                self.ref += 1
                await ws.send(json.dumps(
                    {"topic": "phoenix", "event": "heartbeat", "payload": {}, "ref": str(self.ref)}))
            except Exception:
                return

    async def broadcast(self, payload):
        if self.ws is None:
            return
        self.ref += 1
        frame = {"topic": f"realtime:{TOPIC}", "event": "broadcast",
                 "payload": {"type": "broadcast", "event": "relay-data", "payload": payload},
                 "ref": str(self.ref), "join_ref": "1"}
        try:
            async with self.send_lock:
                await self.ws.send(json.dumps(frame))
        except Exception:
            pass

    async def recv_loop(self, on_payload):
        async for raw in self.ws:
            try:
                msg = json.loads(raw)
            except Exception:
                continue
            if msg.get("event") == "broadcast":
                p = msg.get("payload", {}).get("payload", {})
                if isinstance(p, dict) and "session" in p:
                    await on_payload(p)

RT = Realtime()

class Sender:
    """Coalesce -> sequence -> broadcast; retransmit until acked."""
    def __init__(self, session):
        self.session = session
        self.buf = bytearray()
        self.next_seq = 0
        self.unacked = {}  # seq -> [payload_dict, last_send_ts]
        self.fin_sent = False
        self.done = asyncio.Event()
        self.tasks = [asyncio.create_task(self._flush_loop()),
                      asyncio.create_task(self._resend_loop())]

    async def feed(self, data: bytes):
        self.buf.extend(data)
        while len(self.buf) >= CHUNK:
            await self._emit(bytes(self.buf[:CHUNK]))
            del self.buf[:CHUNK]

    async def _emit(self, data: bytes, fin=False):
        seq = self.next_seq
        self.next_seq += 1
        p = {"session": self.session, "dir": MYDIR, "seq": seq}
        if fin:
            p["fin"] = True
        else:
            p["data"] = base64.b64encode(data).decode()
        self.unacked[seq] = [p, time.monotonic()]
        await RT.broadcast(p)
        if fin:
            self.fin_sent = True

    async def _flush_loop(self):
        while not self.done.is_set():
            await asyncio.sleep(FLUSH_S)
            if self.buf:
                chunk = bytes(self.buf)
                self.buf.clear()
                for i in range(0, len(chunk), CHUNK):
                    await self._emit(chunk[i:i + CHUNK])

    async def _resend_loop(self):
        while not self.done.is_set():
            await asyncio.sleep(RESEND_S)
            now = time.monotonic()
            for seq, (p, ts) in list(self.unacked.items()):
                if now - ts >= RESEND_S:
                    self.unacked[seq][1] = now
                    await RT.broadcast(p)

    def ack(self, seq):
        self.unacked.pop(seq, None)
        if self.fin_sent and not self.unacked:
            self.done.set()
            for t in self.tasks:
                t.cancel()

    async def close(self):
        if self.buf:
            chunk = bytes(self.buf)
            self.buf.clear()
            for i in range(0, len(chunk), CHUNK):
                await self._emit(chunk[i:i + CHUNK])
        if not self.fin_sent:
            await self._emit(b"", fin=True)

class Receiver:
    """Buffer out-of-order chunks, deliver in order, ack everything."""
    def __init__(self, session, deliver, on_end):
        self.session = session
        self.deliver = deliver      # async fn(bytes)
        self.on_end = on_end        # async fn()
        self.expect = 0
        self.pending = {}           # seq -> (data|None, fin)
        self.ended = False

    async def on_chunk(self, p):
        seq = p.get("seq")
        if seq is None:
            return
        await RT.broadcast({"session": self.session, "ack": seq})
        if seq < self.expect or seq in self.pending:
            return
        fin = bool(p.get("fin"))
        data = b"" if fin else base64.b64decode(p.get("data", ""))
        self.pending[seq] = (data, fin)
        while self.expect in self.pending:
            d, f = self.pending.pop(self.expect)
            self.expect += 1
            if d:
                await self.deliver(d)
            if f and not self.ended:
                self.ended = True
                await self.on_end()

class Session:
    def __init__(self, sid, local_send, local_close):
        self.sid = sid
        self.sender = Sender(sid)
        self._local_send = local_send
        self._local_close = local_close
        self.receiver = Receiver(sid, self._deliver, self._on_end)

    async def _deliver(self, data):
        await self._local_send(data)

    async def _on_end(self):
        try:
            await self._local_close()
        except Exception:
            pass

# ---------- browser role ----------
browser_sessions = {}

async def handle_gost_client(local_ws):
    sid = uuid.uuid4().hex
    sess = Session(sid, local_ws.send,
                   local_ws.close)
    browser_sessions[sid] = sess
    print(f"[browser] gost client connected session={sid[:8]}", flush=True)
    try:
        async for msg in local_ws:
            if isinstance(msg, str):
                msg = msg.encode()
            await sess.sender.feed(msg)
    except Exception as e:
        print(f"[browser] session {sid[:8]} local error: {e}", flush=True)
    finally:
        await sess.sender.close()
        asyncio.create_task(_reap(browser_sessions, sid, sess))

async def _reap(registry, sid, sess):
    # keep session registered until FIN is acked so acks keep working;
    # after timeout, stop retransmissions and unregister
    try:
        await asyncio.wait_for(sess.sender.done.wait(), timeout=20)
    except asyncio.TimeoutError:
        pass
    sess.sender.done.set()
    for t in sess.sender.tasks:
        t.cancel()
    registry.pop(sid, None)

async def on_payload_browser(p):
    sid = p["session"]
    if "ack" in p:
        sess = browser_sessions.get(sid)
        if sess:
            sess.sender.ack(p["ack"])
        return
    if p.get("dir") != "device":
        return
    sess = browser_sessions.get(sid)
    if sess:
        await sess.receiver.on_chunk(p)

# ---------- device role ----------
device_sessions = {}

async def ensure_device_session(sid):
    if sid in device_sessions:
        return device_sessions[sid]
    gost_ws = await ws_connect(args.gost_url, max_size=None)
    async def _send(data):
        await gost_ws.send(data)
    async def _close():
        try: await gost_ws.close()
        except Exception: pass
    sess = Session(sid, _send, _close)
    device_sessions[sid] = sess
    print(f"[device] session {sid[:8]} gost connected", flush=True)

    async def reader():
        try:
            async for msg in gost_ws:
                if isinstance(msg, str):
                    msg = msg.encode()
                await sess.sender.feed(msg)
        except Exception:
            pass
        finally:
            await sess.sender.close()
            asyncio.create_task(_reap(device_sessions, sid, sess))
    asyncio.create_task(reader())
    return sess

async def on_payload_device(p):
    sid = p["session"]
    if "ack" in p:
        sess = device_sessions.get(sid)
        if sess:
            sess.sender.ack(p["ack"])
        return
    if p.get("dir") != "browser":
        return
    sess = await ensure_device_session(sid)
    await sess.receiver.on_chunk(p)

async def main():
    handler = on_payload_browser if args.role == "browser" else on_payload_device
    if args.role == "browser":
        async with ws_serve(handle_gost_client, "127.0.0.1", args.port, max_size=None):
            print(f"[browser] ws listen 127.0.0.1:{args.port}", flush=True)
            while True:
                try:
                    await RT.connect()
                    await RT.recv_loop(handler)
                except Exception as e:
                    print(f"[rt] disconnected ({e}), retry in 3s", flush=True)
                    RT.ws = None
                    await asyncio.sleep(3)
    else:
        while True:
            try:
                await RT.connect()
                await RT.recv_loop(handler)
            except Exception as e:
                print(f"[rt] disconnected ({e}), retry in 3s", flush=True)
                RT.ws = None
                await asyncio.sleep(3)

asyncio.run(main())
