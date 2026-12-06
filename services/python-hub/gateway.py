"""Gateway HTTP/WebSocket (thư viện chuẩn asyncio). Chỉ điều phối: KHÔNG lưu/chuyển tiếp tin nhắn.

  GET  /                      giao diện Web (frontend/index.html)
  GET  /ws?token=..           WebSocket: nhận sự kiện realtime
  GET  /api/state             trạng thái + peer + unread
  GET  /api/history?peer=X
  GET  /api/stats
  POST /api/chat|leave|send|read|status|sendfile      (JSON)
  POST /api/upload?peer=X&name=F                      (raw body)
Xác thực: token phiên ngẫu nhiên (query ?token= hoặc header X-Token); chỉ bind 127.0.0.1 mặc định.
"""
import asyncio
import json
import os
import re
import uuid
from urllib.parse import parse_qs, urlparse

import ws

MAX_UPLOAD = 4 << 30


class HubError(Exception):
    def __init__(self, status, code, message=""):
        super().__init__(code)
        self.status, self.code, self.message = status, code, message


REASONS = {200: "OK", 101: "Switching Protocols", 400: "Bad Request", 401: "Unauthorized", 404: "Not Found",
           409: "Conflict", 413: "Payload Too Large", 500: "Internal Server Error", 503: "Service Unavailable"}


class Gateway:
    def __init__(self, hub, host, port, token, index_path):
        self.hub, self.host, self.port, self.token, self.index_path = hub, host, port, token, index_path

    async def run(self):
        server = await asyncio.start_server(self._handle, self.host, self.port, limit=1 << 20)
        print(f"[gateway] http://{self.host}:{self.port}/?token={self.token}", flush=True)
        async with server:
            await server.serve_forever()

    # ── HTTP ────────────────────────────────────────────────────────────────
    async def _handle(self, reader, writer):
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 15)
            lines = head.decode("latin1").split("\r\n")
            method, target, _ = lines[0].split(" ", 2)
            headers = {}
            for ln in lines[1:]:
                if ":" in ln:
                    k, v = ln.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            u = urlparse(target)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if u.path == "/ws" and headers.get("upgrade", "").lower() == "websocket":
                await self._websocket(reader, writer, headers, q)
            else:
                await self._route(reader, writer, method, u.path, q, headers)
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError, ValueError):
            pass
        except Exception as e:  # noqa
            print("[gateway] error:", repr(e), flush=True)
        finally:
            try:
                writer.close()
            except Exception:
                pass

    def _authed(self, q, headers):
        return (q.get("token") or headers.get("x-token")) == self.token

    async def _respond(self, writer, status, body, ctype="application/json"):
        if not isinstance(body, (bytes, bytearray)):
            body = json.dumps(body, ensure_ascii=False).encode()
        head = (f"HTTP/1.1 {status} {REASONS.get(status, 'OK')}\r\nContent-Type: {ctype}; charset=utf-8\r\n"
                f"Content-Length: {len(body)}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n")
        writer.write(head.encode() + body)
        await writer.drain()

    async def _route(self, reader, writer, method, path, q, headers):
        if method == "GET" and path in ("/", "/index.html"):
            with open(self.index_path, "rb") as f:
                return await self._respond(writer, 200, f.read(), "text/html")
        if not path.startswith("/api/"):
            return await self._respond(writer, 404, {"ok": False, "error": "NOT_FOUND"})
        if not self._authed(q, headers):
            return await self._respond(writer, 401, {"ok": False, "error": "UNAUTHORIZED"})
        try:
            if path == "/api/upload" and method == "POST":
                res = await self._upload(reader, headers, q)
            else:
                body = {}
                n = int(headers.get("content-length", "0") or 0)
                if n > (1 << 20):
                    raise HubError(413, "PAYLOAD_TOO_LARGE")
                if n:
                    try:
                        body = json.loads(await reader.readexactly(n))
                    except ValueError:
                        raise HubError(400, "BAD_REQUEST", "invalid JSON")
                res = await self._api(method, path, q, body)
            await self._respond(writer, 200, res)
        except HubError as e:
            await self._respond(writer, e.status, {"ok": False, "error": e.code, "message": e.message})
        except ConnectionError as e:
            await self._respond(writer, 503, {"ok": False, "error": "SERVICE_UNAVAILABLE", "message": str(e)})

    async def _api(self, method, path, q, b):
        h = self.hub
        if method == "GET":
            if path == "/api/state":
                return await h.api_state()
            if path == "/api/history":
                return await h.api_history(q.get("peer", ""))
            if path == "/api/stats":
                return await h.api_stats()
        elif method == "POST":
            if path == "/api/chat":
                return await h.api_chat(b.get("peer", ""))
            if path == "/api/leave":
                return await h.api_leave(b.get("peer", ""))
            if path == "/api/send":
                return await h.api_send(b.get("peer", ""), b.get("content", ""))
            if path == "/api/read":
                return await h.api_read(b.get("peer", ""))
            if path == "/api/status":
                return await h.api_status(b.get("status", ""))
            if path == "/api/sendfile":
                return await h.api_sendfile(b.get("peer", ""), b.get("path", ""))
        raise HubError(404, "NOT_FOUND")

    async def _upload(self, reader, headers, q):
        peer = q.get("peer", "")
        name = re.sub(r"[^\w.\- ()\[\]]", "_", os.path.basename(q.get("name", "file.bin"))) or "file.bin"
        size = int(headers.get("content-length", "0") or 0)
        if size <= 0 or size > MAX_UPLOAD:
            raise HubError(413, "PAYLOAD_TOO_LARGE")
        self.hub.require_peer(peer)
        tid = "t-" + uuid.uuid4().hex[:8]
        folder = os.path.join(self.hub.uploads_dir, tid)
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, name)
        left = size
        with open(path, "wb") as f:
            while left > 0:
                chunk = await reader.read(min(1 << 16, left))
                if not chunk:
                    raise ConnectionError("upload interrupted")
                f.write(chunk)
                left -= len(chunk)
        return await self.hub.api_sendfile(peer, path, tid)

    # ── WebSocket ───────────────────────────────────────────────────────────
    async def _websocket(self, reader, writer, headers, q):
        if not self._authed(q, headers) or "sec-websocket-key" not in headers:
            return await self._respond(writer, 401, {"ok": False, "error": "UNAUTHORIZED"})
        writer.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                      f"Sec-WebSocket-Accept: {ws.accept_key(headers['sec-websocket-key'])}\r\n\r\n").encode())
        await writer.drain()
        queue = self.hub.subscribe()
        queue.put_nowait({"event": "HELLO", "state": await self.hub.api_state()})

        async def pump():
            while True:
                ev = await queue.get()
                writer.write(ws.encode_frame(ws.OP_TEXT, json.dumps(ev, ensure_ascii=False).encode()))
                await writer.drain()

        task = asyncio.ensure_future(pump())
        try:
            while True:
                op, data = await ws.read_frame_async(reader)
                if op == ws.OP_CLOSE:
                    break
                if op == ws.OP_PING:
                    writer.write(ws.encode_frame(ws.OP_PONG, data))
        except (asyncio.IncompleteReadError, ConnectionError, ValueError):
            pass
        finally:
            task.cancel()
            self.hub.unsubscribe(queue)
