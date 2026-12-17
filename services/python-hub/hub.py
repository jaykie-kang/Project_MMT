"""Python Service: Gateway + Peer Discovery (UDP) + Failure Detector + Retry Scheduler.

Giao tiếp nội bộ:
  C++ Transport  : 127.0.0.1:<ctrl-port>  (JSON lines) - PEER_UPSERT / CONNECT / SEND_FILE ...
  Java Messaging : 127.0.0.1:<java-port>  (JSON lines) - SEND_MESSAGE / GET_HISTORY ...
"""
import argparse
import asyncio
import os
import secrets
import time
import uuid

from clients import LineClient
from discovery import Discovery
from gateway import Gateway, HubError
from peers import PeerTable
from retry import RetryScheduler


class Hub:
    def __init__(self, a):
        self.a = a
        self.name = a.name
        self.status = a.status
        self.peers = PeerTable()
        self.connected: set[str] = set()
        self.wanted: set[str] = set()                    # peer cần giữ kết nối TCP (đang chat / có tin pending)
        self.retry = RetryScheduler(a.retry_strategy)
        self.subs: list[asyncio.Queue] = []
        self.data_dir = os.path.abspath(os.path.join(a.data_dir, self.name))
        self.uploads_dir = os.path.join(self.data_dir, "uploads")
        os.makedirs(self.uploads_dir, exist_ok=True)
        self.token = a.token or secrets.token_urlsafe(12)
        with open(os.path.join(self.data_dir, "gateway.token"), "w") as f:
            f.write(f"{self.token}\n{a.http_port}\n")
        self.cpp = LineClient("cpp", "127.0.0.1", a.ctrl_port, self.on_cpp, self.on_cpp_connect)
        self.java = LineClient("java", "127.0.0.1", a.java_port, self.on_java, self.on_java_connect)
        self.disc = Discovery(self.name, a.tcp_port, lambda: self.status, self.on_hello, a.udp_port,
                              [x.strip() for x in a.bcast.split(",") if x.strip()],
                              peer_ips=lambda: [p.ip for p in self.peers.peers.values()])
        self.gateway = Gateway(self, a.http_host, a.http_port, self.token,
                               os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "frontend", "index.html"))

    # ── pub/sub tới WebSocket ───────────────────────────────────────────────
    def subscribe(self):
        q = asyncio.Queue(maxsize=1000)
        self.subs.append(q)
        return q

    def unsubscribe(self, q):
        if q in self.subs:
            self.subs.remove(q)

    def broadcast(self, ev):
        for q in self.subs:
            try:
                q.put_nowait(ev)
            except asyncio.QueueFull:
                pass

    def peers_json(self):
        return [p.to_json(p.name in self.connected) for p in self.peers.ordered()]

    def push_peers(self):
        self.broadcast({"event": "PEERS", "peers": self.peers_json()})

    def notice(self, text, level="info"):
        self.broadcast({"event": "NOTICE", "text": text, "level": level})

    # ── UDP discovery ───────────────────────────────────────────────────────
    def on_hello(self, name, ip, port, status):
        changes = self.peers.update(name, ip, port, status)
        if not changes:
            return
        if {"NEW", "ADDR"} & set(changes):
            self.cpp.send({"cmd": "PEER_UPSERT", "peer_id": name, "ip": ip, "port": port})
        if {"NEW", "RECOVERED"} & set(changes):
            self.notice(f"{name} ({ip}) đã online")
        elif "STATUS" in changes:
            self.notice(f"{name} chuyển sang {status}")
        self.push_peers()

    async def detector_loop(self):
        while True:
            await asyncio.sleep(1)
            events = self.peers.sweep()
            for ev, p in events:
                if ev == "OFFLINE":
                    self.notice(f"{p.name} đã offline", "warn")
                    self.cpp.send({"cmd": "PEER_REMOVE", "peer_id": p.name})
                else:
                    self.notice(f"{p.name} không phản hồi (SUSPECTED)", "warn")
            if events:
                self.push_peers()

    async def retry_loop(self):
        while True:
            await asyncio.sleep(0.5)
            targets = [p for p in self.wanted if p in self.peers.peers and p not in self.connected]
            for p in self.retry.due(targets):
                self.cpp.send({"cmd": "CONNECT", "peer_id": p})
            for p in list(self.retry.state):                # dọn state của peer không còn cần
                if p not in self.wanted or p in self.connected:
                    self.retry.reset(p)

    # ── sự kiện từ C++ ──────────────────────────────────────────────────────
    def on_cpp_connect(self):
        for p in self.peers.peers.values():
            self.cpp.send({"cmd": "PEER_UPSERT", "peer_id": p.name, "ip": p.ip, "port": p.port})

    def on_cpp(self, ev):
        t = ev.get("event", "")
        peer = ev.get("peer_id", "")
        if t == "STATE":
            self.connected = set(ev.get("connected", []))
            self.push_peers()
        elif t == "PEER_UP":
            if peer not in self.peers.peers and ev.get("ip") and ev.get("port"):
                # Peer tự kết nối TCP tới mình nhưng mình chưa nghe được UDP HELLO của họ (broadcast một chiều,
                # firewall...): ghi nhận luôn theo IP nguồn + cổng trong HELLO để hai bên đều thấy nhau.
                self.peers.update(peer, ev["ip"], int(ev["port"]), "online")
                self.cpp.send({"cmd": "PEER_UPSERT", "peer_id": peer, "ip": ev["ip"], "port": int(ev["port"])})
                self.notice(f"{peer} ({ev['ip']}) đã kết nối tới (qua TCP)")
            if not ev.get("incoming"):
                self.peers.pin(peer)                          # mình chủ động nối tới IP hiện tại và thành công
            self.connected.add(peer)
            self.peers.heartbeat(peer)
            self.retry.reset(peer)
            p = self.peers.peers.get(peer)
            self.broadcast({"event": "CONN", "peer_id": peer, "connected": True,
                            "ip": p.ip if p else "", "port": p.port if p else 0})
            self.push_peers()
        elif t == "PEER_DOWN":
            self.connected.discard(peer)
            if ev.get("reason") == "remote_left":
                asyncio.ensure_future(self._drop_wanted_unless_pending(peer))
            self.broadcast({"event": "CONN", "peer_id": peer, "connected": False, "reason": ev.get("reason", "")})
            self.push_peers()
        elif t == "HEARTBEAT":
            self.peers.heartbeat(peer)
        elif t.startswith("FILE_"):
            self.broadcast(ev)
        elif t == "CONNECT_FAILED":
            reason = ev.get("reason", "")
            if reason == "ALREADY_CONNECTING":                # lần nối trước vẫn đang chạy: không phải lỗi
                return
            if reason != "UNKNOWN_PEER" and peer not in self.connected:
                nip = self.peers.next_addr(peer)             # thử IP khác của cùng peer (card khác/VPN)
                p = self.peers.peers.get(peer)
                if nip and p:
                    self.cpp.send({"cmd": "PEER_UPSERT", "peer_id": peer, "ip": nip, "port": p.port})
                    reason += f" -> thử địa chỉ khác {nip}"
                    self.push_peers()
            self.broadcast({"event": "CONNECT_FAILED", "peer_id": peer, "reason": reason})

    async def _drop_wanted_unless_pending(self, peer):
        """Peer chủ động rời chat: không tự nối lại, trừ khi còn tin PENDING cần giao cho họ."""
        try:
            pending = (await self.java.request({"cmd": "PENDING_PEERS"})).get("peers", [])
        except Exception:
            pending = [peer]
        if peer not in pending:
            self.wanted.discard(peer)

    # ── sự kiện từ Java ─────────────────────────────────────────────────────
    def on_java_connect(self):
        async def recover():
            try:
                r = await self.java.request({"cmd": "PENDING_PEERS"})
                self.wanted.update(r.get("peers", []))      # khôi phục sau restart: tin chưa ACK -> giữ kết nối tới peer
            except Exception:
                pass
        asyncio.ensure_future(recover())

    def on_java(self, ev):
        if ev.get("event") in ("MESSAGE_RECEIVED", "MESSAGE_STATUS"):
            self.broadcast(ev)

    # ── API cho Gateway ─────────────────────────────────────────────────────
    def require_peer(self, name):
        if not name:
            raise HubError(400, "BAD_REQUEST", "thiếu tên peer")
        if name not in self.peers.peers:
            raise HubError(409, "USER_OFFLINE", f"{name} không online")

    async def api_state(self):
        unread = {}
        try:
            unread = (await self.java.request({"cmd": "GET_UNREAD"})).get("unread", {})
        except Exception:
            pass
        return {"ok": True, "me": {"name": self.name, "status": self.status, "tcp_port": self.a.tcp_port},
                "peers": self.peers_json(), "unread": unread,
                "services": {"cpp": self.cpp.connected, "java": self.java.connected}}

    async def api_status(self, status):
        if status not in ("online", "away"):
            raise HubError(400, "BAD_REQUEST", "status phải là online|away")
        self.status = status
        self.disc.announce()
        self.broadcast({"event": "ME", "me": {"name": self.name, "status": status}})
        return {"ok": True, "status": status}

    async def api_chat(self, peer):
        self.require_peer(peer)
        self.wanted.add(peer)
        if peer not in self.connected:
            self.cpp.send({"cmd": "CONNECT", "peer_id": peer})
        p = self.peers.peers[peer]
        return {"ok": True, "peer": p.to_json(peer in self.connected)}

    async def api_leave(self, peer):
        self.wanted.discard(peer)
        self.retry.reset(peer)
        self.cpp.send({"cmd": "DISCONNECT", "peer_id": peer})
        return {"ok": True}

    async def api_send(self, peer, content):
        if not peer or not isinstance(content, str) or not content.strip():
            raise HubError(400, "BAD_REQUEST", "thiếu peer hoặc nội dung")
        self.wanted.add(peer)                               # giữ/khôi phục kết nối; tin vẫn được lưu Outbox dù peer offline
        if peer in self.peers.peers and peer not in self.connected:
            self.cpp.send({"cmd": "CONNECT", "peer_id": peer})
        r = await self.java.request({"cmd": "SEND_MESSAGE", "receiver_id": peer, "content": content})
        r["peer_online"] = peer in self.peers.peers
        return r

    async def api_history(self, peer):
        return await self.java.request({"cmd": "GET_HISTORY", "peer_id": peer, "limit": 300})

    async def api_read(self, peer):
        return await self.java.request({"cmd": "MARK_READ", "peer_id": peer})

    async def api_sendfile(self, peer, path, tid=None):
        self.require_peer(peer)
        if not path or not os.path.isfile(path):
            raise HubError(404, "FILE_NOT_FOUND", f"không tìm thấy file: {path}")
        tid = tid or "t-" + uuid.uuid4().hex[:8]
        self.cpp.send({"cmd": "SEND_FILE", "peer_id": peer, "path": path, "transfer_id": tid})
        return {"ok": True, "transfer_id": tid, "file_name": os.path.basename(path), "size": os.path.getsize(path)}

    async def api_stats(self):
        j = {}
        try:
            j = await self.java.request({"cmd": "STATS"})
        except Exception:
            pass
        return {"ok": True, "java": j, "retry_attempts": self.retry.total_attempts,
                "peers": self.peers_json(), "connected": sorted(self.connected)}

    # ── chạy ────────────────────────────────────────────────────────────────
    async def run(self):
        await asyncio.gather(self.cpp.run(), self.java.run(), self.disc.run(), self.detector_loop(),
                             self.retry_loop(), self.gateway.run())


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="P2P Chat - Python hub (gateway + discovery + failure detector)")
    p.add_argument("--name", required=True)
    p.add_argument("--tcp-port", type=int, default=5000)
    p.add_argument("--ctrl-port", type=int, default=7001)
    p.add_argument("--java-port", type=int, default=7002)
    p.add_argument("--http-port", type=int, default=8080)
    p.add_argument("--http-host", default="127.0.0.1")
    p.add_argument("--udp-port", type=int, default=9999)
    p.add_argument("--bcast", default="", help="địa chỉ gửi HELLO bổ sung, cách nhau dấu phẩy: broadcast (192.168.1.255) hoặc IP máy kia (192.168.1.20)")
    p.add_argument("--status", choices=["online", "away"], default="online")
    p.add_argument("--data-dir", default="data")
    p.add_argument("--token", default="")
    p.add_argument("--retry-strategy", choices=["fixed", "exp", "exp_jitter"], default="exp_jitter")
    return p.parse_args(argv)


if __name__ == "__main__":
    try:
        asyncio.run(Hub(parse_args()).run())
    except KeyboardInterrupt:
        pass
