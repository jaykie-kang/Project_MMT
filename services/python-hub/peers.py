"""Danh sách peer + Failure Detector (ONLINE -> SUSPECTED -> OFFLINE)."""
import time
from dataclasses import dataclass, field

SUSPECT_AFTER = 6.0     # 2 chu kỳ 3s không nghe thấy gì
OFFLINE_AFTER = 10.0    # yêu cầu đề bài: 10 giây không nghe thấy -> xóa khỏi danh sách


@dataclass
class Peer:
    name: str
    ip: str
    port: int
    status: str = "online"          # trạng thái người dùng đặt: online | away
    state: str = "ONLINE"           # trạng thái failure detector
    last_udp: float = field(default_factory=time.monotonic)
    last_hb: float = 0.0
    order: int = 0

    def last_seen(self) -> float:
        return max(self.last_udp, self.last_hb)

    def to_json(self, connected: bool):
        return {"name": self.name, "ip": self.ip, "port": self.port, "status": self.status,
                "state": self.state, "connected": connected}


class PeerTable:
    def __init__(self):
        self.peers: dict[str, Peer] = {}
        self._counter = 0

    def update(self, name, ip, port, status):
        """Gọi khi nhận UDP HELLO. Trả về danh sách thay đổi: 'NEW','ADDR','STATUS','RECOVERED'."""
        changes = []
        p = self.peers.get(name)
        if p is None:
            self._counter += 1
            self.peers[name] = Peer(name, ip, port, status, order=self._counter)
            return ["NEW"]
        if (ip != p.ip and not ip.startswith("127.")) or port != p.port:
            if port != p.port or not p.ip or p.ip.startswith("127.") or not ip.startswith("127."):
                p.ip, p.port = ip, port
                changes.append("ADDR")
        if status != p.status:
            p.status = status
            changes.append("STATUS")
        if p.state != "ONLINE":
            changes.append("RECOVERED")
        p.last_udp = time.monotonic()
        p.state = "ONLINE"
        return changes

    def heartbeat(self, name):
        p = self.peers.get(name)
        if p:
            p.last_hb = time.monotonic()
            p.state = "ONLINE"

    def sweep(self):
        """Failure detector: trả về [(event, peer)] với event 'SUSPECTED' | 'OFFLINE'."""
        now, events = time.monotonic(), []
        for name in list(self.peers):
            p = self.peers[name]
            age = now - p.last_seen()
            if age >= OFFLINE_AFTER:
                events.append(("OFFLINE", p))
                del self.peers[name]
            elif age >= SUSPECT_AFTER and p.state == "ONLINE":
                p.state = "SUSPECTED"
                events.append(("SUSPECTED", p))
        return events

    def ordered(self):
        return sorted(self.peers.values(), key=lambda p: p.order)
