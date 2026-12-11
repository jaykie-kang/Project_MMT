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
    addrs: dict = field(default_factory=dict)   # mọi IP đã nghe HELLO từ peer -> lúc nghe gần nhất
    pinned: bool = False                        # ip hiện tại đã kết nối TCP thành công -> giữ nguyên

    def last_seen(self) -> float:
        return max(self.last_udp, self.last_hb)

    def to_json(self, connected: bool):
        return {"name": self.name, "ip": self.ip, "port": self.port, "status": self.status,
                "state": self.state, "connected": connected, "ips": sorted(self.addrs)}


class PeerTable:
    def __init__(self):
        self.peers: dict[str, Peer] = {}
        self._counter = 0

    def update(self, name, ip, port, status):
        """Gọi khi nhận UDP HELLO. Trả về danh sách thay đổi: 'NEW','ADDR','STATUS','RECOVERED'.

        Một peer có thể gửi HELLO qua nhiều card (LAN, Wi-Fi, Radmin/ZeroTier, vEthernet WSL/Hyper-V...), nên
        ta nhận được nó từ nhiều IP. Giữ tất cả làm ứng viên, KHÔNG nhảy qua lại theo gói mới nhất: chỉ đổi IP
        khi IP đang dùng không còn nghe thấy, hoặc khi kết nối tới IP đó thất bại (next_addr)."""
        now = time.monotonic()
        changes = []
        p = self.peers.get(name)
        if p is None:
            self._counter += 1
            self.peers[name] = Peer(name, ip, port, status, order=self._counter, addrs={ip: now})
            return ["NEW"]
        p.addrs[ip] = now
        for old in [a for a, t in p.addrs.items() if now - t > OFFLINE_AFTER]:
            del p.addrs[old]
        if port != p.port:                                   # node khởi động lại với cổng khác
            p.port, p.ip, p.pinned = port, ip, False
            changes.append("ADDR")
        elif ip != p.ip and not p.pinned:
            cur_alive = p.ip in p.addrs and not p.ip.startswith("127.")
            if not cur_alive or (p.ip.startswith("127.") and not ip.startswith("127.")):
                p.ip = ip                                    # IP cũ không còn nghe thấy / thay loopback bằng IP thật
                changes.append("ADDR")
        if status != p.status:
            p.status = status
            changes.append("STATUS")
        if p.state != "ONLINE":
            changes.append("RECOVERED")
        p.last_udp = now
        p.state = "ONLINE"
        return changes

    def next_addr(self, name):
        """Kết nối tới IP hiện tại thất bại: chuyển sang IP ứng viên kế tiếp (nếu có). Trả về IP mới hoặc None."""
        p = self.peers.get(name)
        if not p:
            return None
        cands = [a for a in p.addrs if not a.startswith("127.")] or list(p.addrs)
        if len(cands) < 2 and p.ip in cands:
            return None
        k = (cands.index(p.ip) + 1) % len(cands) if p.ip in cands else 0
        p.ip, p.pinned = cands[k], False
        return p.ip

    def pin(self, name, ip=None):
        """Kết nối TCP thành công: giữ IP này (ip=None -> IP hiện tại)."""
        p = self.peers.get(name)
        if p:
            if ip:
                p.ip = ip
            p.pinned = True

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
