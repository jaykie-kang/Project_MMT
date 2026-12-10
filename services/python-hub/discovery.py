"""UDP Peer Discovery: broadcast 'HELLO|<name>|<tcp_port>|<status>' mỗi 3s trên UDP 9999 và lắng nghe."""
import asyncio
import socket

INTERVAL = 3.0
# Nhóm multicast phụ: macOS không chuyển gói broadcast 255.255.255.255/127.255.255.255 cho các
# instance khác trên CÙNG máy, nên khi demo nhiều node trên 1 máy Mac chúng không thấy nhau.
# Gửi thêm cùng gói HELLO tới nhóm này (TTL 1, bật loopback) để các node cùng máy nhận được.
LOCAL_GROUP = "239.255.99.99"


def make_udp_socket(port: int) -> socket.socket:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)      # nhiều instance trên cùng máy
    if hasattr(socket, "SO_REUSEPORT"):
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        except OSError:
            pass
    s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    s.bind(("", port))
    try:
        s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, socket.inet_aton(LOCAL_GROUP) + socket.inet_aton("0.0.0.0"))
        s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
    except OSError:
        pass                                          # không có multicast: vẫn dùng broadcast như cũ
    s.setblocking(False)
    return s


def parse_hello(data: bytes):
    """-> (name, tcp_port, status) hoặc None nếu gói không hợp lệ."""
    try:
        parts = data.decode("utf-8").strip().split("|")
        if len(parts) != 4 or parts[0] != "HELLO":
            return None
        name, port, status = parts[1], int(parts[2]), parts[3]
        if not name or not (0 < port < 65536) or status not in ("online", "away"):
            return None
        return name, port, status
    except (UnicodeDecodeError, ValueError):
        return None


class _Proto(asyncio.DatagramProtocol):
    def __init__(self, disc):
        self.disc = disc

    def connection_made(self, transport):
        self.disc.transport = transport

    def datagram_received(self, data, addr):
        h = parse_hello(data)
        if h and h[0] != self.disc.name:             # bỏ qua broadcast của chính mình
            self.disc.on_hello(h[0], addr[0], h[1], h[2])


class Discovery:
    def __init__(self, name, tcp_port, get_status, on_hello, udp_port=9999, bcast=None):
        self.name, self.tcp_port, self.get_status, self.on_hello = name, tcp_port, get_status, on_hello
        self.udp_port = udp_port
        self.targets = ["255.255.255.255", "127.255.255.255", LOCAL_GROUP] + list(bcast or [])
        self.transport = None

    def announce(self):
        if not self.transport:
            return
        msg = f"HELLO|{self.name}|{self.tcp_port}|{self.get_status()}".encode()
        for t in self.targets:
            try:
                self.transport.sendto(msg, (t, self.udp_port))
            except OSError:
                pass

    async def run(self):
        sock = make_udp_socket(self.udp_port)
        await asyncio.get_running_loop().create_datagram_endpoint(lambda: _Proto(self), sock=sock)
        while True:
            self.announce()
            await asyncio.sleep(INTERVAL)
