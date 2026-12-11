"""UDP Peer Discovery: broadcast 'HELLO|<name>|<tcp_port>|<status>' mỗi 3s trên UDP 9999 và lắng nghe."""
import asyncio
import ctypes
import ctypes.util
import socket
import struct
import sys
import time

INTERVAL = 3.0
# Nhóm multicast phụ CHỈ trên loopback (127.0.0.1): macOS không chuyển gói broadcast cho các instance
# khác trên CÙNG máy (thậm chí báo "No route to host"), nên khi demo nhiều node trên 1 máy Mac chúng không
# thấy nhau. Mỗi node gửi thêm HELLO tới nhóm này qua giao diện loopback; gói không ra khỏi máy.
# (Đã kiểm tra trên macOS 15, Windows Server, Linux: chỉ cách "join + gửi qua 127.0.0.1" chạy được ở cả 3.)
LOCAL_GROUP = "239.255.99.99"
LOOPBACK = "127.0.0.1"


# ── Liệt kê card mạng IPv4 (chỉ thư viện chuẩn: ctypes gọi API hệ điều hành) ─────────────────────────────
# Lý do: gửi tới 255.255.255.255 thì Windows chỉ đẩy ra MỘT card (thường là card ảo Hyper-V/WSL/VirtualBox/VPN),
# nên máy khác trong LAN không nhận được. Gửi broadcast có hướng (vd. 192.168.1.255) tới TỪNG card thì gói
# đi đúng card theo bảng định tuyến.

def _ip(b: bytes) -> str:
    return socket.inet_ntoa(b)


def _directed(ip: bytes, mask: bytes) -> bytes:
    a, m = struct.unpack("!I", ip)[0], struct.unpack("!I", mask)[0]
    return struct.pack("!I", (a & m) | (~m & 0xFFFFFFFF))


def _ifaces_windows():
    """GetIpAddrTable (iphlpapi): [(ip, mask)] của mọi card IPv4 đang kết nối."""
    class Row(ctypes.Structure):
        _fields_ = [("addr", ctypes.c_uint32), ("index", ctypes.c_uint32), ("mask", ctypes.c_uint32),
                    ("bcast", ctypes.c_uint32), ("reasm", ctypes.c_uint32), ("unused", ctypes.c_ushort),
                    ("type", ctypes.c_ushort)]
    fn = ctypes.windll.iphlpapi.GetIpAddrTable
    size = ctypes.c_ulong(0)
    fn(None, ctypes.byref(size), 0)                       # lấy kích thước cần
    buf = ctypes.create_string_buffer(max(size.value, 4))
    if fn(buf, ctypes.byref(size), 0) != 0:
        return []
    n = struct.unpack_from("<I", buf.raw, 0)[0]
    rows = (Row * n).from_buffer_copy(buf.raw, 4) if n else []
    out = []
    for r in rows:
        if r.type & 0x8:                                  # MIB_IPADDR_DISCONNECTED
            continue
        out.append((struct.pack("<I", r.addr), struct.pack("<I", r.mask)))   # DWORD giữ thứ tự byte mạng
    return out


def _ifaces_posix():
    """getifaddrs (libc, macOS + Linux): [(ip, mask)] của các card IPv4 đang UP."""
    class Ifa(ctypes.Structure):
        pass
    Ifa._fields_ = [("next", ctypes.POINTER(Ifa)), ("name", ctypes.c_char_p), ("flags", ctypes.c_uint),
                    ("addr", ctypes.c_void_p), ("netmask", ctypes.c_void_p), ("ifu", ctypes.c_void_p),
                    ("data", ctypes.c_void_p)]
    libc = ctypes.CDLL(ctypes.util.find_library("c") or None)
    head = ctypes.POINTER(Ifa)()
    if libc.getifaddrs(ctypes.byref(head)) != 0:
        return []
    bsd = sys.platform != "linux"                           # BSD/macOS: sockaddr bắt đầu bằng sa_len (1 byte)

    def sin(ptr):
        if not ptr:
            return None
        raw = ctypes.string_at(ptr, 8)
        fam = raw[1] if bsd else struct.unpack_from("=H", raw, 0)[0]
        return raw[4:8] if fam == socket.AF_INET else None

    out = []
    try:
        p = head
        while p:
            ifa = p.contents
            ip, mask = sin(ifa.addr), sin(ifa.netmask)
            if ip and mask and (ifa.flags & 0x1):           # IFF_UP
                out.append((ip, mask))
            p = ifa.next
    finally:
        libc.freeifaddrs(head)
    return out


def _primary_ip():
    """IP của card dùng để ra ngoài (không gửi gói nào: connect UDP chỉ chọn route)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 9))
        return s.getsockname()[0]
    except OSError:
        return None
    finally:
        s.close()


def local_ipv4():
    """[(ip_str, broadcast_str)] của các card IPv4 (bỏ loopback). Không lấy được netmask -> giả định /24."""
    found = []
    try:
        found = _ifaces_windows() if sys.platform == "win32" else _ifaces_posix()
    except Exception:
        found = []
    out, seen = [], set()
    for ip, mask in found:
        if ip[0] == 127 or ip == b"\0\0\0\0" or mask == b"\xff\xff\xff\xff":
            continue
        pair = (_ip(ip), _ip(_directed(ip, mask)))
        if pair not in seen:
            seen.add(pair)
            out.append(pair)
    if not out:
        ip = _primary_ip()
        if ip and not ip.startswith("127."):
            out.append((ip, ip.rsplit(".", 1)[0] + ".255"))
    return out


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
        s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, socket.inet_aton(LOCAL_GROUP) + socket.inet_aton(LOOPBACK))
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
            self.disc.reply(addr[0])


IFACE_REFRESH = 30.0      # đọc lại danh sách card mạng (đổi Wi-Fi, cắm dây...)


class Discovery:
    """Gửi HELLO tới: broadcast có hướng của từng card IPv4, 255.255.255.255, --bcast, nhóm loopback, và
    unicast tới IP của các peer đã biết. Nhờ unicast, chỉ cần MỘT chiều broadcast chạy được là hai bên đều
    thấy nhau (vd. Windows nghe được Mac nhưng Mac không nghe được broadcast của Windows)."""

    def __init__(self, name, tcp_port, get_status, on_hello, udp_port=9999, bcast=None, peer_ips=None):
        self.name, self.tcp_port, self.get_status, self.on_hello = name, tcp_port, get_status, on_hello
        self.udp_port = udp_port
        self.extra = list(bcast or [])                      # --bcast: broadcast hoặc IP máy cụ thể
        self.peer_ips = peer_ips or (lambda: [])
        self.ifaces = []
        self._ifaces_at = -IFACE_REFRESH
        self._replied = {}                                  # ip -> lúc trả lời unicast gần nhất
        self.transport = None
        self.local_tx = None                               # socket gửi HELLO tới LOCAL_GROUP qua loopback
        try:
            t = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            t.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(LOOPBACK))
            t.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
            t.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
            t.setblocking(False)
            self.local_tx = t
        except OSError:
            pass

    @property
    def targets(self):
        now = time.monotonic()
        if now - self._ifaces_at >= IFACE_REFRESH:
            self._ifaces_at = now
            self.ifaces = local_ipv4()
        out = []
        for t in ["255.255.255.255", "127.255.255.255"] + [b for _, b in self.ifaces] + self.extra \
                + [ip for ip in self.peer_ips() if ip and not ip.startswith("127.")]:
            if t not in out:
                out.append(t)
        return out

    def describe(self):
        cards = ", ".join(f"{ip} -> {b}" for ip, b in self.ifaces) or "(không tìm thấy)"
        return f"[discovery] UDP {self.udp_port}; card mạng IPv4: {cards}" + (f"; --bcast: {', '.join(self.extra)}" if self.extra else "")

    def _msg(self):
        return f"HELLO|{self.name}|{self.tcp_port}|{self.get_status()}".encode()

    def reply(self, ip):
        """Trả lời unicast cho máy vừa gửi HELLO (tối đa 1 lần / chu kỳ / IP)."""
        if not self.transport or ip.startswith("127."):
            return
        now = time.monotonic()
        if now - self._replied.get(ip, -INTERVAL) < INTERVAL:
            return
        self._replied[ip] = now
        try:
            self.transport.sendto(self._msg(), (ip, self.udp_port))
        except OSError:
            pass

    def announce(self):
        if not self.transport:
            return
        msg = self._msg()
        for t in self.targets:
            try:
                self.transport.sendto(msg, (t, self.udp_port))
            except OSError:
                pass
        if self.local_tx:
            try:
                self.local_tx.sendto(msg, (LOCAL_GROUP, self.udp_port))
            except OSError:
                pass

    async def run(self):
        sock = make_udp_socket(self.udp_port)
        await asyncio.get_running_loop().create_datagram_endpoint(lambda: _Proto(self), sock=sock)
        self.ifaces, self._ifaces_at = local_ipv4(), time.monotonic()
        print(self.describe(), flush=True)
        while True:
            self.announce()
            await asyncio.sleep(INTERVAL)
