"""Chẩn đoán: 2 socket cùng bind UDP 9999 trên 1 máy có nhận được gói của nhau không, theo từng kiểu địa chỉ."""
import socket, time
PORT = 9999
def mk(join_if):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if hasattr(socket, "SO_REUSEPORT"): s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    s.bind(("", PORT))
    for g, i in (("239.255.99.99", join_if),):
        try: s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, socket.inet_aton(g) + socket.inet_aton(i)); print("join", g, i, "ok")
        except OSError as e: print("join", g, i, "ERR", e)
    s.settimeout(0.5); return s
for join_if in ("0.0.0.0", "127.0.0.1"):
    print("=== join on", join_if)
    a, b = mk(join_if), mk(join_if)
    for tgt, opts in (("255.255.255.255", {}), ("127.255.255.255", {}), ("239.255.99.99", {}),
                      ("239.255.99.99", {"if": "127.0.0.1"}), ("127.0.0.1", {})):
        tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); tx.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        tx.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        if "if" in opts: tx.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(opts["if"]))
        msg = f"{tgt}{opts}".encode()
        try: tx.sendto(msg, (tgt, PORT)); err = ""
        except OSError as e: err = f" SEND ERR {e}"
        got = []
        for name, s in (("a", a), ("b", b)):
            try:
                while True:
                    d, _ = s.recvfrom(100)
                    if d == msg: got.append(name)
            except socket.timeout: pass
        print(f"{tgt:16} {opts}: received by {got}{err}")
    a.close(); b.close()
