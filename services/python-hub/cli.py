#!/usr/bin/env python3
"""Console client (theo đề LAN Chat): /list /chat /send /leave /status /help /quit.

Kết nối tới Gateway của node đang chạy (run_node.py). Dòng cuối màn hình luôn là dòng nhập;
tin đến khi đang gõ -> xóa dòng nhập, in tin, vẽ lại "> " + phần đã gõ (phương án (b) của đề, không cần thư viện ngoài).
"""
import argparse
import json
import os
import socket
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request

import ws

PROMPT, CLEAR = "> ", "\r\033[K"
screen_lock = threading.Lock()
buffer = ""
running = True

if os.name == "nt":
    import msvcrt
    os.system("")                                   # bật ANSI trên Windows console

    def get_key():
        ch = msvcrt.getwch()
        if ch in ("\x00", "\xe0"):
            msvcrt.getwch()
            return None
        return ch

    def setup_terminal(): return None
    def restore_terminal(_): pass
else:
    import termios
    import tty

    def get_key():
        ch = sys.stdin.read(1)
        if ch == "":
            return "\x03"
        if ch == "\x1b":
            sys.stdin.read(2)
            return None
        return ch

    def setup_terminal():
        old = termios.tcgetattr(sys.stdin)
        tty.setcbreak(sys.stdin.fileno())
        return old

    def restore_terminal(old): termios.tcsetattr(sys.stdin, termios.TCSADRAIN, old)


def show(line):
    """In 1 dòng phía TRÊN dòng nhập rồi vẽ lại prompt + chữ đang gõ (gọi được từ mọi thread)."""
    with screen_lock:
        sys.stdout.write(CLEAR + line + "\n" + PROMPT + buffer)
        sys.stdout.flush()


def fmt_size(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


class Client:
    def __init__(self, base, token, name):
        self.base, self.token, self.name = base, token, name
        self.peers = []                    # [{name, ip, port, status, state, connected}]
        self.me_status = "online"
        self.current = None
        self.unread = {}                   # peer -> [(sender, text)]
        self.conn_event = {}               # peer -> threading.Event
        self.last_pct = {}

    # ── HTTP ────────────────────────────────────────────────────────────────
    def api(self, method, path, body=None):
        url = f"{self.base}{path}{'&' if '?' in path else '?'}token={self.token}"
        req = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            try:
                return json.loads(e.read())
            except Exception:
                return {"ok": False, "error": f"HTTP {e.code}"}
        except (urllib.error.URLError, ConnectionError, socket.timeout) as e:
            return {"ok": False, "error": "SERVICE_UNAVAILABLE", "message": str(e)}

    # ── WebSocket sự kiện ───────────────────────────────────────────────────
    def ws_loop(self):
        global running
        host, port = urllib.parse.urlparse(self.base).hostname, urllib.parse.urlparse(self.base).port
        while running:
            try:
                s = socket.create_connection((host, port), timeout=5)
                key = ws.new_client_key()
                s.sendall((f"GET /ws?token={self.token} HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\n"
                           f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
                head = b""
                while b"\r\n\r\n" not in head:
                    head += s.recv(1)
                if b" 101 " not in head.split(b"\r\n")[0]:
                    raise ConnectionError("ws handshake failed")
                s.settimeout(None)
                while running:
                    op, data = ws.read_frame_sync(s)
                    if op == ws.OP_CLOSE:
                        break
                    if op == ws.OP_TEXT:
                        self.on_event(json.loads(data))
            except (OSError, ConnectionError, ValueError):
                if running:
                    import time
                    time.sleep(1)

    def on_event(self, ev):
        t = ev.get("event")
        if t == "HELLO":
            st = ev["state"]
            self.peers, self.me_status = st["peers"], st["me"]["status"]
        elif t == "PEERS":
            self.peers = ev["peers"]
        elif t == "ME":
            self.me_status = ev["me"]["status"]
        elif t == "NOTICE":
            show(f"[*] {ev['text']}")
        elif t == "CONN":
            peer = ev["peer_id"]
            if ev["connected"]:
                self.conn_event.setdefault(peer, threading.Event()).set()
            else:
                self.conn_event.setdefault(peer, threading.Event()).clear()
                reason = ev.get("reason", "")
                if peer == self.current and reason == "remote_left":
                    show(f"[*] {peer} đã rời khỏi chat.")
                elif peer == self.current and reason != "closed_locally":
                    show(f"[*] Kết nối với {peer} bị ngắt ({reason}). Đang tự kết nối lại...")
        elif t == "MESSAGE_RECEIVED":
            peer, text = ev["peer_id"], ev["content"]
            if peer == self.current:
                show(f"[{peer}] {text}")
                threading.Thread(target=self.api, args=("POST", "/api/read", {"peer": peer}), daemon=True).start()
            else:
                self.unread.setdefault(peer, []).append((peer, text))
                show(f"[*] New message from {peer} ({len(self.unread[peer])} unread)")
        elif t == "FILE_START":
            verb = "Sending" if ev["direction"] == "out" else "Receiving"
            self.last_pct[ev["transfer_id"]] = -1
            show(f"[*] {verb} {ev['file_name']} ({fmt_size(ev['total'])}) ...")
        elif t == "FILE_PROGRESS":
            pct = ev["percent"]
            if pct // 10 != self.last_pct.get(ev["transfer_id"], -1) // 10 and pct < 100:
                self.last_pct[ev["transfer_id"]] = pct
                show(f"[*] {ev['file_name']} ... {pct}%")
        elif t == "FILE_DONE":
            if ev["direction"] == "out":
                show(f"[*] Sent {ev['file_name']} ... 100% Done.")
            else:
                show(f"[*] Received {ev['file_name']} ... 100% Done. Saved: {ev.get('path', 'downloads/')}")
        elif t == "FILE_FAILED":
            show(f"[!] Transfer {ev['file_name']} failed: {ev.get('reason')} (file dở dang đã bị xóa)")

    # ── lệnh ────────────────────────────────────────────────────────────────
    def resolve(self, arg):
        if arg.isdigit() and 1 <= int(arg) <= len(self.peers):
            return self.peers[int(arg) - 1]["name"]
        for p in self.peers:
            if p["name"].lower() == arg.lower():
                return p["name"]
        return None

    def cmd_list(self):
        if not self.peers:
            return show("[*] Chưa thấy ai online.")
        for i, p in enumerate(self.peers, 1):
            extra = " [connected]" if p["connected"] else ""
            extra += f" [{p['state'].lower()}]" if p["state"] != "ONLINE" else ""
            unread = f" ({len(self.unread[p['name']])} unread)" if self.unread.get(p["name"]) else ""
            show(f" {i}. {p['name']} ({p['ip']}) {p['status']}{extra}{unread}")

    def cmd_chat(self, arg):
        if not arg:
            return show("[!] Dùng: /chat <name|number>")
        peer = self.resolve(arg)
        if not peer:
            return show(f"[!] Không có user '{arg}' đang online (xem /list).")
        r = self.api("POST", "/api/chat", {"peer": peer})
        if not r.get("ok"):
            return show(f"[!] Không thể chat với {peer}: {r.get('error')}")
        ev = self.conn_event.setdefault(peer, threading.Event())
        if not r["peer"].get("connected") and not ev.wait(6):
            return show(f"[!] Kết nối tới {peer} thất bại (user có thể vừa offline). Sẽ tự thử lại; dùng /chat lần nữa để vào.")
        p = r["peer"]
        self.current = peer
        pend = self.unread.pop(peer, [])
        if pend:
            show(f"[*] Switched to {peer} — {len(pend)} unread:")
            for s, t in pend:
                show(f"[{s}] {t}")
        else:
            show(f"[*] Connected to {peer} ({p['ip']}:{p['port']})")
        self.api("POST", "/api/read", {"peer": peer})

    def cmd_send(self, arg):
        if not self.current:
            return show("[!] Chưa chat với ai. Dùng /chat trước.")
        path = os.path.expanduser(arg.strip().strip('"'))
        if not path:
            return show("[!] Dùng: /send <file>")
        r = self.api("POST", "/api/sendfile", {"peer": self.current, "path": os.path.abspath(path)})
        if not r.get("ok"):
            show(f"[!] {r.get('message') or r.get('error')}")

    def cmd_leave(self):
        if not self.current:
            return show("[!] Không ở trong chat nào.")
        self.api("POST", "/api/leave", {"peer": self.current})
        show(f"[*] Đã rời chat với {self.current}")
        self.current = None

    def cmd_status(self, arg):
        if arg not in ("online", "away"):
            return show("[!] Dùng: /status <online|away>")
        r = self.api("POST", "/api/status", {"status": arg})
        show(f"[*] Status = {arg}" if r.get("ok") else f"[!] {r.get('error')}")

    HELP = ["Lệnh:", "  /list                  Danh sách user online", "  /chat <name|number>    Mở chat (kết nối TCP)",
            "  <text>                 Gửi tin tới người đang chat", "  /send <file>           Gửi file cho người đang chat",
            "  /leave                 Đóng chat hiện tại", "  /status <online|away>  Đổi trạng thái",
            "  /help                  Trợ giúp", "  /quit                  Thoát"]

    def handle_line(self, text):
        global running
        text = text.strip()
        if not text:
            return
        if text.startswith("/"):
            cmd, _, arg = text[1:].partition(" ")
            arg = arg.strip()
            if cmd == "list": self.cmd_list()
            elif cmd == "chat": self.cmd_chat(arg)
            elif cmd == "send": self.cmd_send(arg)
            elif cmd == "leave": self.cmd_leave()
            elif cmd == "status": self.cmd_status(arg)
            elif cmd == "help": [show(l) for l in self.HELP]
            elif cmd == "quit": running = False
            else: show(f"[!] Lệnh không hợp lệ: /{cmd}. Gõ /help để xem danh sách lệnh.")
            return
        if not self.current:
            return show("[!] Chưa chat với ai. Dùng /list rồi /chat <name>.")
        r = self.api("POST", "/api/send", {"peer": self.current, "content": text})
        if not r.get("ok"):
            return show(f"[!] Gửi thất bại: {r.get('message') or r.get('error')}")
        show(f"[{self.name}] {text}")
        if not r.get("peer_online"):
            show(f"[*] {self.current} đang offline: tin đã lưu và sẽ được giao khi họ online lại.")


def main():
    global buffer, running
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--data-dir", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "data"))
    a = ap.parse_args()
    try:
        token, port = open(os.path.join(a.data_dir, a.name, "gateway.token")).read().split()[:2]
    except OSError:
        sys.exit("Không tìm thấy gateway.token: hãy chạy `python run_node.py --name <tên>` trước.")
    c = Client(f"http://127.0.0.1:{port}", token, a.name)
    threading.Thread(target=c.ws_loop, daemon=True).start()
    old = setup_terminal()
    print(f"[*] Console của {a.name}. Gõ /help để xem lệnh.")
    sys.stdout.write(PROMPT)
    sys.stdout.flush()
    try:
        while running:
            ch = get_key()
            if ch is None:
                continue
            line = None
            with screen_lock:
                if ch in ("\r", "\n"):
                    line, buffer = buffer, ""
                    sys.stdout.write(CLEAR + (PROMPT + line + "\n" if line.strip().startswith("/") else ""))
                elif ch in ("\b", "\x7f"):
                    if buffer:
                        buffer = buffer[:-1]
                        sys.stdout.write("\b \b")
                elif ch == "\x03":
                    running = False
                    break
                elif ch.isprintable():
                    buffer += ch
                    sys.stdout.write(ch)
                sys.stdout.flush()
            if line is not None:
                c.handle_line(line)
                if running:
                    with screen_lock:
                        sys.stdout.write(CLEAR + PROMPT + buffer)
                        sys.stdout.flush()
    finally:
        running = False
        restore_terminal(old)
        print("\n[*] Bye!")


if __name__ == "__main__":
    main()
