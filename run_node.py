#!/usr/bin/env python3
"""Launcher: chạy 1 node đầy đủ = C++ transport + Java messaging + Python hub (gateway/discovery).

  python run_node.py --name Quan --index 1          # node 1: TCP 5001, ctrl 7101, java 7201, web 8081
  python run_node.py --name Minh --index 2          # node 2 trên cùng máy (cổng khác nhau)
  python run_node.py --name Lan                     # máy khác: dùng cổng mặc định (index 0)
  python run_node.py --name Lan --bcast 192.168.1.20  # gửi HELLO thẳng tới IP máy kia nếu broadcast bị chặn

Cổng TCP P2P bận (vd. macOS: AirPlay Receiver chiếm 5000) -> tự chọn cổng trống khác và in ra.

Biến môi trường (dev): P2P_JAVA_CLASSPATH để chạy `java -cp ... chat.Main` thay vì jar.
"""
import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import webbrowser

ROOT = os.path.dirname(os.path.abspath(__file__))
# Console Windows (cp1252/cp1258) hoặc stdout bị chuyển hướng không in được tiếng Việt -> thay ký tự thay vì crash
for _s in (sys.stdout, sys.stderr):
    try:
        _s.reconfigure(errors="replace")
    except (AttributeError, ValueError):
        pass
os.environ.setdefault("PYTHONIOENCODING", ":replace")   # áp dụng cho tiến trình con (hub.py)


def find_transport():
    exe = "p2p_transport.exe" if os.name == "nt" else "p2p_transport"
    for d in ("build", os.path.join("build", "Release"), os.path.join("build", "Debug")):
        p = os.path.join(ROOT, "services", "cpp-transport", d, exe)
        if os.path.isfile(p):
            return p
    prebuilt = {"nt": "windows", "darwin": "macos"}.get(os.name if os.name == "nt" else sys.platform)
    if prebuilt:                                          # bản build sẵn (start.bat / start.command)
        p = os.path.join(ROOT, "bin", prebuilt, exe)
        if os.path.isfile(p):
            return p
    sys.exit("Chưa build C++ transport:\n  cd services/cpp-transport && cmake -B build && cmake --build build")


def java_cmd(args):
    cp = os.environ.get("P2P_JAVA_CLASSPATH")
    if cp:
        return ["java", "-cp", cp, "chat.Main"] + args
    jar = os.path.join(ROOT, "services", "java-messaging", "target", "java-messaging.jar")
    if not os.path.isfile(jar):
        jar = os.path.join(ROOT, "bin", "java-messaging.jar")      # bản build sẵn (start.bat)
    if not os.path.isfile(jar):
        sys.exit("Chưa build Java service:\n  cd services/java-messaging && mvn -q package")
    return ["java", "-jar", jar] + args


def port_free(port, host=""):
    """Thử bind TCP như C++/hub sẽ làm. macOS: AirPlay Receiver (Control Center) chiếm sẵn cổng 5000/7000."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        if os.name != "nt":                                   # bỏ qua TIME_WAIT; trên Windows cờ này cho "cướp" cổng nên không dùng
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        s.close()


def pick_tcp_port(want, explicit):
    """Cổng TCP P2P: nếu bận thì tự chọn cổng trống khác (peer biết cổng qua UDP HELLO nên đổi cổng vẫn chạy)."""
    if port_free(want):
        return want
    why = " (macOS: thường do AirPlay Receiver chiếm cổng 5000)" if sys.platform == "darwin" and want == 5000 else ""
    if explicit:
        sys.exit(f"Cổng TCP {want} đang bị chương trình khác dùng{why}. Chọn cổng khác với --tcp-port.")
    for p in list(range(5050, 5100)) + list(range(6000, 6100)):
        if port_free(p):
            print(f"[run] Cổng TCP {want} đang bận{why} -> dùng cổng {p} thay thế.", flush=True)
            return p
    sys.exit(f"Không tìm được cổng TCP trống (cổng {want} bận{why}).")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--index", type=int, default=0, help="0 = cổng mặc định; N>0 = cộng offset N (chạy nhiều node/1 máy)")
    ap.add_argument("--tcp-port", type=int, default=0, help="cổng TCP P2P (mặc định 5000+index; bận thì tự chọn cổng khác)")
    ap.add_argument("--data-dir", default=os.path.join(ROOT, "data"))
    ap.add_argument("--udp-port", type=int, default=9999)
    ap.add_argument("--bcast", default="")
    ap.add_argument("--http-host", default="127.0.0.1")
    ap.add_argument("--no-browser", action="store_true")
    ap.add_argument("--no-cpp", action="store_true", help="không chạy C++ transport (bạn tự chạy/debug nó trong Visual Studio)")
    ap.add_argument("--drop-ack", type=int, default=0, help="TEST: %% ACK bị bỏ (mô phỏng mất ACK)")
    ap.add_argument("--crash-before-store", type=int, default=0, help="TEST T09: Java crash khi nhận tin thứ N, trước khi lưu Inbox")
    ap.add_argument("--retry-strategy", default="exp_jitter", choices=["fixed", "exp", "exp_jitter"])
    a = ap.parse_args()

    i = a.index
    tcp, ctrl, jport, http = 5000 + i, 7100 + i, 7200 + i, 8080 + i
    checks = [("Java API", jport, "127.0.0.1"), ("Web UI", http, a.http_host)]
    if not a.no_cpp:                                       # --no-cpp: C++ do bạn tự chạy, nó đã giữ cổng ctrl
        checks.insert(0, ("điều khiển C++", ctrl, "127.0.0.1"))
    for label, port, host in checks:
        if not port_free(port, host):
            sys.exit(f"Cổng {label} {port} đang bận (có thể một node khác đang chạy với --index {i}). "
                     f"Hãy tắt node đó hoặc dùng --index khác.")
    if a.tcp_port:
        tcp = a.tcp_port
    if not a.no_cpp:
        tcp = pick_tcp_port(tcp, bool(a.tcp_port))
    ddir = os.path.join(a.data_dir, a.name)
    os.makedirs(ddir, exist_ok=True)
    py = sys.executable
    procs = []

    def on_term(*_):                                       # kill/Ctrl+Break: vẫn tắt các tiến trình con
        raise KeyboardInterrupt
    for sig in ("SIGTERM", "SIGBREAK"):
        if hasattr(signal, sig):
            signal.signal(getattr(signal, sig), on_term)

    def spawn(label, cmd):
        print(f"[run] {label}: {' '.join(cmd)}", flush=True)
        procs.append(subprocess.Popen(cmd, cwd=ROOT))

    try:
        if a.no_cpp:
            print(f"[run] --no-cpp: hãy chạy p2p_transport với --name {a.name} --p2p-port {tcp} --ctrl-port {ctrl}", flush=True)
        else:
            spawn("cpp", [find_transport(), "--name", a.name, "--p2p-port", str(tcp), "--ctrl-port", str(ctrl),
                          "--download-dir", os.path.join(ddir, "downloads")])
            time.sleep(0.4)
        spawn("java", java_cmd(["--name", a.name, "--ctrl-port", str(ctrl), "--api-port", str(jport),
                                "--db", os.path.join(ddir, "messages.db"), "--drop-ack", str(a.drop_ack)]
                               # chỉ truyền cờ test T09 khi dùng, để jar build cũ (chưa có cờ này) vẫn chạy được
                               + (["--crash-before-store", str(a.crash_before_store)] if a.crash_before_store else [])))
        hub = [py, os.path.join(ROOT, "services", "python-hub", "hub.py"), "--name", a.name, "--tcp-port", str(tcp),
               "--ctrl-port", str(ctrl), "--java-port", str(jport), "--http-port", str(http), "--http-host", a.http_host,
               "--udp-port", str(a.udp_port), "--data-dir", a.data_dir, "--retry-strategy", a.retry_strategy]
        if a.bcast:
            hub += ["--bcast", a.bcast]
        spawn("hub", hub)

        tokfile = os.path.join(ddir, "gateway.token")
        for _ in range(50):
            if os.path.isfile(tokfile) and os.path.getmtime(tokfile) >= time.time() - 30:
                break
            time.sleep(0.1)
        token = open(tokfile).read().split()[0]
        url = f"http://127.0.0.1:{http}/?token={token}"
        print(f"\n=== {a.name} sẵn sàng ===\n  Web UI : {url}\n  Console: python services/python-hub/cli.py --name {a.name} --data-dir {a.data_dir}\n"
              f"  Ctrl+C để thoát\n", flush=True)
        if not a.no_browser:
            webbrowser.open(url)
        while all(p.poll() is None for p in procs):
            time.sleep(0.5)
        print("[run] một dịch vụ đã dừng, đang tắt node...")
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(3)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    main()
