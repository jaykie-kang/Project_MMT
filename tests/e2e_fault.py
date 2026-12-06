"""E2E chịu lỗi (tự khởi động node, dùng data-dir tạm):
  T05/T06  peer nhận offline -> tin PENDING -> online lại -> recovery, không trùng
  T07      ACK bị mất -> sender retry -> receiver không lưu/hiển thị trùng
  T08      receiver crash (SIGKILL) sau khi lưu Inbox -> restart vẫn dedup đúng
  T13      một peer offline không ảnh hưởng kết nối peer khác
Dùng: python tests/e2e_fault.py   (cần đã build C++ và Java; dev: P2P_JAVA_CLASSPATH)"""
import os
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from e2e_lib import Node, ROOT, wait_for, check

DATA = tempfile.mkdtemp(prefix="p2pchat-test-")
procs = {}


def start(name, idx, *extra):
    procs[name] = subprocess.Popen([sys.executable, os.path.join(ROOT, "run_node.py"), "--name", name, "--index", str(idx),
                                    "--no-browser", "--data-dir", DATA, *extra], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                   start_new_session=True)
    for _ in range(100):
        try:
            tok = os.path.join(DATA, name, "gateway.token")
            if os.path.isfile(tok) and os.path.getmtime(tok) > time.time() - 60:
                n = Node(name, DATA)
                if n.get("/api/state")[0] == 200:
                    return n
        except Exception:
            pass
        time.sleep(0.3)
    raise SystemExit(f"node {name} không khởi động")


def crash(name):
    os.killpg(procs[name].pid, signal.SIGKILL)        # mô phỏng crash (không graceful)
    procs[name].wait()


def sees(a, b):
    return lambda: any(p["name"] == b for p in a.get("/api/state")[1]["peers"])


def hist(n, peer):
    """Lịch sử; chờ nếu Java của node vừa restart chưa kết nối xong."""
    for _ in range(40):
        st, r = n.get(f"/api/history?peer={peer}")
        if st == 200 and "messages" in r:
            return r["messages"]
        time.sleep(0.3)
    raise AssertionError(f"history {n.name}/{peer} không khả dụng")


try:
    q = start("Quan", 1)
    m = start("Minh", 2)
    wait_for(sees(q, "Minh"), 15, what="discovery")
    q.post("/api/chat", {"peer": "Minh"})
    wait_for(lambda: q.get("/api/state")[1]["peers"][0]["connected"], 10, what="connected")
    q.post("/api/send", {"peer": "Minh", "content": "hello"})
    wait_for(lambda: hist(q, "Minh")[0]["status"] == "ACKNOWLEDGED", 10, what="ack")
    check(True, "Baseline: chat + ACK")

    # ── T05 / T06 / T08: Minh crash, Quan gửi 10 tin, Minh online lại ───────────
    crash("Minh")
    wait_for(lambda: not sees(q, "Minh")(), 20, what="Quan phát hiện Minh offline (<=10s)")
    check(True, "Failure detector: Minh OFFLINE sau khi crash")
    ids = [q.post("/api/send", {"peer": "Minh", "content": f"offline msg {i}"})[1]["message_id"] for i in range(10)]
    check(all(x["status"] == "PENDING" for x in hist(q, "Minh") if x["content"].startswith("offline")), "T05: tin giữ PENDING khi peer offline")
    m = start("Minh", 2)                                           # DB cũ được giữ nguyên (data-dir)
    wait_for(lambda: all(x["status"] == "ACKNOWLEDGED" for x in hist(q, "Minh")), 40, what="recovery")
    got = [x for x in hist(m, "Quan") if x["direction"] == "in"]
    check([x["content"] for x in got if x["content"].startswith("offline")] == [f"offline msg {i}" for i in range(10)], "T06: Minh nhận đủ 10 tin pending theo đúng thứ tự")
    check(len({x["message_id"] for x in got}) == len(got), "Không hiển thị trùng sau recovery")

    # ── T08: crash sau khi đã lưu Inbox, restart, dedup bền vững ───────────────
    before = len(got)
    crash("Minh"); m = start("Minh", 2)
    wait_for(sees(q, "Minh"), 15, what="discovery lại")
    wait_for(lambda: m.get("/api/state")[0] == 200, 5)
    after = [x for x in hist(m, "Quan") if x["direction"] == "in"]
    check(len(after) == before, "T08: sau crash+restart, Inbox bền, không nhân đôi")
    crash("Minh"); crash("Quan")

    # ── T07: ACK bị mất 40% ────────────────────────────────────────────────────
    q = start("Quan", 1); m = start("Minh", 2, "--drop-ack", "40")
    wait_for(sees(q, "Minh"), 15, what="discovery")
    q.post("/api/chat", {"peer": "Minh"})
    wait_for(lambda: q.get("/api/state")[1]["peers"][0]["connected"], 10, what="connected")
    N = 30
    for i in range(N):
        q.post("/api/send", {"peer": "Minh", "content": f"lossy {i}"})
    wait_for(lambda: all(x["status"] == "ACKNOWLEDGED" for x in hist(q, "Minh") if x["content"].startswith("lossy")), 120, what="ACK sau retry")
    inc = [x for x in hist(m, "Quan") if x["content"].startswith("lossy")]
    st = m.get("/api/stats")[1]["java"]
    check(len(inc) == N and len({x["message_id"] for x in inc}) == N, f"T07: nhận đúng {N} tin, không trùng (ACK bị bỏ {st['acks_dropped']} lần, trùng phát hiện {st['duplicates_detected']})")
    check(st["acks_dropped"] > 0, "Đã thực sự mô phỏng mất ACK")
    crash("Minh"); crash("Quan")

    # ── T13: Lan offline không ảnh hưởng Minh-Quan ──────────────────────────────
    q = start("Quan", 1); m = start("Minh", 2); l = start("Lan", 3)
    wait_for(sees(q, "Minh"), 15); wait_for(sees(q, "Lan"), 15)
    q.post("/api/chat", {"peer": "Minh"}); q.post("/api/chat", {"peer": "Lan"})
    wait_for(lambda: all(p["connected"] for p in q.get("/api/state")[1]["peers"]) and len(q.get("/api/state")[1]["peers"]) == 2, 10)
    crash("Lan")
    r = q.post("/api/send", {"peer": "Minh", "content": "vẫn chạy"})[1]
    wait_for(lambda: [x for x in hist(q, "Minh") if x["message_id"] == r["message_id"]][0]["status"] == "ACKNOWLEDGED", 10, what="ack")
    check(True, "T13: Lan offline, Quan<->Minh vẫn chat bình thường")
    print("\nALL E2E FAULT-TOLERANCE PASSED")
finally:
    for p in procs.values():
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except Exception:
            pass
