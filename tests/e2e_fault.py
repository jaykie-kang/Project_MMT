"""E2E chịu lỗi (tự khởi động node, dùng data-dir tạm):
  T05/T06  peer nhận offline -> tin PENDING -> online lại -> recovery, không trùng
  T07      ACK bị mất -> sender retry -> receiver không lưu/hiển thị trùng
  T08      receiver crash (SIGKILL) sau khi lưu Inbox -> restart vẫn dedup đúng
  T09      receiver crash TRƯỚC khi lưu Inbox (--crash-before-store) -> không ACK -> sender giữ PENDING -> restart nhận đủ, không trùng
  T10      nhiều peer gửi đồng thời (4 peer -> 1 node và ngược lại) -> đủ tin, không trùng, đúng thứ tự từng peer
  T13      một peer offline không ảnh hưởng kết nối peer khác
Dùng: python tests/e2e_fault.py   (cần đã build C++ và Java; dev: P2P_JAVA_CLASSPATH)"""
import os
import signal
import subprocess
import sys
import sqlite3
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from e2e_lib import Node, ROOT, wait_for, check

DATA = tempfile.mkdtemp(prefix="p2pchat-test-")
procs = {}


def start(name, idx, *extra):
    procs[name] = subprocess.Popen([sys.executable, os.path.join(ROOT, "run_node.py"), "--name", name, "--index", str(idx),
                                    "--no-browser", "--data-dir", DATA, *extra], stdout=open(os.path.join(DATA, f"{name}.log"), "ab"),
                                    stderr=subprocess.STDOUT,
                                   start_new_session=True)
    for _ in range(100):
        try:
            tok = os.path.join(DATA, name, "gateway.token")
            if os.path.isfile(tok) and os.path.getmtime(tok) > time.time() - 60:
                n = Node(name, DATA)
                st, r = n.get("/api/state")
                if st == 200 and r["services"]["java"] and r["services"]["cpp"]:   # Java chưa nối hub -> /api/send trả 503
                    return n
        except Exception:
            pass
        time.sleep(0.3)
    raise SystemExit(f"node {name} không khởi động")


def crash(name):
    try:
        os.killpg(procs[name].pid, signal.SIGKILL)    # mô phỏng crash (không graceful)
    except ProcessLookupError:
        pass                                          # cả nhóm tiến trình đã tự thoát
    procs[name].wait()


def sees(a, b):
    return lambda: any(p["name"] == b for p in a.get("/api/state")[1]["peers"])


def conn(a, b):
    return lambda: any(p["name"] == b and p["connected"] for p in a.get("/api/state")[1]["peers"])


def inbox_db(name, sender):
    """Đọc thẳng SQLite Inbox (không giới hạn 200 dòng như /api/history)."""
    db = sqlite3.connect(f"file:{os.path.join(DATA, name, 'messages.db')}?mode=ro", uri=True, timeout=5)
    try:
        return db.execute("SELECT message_id, seq, content FROM inbox WHERE sender_id=? ORDER BY seq", (sender,)).fetchall()
    finally:
        db.close()


def outbox_db(name, receiver):
    db = sqlite3.connect(f"file:{os.path.join(DATA, name, 'messages.db')}?mode=ro", uri=True, timeout=5)
    try:
        return db.execute("SELECT message_id, seq, status, content FROM outbox WHERE receiver_id=? ORDER BY seq", (receiver,)).fetchall()
    finally:
        db.close()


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
    codes = [q.post("/api/send", {"peer": "Minh", "content": f"lossy {i}"})[0] for i in range(N)]
    check(codes.count(200) == N, f"T07: gửi {N} tin, API nhận {codes.count(200)}/{N}")
    lossy = lambda: [x for x in hist(q, "Minh") if x["content"].startswith("lossy")]
    wait_for(lambda: len(lossy()) == N and all(x["status"] == "ACKNOWLEDGED" for x in lossy()), 180, what="ACK sau retry")
    inc = [x for x in hist(m, "Quan") if x["content"].startswith("lossy")]
    st = m.get("/api/stats")[1]["java"]
    check(len(inc) == N and len({x["message_id"] for x in inc}) == N, f"T07: nhận đúng {N} tin, không trùng (ACK bị bỏ {st['acks_dropped']} lần, trùng phát hiện {st['duplicates_detected']})")
    check(st["acks_dropped"] > 0, "Đã thực sự mô phỏng mất ACK")
    crash("Minh"); crash("Quan")

    # ── T09: Minh crash khi nhận tin thứ 3, TRƯỚC khi lưu Inbox ────────────────
    q = start("Quan", 1); m = start("Minh", 2, "--crash-before-store", "3")
    wait_for(sees(q, "Minh"), 15, what="discovery")
    q.post("/api/chat", {"peer": "Minh"}); wait_for(conn(q, "Minh"), 10, what="connected")
    for i in range(2):
        r = q.post("/api/send", {"peer": "Minh", "content": f"t09 {i}"})[1]
        wait_for(lambda: [x for x in hist(q, "Minh") if x["message_id"] == r["message_id"]][0]["status"] == "ACKNOWLEDGED", 10, what="ack")
    lost = q.post("/api/send", {"peer": "Minh", "content": "t09 2"})[1]["message_id"]   # tin này làm Minh crash
    wait_for(lambda: procs["Minh"].poll() is not None, 15, what="Minh crash")
    crash("Minh")                                                # dọn nốt C++/hub của node
    check(lost not in {r[0] for r in inbox_db("Minh", "Quan")}, "T09: tin gây crash KHÔNG có trong Inbox của Minh (crash trước khi lưu)")
    for i in (3, 4):
        q.post("/api/send", {"peer": "Minh", "content": f"t09 {i}"})
    time.sleep(3)
    status = {x["message_id"]: x["status"] for x in hist(q, "Minh")}
    check(status[lost] == "PENDING", "T09: Quan không nhận ACK cho tin đó -> vẫn PENDING (không mất âm thầm)")
    m = start("Minh", 2)                                         # restart bình thường, giữ DB
    t09 = lambda: [x for x in hist(q, "Minh") if x["content"].startswith("t09")]
    wait_for(lambda: len(t09()) == 5 and all(x["status"] == "ACKNOWLEDGED" for x in t09()), 60, what="recovery T09")
    rows = [r for r in inbox_db("Minh", "Quan") if r[2].startswith("t09")]
    check([r[2] for r in rows] == [f"t09 {i}" for i in range(5)] and len({r[0] for r in rows}) == 5,
          "T09: sau restart Minh có đủ 5 tin, đúng thứ tự, không trùng")
    crash("Minh"); crash("Quan")

    # ── T10: 4 peer gửi đồng thời tới Quan, Quan đồng thời gửi lại cả 4 ────────
    K = 100
    senders = ["Minh", "Lan", "Huy", "Tuan"]
    q = start("Quan", 1)
    nodes = {s: start(s, i + 2) for i, s in enumerate(senders)}
    for s, n in nodes.items():
        wait_for(sees(n, "Quan"), 15, what=f"{s} thấy Quan")
        n.post("/api/chat", {"peer": "Quan"})
    for s, n in nodes.items():
        wait_for(conn(n, "Quan"), 10, what=f"{s} nối Quan"); wait_for(conn(q, s), 10, what=f"Quan nối {s}")
    errors = []

    def blast(src, dst, tag):
        for i in range(K):
            if src.post("/api/send", {"peer": dst, "content": f"{tag} {i}"})[0] != 200:
                errors.append((src.name, dst, i))

    th = [threading.Thread(target=blast, args=(n, "Quan", f"t10 {s}")) for s, n in nodes.items()]
    th += [threading.Thread(target=blast, args=(q, s, f"t10 back {s}")) for s in senders]
    t0 = time.time()
    [t.start() for t in th]; [t.join() for t in th]
    check(not errors, f"T10: {len(th) * K} lệnh gửi đồng thời (8 luồng) đều được API nhận")

    def acked(src, dst):
        rows = [r for r in outbox_db(src, dst) if r[3].startswith("t10")]   # DB Quan/Minh còn tin của các test trước
        return len(rows) == K and all(r[2] == "ACKNOWLEDGED" for r in rows)

    def all_acked():
        return all(acked(s, "Quan") and acked("Quan", s) for s in senders)
    wait_for(all_acked, 120, what="tất cả ACK")
    elapsed = time.time() - t0
    for s in senders:
        rows = [r for r in inbox_db("Quan", s) if r[2].startswith("t10")]
        seqs = [r[1] for r in rows]
        check([r[2] for r in rows] == [f"t10 {s} {i}" for i in range(K)] and seqs == list(range(seqs[0], seqs[0] + K)),
              f"T10: Quan nhận đủ {K} tin từ {s}, seq liên tục, đúng thứ tự, không trùng")
        back = [r for r in inbox_db(s, "Quan") if r[2].startswith("t10")]
        check([r[2] for r in back] == [f"t10 back {s} {i}" for i in range(K)], f"T10: {s} nhận đủ {K} tin từ Quan, đúng thứ tự")
    st = q.get("/api/stats")[1]["java"]
    print(f"      T10: {len(th) * K} tin ACKNOWLEDGED sau {elapsed:.1f}s ({len(th) * K / elapsed:.0f} tin/s); "
          f"Quan received_total={st['received_total']} duplicates_detected={st['duplicates_detected']}", flush=True)
    crash("Quan")
    for s in senders:
        crash(s)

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
except BaseException:
    print(f"log các node: {DATA}/*.log", flush=True)
    raise
finally:
    for p in procs.values():
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except Exception:
            pass
