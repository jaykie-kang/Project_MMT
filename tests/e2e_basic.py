"""E2E: yêu cầu node Quan & Minh đã chạy (run_node.py --index 1 / 2).
Kiểm tra: UDP discovery (T01-T02), chat 2 chiều + ACK (T03), thứ tự (T04), unread, dedup, file transfer + SHA-256."""
import hashlib
import os
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from e2e_lib import Node, wait_for, check

q, m = Node("Quan"), Node("Minh")

# Discovery (UDP): thấy nhau trong <= 10s
wait_for(lambda: any(p["name"] == "Minh" for p in q.get("/api/state")[1]["peers"]), 15, what="Quan thấy Minh")
wait_for(lambda: any(p["name"] == "Quan" for p in m.get("/api/state")[1]["peers"]), 15, what="Minh thấy Quan")
check(True, "UDP discovery: hai peer thấy nhau")

# Status online/away qua UDP
q.post("/api/status", {"status": "away"})
wait_for(lambda: [p for p in m.get("/api/state")[1]["peers"] if p["name"] == "Quan"][0]["status"] == "away", 8, what="status away")
q.post("/api/status", {"status": "online"})
check(True, "Status away/online lan truyền qua UDP")

# /chat -> TCP connect
st, r = q.post("/api/chat", {"peer": "Minh"})
check(st == 200, "POST /api/chat")
wait_for(lambda: [p for p in q.get("/api/state")[1]["peers"] if p["name"] == "Minh"][0]["connected"], 10, what="TCP connected")
check(True, "TCP kết nối Quan -> Minh")

# 20 tin liên tiếp, 2 chiều
sent = []
for i in range(20):
    st, r = q.post("/api/send", {"peer": "Minh", "content": f"q->m {i} xin chào ✓"})
    assert st == 200 and r["ok"], r
    sent.append(r["message_id"])
for i in range(5):
    m.post("/api/send", {"peer": "Quan", "content": f"m->q {i}"})

def acked():
    h = q.get("/api/history?peer=Minh")[1]["messages"]
    return all(x["status"] == "ACKNOWLEDGED" for x in h if x["direction"] == "out") and len([x for x in h if x["direction"] == "in"]) == 5
wait_for(acked, 15, what="ACK + nhận tin 2 chiều")
check(True, "Chat 2 chiều, mọi tin đều ACKNOWLEDGED")

hm = m.get("/api/history?peer=Quan")[1]["messages"]
inc = [x for x in hm if x["direction"] == "in"]
check([x["seq"] for x in inc] == list(range(1, 21)), "Thứ tự theo sequence_number (T04)")
check(inc[0]["content"] == "q->m 0 xin chào ✓", "UTF-8 đúng")
check(len({x["message_id"] for x in inc}) == 20, "Không có bản ghi trùng")

# unread: Minh chưa mở chat -> unread
check(m.get("/api/state")[1]["unread"].get("Quan") == 20, "Unread counter = 20")
m.post("/api/read", {"peer": "Quan"})
check(m.get("/api/state")[1]["unread"].get("Quan", 0) == 0, "MARK_READ xóa unread")

# File transfer
blob = os.urandom(3 * 1024 * 1024 + 12345)
path = os.path.join(tempfile.mkdtemp(), "demo file.bin")
open(path, "wb").write(blob)
st, r = q.post("/api/sendfile", {"peer": "Minh", "path": path})
check(st == 200, "sendfile accepted")
dst = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "Minh", "downloads", "demo file.bin")
wait_for(lambda: os.path.isfile(dst) and os.path.getsize(dst) == len(blob), 20, what="file nhận xong")
check(hashlib.sha256(open(dst, "rb").read()).hexdigest() == hashlib.sha256(blob).hexdigest(), "File nhận đúng SHA-256")
check(not os.path.exists(dst + ".part"), "Không còn file .part")
# chat vẫn chạy trong lúc truyền file: gửi file lớn rồi nhắn
big = os.path.join(tempfile.mkdtemp(), "big.bin"); open(big, "wb").write(os.urandom(40 * 1024 * 1024))
q.post("/api/sendfile", {"peer": "Minh", "path": big})
t0 = time.time()
st, r = q.post("/api/send", {"peer": "Minh", "content": "chat trong khi truyền file"})
wait_for(lambda: [x for x in q.get("/api/history?peer=Minh")[1]["messages"] if x["message_id"] == r["message_id"]][0]["status"] == "ACKNOWLEDGED", 10, what="ACK khi đang truyền file")
check(time.time() - t0 < 5, "Chat không bị chặn khi đang truyền file")

# Upload qua Web (raw body) -> gửi file
up = os.urandom(200000)
st, r = q.call("POST", "/api/upload?peer=Minh&name=up%20load.bin", raw=up)
check(st == 200 and r["ok"], "Web upload -> gửi file")
dst2 = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "Minh", "downloads", "up load.bin")
wait_for(lambda: os.path.isfile(dst2) and os.path.getsize(dst2) == len(up), 15, what="upload nhận xong")
check(open(dst2, "rb").read() == up, "File upload nhận nguyên vẹn")

# Lỗi: file không tồn tại, user offline
check(q.post("/api/sendfile", {"peer": "Minh", "path": "/no/such/file"})[0] == 404, "File not found -> lỗi 404")
check(q.post("/api/chat", {"peer": "Ghost"})[0] == 409, "Chat với user không online -> lỗi 409, không crash")
print("\nALL E2E BASIC PASSED")
