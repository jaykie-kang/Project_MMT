#!/usr/bin/env python3
"""Benchmark nhắn tin giữa 2 node đang chạy (sender -> receiver).

  python benchmarks/bench_messaging.py --sender Quan --receiver Minh --count 500 --size 1024 --runs 5

Đo (mỗi run): Delivery Ratio, Latency avg/P95 (từ lúc gọi /api/send đến khi sender nhận ACK -> ACKNOWLEDGED),
Throughput (msg/s). In bảng trung bình ± độ lệch chuẩn. KHÔNG có số liệu nào được điền sẵn: chạy trên máy của bạn rồi ghi vào báo cáo.
"""
import argparse
import json
import os
import socket
import statistics
import sys
import threading
import time
import urllib.parse

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "services", "python-hub"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tests"))
import ws                      # noqa: E402
from e2e_lib import Node       # noqa: E402


def run_once(sender: Node, receiver_name: str, count: int, size: int, timeout: float):
    acked, lock = {}, threading.Lock()
    host, port = urllib.parse.urlparse(sender.base).hostname, urllib.parse.urlparse(sender.base).port
    s = socket.create_connection((host, port))
    key = ws.new_client_key()
    s.sendall((f"GET /ws?token={sender.token} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
    head = b""
    while b"\r\n\r\n" not in head:
        head += s.recv(1)

    def reader():
        try:
            while True:
                op, data = ws.read_frame_sync(s)
                if op == ws.OP_TEXT:
                    ev = json.loads(data)
                    if ev.get("event") == "MESSAGE_STATUS" and ev["status"] == "ACKNOWLEDGED":
                        with lock:
                            acked[ev["message_id"]] = time.perf_counter()
        except Exception:
            pass
    threading.Thread(target=reader, daemon=True).start()

    payload = "x" * size
    sent_at = {}
    t0 = time.perf_counter()
    for _ in range(count):
        ts = time.perf_counter()
        st, r = sender.post("/api/send", {"peer": receiver_name, "content": payload})
        if st == 200:
            sent_at[r["message_id"]] = ts
    end = time.time() + timeout
    while time.time() < end:
        with lock:
            if len(acked) >= len(sent_at):
                break
        time.sleep(0.05)
    with lock:
        lat = [(acked[i] - sent_at[i]) * 1000 for i in sent_at if i in acked]
        total = (max(acked.values()) - t0) if acked else float("nan")
    s.close()
    lat.sort()
    p95 = lat[int(0.95 * (len(lat) - 1))] if lat else float("nan")
    return {"delivery": len(lat) / count * 100, "avg_ms": statistics.mean(lat) if lat else float("nan"), "p95_ms": p95,
            "msg_s": len(lat) / total if lat else 0.0}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sender", required=True)
    ap.add_argument("--receiver", required=True)
    ap.add_argument("--count", type=int, default=200)
    ap.add_argument("--size", type=int, default=1024, help="bytes mỗi tin (100 / 1024 / 10240 theo đề xuất)")
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--timeout", type=float, default=60)
    ap.add_argument("--data-dir", default=None)
    a = ap.parse_args()
    n = Node(a.sender, a.data_dir)
    n.post("/api/chat", {"peer": a.receiver})
    time.sleep(1.5)
    rows = []
    print(f"{'run':>3} {'delivery%':>10} {'avg ms':>9} {'p95 ms':>9} {'msg/s':>9}")
    for i in range(1, a.runs + 1):
        r = run_once(n, a.receiver, a.count, a.size, a.timeout)
        rows.append(r)
        print(f"{i:>3} {r['delivery']:>10.1f} {r['avg_ms']:>9.2f} {r['p95_ms']:>9.2f} {r['msg_s']:>9.1f}")
    for k, label in (("delivery", "delivery%"), ("avg_ms", "avg ms"), ("p95_ms", "p95 ms"), ("msg_s", "msg/s")):
        v = [r[k] for r in rows]
        print(f"{label:>10}: mean={statistics.mean(v):.2f} stdev={(statistics.stdev(v) if len(v) > 1 else 0):.2f} min={min(v):.2f} max={max(v):.2f}")


if __name__ == "__main__":
    main()
