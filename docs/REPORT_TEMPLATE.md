# Báo cáo (5–10 trang) — khung gợi ý

1. **Giới thiệu & mục tiêu** (TCP vs UDP, vì sao dùng cả hai)
2. **Kiến trúc**: sơ đồ trong README; vai trò C++/Python/Java; Gateway KHÔNG phải server chat trung tâm.
3. **Thread model**: bảng trong README (acceptor, receiver/kết nối, heartbeat, file sender/transfer, UDP broadcaster/listener, retry timer).
4. **Giao thức**: trích `shared/protocol/PROTOCOL.md` + sơ đồ tuần tự gửi tin/ACK/recovery.
5. **Thuật toán**: heartbeat+timeout, ACK reliable, exponential backoff+jitter, dedup, recovery (SYNC).
6. **Vấn đề gặp phải & cách giải** (gợi ý, đã gặp thật khi làm bản này):
   - TCP partial read → `recv_exact`/`send_all`, test chia từng byte (`test_framing`)
   - Ghi đồng thời lên 1 socket làm hỏng frame → mutex ghi riêng mỗi kết nối
   - Truyền file chặn chat → kết nối TCP riêng cho mỗi file
   - Hai peer cùng connect → quy tắc giữ kết nối do peer_id nhỏ hơn khởi tạo
   - ACK mất → retry backoff + dedup `message_id` (test `--drop-ack`)
7. **Kiểm thử**: bảng T01–T13 (xem README), kết quả `tests/`.
8. **Benchmark**: chạy `benchmarks/bench_messaging.py`, ghi môi trường (OS, CPU, RAM, mạng) + trung bình ± độ lệch chuẩn. Không điền số chưa đo.
9. **Hạn chế & hướng mở rộng**.

## Ảnh Wireshark cần chụp (yêu cầu mục 7.3 của đề)
- UDP broadcast: filter `udp.port == 9999` → thấy `HELLO|<name>|<port>|online` mỗi 3s tới 255.255.255.255. Giải thích: connectionless, không handshake.
- TCP 3-way handshake: filter `tcp.port == 5000` (hoặc port peer), bấm `/chat` → thấy `SYN`, `SYN-ACK`, `ACK`, sau đó frame đầu là `HELLO` (4 byte độ dài + JSON).
- Bonus: chuỗi `MESSAGE` → `ACK`; `FILE_OFFER` → `FILE_CHUNK`… trên kết nối thứ hai.
- Cùng máy (loopback): chọn interface `Loopback`/`lo`.
