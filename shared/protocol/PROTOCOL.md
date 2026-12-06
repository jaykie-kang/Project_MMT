# Đặc tả giao thức (hợp đồng chung cho C++ / Python / Java)

Mọi thay đổi giao thức phải cập nhật đồng thời: file này, `test_vectors.json`, và test của cả 3 service.

## 1. UDP presence (Python ↔ Python, cổng 9999)

Một datagram text, gửi broadcast mỗi **3 giây**:

```
HELLO|<name>|<tcp_port>|<status>        status = online | away
```

Peer không nghe thấy trong **10 giây** bị xóa. Failure detector: `ONLINE` → (≥6s) `SUSPECTED` → (≥10s) `OFFLINE`.
Nguồn "đã nghe thấy" = UDP HELLO **hoặc** HEARTBEAT_ACK trên TCP. Gói sai định dạng bị bỏ qua.

## 2. TCP peer ↔ peer (C++ Transport)

Framing: `[4 byte uint32 big-endian = độ dài JSON][JSON UTF-8][nếu JSON có data_length>0: đúng data_length byte nhị phân]`

- Giới hạn: JSON ≤ 1 MiB, data ≤ 1 MiB (kiểm tra **trước** khi cấp phát). Đọc bằng `recv_exact`.
- `peer_id` = tên người dùng (duy nhất trong LAN). `sender_id` do **transport ghi đè** bằng peer_id đã handshake (chống giả mạo).

Trường chung: `protocol_version` (=1), `type`, `message_id`, `sender_id`, `receiver_id`, `sequence_number`, `timestamp` (ms), `content`.

| type | mục đích | trường chính |
|---|---|---|
| `HELLO` | handshake (cả 2 chiều) | `protocol_version`, `sender_id`, `purpose` = `CHAT`\|`FILE`, `listen_port` |
| `HEARTBEAT` / `HEARTBEAT_ACK` | còn sống (3s); 10s không nhận gì → đóng | `timestamp` (echo để tính RTT) |
| `MESSAGE` | tin nhắn | `message_id`(UUID), `sequence_number`, `content` |
| `ACK` | đã lưu Inbox | `message_id`, `ack_status` = `STORED`\|`DUPLICATE` |
| `NACK` | gói sai | `message_id`, `error_code` |
| `SYNC_REQUEST` / `SYNC_RESPONSE` | recovery sau reconnect | `acked_through` = seq liên tục lớn nhất đã lưu |
| `DISCONNECT` | rời có chủ đích | `content` = `leave`\|`shutdown` |
| `ERROR` | lỗi | `error_code` ∈ `BAD_REQUEST`, `UNSUPPORTED_VERSION`, `FRAME_TOO_LARGE`, … |

### Truyền file (kết nối TCP **riêng**, `purpose=FILE`; chat không bị chặn)

```
S→R FILE_OFFER   {transfer_id, file_name, file_size, chunk_size(256KiB), chunk_count, file_sha256}
R→S FILE_ACCEPT  {accept:true} | {accept:false, reason}
S→R FILE_CHUNK   {transfer_id, chunk_index, chunk_sha256, data_length} + bytes      (lặp chunk_count lần)
R→S FILE_RESULT  {ok:true} | {ok:false, error}      error ∈ HASH_MISMATCH, FILE_HASH_MISMATCH, BAD_CHUNK, DISK_ERROR, CONNECTION_LOST
```

Receiver: sanitize tên file (chặn path traversal), kiểm tra `chunk_count == ceil(size/chunk_size)`, giới hạn 8 GiB, xác minh SHA-256 từng chunk và toàn file, ghi `name.part` rồi đổi tên; lỗi/đứt kết nối → **xóa file dở**.

## 3. Control API nội bộ (JSON mỗi dòng, chỉ 127.0.0.1)

**C++ (`--ctrl-port`)** — lệnh: `PEER_UPSERT{peer_id,ip,port}`, `PEER_REMOVE`, `CONNECT{peer_id}`, `DISCONNECT`, `SEND{peer_id,packet}`, `SEND_FILE{peer_id,path,transfer_id}`, `PING`.
Sự kiện: `STATE`, `PEER_UP`, `PEER_DOWN{reason}`, `PACKET_IN{peer_id,packet}`, `HEARTBEAT{rtt_ms}`, `SEND_FAILED`, `CONNECT_FAILED`, `FILE_START|PROGRESS|DONE|FAILED`.

**Java (`--api-port`)** — `{"id":n,"cmd":...}` → `{"id":n,"ok":...}`: `SEND_MESSAGE`, `GET_HISTORY`, `MARK_READ`, `GET_UNREAD`, `PENDING_PEERS`, `STATS`. Sự kiện đẩy: `MESSAGE_RECEIVED`, `MESSAGE_STATUS`.

## 4. Vòng đời tin nhắn (at-least-once + dedup bền vững)

1. Java: sinh `message_id`, `seq` tăng dần theo peer, **lưu Outbox `PENDING`** → rồi mới gửi qua C++.
2. Receiver Java: `INSERT OR IGNORE` vào Inbox (SQLite, `synchronous=FULL`) → **sau đó** mới gửi `ACK`. Trùng `message_id` ⇒ không lưu/hiển thị lại nhưng vẫn `ACK`.
3. Sender nhận `ACK` → `ACKNOWLEDGED`. Chưa ACK: retry backoff 2s,4s,8s,16s,30s.
4. Peer kết nối lại (`PEER_UP`): hai phía gửi `SYNC_REQUEST`; bên nhận đánh dấu ACKNOWLEDGED mọi tin `seq ≤ acked_through`, trả `SYNC_RESPONSE`, rồi gửi lại các tin `PENDING` còn lại theo thứ tự seq.

Không tuyên bố exactly-once ở tầng mạng: at-least-once + dedup theo `message_id` ⇒ hiển thị một lần.
