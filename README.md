# P2P Chat — LAN Chat & File Sharing + Fault-Tolerant P2P Messaging (C++ · Python · Java)

Ứng dụng chat P2P trong mạng LAN: **UDP** để khám phá/trạng thái, **TCP** để chat và truyền file, có **ACK / retry / chống trùng / phục hồi** khi mất kết nối.
Ba ngôn ngữ cùng tạo nên một sản phẩm (mỗi node = 3 tiến trình + giao diện Web hoặc Console):

```
 Browser (index.html) ──HTTP/WebSocket──┐        Console (cli.py) ──HTTP/WS──┐
                                        ▼                                    ▼
                          ┌──────────────────────────────┐
                          │ PYTHON hub                    │  Gateway · UDP discovery (HELLO|…)
                          │ gateway · discovery · failure │  Failure detector ONLINE→SUSPECTED→OFFLINE
                          │ detector · retry/backoff      │  Retry Scheduler (exp. backoff + jitter)
                          └───────┬──────────────┬────────┘
              JSON-lines :ctrl    │              │  JSON-lines :api
                          ┌───────▼──────┐  ┌────▼───────────────────┐
                          │ C++ transport│◄─┤ JAVA messaging          │  Message ID, Outbox/Inbox (SQLite),
                          │ TCP listener │  │ ACK/NACK · dedup · sync │  dedup, ACK sau khi lưu, recovery
                          │ framing·HB   │  └─────────────────────────┘
                          │ file transfer│
                          └───────┬──────┘
                                  │ TCP trực tiếp  [4B len][JSON](+binary)
                                  ▼
                              Peer khác (cùng 3 dịch vụ)        UDP 9999: HELLO|name|tcp_port|status
```

Gateway chỉ điều phối; tin nhắn đi **trực tiếp C++ ↔ C++ qua TCP**, không qua server trung tâm.

## 1. Cấu trúc thư mục

```
frontend/index.html              Web UI (1 file, không build)
services/cpp-transport/          C++17: TCP listener/client, framing, heartbeat, file transfer (CMake, OpenSSL, nlohmann/json vendored)
services/python-hub/             Python 3.10+ (chỉ thư viện chuẩn): hub.py gateway.py discovery.py peers.py retry.py ws.py cli.py
services/java-messaging/         Java 17 + Maven: Db.java (SQLite) MessageManager.java ApiServer.java TransportClient.java
shared/protocol/                 PROTOCOL.md + test_vectors.json (hợp đồng chung 3 ngôn ngữ)
tests/                           unit (C++/Python) + E2E (basic, fault-tolerance)
benchmarks/bench_messaging.py    đo Delivery ratio, latency avg/P95, throughput
run_node.py                      chạy 1 node đầy đủ (3 tiến trình)
docs/REPORT_TEMPLATE.md          khung báo cáo + hướng dẫn chụp Wireshark
```

## 2. Cài đặt

| Thành phần | Cần |
|---|---|
| C++ | g++/clang (C++17), CMake ≥ 3.16, OpenSSL dev (`sudo apt install build-essential cmake libssl-dev`) |
| Java | JDK 17+, Maven (`sudo apt install openjdk-17-jdk maven`) — tải Jackson + sqlite-jdbc tự động |
| Python | 3.10+, **không cần pip install** |

```bash
./scripts/build.sh            # Linux/macOS/WSL  (Windows: scripts\build.bat)
```
Hoặc thủ công: `cmake -S services/cpp-transport -B services/cpp-transport/build && cmake --build services/cpp-transport/build` và `cd services/java-messaging && mvn -q package`.

### Visual Studio 2022 (C++ transport)
Visual Studio mở được thư mục CMake, nên dùng cho **phần C++** (build/debug). Java và Python chạy bằng dòng lệnh/launcher.
1. Installer: workload **Desktop development with C++** (đã gồm CMake + vcpkg). `VCPKG_ROOT` được đặt sẵn trong *Developer PowerShell for VS* (VS ≥ 17.6; nếu chưa: `vcpkg integrate install` hoặc tự đặt biến môi trường `VCPKG_ROOT`).
2. **File ▸ Open ▸ Folder…** → chọn `services/cpp-transport` → chọn cấu hình **Windows x64 Release (vcpkg)** → VS tự cài OpenSSL qua `vcpkg.json` và configure (lần đầu vài phút).
3. **Build ▸ Build All** → `services/cpp-transport/build/p2p_transport.exe` (launcher tự tìm đường dẫn này).
4. Java: trong Developer PowerShell `cd services\java-messaging; mvn -q package`.
5. Chạy cả node, đứng debug C++ trong VS: ở dropdown *Startup item* chọn `p2p_transport (Quan, index 1)` (F5), đồng thời ở terminal: `python run_node.py --name Quan --index 1 --no-cpp`.
   Muốn chạy không debug thì bỏ `--no-cpp`.

### Windows: chạy nhanh không cần build (cho người chấm)
Cần **Python 3.10+** (tick *Add python.exe to PATH*) và **Java 17+** (vd. Temurin từ adoptium.net). Không cần CMake, Maven, Visual Studio hay OpenSSL.
1. Clone hoặc tải ZIP repo, mở thư mục, **double-click `start.bat`**.
2. Script kiểm tra Python/Java rồi mở 2 node demo trên cùng máy (Quan, Minh), mỗi node một cửa sổ, trình duyệt tự mở giao diện của từng node.
3. Lần đầu Windows Firewall hỏi → **Allow** (mạng Private).
4. Chat với máy khác trong LAN: `start.bat TenCuaBan` trên mỗi máy (tên khác nhau).

Bản build sẵn nằm trong `bin/`: `bin/windows/p2p_transport.exe` (cross-compile bằng MinGW-w64, OpenSSL 3.0.15 link tĩnh nên không cần DLL ngoài) và `bin/java-messaging.jar`. `run_node.py` chỉ dùng chúng khi không có bản tự build trong `services/*/build` hoặc `target`.

### macOS: chạy nhanh không cần build
Cần **Python 3.10+** (python.org; Python 3.9 đi kèm Xcode là quá cũ) và **Java 17+** (adoptium.net).
1. Clone repo (khuyên dùng `git clone`), mở thư mục trong Finder, **double-click `start.command`** (hoặc `./start.command` trong Terminal).
2. Nếu tải ZIP từ trình duyệt, macOS có thể chặn lần đầu: chuột phải `start.command` → **Open** → **Open**. Script tự gỡ cờ quarantine cho `bin/macos/p2p_transport`.
3. Chat với máy khác trong LAN: `./start.command TenCuaBan`. Ctrl+C trong cửa sổ Terminal để tắt node.

`bin/macos/p2p_transport` là bản universal (Intel + Apple Silicon, macOS 11+), do workflow `.github/workflows/prebuilt.yml` build trên máy macOS của GitHub; workflow này cũng chạy thử `e2e_basic.py` bằng bản build sẵn trên Windows và macOS thật.

### Windows (native)
1. Cài: **Python 3.10+** (tick *Add to PATH*), **JDK 17**, **Maven**, **CMake**, **Visual Studio Build Tools** (workload *Desktop development with C++*), **OpenSSL** (bản "Win64 OpenSSL" của Shining Light, hoặc `vcpkg install openssl:x64-windows`).
2. Mở *x64 Native Tools Command Prompt* → `set OPENSSL_ROOT_DIR=C:\Program Files\OpenSSL-Win64` → `scripts\build.bat`
   (hoặc `scripts\build.bat` trong MSYS2/MinGW; file exe nằm ở `services\cpp-transport\build\Release\p2p_transport.exe`, launcher tự tìm).
   Cần có `libcrypto-3-x64.dll` cạnh exe hoặc trong PATH (thư mục `bin` của OpenSSL).
3. Chạy: `python run_node.py --name Quan` · Console: `python services\python-hub\cli.py --name Quan`
4. Lần đầu Windows hỏi Firewall → **Allow** cho Python, Java, `p2p_transport.exe` (mạng Private). Không cho phép thì UDP broadcast/TCP từ máy khác sẽ không tới.
5. Nhiều máy: dùng cùng Wi-Fi/LAN, đặt mạng ở chế độ *Private*. **WSL2 không nên dùng để demo 2 máy** (mạng NAT, không nhận broadcast LAN).

## 3. Chạy

**Nhiều node trên 1 máy** (mỗi `--index` dùng bộ cổng riêng: TCP 5000+i, web 8080+i):
```bash
python3 run_node.py --name Quan --index 1      # terminal 1  → mở sẵn trình duyệt
python3 run_node.py --name Minh --index 2      # terminal 2
python3 services/python-hub/cli.py --name Quan # (tuỳ chọn) giao diện Console của node Quan
```
**Nhiều máy cùng LAN**: mỗi máy `python3 run_node.py --name <TênDuyNhất>` (cổng mặc định). Tên phải **duy nhất** (là `peer_id`).
Discovery gửi HELLO tới broadcast của **từng card mạng IPv4** (máy Windows có card ảo Hyper-V/WSL/VPN vẫn ra đúng card LAN), trả lời unicast cho máy vừa gửi HELLO, và khi một máy kết nối TCP tới thì máy kia tự thêm máy đó vào danh sách. Vì vậy chỉ cần một chiều nhìn thấy nhau là đủ. Dòng `[discovery] ... card mạng IPv4: ...` in lúc khởi động cho biết đang broadcast ra card nào.
Nếu vẫn không thấy nhau: thêm `--bcast <IP máy kia>` (hoặc `192.168.1.255`; nhiều địa chỉ cách nhau dấu phẩy). Windows: cho phép Python/`p2p_transport.exe`/`java` qua Firewall (UDP 9999, TCP 5000). macOS: cho phép đúng file `python3` đang chạy (vd. Anaconda) trong Firewall.
**macOS và cổng 5000**: AirPlay Receiver chiếm sẵn cổng 5000, nên `run_node.py` tự chọn cổng TCP trống khác (in ra `dùng cổng 5050 thay thế`); máy khác biết cổng mới qua HELLO. Muốn cố định cổng: `--tcp-port 5055`.
Link Web UI (kèm token phiên) được in ra khi node khởi động; Gateway chỉ lắng nghe `127.0.0.1`.

### Lệnh Console (đúng đề)
`/list` · `/chat <name|number>` · `<text>` · `/send <file>` · `/leave` · `/status <online|away>` · `/help` · `/quit`
Tin đến khi đang gõ: xoá dòng nhập → in tin → vẽ lại `> ` + phần đã gõ (phương án (b) của đề, có khoá màn hình). Tin từ người khác (không phải partner hiện tại) → `[*] New message from Huy (2 unread)`, xem lại khi `/chat Huy`.
Web UI: danh sách online có trạng thái/unread, chat, ✓ đã nhận (ACK), gửi file kèm thanh tiến trình, banner khi peer offline.

## 4. Thread model

| Tiến trình | Thread | Chờ gì | Việc |
|---|---|---|---|
| C++ | main | tín hiệu | khởi động/dừng |
| | P2P acceptor + 1 thread/kết nối đến | `accept()` | handshake, rồi **receiver** của kết nối (chat) hoặc nhận file (kết nối FILE) |
| | receiver (1/peer) | `recv_frame()` | HEARTBEAT, chuyển PACKET_IN cho Java |
| | heartbeat | timer 3s | gửi HEARTBEAT, đóng kết nối im lặng >10s |
| | file sender (1/lần gửi) | — | gửi file trên kết nối riêng |
| | control acceptor + 1 thread/client | lệnh từ Python/Java | |
| Python | asyncio: UDP broadcaster (3s), UDP listener, failure detector (1s), retry scheduler (0.5s), HTTP/WS | | |
| Java | retry timer (2s), API acceptor, transport client | | dữ liệu dùng chung bảo vệ bằng `synchronized` / SQLite |

Mỗi kết nối có **mutex ghi riêng** (không xen kẽ byte giữa các thread).

## 5. Kiểm thử đã chạy (Linux; CI chạy thêm `e2e_basic` trên Windows và macOS)

```bash
services/cpp-transport/build/test_framing     # framing: chia từng byte, gộp frame, JSON sai, frame quá lớn, đóng giữa chừng, SHA-256, byte-exact với vector
python3 tests/test_python_units.py            # UDP parse, failure detector, backoff+jitter, WebSocket, vector chung
# E2E (chạy 2 node trước: --index 1 --name Quan, --index 2 --name Minh):
python3 tests/e2e_basic.py                    # discovery, status, chat 2 chiều + ACK, thứ tự seq, unread, file 3 MB + 40 MB (SHA-256), chat khi đang truyền file, upload Web, lỗi file/offline
python3 tests/e2e_fault.py                    # tự khởi động node: crash→pending→recovery, mất 40% ACK→dedup, crash+restart giữ Inbox, crash trước khi lưu Inbox (T09), 4 peer gửi đồng thời 800 tin (T10), 1 peer chết không ảnh hưởng peer khác
```
Bao phủ test case PDF: T02, T03, T04, T05, T06, T07, T08, T09, T10, T11, T12 (mức unit framing), T13; T01 (WS) được dùng bởi Console/benchmark.
T09 dùng cờ test `run_node.py --crash-before-store N`: Java dừng đột ngột (`halt`) khi nhận tin mới thứ N, trước khi ghi Inbox và trước khi ACK. T10: 4 peer gửi 100 tin/peer tới 1 node, đồng thời node đó gửi 100 tin tới từng peer (800 tin, 8 luồng). Log từng node của e2e_fault nằm ở `<data-dir tạm>/<tên>.log`.

## 6. Benchmark
`python3 benchmarks/bench_messaging.py --sender Quan --receiver Minh --count 500 --size 1024 --runs 5` (kích thước 100/1024/10240). Kết quả đo (cấu hình máy, trung bình ± độ lệch chuẩn) được trình bày trong báo cáo của nhóm. Có thể so sánh retry strategy bằng `run_node.py --retry-strategy fixed|exp|exp_jitter` và mô phỏng mất ACK bằng `--drop-ack 40`.

## 7. Đối chiếu yêu cầu

| Yêu cầu | Trạng thái |
|---|---|
| LAN Chat 3.1–3.4: UDP 3s/10s, online/away, TCP chat, unread, file có % + thư mục `downloads/`, chat song song file | ✅ |
| CLI đúng bảng lệnh + redraw khi đang gõ | ✅ (Console) + Web UI |
| Thread model 5.1, framing, `recv_exact`, xử lý lỗi (đứt kết nối, peer offline, file thiếu, xoá file dở) | ✅ |
| Web P2P Chat: Web UI + Gateway + C++/Python/Java có vai trò thật; TCP P2P trực tiếp | ✅ |
| Heartbeat + timeout, ACK, Outbox/Inbox, dedup theo message_id, retry exponential backoff + jitter, recovery (SYNC) | ✅ |
| Framing `[4B BE][JSON]`, các type HELLO/HEARTBEAT/MESSAGE/ACK/NACK/SYNC/DISCONNECT, giới hạn payload | ✅ |
| Phần mở rộng PDF (Sliding Window, Gossip, E2E encryption, NAT traversal) | ❌ chưa làm (đề ghi là tuỳ chọn) |
| P2PShare: chunk 256 KiB, SHA-256 từng chunk + toàn file, giới hạn/sanitize, `.part`, mã lỗi | ✅ áp dụng cho truyền file |
| P2PShare: Tracker, Bitfield, tải đa nguồn, Rarest First, Resume | ❌ **chưa làm** (là hệ thống riêng) |
| Báo cáo, ảnh Wireshark (UDP broadcast, TCP 3-way handshake) | ✅ trong báo cáo nộp kèm |
| Demo 2 máy | ⏳ demo trực tiếp |

## 8. Ghi chú / hạn chế
- Kiểm thử đầy đủ trên Linux; Windows và macOS (Intel + Apple Silicon) được CI chạy `e2e_basic` bằng bản build sẵn trong `bin/`. Lớp tương thích Winsock nằm trong `compat.hpp`.
- `peer_id` = tên → hai máy trùng tên sẽ xung đột. Chưa mã hoá/xác thực (token chỉ bảo vệ Gateway cục bộ).
- `services/cpp-transport` thay cho bản TCPChat đầu tiên của nhóm (giao thức `MSG|len|…`, đã gỡ khỏi repo, còn trong lịch sử git). Các lỗi đã sửa so với bản cũ: gửi file và chat chung 1 socket (xen kẽ byte), `send()` không lặp đến khi gửi hết, `std::function` dùng trước khi include.
