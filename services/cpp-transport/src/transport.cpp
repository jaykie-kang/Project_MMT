#include "transport.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <sys/stat.h>
#ifdef _WIN32
  #include <direct.h>
  #define MKDIR(p) _mkdir(p)
#else
  #define MKDIR(p) mkdir(p, 0755)
#endif
#include "hash.hpp"

static long long nowMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
}
static long long wallMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
static void logf(const std::string &s) { std::cerr << "[transport] " << s << std::endl; }

// ════════════════════════════════════════════════════════════════════════════
// start / stop
// ════════════════════════════════════════════════════════════════════════════
static socket_t listenOn(const char *ip, int port) {
  socket_t s = socket(AF_INET, SOCK_STREAM, 0);
  if (s == INVALID_SOCK) return INVALID_SOCK;
  int one = 1;
  setsockopt(s, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char *>(&one), sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(static_cast<uint16_t>(port));
  inet_pton(AF_INET, ip, &a.sin_addr);
  if (bind(s, reinterpret_cast<sockaddr *>(&a), sizeof a) < 0 || listen(s, 16) < 0) { sock_close(s); return INVALID_SOCK; }
  return s;
}

bool Transport::start() {
  MKDIR(cfg_.download_dir.c_str());
  p2pSock_  = listenOn("0.0.0.0", cfg_.p2p_port);
  ctrlSock_ = listenOn("127.0.0.1", cfg_.ctrl_port);
  if (p2pSock_ == INVALID_SOCK)  { logf("bind P2P port " + std::to_string(cfg_.p2p_port) + " that bai"); return false; }
  if (ctrlSock_ == INVALID_SOCK) { logf("bind control port " + std::to_string(cfg_.ctrl_port) + " that bai"); return false; }
  running_ = true;
  std::thread(&Transport::p2pAcceptLoop, this).detach();
  std::thread(&Transport::ctrlAcceptLoop, this).detach();
  std::thread(&Transport::heartbeatLoop, this).detach();
  logf("name=" + cfg_.name + " P2P tcp=" + std::to_string(cfg_.p2p_port) + " control=127.0.0.1:" + std::to_string(cfg_.ctrl_port));
  return true;
}

void Transport::stop() {
  running_ = false;
  std::vector<std::shared_ptr<Conn>> all;
  { std::lock_guard<std::mutex> l(mu_); for (auto &kv : conns_) all.push_back(kv.second); }
  for (auto &c : all) {                       // thông báo DISCONNECT có chủ đích
    c->send({{"type", "DISCONNECT"}, {"sender_id", cfg_.name}, {"content", "shutdown"}});
    c->kill();
  }
  if (p2pSock_ != INVALID_SOCK) { sock_shutdown(p2pSock_); sock_close(p2pSock_); }
  if (ctrlSock_ != INVALID_SOCK) { sock_shutdown(ctrlSock_); sock_close(ctrlSock_); }
}

json Transport::hello(const char *purpose) const {
  return {{"type", "HELLO"}, {"protocol_version", 1}, {"sender_id", cfg_.name},
          {"purpose", purpose}, {"listen_port", cfg_.p2p_port}, {"timestamp", wallMs()}};
}

// ════════════════════════════════════════════════════════════════════════════
// Control API
// ════════════════════════════════════════════════════════════════════════════
void Transport::emit(const json &ev) {
  std::string line = ev.dump() + "\n";
  std::lock_guard<std::mutex> l(ctrlMu_);
  for (socket_t s : ctrlClients_) send_all(s, line.data(), line.size());   // lỗi: reader loop sẽ dọn
}

void Transport::ctrlAcceptLoop() {
  while (running_) {
    socket_t c = accept(ctrlSock_, nullptr, nullptr);
    if (c == INVALID_SOCK) { if (!running_) break; continue; }
    std::thread(&Transport::ctrlClientLoop, this, c).detach();
  }
}

void Transport::ctrlClientLoop(socket_t s) {
  {
    std::lock_guard<std::mutex> l(ctrlMu_);
    ctrlClients_.push_back(s);
  }
  // Snapshot trạng thái cho client mới
  json st = {{"event", "STATE"}, {"name", cfg_.name}, {"connected", json::array()}};
  { std::lock_guard<std::mutex> l(mu_); for (auto &kv : conns_) st["connected"].push_back(kv.first); }
  { std::string line = st.dump() + "\n"; std::lock_guard<std::mutex> l(ctrlMu_); send_all(s, line.data(), line.size()); }

  std::string buf;
  char tmp[4096];
  while (running_) {
    int n = static_cast<int>(recv(s, tmp, sizeof tmp, 0));
    if (n <= 0) break;
    buf.append(tmp, n);
    if (buf.size() > (4u << 20)) break;
    size_t pos;
    while ((pos = buf.find('\n')) != std::string::npos) {
      std::string line = buf.substr(0, pos);
      buf.erase(0, pos + 1);
      if (line.empty()) continue;
      json c = json::parse(line, nullptr, false);
      if (c.is_discarded() || !c.is_object()) { emit({{"event", "ERROR"}, {"error_code", "BAD_REQUEST"}}); continue; }
      handleCommand(c);
    }
  }
  {
    std::lock_guard<std::mutex> l(ctrlMu_);
    ctrlClients_.erase(std::remove(ctrlClients_.begin(), ctrlClients_.end(), s), ctrlClients_.end());
  }
  sock_close(s);
}

void Transport::handleCommand(const json &c) {
  std::string cmd  = c.value("cmd", "");
  std::string peer = c.value("peer_id", "");

  if (cmd == "PING") {
    emit({{"event", "PONG"}});
  } else if (cmd == "PEER_UPSERT") {
    std::lock_guard<std::mutex> l(mu_);
    addrs_[peer] = Addr{c.value("ip", ""), c.value("port", 0)};
  } else if (cmd == "PEER_REMOVE") {
    std::lock_guard<std::mutex> l(mu_);
    addrs_.erase(peer);
  } else if (cmd == "CONNECT") {
    std::thread([this, peer] {
      std::string err;
      if (!connectPeer(peer, err)) emit({{"event", "CONNECT_FAILED"}, {"peer_id", peer}, {"reason", err}});
    }).detach();
  } else if (cmd == "DISCONNECT") {
    disconnectPeer(peer);
  } else if (cmd == "SEND") {
    if (!c.contains("packet") || !c["packet"].is_object()) { emit({{"event", "ERROR"}, {"error_code", "BAD_REQUEST"}}); return; }
    sendPacket(peer, c["packet"]);
  } else if (cmd == "SEND_FILE") {
    std::string tid = c.value("transfer_id", "t-" + std::to_string(wallMs()));
    std::thread(&Transport::sendFileThread, this, peer, c.value("path", ""), tid).detach();
  } else {
    emit({{"event", "ERROR"}, {"error_code", "BAD_REQUEST"}, {"message", "unknown cmd " + cmd}});
  }
}

// ════════════════════════════════════════════════════════════════════════════
// Chat connection management
// ════════════════════════════════════════════════════════════════════════════

/** Quy tắc chống kết nối kép (cả 2 phía cùng connect): giữ kết nối do peer_id nhỏ hơn khởi tạo. */
bool Transport::registerConn(const std::shared_ptr<Conn> &c) {
  std::shared_ptr<Conn> old;
  {
    std::lock_guard<std::mutex> l(mu_);
    auto it = conns_.find(c->peer);
    if (it != conns_.end() && it->second->alive) {
      if (c->initiator > it->second->initiator) return false;   // giữ cái cũ
      old = it->second;                                         // initiator nhỏ hơn hoặc reconnect -> thay thế
    }
    conns_[c->peer] = c;
  }
  if (old) old->kill();   // chatReceiver của old sẽ thấy conns_[peer] != old nên không phát PEER_DOWN
  return true;
}

bool Transport::connectPeer(const std::string &id, std::string &err) {
  Addr a;
  {
    std::lock_guard<std::mutex> l(mu_);
    auto it = conns_.find(id);
    if (it != conns_.end() && it->second->alive) return true;
    auto ad = addrs_.find(id);
    if (ad == addrs_.end()) { err = "UNKNOWN_PEER"; return false; }
    if (!connecting_.insert(id).second) { err = "ALREADY_CONNECTING"; return false; }
    a = ad->second;
  }
  struct Guard { Transport *t; std::string id; ~Guard() { std::lock_guard<std::mutex> l(t->mu_); t->connecting_.erase(id); } } guard{this, id};

  socket_t s = dial(a.ip, a.port, 3000, err);
  if (s == INVALID_SOCK) return false;
  set_recv_timeout(s, 5000);
  json h; std::vector<uint8_t> d;
  if (!send_frame(s, hello("CHAT")) || recv_frame(s, h, d) != FrameResult::OK || h.value("type", "") != "HELLO") {
    err = "HANDSHAKE_FAILED"; sock_close(s); return false;
  }
  if (h.value("protocol_version", 0) != 1) { err = "UNSUPPORTED_VERSION"; sock_close(s); return false; }
  if (h.value("sender_id", "") != id) { err = "PEER_ID_MISMATCH"; sock_close(s); return false; }
  set_recv_timeout(s, 0);

  auto c = std::make_shared<Conn>();
  c->sock = s; c->peer = id; c->initiator = cfg_.name; c->lastRecvMs = nowMs();
  if (!registerConn(c)) { sock_close(s); return true; }   // phía kia đã có kết nối ưu tiên
  emit({{"event", "PEER_UP"}, {"peer_id", id}});
  std::thread(&Transport::chatReceiver, this, c, "").detach();
  return true;
}

void Transport::handleIncoming(socket_t s) {
  set_recv_timeout(s, 5000);
  json h; std::vector<uint8_t> d;
  if (recv_frame(s, h, d) != FrameResult::OK || h.value("type", "") != "HELLO" || h.value("sender_id", "").empty()) {
    send_frame(s, {{"type", "ERROR"}, {"error_code", "BAD_REQUEST"}});
    sock_close(s); return;
  }
  if (h.value("protocol_version", 0) != 1) {
    send_frame(s, {{"type", "ERROR"}, {"error_code", "UNSUPPORTED_VERSION"}});
    sock_close(s); return;
  }
  std::string peer = h["sender_id"].get<std::string>();
  std::string purpose = h.value("purpose", "CHAT");

  if (purpose == "FILE") {
    if (!send_frame(s, hello("FILE"))) { sock_close(s); return; }
    receiveFile(s, peer);
    sock_close(s);
    return;
  }

  // Địa chỉ thật của peer (IP nguồn của kết nối + cổng lắng nghe trong HELLO): để phía nhận vẫn biết
  // peer khi UDP discovery chỉ chạy một chiều (vd. máy Mac không nhận được broadcast từ Windows).
  std::string ip;
  sockaddr_in ra{}; socklen_t rl = sizeof ra;
  char buf[INET_ADDRSTRLEN] = {0};
  if (getpeername(s, reinterpret_cast<sockaddr *>(&ra), &rl) == 0 && ra.sin_family == AF_INET &&
      inet_ntop(AF_INET, &ra.sin_addr, buf, sizeof buf)) ip = buf;
  int lport = h.value("listen_port", 0);
  if (!ip.empty() && lport > 0 && lport < 65536) {
    std::lock_guard<std::mutex> l(mu_);
    if (!addrs_.count(peer)) addrs_[peer] = Addr{ip, lport};   // UDP đã biết thì giữ nguyên
  }

  auto c = std::make_shared<Conn>();
  c->sock = s; c->peer = peer; c->initiator = peer; c->lastRecvMs = nowMs();
  {
    std::lock_guard<std::mutex> wl(c->wmu);          // chặn heartbeat chen trước HELLO reply
    if (!registerConn(c)) { sock_close(s); return; }
    if (!send_frame(s, hello("CHAT"))) { c->kill(); }
  }
  set_recv_timeout(s, 0);
  emit({{"event", "PEER_UP"}, {"peer_id", peer}, {"incoming", true}, {"ip", ip}, {"port", lport}});
  chatReceiver(c);                                    // chạy ngay trên thread này
}

void Transport::p2pAcceptLoop() {
  while (running_) {
    socket_t c = accept(p2pSock_, nullptr, nullptr);
    if (c == INVALID_SOCK) { if (!running_) break; continue; }
    int one = 1;
    setsockopt(c, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char *>(&one), sizeof one);
    std::thread(&Transport::handleIncoming, this, c).detach();
  }
}

void Transport::chatReceiver(std::shared_ptr<Conn> c, const std::string &) {
  std::string reason = "connection_closed";
  while (running_ && c->alive) {
    json h; std::vector<uint8_t> d;
    FrameResult r = recv_frame(c->sock, h, d);
    if (r == FrameResult::CLOSED)    { reason = c->alive ? "connection_lost" : "closed_locally"; break; }
    if (r == FrameResult::TOO_LARGE) { c->send({{"type", "ERROR"}, {"error_code", "FRAME_TOO_LARGE"}}); reason = "protocol_violation"; break; }
    if (r == FrameResult::BAD_JSON)  { c->send({{"type", "ERROR"}, {"error_code", "BAD_REQUEST"}}); continue; }
    c->lastRecvMs = nowMs();

    std::string type = h["type"].get<std::string>();
    if (type == "HEARTBEAT") {
      c->send({{"type", "HEARTBEAT_ACK"}, {"sender_id", cfg_.name}, {"timestamp", h.value("timestamp", 0LL)}});
    } else if (type == "HEARTBEAT_ACK") {
      long long ts = h.value("timestamp", 0LL);
      emit({{"event", "HEARTBEAT"}, {"peer_id", c->peer}, {"rtt_ms", ts > 0 ? wallMs() - ts : -1}});
    } else if (type == "DISCONNECT") {
      reason = "remote_left"; break;
    } else if (type == "HELLO" || type == "ERROR") {
      emit({{"event", "PEER_ERROR"}, {"peer_id", c->peer}, {"packet", h}});
    } else {
      h["sender_id"] = c->peer;                       // chống giả mạo sender
      emit({{"event", "PACKET_IN"}, {"peer_id", c->peer}, {"packet", h}});
    }
  }
  bool wasCurrent = false;
  {
    std::lock_guard<std::mutex> l(mu_);
    auto it = conns_.find(c->peer);
    if (it != conns_.end() && it->second == c) { conns_.erase(it); wasCurrent = true; }
  }
  c->kill();
  sock_close(c->sock);
  if (wasCurrent) emit({{"event", "PEER_DOWN"}, {"peer_id", c->peer}, {"reason", reason}});
}

void Transport::heartbeatLoop() {
  while (running_) {
    std::this_thread::sleep_for(std::chrono::milliseconds(cfg_.heartbeat_ms));
    std::vector<std::shared_ptr<Conn>> all;
    { std::lock_guard<std::mutex> l(mu_); for (auto &kv : conns_) all.push_back(kv.second); }
    for (auto &c : all) {
      if (nowMs() - c->lastRecvMs > cfg_.dead_after_ms) { logf("heartbeat timeout: " + c->peer); c->kill(); continue; }
      c->send({{"type", "HEARTBEAT"}, {"sender_id", cfg_.name}, {"timestamp", wallMs()}});
    }
  }
}

void Transport::sendPacket(const std::string &peer, json packet) {
  std::shared_ptr<Conn> c;
  { std::lock_guard<std::mutex> l(mu_); auto it = conns_.find(peer); if (it != conns_.end() && it->second->alive) c = it->second; }
  std::string mid = packet.value("message_id", "");
  if (!c) { emit({{"event", "SEND_FAILED"}, {"peer_id", peer}, {"message_id", mid}, {"reason", "NOT_CONNECTED"}}); return; }
  packet["protocol_version"] = 1;
  packet["sender_id"] = cfg_.name;
  packet["receiver_id"] = peer;
  if (!packet.contains("timestamp")) packet["timestamp"] = wallMs();
  if (!c->send(packet)) emit({{"event", "SEND_FAILED"}, {"peer_id", peer}, {"message_id", mid}, {"reason", "WRITE_ERROR"}});
}

void Transport::disconnectPeer(const std::string &peer) {
  std::shared_ptr<Conn> c;
  { std::lock_guard<std::mutex> l(mu_); auto it = conns_.find(peer); if (it != conns_.end()) c = it->second; }
  if (!c) return;
  c->send({{"type", "DISCONNECT"}, {"sender_id", cfg_.name}, {"content", "leave"}});
  c->kill();
}

// ════════════════════════════════════════════════════════════════════════════
// File transfer (kết nối riêng, chunk 256 KiB + SHA-256 từng chunk và toàn file)
// ════════════════════════════════════════════════════════════════════════════
static std::string baseName(const std::string &p) {
  size_t i = p.find_last_of("/\\");
  return i == std::string::npos ? p : p.substr(i + 1);
}

static std::string sanitizeFilename(std::string n) {
  n = baseName(n);                                  // chặn path traversal
  for (char &ch : n) if (ch == ':' || ch == '*' || ch == '?' || ch == '"' || ch == '<' || ch == '>' || ch == '|' || (unsigned char)ch < 32) ch = '_';
  if (n.empty() || n == "." || n == "..") n = "file.bin";
  return n;
}

static bool fileExists(const std::string &p) { struct stat st; return stat(p.c_str(), &st) == 0; }

void Transport::sendFileThread(std::string peer, std::string path, std::string tid) {
  auto fail = [&](const std::string &why) {
    emit({{"event", "FILE_FAILED"}, {"transfer_id", tid}, {"direction", "out"}, {"peer_id", peer}, {"file_name", baseName(path)}, {"reason", why}});
  };
  std::ifstream in(path, std::ios::binary | std::ios::ate);
  if (!in) { fail("FILE_NOT_FOUND"); return; }
  uint64_t size = static_cast<uint64_t>(in.tellg());
  in.seekg(0);
  Addr a;
  { std::lock_guard<std::mutex> l(mu_); auto it = addrs_.find(peer); if (it == addrs_.end()) { fail("UNKNOWN_PEER"); return; } a = it->second; }

  const uint32_t cs = cfg_.chunk_size;
  uint32_t count = static_cast<uint32_t>((size + cs - 1) / cs);

  // Pass 1: SHA-256 toàn file (file_id)
  std::string fileHash;
  {
    Sha256 h; std::vector<char> buf(cs); uint64_t left = size;
    while (left > 0) { size_t n = static_cast<size_t>(std::min<uint64_t>(cs, left)); in.read(buf.data(), n); h.update(buf.data(), n); left -= n; }
    fileHash = h.hex();
    in.clear(); in.seekg(0);
  }

  std::string err;
  socket_t s = dial(a.ip, a.port, 3000, err);
  if (s == INVALID_SOCK) { fail("CONNECT_FAILED"); return; }
  set_recv_timeout(s, 30000);
  json h; std::vector<uint8_t> d;
  if (!send_frame(s, hello("FILE")) || recv_frame(s, h, d) != FrameResult::OK || h.value("type", "") != "HELLO") { fail("HANDSHAKE_FAILED"); sock_close(s); return; }

  std::string name = baseName(path);
  json offer = {{"type", "FILE_OFFER"}, {"sender_id", cfg_.name}, {"transfer_id", tid}, {"file_name", name},
                {"file_size", size}, {"chunk_size", cs}, {"chunk_count", count}, {"file_sha256", fileHash}};
  if (!send_frame(s, offer) || recv_frame(s, h, d) != FrameResult::OK || h.value("type", "") != "FILE_ACCEPT" || !h.value("accept", false)) {
    fail(h.value("reason", "REJECTED")); sock_close(s); return;
  }
  emit({{"event", "FILE_START"}, {"transfer_id", tid}, {"direction", "out"}, {"peer_id", peer}, {"file_name", name}, {"total", size}});

  std::vector<uint8_t> buf(cs);
  uint64_t sent = 0; int lastPct = -1; bool ok = true;
  for (uint32_t i = 0; i < count && ok; ++i) {
    size_t n = static_cast<size_t>(std::min<uint64_t>(cs, size - static_cast<uint64_t>(i) * cs));
    in.read(reinterpret_cast<char *>(buf.data()), n);
    if (static_cast<size_t>(in.gcount()) != n) { fail("READ_ERROR"); ok = false; break; }
    json ch = {{"type", "FILE_CHUNK"}, {"transfer_id", tid}, {"chunk_index", i}, {"chunk_sha256", sha256_hex(buf.data(), n)}};
    if (!send_frame(s, ch, buf.data(), n)) { fail("CONNECTION_LOST"); ok = false; break; }
    sent += n;
    int pct = static_cast<int>(sent * 100 / size);
    if (pct != lastPct) { lastPct = pct; emit({{"event", "FILE_PROGRESS"}, {"transfer_id", tid}, {"direction", "out"}, {"peer_id", peer}, {"file_name", name}, {"percent", pct}, {"bytes", sent}, {"total", size}}); }
  }
  if (ok) {
    if (recv_frame(s, h, d) == FrameResult::OK && h.value("type", "") == "FILE_RESULT" && h.value("ok", false)) {
      emit({{"event", "FILE_PROGRESS"}, {"transfer_id", tid}, {"direction", "out"}, {"peer_id", peer}, {"file_name", name}, {"percent", 100}, {"bytes", size}, {"total", size}});
      emit({{"event", "FILE_DONE"}, {"transfer_id", tid}, {"direction", "out"}, {"peer_id", peer}, {"file_name", name}, {"total", size}});
    } else {
      fail(h.value("error", "NO_RESULT"));
    }
  }
  sock_close(s);
}

void Transport::receiveFile(socket_t s, const std::string &peer) {
  set_recv_timeout(s, 30000);
  json h; std::vector<uint8_t> d;
  if (recv_frame(s, h, d) != FrameResult::OK || h.value("type", "") != "FILE_OFFER") return;

  std::string tid  = h.value("transfer_id", "t-in");
  std::string name = sanitizeFilename(h.value("file_name", ""));
  uint64_t size    = h.value("file_size", 0ULL);
  uint32_t cs      = h.value("chunk_size", 0U);
  uint32_t count   = h.value("chunk_count", 0U);
  std::string want = h.value("file_sha256", "");
  const uint64_t MAX_FILE = 8ULL << 30;

  auto reject = [&](const std::string &why) {
    send_frame(s, {{"type", "FILE_ACCEPT"}, {"accept", false}, {"reason", why}});
    emit({{"event", "FILE_FAILED"}, {"transfer_id", tid}, {"direction", "in"}, {"peer_id", peer}, {"file_name", name}, {"reason", why}});
  };
  if (cs == 0 || cs > MAX_DATA_BYTES || size > MAX_FILE || count != (size + cs - 1) / cs || want.size() != 64) { reject("BAD_REQUEST"); return; }

  // Tên file không trùng: name, name (1), name (2) ...
  std::string dir = cfg_.download_dir + "/";
  std::string finalPath = dir + name;
  for (int k = 1; fileExists(finalPath) && k < 1000; ++k) {
    size_t dot = name.find_last_of('.');
    std::string stem = dot == std::string::npos ? name : name.substr(0, dot);
    std::string ext  = dot == std::string::npos ? "" : name.substr(dot);
    finalPath = dir + stem + " (" + std::to_string(k) + ")" + ext;
  }
  std::string part = finalPath + ".part";
  std::ofstream out(part, std::ios::binary | std::ios::trunc);
  if (!out) { reject("CANNOT_WRITE"); return; }
  if (!send_frame(s, {{"type", "FILE_ACCEPT"}, {"accept", true}})) { out.close(); std::remove(part.c_str()); return; }
  emit({{"event", "FILE_START"}, {"transfer_id", tid}, {"direction", "in"}, {"peer_id", peer}, {"file_name", name}, {"total", size}});

  Sha256 whole;
  uint64_t got = 0; int lastPct = -1; std::string error;
  for (uint32_t i = 0; i < count; ++i) {
    FrameResult r = recv_frame(s, h, d);
    if (r != FrameResult::OK) { error = "CONNECTION_LOST"; break; }
    uint64_t expectLen = std::min<uint64_t>(cs, size - static_cast<uint64_t>(i) * cs);
    if (h.value("type", "") != "FILE_CHUNK" || h.value("chunk_index", 0xFFFFFFFFU) != i || d.size() != expectLen) { error = "BAD_CHUNK"; break; }
    if (sha256_hex(d.data(), d.size()) != h.value("chunk_sha256", "")) { error = "HASH_MISMATCH"; break; }
    out.write(reinterpret_cast<const char *>(d.data()), static_cast<std::streamsize>(d.size()));
    if (!out) { error = "DISK_ERROR"; break; }
    whole.update(d.data(), d.size());
    got += d.size();
    int pct = static_cast<int>(got * 100 / size);
    if (pct != lastPct) { lastPct = pct; emit({{"event", "FILE_PROGRESS"}, {"transfer_id", tid}, {"direction", "in"}, {"peer_id", peer}, {"file_name", name}, {"percent", pct}, {"bytes", got}, {"total", size}}); }
  }
  out.close();
  if (error.empty() && whole.hex() != want) error = "FILE_HASH_MISMATCH";

  if (error.empty()) {
    std::rename(part.c_str(), finalPath.c_str());
    send_frame(s, {{"type", "FILE_RESULT"}, {"transfer_id", tid}, {"ok", true}});
    emit({{"event", "FILE_DONE"}, {"transfer_id", tid}, {"direction", "in"}, {"peer_id", peer}, {"file_name", name}, {"total", size}, {"path", finalPath}});
  } else {
    std::remove(part.c_str());                       // xóa file dở dang
    send_frame(s, {{"type", "FILE_RESULT"}, {"transfer_id", tid}, {"ok", false}, {"error", error}});
    emit({{"event", "FILE_FAILED"}, {"transfer_id", tid}, {"direction", "in"}, {"peer_id", peer}, {"file_name", name}, {"reason", error}});
  }
}
