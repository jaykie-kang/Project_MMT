/**
 * transport.hpp - C++ Transport Service (TCP P2P + control API cục bộ)
 *
 * Phát triển từ TCPChat (TCP/tcp_chat.*) nhưng:
 *  - framing [4B length][JSON] thay cho "MSG|len|text"
 *  - mỗi kết nối có mutex ghi riêng (không còn xen kẽ byte giữa 2 thread)
 *  - truyền file chạy trên KẾT NỐI RIÊNG (chat không bị chặn)
 *  - heartbeat/ACK ở tầng transport, dedup/ACK message do Java xử lý
 *
 * Control API (127.0.0.1:ctrl_port, JSON mỗi dòng) - xem shared/protocol/PROTOCOL.md §3.
 */
#pragma once
#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>
#include "framing.hpp"

struct TransportConfig {
  std::string name;                       // peer_id của node này
  int         p2p_port      = 5000;       // TCP listen cho peer khác
  int         ctrl_port     = 7001;       // control API (localhost)
  std::string download_dir  = "./downloads";
  uint32_t    chunk_size    = 256 * 1024; // P2PShare §8.1
  int         heartbeat_ms  = 3000;
  int         dead_after_ms = 10000;
};

class Transport {
 public:
  explicit Transport(TransportConfig cfg) : cfg_(std::move(cfg)) {}
  bool start();
  void stop();

 private:
  struct Conn {
    socket_t sock = INVALID_SOCK;
    std::string peer, initiator;
    std::atomic<bool> alive{true};
    std::atomic<long long> lastRecvMs{0};
    std::mutex wmu;
    bool send(const json &h, const uint8_t *d = nullptr, size_t n = 0) {
      std::lock_guard<std::mutex> l(wmu);
      return send_frame(sock, h, d, n);
    }
    void kill() { if (alive.exchange(false)) sock_shutdown(sock); }
  };
  struct Addr { std::string ip; int port = 0; };

  TransportConfig cfg_;
  std::atomic<bool> running_{false};
  socket_t p2pSock_ = INVALID_SOCK, ctrlSock_ = INVALID_SOCK;

  std::mutex mu_;                                     // bảo vệ conns_, addrs_, connecting_
  std::map<std::string, std::shared_ptr<Conn>> conns_;
  std::map<std::string, Addr> addrs_;
  std::set<std::string> connecting_;

  std::mutex ctrlMu_;
  std::vector<socket_t> ctrlClients_;

  // control
  void ctrlAcceptLoop();
  void ctrlClientLoop(socket_t s);
  void handleCommand(const json &c);
  void emit(const json &ev);

  // chat P2P
  void p2pAcceptLoop();
  void handleIncoming(socket_t s);
  bool connectPeer(const std::string &id, std::string &err);
  bool registerConn(const std::shared_ptr<Conn> &c);
  void chatReceiver(std::shared_ptr<Conn> c, const std::string &reason0 = "");
  void heartbeatLoop();
  void sendPacket(const std::string &peer, json packet);
  void disconnectPeer(const std::string &peer);

  // file
  void sendFileThread(std::string peer, std::string path, std::string tid);
  void receiveFile(socket_t s, const std::string &peer);
  json  hello(const char *purpose) const;
};
