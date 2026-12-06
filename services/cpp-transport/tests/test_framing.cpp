// Unit test framing: chia nhỏ (byte-by-byte), gộp nhiều frame, JSON sai, frame quá lớn, data nhị phân, SHA-256.
#include <cassert>
#include <cstdio>
#include <thread>
#include <sys/socket.h>
#include "framing.hpp"
#include "hash.hpp"

static void pair(socket_t sv[2]) { int r = socketpair(AF_UNIX, SOCK_STREAM, 0, sv); assert(r == 0); (void)r; }

int main() {
  net_init();
  socket_t sv[2];
  pair(sv);

  // 1) Gửi từng byte một -> recv_frame vẫn ghép đúng
  {
    json h = {{"type", "MESSAGE"}, {"message_id", "m1"}, {"content", "xin chào"}};
    std::thread t([&] {
      std::string body = h.dump();
      uint32_t l = htonl(body.size());
      std::string all(reinterpret_cast<char *>(&l), 4); all += body;
      for (char c : all) send(sv[0], &c, 1, 0);
    });
    json got; std::vector<uint8_t> d;
    assert(recv_frame(sv[1], got, d) == FrameResult::OK);
    assert(got["content"] == "xin chào");
    t.join();
  }
  // 2) Hai frame gộp trong một lần send
  {
    json a = {{"type", "A"}}, b = {{"type", "B"}};
    std::string buf;
    for (json *j : {&a, &b}) { std::string s = j->dump(); uint32_t l = htonl(s.size()); buf.append((char *)&l, 4); buf += s; }
    send(sv[0], buf.data(), buf.size(), 0);
    json g; std::vector<uint8_t> d;
    assert(recv_frame(sv[1], g, d) == FrameResult::OK && g["type"] == "A");
    assert(recv_frame(sv[1], g, d) == FrameResult::OK && g["type"] == "B");
  }
  // 3) JSON sai (T11): BAD_JSON, stream vẫn đồng bộ
  {
    std::string bad = "{not json"; uint32_t l = htonl(bad.size());
    send(sv[0], &l, 4, 0); send(sv[0], bad.data(), bad.size(), 0);
    send_frame(sv[0], {{"type", "OK"}});
    json g; std::vector<uint8_t> d;
    assert(recv_frame(sv[1], g, d) == FrameResult::BAD_JSON);
    assert(recv_frame(sv[1], g, d) == FrameResult::OK && g["type"] == "OK");
  }
  // 4) Thiếu trường type
  {
    std::string s = "{\"x\":1}"; uint32_t l = htonl(s.size());
    send(sv[0], &l, 4, 0); send(sv[0], s.data(), s.size(), 0);
    json g; std::vector<uint8_t> d;
    assert(recv_frame(sv[1], g, d) == FrameResult::BAD_JSON);
  }
  // 5) Dữ liệu nhị phân đi kèm + SHA-256 test vector
  {
    std::vector<uint8_t> blob(100000); for (size_t i = 0; i < blob.size(); ++i) blob[i] = i * 31;
    std::thread t([&] { send_frame(sv[0], {{"type", "FILE_CHUNK"}, {"chunk_index", 7}}, blob.data(), blob.size()); });
    json g; std::vector<uint8_t> d;
    assert(recv_frame(sv[1], g, d) == FrameResult::OK);
    assert(d == blob && g["chunk_index"] == 7);
    t.join();
    assert(sha256_hex("abc", 3) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  }
  // 6) Frame vượt giới hạn (T12): bị từ chối trước khi cấp phát
  {
    uint32_t l = htonl(MAX_JSON_BYTES + 1);
    send(sv[0], &l, 4, 0);
    json g; std::vector<uint8_t> d;
    assert(recv_frame(sv[1], g, d) == FrameResult::TOO_LARGE);
  }
  // 7) Peer đóng giữa chừng
  {
    uint32_t l = htonl(50); send(sv[0], &l, 4, 0); send(sv[0], "{\"ty", 4, 0);
    sock_close(sv[0]);
    json g; std::vector<uint8_t> d;
    assert(recv_frame(sv[1], g, d) == FrameResult::CLOSED);
  }
  // 8) Byte-exact với shared/protocol/test_vectors.json (cùng frame_hex với Python)
  {
    socket_t p2[2]; pair(p2);
    send_frame(p2[0], {{"type", "HEARTBEAT"}, {"sender_id", "A"}, {"timestamp", 1}});
    std::string expect = "\x00\x00\x00""\x32" + std::string("{\"sender_id\":\"A\",\"timestamp\":1,\"type\":\"HEARTBEAT\"}");
    char buf[256]; int n = (int)recv(p2[1], buf, sizeof buf, 0);
    assert(std::string(buf, n) == expect);
  }
  std::puts("test_framing: ALL PASSED");
  return 0;
}
