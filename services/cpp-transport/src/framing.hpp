/**
 * framing.hpp - TCP framing theo shared/protocol/PROTOCOL.md
 *
 *   [4 byte uint32 big-endian: độ dài JSON] [JSON UTF-8]
 *   [nếu JSON có "data_length" > 0: đúng ngần ấy byte nhị phân theo sau]
 *
 * TCP là byte stream: luôn dùng send_all / recv_exact, không giả định
 * 1 lần recv() = 1 packet.
 */
#pragma once
#include <cstdint>
#include <string>
#include <vector>
#include <nlohmann/json.hpp>
#include "compat.hpp"

using json = nlohmann::json;

constexpr uint32_t MAX_JSON_BYTES = 1u << 20;   // 1 MiB control frame
constexpr uint32_t MAX_DATA_BYTES = 1u << 20;   // 1 MiB payload nhị phân

enum class FrameResult { OK, CLOSED, BAD_JSON, TOO_LARGE };

inline bool send_all(socket_t s, const void *buf, size_t n) {
  const char *p = static_cast<const char *>(buf);
  size_t sent = 0;
  while (sent < n) {
    int r = static_cast<int>(send(s, p + sent, static_cast<int>(n - sent), SEND_FLAGS));
    if (r <= 0) return false;
    sent += static_cast<size_t>(r);
  }
  return true;
}

inline bool recv_exact(socket_t s, void *buf, size_t n) {
  char *p = static_cast<char *>(buf);
  size_t got = 0;
  while (got < n) {
    int r = static_cast<int>(recv(s, p + got, static_cast<int>(n - got), 0));
    if (r <= 0) return false;          // 0 = peer đóng, <0 = lỗi/timeout
    got += static_cast<size_t>(r);
  }
  return true;
}

inline bool send_frame(socket_t s, json header, const uint8_t *data = nullptr, size_t n = 0) {
  if (n > 0) header["data_length"] = n;
  std::string body = header.dump();
  if (body.size() > MAX_JSON_BYTES || n > MAX_DATA_BYTES) return false;
  uint32_t len = htonl(static_cast<uint32_t>(body.size()));
  std::string out(reinterpret_cast<char *>(&len), 4);
  out += body;
  if (!send_all(s, out.data(), out.size())) return false;
  return n == 0 || send_all(s, data, n);
}

/**
 * Nhận 1 frame. BAD_JSON: đã đọc hết byte của frame nên stream vẫn đồng bộ,
 * có thể tiếp tục. TOO_LARGE / CLOSED: phải đóng kết nối.
 */
inline FrameResult recv_frame(socket_t s, json &header, std::vector<uint8_t> &data) {
  uint32_t len_be = 0;
  if (!recv_exact(s, &len_be, 4)) return FrameResult::CLOSED;
  uint32_t len = ntohl(len_be);
  if (len == 0 || len > MAX_JSON_BYTES) return FrameResult::TOO_LARGE;   // kiểm tra TRƯỚC khi cấp phát
  std::string body(len, '\0');
  if (!recv_exact(s, &body[0], len)) return FrameResult::CLOSED;

  data.clear();
  header = json::parse(body, nullptr, /*allow_exceptions=*/false);
  if (header.is_discarded() || !header.is_object() || !header.contains("type") || !header["type"].is_string()) {
    header = json::object();
    return FrameResult::BAD_JSON;
  }
  if (header.contains("data_length")) {
    if (!header["data_length"].is_number_unsigned()) return FrameResult::BAD_JSON;
    uint64_t dl = header["data_length"].get<uint64_t>();
    if (dl > MAX_DATA_BYTES) return FrameResult::TOO_LARGE;
    if (dl > 0) {
      data.resize(static_cast<size_t>(dl));
      if (!recv_exact(s, data.data(), data.size())) return FrameResult::CLOSED;
    }
  }
  return FrameResult::OK;
}
