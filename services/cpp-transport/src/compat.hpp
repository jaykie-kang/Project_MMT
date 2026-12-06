/**
 * compat.hpp - Lớp mỏng che khác biệt giữa POSIX socket và Winsock.
 */
#pragma once
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <string>

#ifdef _WIN32
  #ifndef NOMINMAX
    #define NOMINMAX            // tránh macro min/max của windows.h phá std::min/std::max
  #endif
  #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
  #endif
  #include <winsock2.h>
  #include <ws2tcpip.h>
  using socket_t = SOCKET;
  constexpr socket_t INVALID_SOCK = INVALID_SOCKET;
  inline bool net_init() { WSADATA w; return WSAStartup(MAKEWORD(2, 2), &w) == 0; }
  inline void sock_close(socket_t s)    { closesocket(s); }
  inline void sock_shutdown(socket_t s) { shutdown(s, SD_BOTH); }
  inline void set_recv_timeout(socket_t s, int ms) {
    DWORD v = ms;
    setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char *>(&v), sizeof v);
  }
  inline void set_nonblock(socket_t s, bool nb) { u_long m = nb ? 1 : 0; ioctlsocket(s, FIONBIO, &m); }
  inline bool wait_writable(socket_t s, int ms) {
    WSAPOLLFD p{}; p.fd = s; p.events = POLLWRNORM;
    return WSAPoll(&p, 1, ms) > 0 && (p.revents & POLLWRNORM);
  }
  #define SEND_FLAGS 0
#else
  #include <arpa/inet.h>
  #include <fcntl.h>
  #include <netinet/in.h>
  #include <netinet/tcp.h>
  #include <poll.h>
  #include <signal.h>
  #include <sys/socket.h>
  #include <sys/time.h>
  #include <unistd.h>
  using socket_t = int;
  constexpr socket_t INVALID_SOCK = -1;
  inline bool net_init() { signal(SIGPIPE, SIG_IGN); return true; }
  inline void sock_close(socket_t s)    { ::close(s); }
  inline void sock_shutdown(socket_t s) { ::shutdown(s, SHUT_RDWR); }
  inline void set_recv_timeout(socket_t s, int ms) {
    timeval tv{ms / 1000, (ms % 1000) * 1000};
    setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  }
  inline void set_nonblock(socket_t s, bool nb) {
    int f = fcntl(s, F_GETFL, 0);
    fcntl(s, F_SETFL, nb ? (f | O_NONBLOCK) : (f & ~O_NONBLOCK));
  }
  inline bool wait_writable(socket_t s, int ms) {
    pollfd p{s, POLLOUT, 0};
    return poll(&p, 1, ms) > 0 && (p.revents & POLLOUT);
  }
  #ifdef MSG_NOSIGNAL
    #define SEND_FLAGS MSG_NOSIGNAL
  #else
    #define SEND_FLAGS 0
  #endif
#endif

/** Kết nối TCP có timeout. Trả INVALID_SOCK nếu thất bại (err chứa lý do). */
inline socket_t dial(const std::string &ip, int port, int timeout_ms, std::string &err) {
  socket_t s = socket(AF_INET, SOCK_STREAM, 0);
  if (s == INVALID_SOCK) { err = "socket() failed"; return INVALID_SOCK; }
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port   = htons(static_cast<uint16_t>(port));
  if (inet_pton(AF_INET, ip.c_str(), &a.sin_addr) != 1) {
    err = "invalid ip " + ip; sock_close(s); return INVALID_SOCK;
  }
  set_nonblock(s, true);
  int rc = connect(s, reinterpret_cast<sockaddr *>(&a), sizeof a);
  if (rc != 0) {
#ifdef _WIN32
    bool inprog = WSAGetLastError() == WSAEWOULDBLOCK;
#else
    bool inprog = errno == EINPROGRESS;
#endif
    if (!inprog || !wait_writable(s, timeout_ms)) { err = "connect timeout/refused"; sock_close(s); return INVALID_SOCK; }
    int soerr = 0; socklen_t len = sizeof soerr;
    getsockopt(s, SOL_SOCKET, SO_ERROR, reinterpret_cast<char *>(&soerr), &len);
    if (soerr != 0) { err = "connect refused"; sock_close(s); return INVALID_SOCK; }
  }
  set_nonblock(s, false);
  int one = 1;
  setsockopt(s, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char *>(&one), sizeof one);
  return s;
}
