/**
 * ============================================================================
 * tcp_chat.h - Quản lý kết nối TCP cho P2P Chat và File Transfer
 * ============================================================================
 *
 * Giao thức frame (phân cách bởi '|'):
 *
 *   Nhận dạng : NAME|<tên>|
 *   Tin nhắn  : MSG|<len>|<nội dung>
 *   Gửi file  : FILE|<tên_file>|<size>|<binary data>
 *   Ngắt kết  : BYE|
 */

#ifndef TCP_CHAT_H
#define TCP_CHAT_H

// ── Standard headers ─────────────────────────────────────────────────────────
#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

// ── POSIX / socket ───────────────────────────────────────────────────────────
#include <arpa/inet.h>
#include <sys/socket.h>

// ═══════════════════════════════════════════════════════════════════════════════
// Hằng số
// ═══════════════════════════════════════════════════════════════════════════════

constexpr int  DEFAULT_TCP_PORT = 54321;
constexpr int  BUFFER_SIZE      = 65536;    // 64 KB
constexpr char DOWNLOAD_DIR[]   = "./downloads/";

// ═══════════════════════════════════════════════════════════════════════════════
// Kiểu dữ liệu chung
// ═══════════════════════════════════════════════════════════════════════════════

/** Thông tin về một peer trong mạng P2P */
struct PeerInfo {
  std::string name;
  std::string ip;
  int         tcp_port = 0;
};

/** Một tin nhắn chat */
struct ChatMessage {
  std::string                           sender;
  std::string                           content;
  std::chrono::steady_clock::time_point timestamp;
};

/** Loại gói tin TCP */
enum class MessageType {
  NAME,           // Nhận dạng kết nối
  MSG,            // Tin nhắn văn bản
  FILE_TRANSFER,  // Truyền file
  BYE,            // Đóng kết nối
  UNKNOWN
};

// ═══════════════════════════════════════════════════════════════════════════════
// Protocol helpers (inline — không cần file .cpp riêng)
// ═══════════════════════════════════════════════════════════════════════════════

/** Tạo gói nhận dạng: "NAME|<name>|" */
inline std::string buildNameMessage(const std::string &name) {
  return "NAME|" + name + "|";
}

/** Tạo gói tin nhắn: "MSG|<len>|<text>" */
inline std::string buildChatMessage(const std::string &text) {
  return "MSG|" + std::to_string(text.size()) + "|" + text;
}

/** Tạo gói BYE: "BYE|" */
inline std::string buildByeMessage() { return "BYE|"; }

/** Tạo header truyền file: "FILE|<filename>|<size>|" (data theo sau) */
inline std::string buildFileHeader(const std::string &filename, size_t fileSize) {
  return "FILE|" + filename + "|" + std::to_string(fileSize) + "|";
}

/** Chuyển chuỗi type thành enum */
inline MessageType parseMessageType(const std::string &s) {
  if (s == "NAME") return MessageType::NAME;
  if (s == "MSG")  return MessageType::MSG;
  if (s == "FILE") return MessageType::FILE_TRANSFER;
  if (s == "BYE")  return MessageType::BYE;
  return MessageType::UNKNOWN;
}

/**
 * Đọc từ socket cho đến khi gặp delimiter '|'.
 * Trả về chuỗi rỗng nếu kết nối đóng hoặc lỗi.
 */
inline std::string recvLine(int sock, char delim = '|') {
  std::string result;
  result.reserve(256);
  char ch;
  while (true) {
    ssize_t n = recv(sock, &ch, 1, 0);
    if (n <= 0) return "";
    if (ch == delim) break;
    result += ch;
  }
  return result;
}

/**
 * Nhận chính xác `length` byte từ socket.
 * Trả về true nếu thành công.
 */
inline bool recvExact(int sock, char *buf, size_t length) {
  size_t received = 0;
  while (received < length) {
    ssize_t n = recv(sock, buf + received, length - received, 0);
    if (n <= 0) return false;
    received += static_cast<size_t>(n);
  }
  return true;
}

/** Format kích thước file dễ đọc */
inline std::string formatFileSize(size_t bytes) {
  if (bytes < 1024)             return std::to_string(bytes) + " B";
  if (bytes < 1024 * 1024)      return std::to_string(bytes / 1024) + " KB";
  if (bytes < 1024ull * 1024 * 1024)
                                 return std::to_string(bytes / (1024 * 1024)) + " MB";
  return std::to_string(bytes / (1024ull * 1024 * 1024)) + " GB";
}

// ═══════════════════════════════════════════════════════════════════════════════
// Lớp TCPChat
// ═══════════════════════════════════════════════════════════════════════════════

class TCPChat {
public:
  /**
   * @param name  Tên hiển thị của node này
   * @param port  TCP port để lắng nghe kết nối đến
   */
  TCPChat(const std::string &name, int port);
  ~TCPChat();

  // ── Vòng đời ──────────────────────────────────────────────────────────────
  void start();   ///< Bắt đầu server socket + acceptor thread
  void stop();    ///< Dừng tất cả kết nối và thread

  // ── Chat ──────────────────────────────────────────────────────────────────
  bool        connectToPeer(const PeerInfo &peer);  ///< Kết nối tới peer
  void        sendMessage(const std::string &text); ///< Gửi tin tới peer hiện tại
  void        leaveChat();                          ///< Rời chat + gửi BYE
  std::string getCurrentPartner() const;
  bool        isInChat() const;

  // ── Truyền file ──────────────────────────────────────────────────────────
  bool sendFile(const std::string &filepath);

  // ── Tin chưa đọc ─────────────────────────────────────────────────────────
  void showUnreadMessages(const std::string &peerName);
  int  getUnreadCount(const std::string &peerName);

  // ── Callback in ra màn hình (mặc định dùng stdout) ───────────────────────
  /**
   * Bạn có thể gắn callback để tích hợp với UI bất kỳ.
   * Mặc định: in ra stdout.
   */
  std::function<void(const std::string &)> onMessage;
  std::function<void(const std::string &)> onNotification;

private:
  // ── Thông tin node ───────────────────────────────────────────────────────
  std::string myName;
  int         tcpPort;

  // ── Trạng thái server ────────────────────────────────────────────────────
  int serverSocket = -1;

  // ── Phiên chat hiện tại ──────────────────────────────────────────────────
  std::string currentPartner;
  int         currentPartnerSocket = -1;

  // ── Danh sách kết nối và tin chưa đọc ───────────────────────────────────
  std::map<std::string, int>                      connections;    // peerName → socket
  std::map<std::string, std::vector<ChatMessage>> unreadMessages;
  std::map<std::string, int>                      unreadCounts;
  std::mutex                                      connectionsMutex;

  // ── Điều khiển thread ────────────────────────────────────────────────────
  std::atomic<bool> running{false};
  std::thread       acceptorThread;

  // ── Các hàm private ──────────────────────────────────────────────────────
  void acceptorLoop();
  void receiverLoop(int clientSocket, std::string peerName);
  void handleChatMessage(const std::string &from, const std::string &text);
  void handleFileReceive(int socket, const std::string &filename, size_t fileSize);
  void fileSenderThread(int socket, const std::string &filepath);

  // Tiện ích gọi callback (thread-safe với stdout)
  void printMsg(const std::string &s);
  void printNotif(const std::string &s);
};

// ── Include hàm cần dùng ──────────────────────────────────────────────────────
#include <functional>

#endif // TCP_CHAT_H
