/**
 * ============================================================================
 * tcp_chat.cpp - Implement TCP Chat & File Transfer cho P2P Chat
 * ============================================================================
 */

#include "tcp_chat.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <iostream>
#include <mutex>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

// ── Mutex in stdout thread-safe ──────────────────────────────────────────────
static std::mutex g_printMutex;

// ============================================================================
// Constructor / Destructor
// ============================================================================

TCPChat::TCPChat(const std::string &name, int port)
    : myName(name), tcpPort(port) {
  // Callback mặc định: in ra stdout
  onMessage      = [](const std::string &s) {
    std::lock_guard<std::mutex> lk(g_printMutex);
    std::cout << "\r" << s << "\n> " << std::flush;
  };
  onNotification = [](const std::string &s) {
    std::lock_guard<std::mutex> lk(g_printMutex);
    std::cout << "\r\033[33m[*] " << s << "\033[0m\n> " << std::flush;
  };
}

TCPChat::~TCPChat() { stop(); }

// ============================================================================
// start / stop
// ============================================================================

void TCPChat::start() {
  running = true;

  serverSocket = socket(AF_INET, SOCK_STREAM, 0);
  if (serverSocket < 0) {
    perror("TCP socket");
    return;
  }

  // Cho phép tái dùng địa chỉ ngay sau khi restart
  int opt = 1;
  setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  struct sockaddr_in addr{};
  addr.sin_family      = AF_INET;
  addr.sin_port        = htons(tcpPort);
  addr.sin_addr.s_addr = INADDR_ANY;

  if (bind(serverSocket, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0) {
    perror("TCP bind");
    close(serverSocket);
    serverSocket = -1;
    return;
  }

  if (listen(serverSocket, 5) < 0) {
    perror("TCP listen");
    close(serverSocket);
    serverSocket = -1;
    return;
  }

  acceptorThread = std::thread(&TCPChat::acceptorLoop, this);
  printNotif("TCP server đang lắng nghe trên port " + std::to_string(tcpPort));
}

void TCPChat::stop() {
  running = false;

  // Đóng server socket để acceptorLoop thoát khỏi accept()
  if (serverSocket >= 0) {
    shutdown(serverSocket, SHUT_RDWR);
    close(serverSocket);
    serverSocket = -1;
  }

  // Đóng tất cả kết nối peer
  {
    std::lock_guard<std::mutex> lock(connectionsMutex);
    for (auto &[name, sock] : connections) {
      shutdown(sock, SHUT_RDWR);
      close(sock);
    }
    connections.clear();
  }

  if (acceptorThread.joinable())
    acceptorThread.join();
}

// ============================================================================
// Chat API — public
// ============================================================================

bool TCPChat::connectToPeer(const PeerInfo &peer) {
  // Nếu đã có kết nối sẵn với peer này, chỉ chuyển active partner
  {
    std::lock_guard<std::mutex> lock(connectionsMutex);
    auto it = connections.find(peer.name);
    if (it != connections.end()) {
      currentPartner       = peer.name;
      currentPartnerSocket = it->second;
      return true;
    }
  }

  // Tạo kết nối mới
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock < 0) {
    printMsg("[!] Không tạo được socket: " + std::string(strerror(errno)));
    return false;
  }

  struct sockaddr_in peerAddr{};
  peerAddr.sin_family = AF_INET;
  peerAddr.sin_port   = htons(peer.tcp_port);

  if (inet_pton(AF_INET, peer.ip.c_str(), &peerAddr.sin_addr) <= 0) {
    printMsg("[!] Địa chỉ IP không hợp lệ: " + peer.ip);
    close(sock);
    return false;
  }

  if (connect(sock, reinterpret_cast<sockaddr *>(&peerAddr), sizeof(peerAddr)) < 0) {
    printMsg("[!] Kết nối tới " + peer.name +
             " (" + peer.ip + ":" + std::to_string(peer.tcp_port) + ")"
             " thất bại: " + std::string(strerror(errno)));
    close(sock);
    return false;
  }

  // Gửi gói nhận dạng "NAME|<myName>|"
  std::string nameMsg = buildNameMessage(myName);
  send(sock, nameMsg.c_str(), nameMsg.size(), 0);

  {
    std::lock_guard<std::mutex> lock(connectionsMutex);
    connections[peer.name] = sock;
    currentPartner          = peer.name;
    currentPartnerSocket    = sock;
  }

  // Thread nhận tin riêng cho kết nối này
  std::thread(&TCPChat::receiverLoop, this, sock, peer.name).detach();

  // Hiển thị tin chưa đọc nếu có
  showUnreadMessages(peer.name);

  printNotif("Đã kết nối tới " + peer.name + ". Bắt đầu chat!");
  return true;
}

void TCPChat::sendMessage(const std::string &text) {
  if (!isInChat()) {
    printMsg("[!] Chưa trong phiên chat nào.");
    return;
  }

  std::string msg  = buildChatMessage(text);
  ssize_t     sent = send(currentPartnerSocket, msg.c_str(), msg.size(), 0);
  if (sent < 0) {
    printMsg("[!] Gửi thất bại: " + std::string(strerror(errno)));
  } else {
    // Echo tin của mình ra màn hình
    printMsg("\033[32m[" + myName + "]\033[0m " + text);
  }
}

void TCPChat::leaveChat() {
  if (!isInChat())
    return;

  // Thông báo peer bằng gói BYE
  std::string bye = buildByeMessage();
  send(currentPartnerSocket, bye.c_str(), bye.size(), 0);

  printNotif("Đã rời khỏi chat với " + currentPartner);
  currentPartner       = "";
  currentPartnerSocket = -1;
}

std::string TCPChat::getCurrentPartner() const { return currentPartner; }

bool TCPChat::isInChat() const {
  return !currentPartner.empty() && currentPartnerSocket >= 0;
}

// ============================================================================
// File transfer — public
// ============================================================================

bool TCPChat::sendFile(const std::string &filepath) {
  if (!isInChat()) {
    printMsg("[!] Chưa trong phiên chat nào. Dùng connectToPeer() trước.");
    return false;
  }

  struct stat st{};
  if (stat(filepath.c_str(), &st) != 0) {
    printMsg("[!] File không tồn tại: " + filepath);
    return false;
  }

  // Chạy trong thread riêng để không chặn vòng lặp chính
  std::thread(&TCPChat::fileSenderThread, this, currentPartnerSocket, filepath).detach();
  return true;
}

// ============================================================================
// Tin chưa đọc — public
// ============================================================================

void TCPChat::showUnreadMessages(const std::string &peerName) {
  std::vector<ChatMessage> msgs;
  {
    std::lock_guard<std::mutex> lock(connectionsMutex);
    auto it = unreadMessages.find(peerName);
    if (it == unreadMessages.end())
      return;
    msgs = std::move(it->second);
    unreadMessages.erase(it);
    unreadCounts[peerName] = 0;
  }

  if (!msgs.empty()) {
    printMsg("--- Tin chưa đọc từ " + peerName + " ---");
    for (const auto &m : msgs)
      printMsg("\033[36m[" + m.sender + "]\033[0m " + m.content);
    printMsg("--- Hết tin chưa đọc ---");
  }
}

int TCPChat::getUnreadCount(const std::string &peerName) {
  std::lock_guard<std::mutex> lock(connectionsMutex);
  auto it = unreadCounts.find(peerName);
  return (it != unreadCounts.end()) ? it->second : 0;
}

// ============================================================================
// private — acceptorLoop
// ============================================================================

void TCPChat::acceptorLoop() {
  while (running) {
    struct sockaddr_in clientAddr{};
    socklen_t          addrLen = sizeof(clientAddr);

    int clientSocket =
        accept(serverSocket, reinterpret_cast<sockaddr *>(&clientAddr), &addrLen);

    if (clientSocket < 0) {
      if (!running) break;   // stop() đã đóng serverSocket
      continue;
    }

    // Đọc gói nhận dạng "NAME|<name>|"
    std::string typeToken = recvLine(clientSocket);
    std::string peerName  = recvLine(clientSocket);

    if (typeToken != "NAME" || peerName.empty()) {
      // Dùng IP làm tên nếu không nhận được NAME
      peerName = inet_ntoa(clientAddr.sin_addr);
    }

    {
      std::lock_guard<std::mutex> lock(connectionsMutex);
      connections[peerName] = clientSocket;
    }

    printNotif(peerName + " đã kết nối tới bạn");
    std::thread(&TCPChat::receiverLoop, this, clientSocket, peerName).detach();
  }
}

// ============================================================================
// private — receiverLoop
// ============================================================================

void TCPChat::receiverLoop(int clientSocket, std::string peerName) {
  while (running) {
    // Đọc loại gói
    std::string typeStr = recvLine(clientSocket);
    if (typeStr.empty())
      break;  // kết nối đóng

    MessageType type = parseMessageType(typeStr);

    // ── Tin nhắn văn bản ──────────────────────────────────────────────────
    if (type == MessageType::MSG) {
      std::string lenStr = recvLine(clientSocket);
      if (lenStr.empty()) break;

      size_t length = 0;
      try { length = std::stoull(lenStr); }
      catch (...) { break; }

      std::vector<char> buf(length + 1, '\0');
      if (!recvExact(clientSocket, buf.data(), length)) break;

      handleChatMessage(peerName, std::string(buf.data(), length));

    // ── Nhận file ─────────────────────────────────────────────────────────
    } else if (type == MessageType::FILE_TRANSFER) {
      std::string filename = recvLine(clientSocket);
      if (filename.empty()) break;

      std::string sizeStr = recvLine(clientSocket);
      if (sizeStr.empty()) break;

      size_t fileSize = 0;
      try { fileSize = std::stoull(sizeStr); }
      catch (...) { break; }

      handleFileReceive(clientSocket, filename, fileSize);

    // ── BYE ───────────────────────────────────────────────────────────────
    } else if (type == MessageType::BYE) {
      printMsg("[*] " + peerName + " đã rời khỏi chat.");
      break;

    // ── Không xác định ────────────────────────────────────────────────────
    } else {
      // Bỏ qua gói không hiểu, tiếp tục đọc
    }
  }

  // ── Dọn dẹp khi kết nối đóng ─────────────────────────────────────────────
  close(clientSocket);
  {
    std::lock_guard<std::mutex> lock(connectionsMutex);
    connections.erase(peerName);
    if (currentPartner == peerName) {
      currentPartner       = "";
      currentPartnerSocket = -1;
    }
  }
  printNotif(peerName + " đã ngắt kết nối.");
}

// ============================================================================
// private — handleChatMessage
// ============================================================================

void TCPChat::handleChatMessage(const std::string &from, const std::string &text) {
  if (from == currentPartner) {
    // Peer đang chat → hiển thị ngay
    printMsg("\033[36m[" + from + "]\033[0m " + text);
  } else {
    // Peer khác → lưu làm tin chưa đọc
    {
      std::lock_guard<std::mutex> lock(connectionsMutex);
      unreadMessages[from].push_back(
          ChatMessage{from, text, std::chrono::steady_clock::now()});
      unreadCounts[from]++;
    }
    printNotif("Tin mới từ " + from +
               " (" + std::to_string(getUnreadCount(from)) + " chưa đọc)");
  }
}

// ============================================================================
// private — handleFileReceive
// ============================================================================

void TCPChat::handleFileReceive(int socket, const std::string &filename,
                                size_t fileSize) {
  // Tạo thư mục downloads nếu chưa có
  mkdir(DOWNLOAD_DIR, 0755);

  std::string   savePath = std::string(DOWNLOAD_DIR) + filename;
  std::ofstream outFile(savePath, std::ios::binary);

  if (!outFile) {
    printMsg("[!] Không thể mở để ghi: " + savePath);
    // Drain data để giữ đồng bộ protocol
    char   dummy[BUFFER_SIZE];
    size_t remaining = fileSize;
    while (remaining > 0) {
      size_t  chunk = std::min(static_cast<size_t>(BUFFER_SIZE), remaining);
      ssize_t n     = recv(socket, dummy, chunk, 0);
      if (n <= 0) break;
      remaining -= static_cast<size_t>(n);
    }
    return;
  }

  printNotif("Đang nhận: " + filename + " (" + formatFileSize(fileSize) + ")");

  char   buf[BUFFER_SIZE];
  size_t received = 0;
  bool   ok       = true;

  while (received < fileSize) {
    size_t  remaining = fileSize - received;
    size_t  chunk     = std::min(static_cast<size_t>(BUFFER_SIZE), remaining);
    ssize_t n         = recv(socket, buf, chunk, 0);
    if (n <= 0) { ok = false; break; }

    outFile.write(buf, n);
    received += static_cast<size_t>(n);

    // Thanh tiến trình đơn giản
    int pct = static_cast<int>((received * 100) / fileSize);
    printMsg("[*] Nhận... " + std::to_string(pct) + "%");
  }
  outFile.close();

  if (ok) {
    printNotif("Nhận xong: " + savePath);
  } else {
    printMsg("[!] Truyền file bị gián đoạn — xóa file chưa hoàn chỉnh.");
    remove(savePath.c_str());
  }
}

// ============================================================================
// private — fileSenderThread
// ============================================================================

void TCPChat::fileSenderThread(int socket, const std::string &filepath) {
  std::ifstream inFile(filepath, std::ios::binary | std::ios::ate);
  if (!inFile) {
    printMsg("[!] Không thể mở file: " + filepath);
    return;
  }

  size_t fileSize = static_cast<size_t>(inFile.tellg());
  inFile.seekg(0);

  // Lấy tên file từ đường dẫn đầy đủ
  std::string filename = filepath;
  auto        slash    = filepath.find_last_of("/\\");
  if (slash != std::string::npos)
    filename = filepath.substr(slash + 1);

  // Gửi header "FILE|<filename>|<size>|"
  std::string header = buildFileHeader(filename, fileSize);
  if (send(socket, header.c_str(), header.size(), 0) < 0) {
    printMsg("[!] Gửi header thất bại.");
    return;
  }

  printNotif("Đang gửi: " + filename + " (" + formatFileSize(fileSize) + ")");

  char   buf[BUFFER_SIZE];
  size_t sent = 0;
  bool   ok   = true;

  while (sent < fileSize) {
    size_t chunk = std::min(static_cast<size_t>(BUFFER_SIZE), fileSize - sent);
    inFile.read(buf, static_cast<std::streamsize>(chunk));
    std::streamsize rd = inFile.gcount();
    if (rd <= 0) { ok = false; break; }

    ssize_t n = send(socket, buf, static_cast<size_t>(rd), 0);
    if (n < 0) { ok = false; break; }

    sent += static_cast<size_t>(n);

    int pct = static_cast<int>((sent * 100) / fileSize);
    printMsg("[*] Gửi... " + std::to_string(pct) + "%");
  }

  if (ok)
    printNotif("Gửi thành công: " + filename);
  else
    printMsg("[!] Gửi file bị gián đoạn.");
}

// ============================================================================
// private — printMsg / printNotif
// ============================================================================

void TCPChat::printMsg(const std::string &s) {
  if (onMessage) onMessage(s);
}

void TCPChat::printNotif(const std::string &s) {
  if (onNotification) onNotification(s);
}
