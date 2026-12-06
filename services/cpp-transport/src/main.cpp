#include <csignal>
#include <cstdlib>
#include <iostream>
#include "transport.hpp"

static std::atomic<bool> g_stop{false};
static void onSignal(int) { g_stop = true; }

int main(int argc, char **argv) {
  TransportConfig cfg;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i], v = argv[i + 1];
    if (k == "--name") cfg.name = v;
    else if (k == "--p2p-port") cfg.p2p_port = std::atoi(v.c_str());
    else if (k == "--ctrl-port") cfg.ctrl_port = std::atoi(v.c_str());
    else if (k == "--download-dir") cfg.download_dir = v;
    else if (k == "--chunk-size") cfg.chunk_size = static_cast<uint32_t>(std::atoi(v.c_str()));
    else { std::cerr << "unknown option " << k << "\n"; return 2; }
  }
  if (cfg.name.empty() || cfg.name.find('|') != std::string::npos) {
    std::cerr << "usage: p2p_transport --name <peer_id> [--p2p-port N] [--ctrl-port N] [--download-dir DIR]\n";
    return 2;
  }
  if (!net_init()) return 1;
  std::signal(SIGINT, onSignal);
  std::signal(SIGTERM, onSignal);

  Transport t(cfg);
  if (!t.start()) return 1;
  while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(200));
  t.stop();
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  std::_Exit(0);   // thread detach: thoát cứng sau khi đã gửi DISCONNECT
}
