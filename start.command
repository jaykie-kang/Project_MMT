#!/bin/bash
# LAN Chat P2P - chạy nhanh trên macOS (không cần build). Double-click trong Finder hoặc: ./start.command
#   ./start.command            : 2 node demo trên máy này (Quan, Minh), tự mở trình duyệt
#   ./start.command TenCuaBan  : 1 node để chat với máy khác trong cùng LAN
# Cần: Python 3.10+ (python.org) và Java 17+ (adoptium.net).
cd "$(dirname "$0")" || exit 1

PY=""
for c in python3.13 python3.12 python3.11 python3.10 python3; do
  if command -v "$c" >/dev/null 2>&1 && "$c" -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)' 2>/dev/null; then
    PY="$c"; break
  fi
done
if [ -z "$PY" ]; then
  echo "[THIEU] Can Python 3.10+. Tai: https://www.python.org/downloads/macos/"
  read -r -p "Nhan Enter de dong..." _; exit 1
fi

# Bản tải về dạng ZIP bị macOS gắn cờ quarantine -> gỡ để chạy được file build sẵn
if [ -d bin/macos ]; then
  xattr -dr com.apple.quarantine bin/macos 2>/dev/null
  chmod +x bin/macos/p2p_transport 2>/dev/null
fi

"$PY" scripts/check_env.py || { read -r -p "Nhan Enter de dong..." _; exit 1; }

echo
echo "Lan dau chay, macOS co the hoi cho phep ket noi mang den: chon Allow."
echo "Nhan Ctrl+C trong cua so nay de tat tat ca node."
echo

pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null; wait 2>/dev/null; exit 0; }
trap cleanup INT TERM

if [ -n "$1" ]; then
  "$PY" run_node.py --name "$1" & pids+=($!)
else
  "$PY" run_node.py --name Quan --index 1 & pids+=($!)
  sleep 3
  "$PY" run_node.py --name Minh --index 2 & pids+=($!)
fi
wait
