#!/usr/bin/env bash
# Build C++ transport + Java messaging (Linux/macOS/WSL/Git-Bash)
set -euo pipefail
cd "$(dirname "$0")/.."
echo "== C++ transport =="; cmake -S services/cpp-transport -B services/cpp-transport/build -DCMAKE_BUILD_TYPE=Release
cmake --build services/cpp-transport/build -j
echo "== Java messaging =="; (cd services/java-messaging && mvn -q package)
echo "== Tests (unit) =="; services/cpp-transport/build/test_framing; python3 tests/test_python_units.py
echo "OK. Chạy: python3 run_node.py --name <tên>"
