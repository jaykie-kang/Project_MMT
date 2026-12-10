#!/usr/bin/env bash
# Tạo lại bản build sẵn cho Windows trong bin/ từ Linux (Ubuntu/Debian):
#   sudo apt install mingw-w64 cmake maven openjdk-17-jdk
#   ./scripts/build_windows_cross.sh
# Kết quả: bin/windows/p2p_transport.exe (OpenSSL link tĩnh, chỉ cần DLL hệ thống) và bin/java-messaging.jar
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="${WORK:-/tmp/p2p-wincross}"
OSSL=3.0.15
mkdir -p "$WORK" && cd "$WORK"
if [ ! -f inst/lib64/libcrypto.a ]; then
  curl -sSLf -o openssl.tar.gz "https://github.com/openssl/openssl/releases/download/openssl-$OSSL/openssl-$OSSL.tar.gz"
  tar xzf openssl.tar.gz && cd "openssl-$OSSL"
  ./Configure mingw64 --cross-compile-prefix=x86_64-w64-mingw32- no-shared no-tests --prefix="$WORK/inst"
  make -j"$(nproc)" build_libs && make install_dev
  cd "$WORK"
fi
cat > mingw.cmake <<TC
set(CMAKE_SYSTEM_NAME Windows)
set(CMAKE_C_COMPILER x86_64-w64-mingw32-gcc-posix)
set(CMAKE_CXX_COMPILER x86_64-w64-mingw32-g++-posix)
set(CMAKE_FIND_ROOT_PATH /usr/x86_64-w64-mingw32 $WORK/inst)
set(CMAKE_FIND_ROOT_PATH_MODE_PROGRAM NEVER)
set(CMAKE_FIND_ROOT_PATH_MODE_LIBRARY ONLY)
set(CMAKE_FIND_ROOT_PATH_MODE_INCLUDE ONLY)
set(CMAKE_EXE_LINKER_FLAGS "-static -static-libgcc -static-libstdc++")
TC
cmake -S "$ROOT/services/cpp-transport" -B "$WORK/build" -DCMAKE_TOOLCHAIN_FILE="$WORK/mingw.cmake" \
      -DOPENSSL_ROOT_DIR="$WORK/inst" -DOPENSSL_USE_STATIC_LIBS=TRUE -DCMAKE_BUILD_TYPE=Release
cmake --build "$WORK/build" -j"$(nproc)" --target p2p_transport
mkdir -p "$ROOT/bin/windows"
x86_64-w64-mingw32-strip -o "$ROOT/bin/windows/p2p_transport.exe" "$WORK/build/p2p_transport.exe"
(cd "$ROOT/services/java-messaging" && mvn -q package -DskipTests)
cp "$ROOT/services/java-messaging/target/java-messaging.jar" "$ROOT/bin/"
echo "OK: bin/windows/p2p_transport.exe, bin/java-messaging.jar"
