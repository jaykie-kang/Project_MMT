@echo off
rem Build tren Windows: can CMake + Visual Studio Build Tools (C++), OpenSSL, JDK 17, Maven
rem Neu CMake khong tim thay OpenSSL: set OPENSSL_ROOT_DIR=C:\Program Files\OpenSSL-Win64   (hoac dung vcpkg)
cd /d %~dp0\..
cmake -S services\cpp-transport -B services\cpp-transport\build || exit /b 1
cmake --build services\cpp-transport\build --config Release --target p2p_transport || exit /b 1
pushd services\java-messaging
call mvn -q package || exit /b 1
popd
echo OK. Chay: python run_node.py --name TEN
