cmake_minimum_required(VERSION 3.16)
project(p2p_transport LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

find_package(OpenSSL REQUIRED)     # SHA-256 (EVP) - không tự viết thuật toán hash
find_package(Threads REQUIRED)

add_library(transport_core STATIC src/transport.cpp)
target_include_directories(transport_core PUBLIC src third_party)
target_link_libraries(transport_core PUBLIC OpenSSL::Crypto Threads::Threads)
if(WIN32)
  target_link_libraries(transport_core PUBLIC ws2_32)
endif()

add_executable(p2p_transport src/main.cpp)
target_link_libraries(p2p_transport PRIVATE transport_core)

if(NOT WIN32)   # test dùng socketpair() (POSIX); trên Windows chỉ build p2p_transport
  enable_testing()
  add_executable(test_framing tests/test_framing.cpp)
  target_link_libraries(test_framing PRIVATE transport_core)
  add_test(NAME framing COMMAND test_framing)
endif()
