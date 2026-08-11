cmake_minimum_required(VERSION 3.22)
project(kvengine CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

set(CMAKE_CXX_FLAGS_RELEASE "-O2 -g -fno-omit-frame-pointer")
set(CMAKE_CXX_FLAGS_DEBUG "-O0 -g")

# off | thread | address
set(KV_SANITIZE "off" CACHE STRING "sanitizer to build with")

find_package(Threads REQUIRED)

add_library(kvengine STATIC
  src/crc64.cpp
  src/eviction_freelist.cpp
  src/kv_engine.cpp
  src/shard_table.cpp
  src/slab_scanner.cpp
  src/wal_writer.cpp
)
target_include_directories(kvengine PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_compile_options(kvengine PUBLIC -Wall -Wextra)
target_link_libraries(kvengine PUBLIC Threads::Threads)

if(KV_SANITIZE STREQUAL "thread")
  target_compile_options(kvengine PUBLIC -fsanitize=thread)
  target_link_options(kvengine PUBLIC -fsanitize=thread)
elseif(KV_SANITIZE STREQUAL "address")
  target_compile_options(kvengine PUBLIC -fsanitize=address -fsanitize=undefined)
  target_link_options(kvengine PUBLIC -fsanitize=address -fsanitize=undefined)
endif()

add_executable(kv_engine bench/stress_harness.cpp)
target_link_libraries(kv_engine PRIVATE kvengine)

add_executable(kv_selftest selftest/selftest_main.cpp)
target_link_libraries(kv_selftest PRIVATE kvengine)

# Sanitizer builds stay inside their build directory so they never clobber the
# release binaries in bin/.
if(KV_SANITIZE STREQUAL "off")
  set_target_properties(kv_engine kv_selftest PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}/bin)
endif()
