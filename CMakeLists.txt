cmake_minimum_required(VERSION 3.22)
project(exchange_engine LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(EXCHANGE_BUILD_TESTS "Build unit tests" ON)
option(EXCHANGE_BUILD_GRPC "Build the gRPC server and load generator" OFF)
option(EXCHANGE_WERROR "Treat warnings as errors" ON)

add_library(exchange_warnings INTERFACE)
target_compile_options(exchange_warnings INTERFACE
  -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wsign-conversion
  $<$<BOOL:${EXCHANGE_WERROR}>:-Werror>)

# Header-only matching core.
add_library(exchange INTERFACE)
target_include_directories(exchange INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(exchange INTERFACE exchange_warnings)

add_subdirectory(src/auction)
add_subdirectory(src/raft)
add_subdirectory(src/replay)
add_subdirectory(src/rkv)
add_subdirectory(src/tools)

if(EXCHANGE_BUILD_TESTS)
  enable_testing()
  find_package(GTest CONFIG QUIET)
  if(NOT GTest_FOUND)
    include(FetchContent)
    FetchContent_Declare(googletest
      URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.zip
      URL_HASH SHA256=f179ec217f9b3b3f3c6e8b02d3e7eda997b49e4ce26d6b235c9053bec9c0bf9f)
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
  endif()
  add_subdirectory(tests)
endif()

if(EXCHANGE_BUILD_GRPC)
  add_subdirectory(src/server)
  add_subdirectory(sdk/cpp)
endif()
