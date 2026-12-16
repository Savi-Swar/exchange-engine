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
# The Raft log as a std::deque instead of a std::vector (raft/raft.h EntryLog;
# bench/predictions/2026-12-16-raft-log-growth.md).
option(EXCHANGE_RAFT_LOG_DEQUE "Raft in-memory log as std::deque" OFF)
if(EXCHANGE_RAFT_LOG_DEQUE)
  add_compile_definitions(EXCHANGE_RAFT_LOG_DEQUE)
endif()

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
    # googletest 1.15.2 by hash, downloaded with retries into EXCHANGE_DEPS_CACHE
    # (cmake/fetch_deps.cmake; CI caches that directory, the Dockerfile fills it
    # in its own layer), so a network blip cannot fail the build.
    # (the environment variable of the same name, if set, is the default: CI)
    if(DEFINED ENV{EXCHANGE_DEPS_CACHE})
      set(_deps_default "$ENV{EXCHANGE_DEPS_CACHE}")
    else()
      set(_deps_default "${CMAKE_BINARY_DIR}/_deps-cache")
    endif()
    set(EXCHANGE_DEPS_CACHE "${_deps_default}" CACHE PATH
        "directory of downloaded third-party archives (cmake/fetch_deps.cmake)")
    include(cmake/fetch_deps.cmake)
    exchange_fetch_dep(googletest googletest_zip)
    include(FetchContent)
    FetchContent_Declare(googletest
      URL "${googletest_zip}"
      URL_HASH SHA256=${EXCHANGE_DEP_googletest_SHA256}
      DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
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
