#!/usr/bin/env bash
# The gRPC build's dependencies, checked before scripts/ci-local.sh --no-docker builds
# anything: protoc, cmake, and the CMake packages src/server/CMakeLists.txt asks for
# (Protobuf by its config or CMake's module, gRPC by its config). A bare
# `ci-local.sh --no-docker` on a fresh runner otherwise fails minutes in, inside
# cmake. On a miss: one line naming what is missing and the command to run instead
# (the dependency install of a passing offload CI-equivalent, run 52923111828), exit 2.
# Not covered: src/server/CMakeLists.txt falls back to find_program(grpc_cpp_plugin
# REQUIRED) when gRPC's config has no gRPC::grpc_cpp_plugin target; a machine with the
# libraries but no plugin passes this check and fails in cmake. The command printed on
# a miss installs it (protobuf-compiler-grpc).
# Usage: scripts/ci-deps-check.sh   (exit 0: all found)
set -uo pipefail
INSTEAD='sudo apt-get update -q >/dev/null && sudo apt-get install -y -q ninja-build cmake libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc >/dev/null && cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_GRPC=ON >/dev/null && cmake --build build && CMAKE_BUILD_PARALLEL_LEVEL=4 scripts/ci-local.sh --no-docker'
missing=()
command -v protoc >/dev/null 2>&1 || missing+=(protoc)
if ! command -v cmake >/dev/null 2>&1; then
  missing+=(cmake)
else
  probe=$(mktemp -d "${TMPDIR:-/tmp}/ci-deps-probe.XXXXXX") || exit 1
  trap 'rm -rf "$probe"' EXIT
  cat >"$probe/CMakeLists.txt" <<'CM'
cmake_minimum_required(VERSION 3.16)
project(ci_deps_probe CXX)
find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
  find_package(Protobuf QUIET)
endif()
find_package(gRPC CONFIG QUIET)
if(NOT Protobuf_FOUND)
  message(STATUS "CI_DEPS_MISSING Protobuf")
endif()
if(NOT gRPC_FOUND)
  message(STATUS "CI_DEPS_MISSING gRPC")
endif()
CM
  if out=$(cmake -S "$probe" -B "$probe/b" 2>&1); then
    for p in Protobuf gRPC; do
      grep -q "CI_DEPS_MISSING $p\$" <<<"$out" && missing+=("$p CMake package")
    done
  else
    missing+=("a C++ compiler for cmake")
  fi
fi
if [ "${#missing[@]}" -gt 0 ]; then
  m=$(IFS=,; echo "${missing[*]}")
  echo "ci-local.sh --no-docker: not found: ${m//,/, }. Run instead: $INSTEAD" >&2
  exit 2
fi
