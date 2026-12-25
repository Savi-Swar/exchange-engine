#!/usr/bin/env bash
# The scored job of bench/predictions/2026-12-25-ws-target.md, one runner. Dispatched from
# the repository root at the pinned commit, one job at a time, with the offload tool
# (github.com/Savi-Swar/offload):
#
#   offload -L -t 20 -n Savi-Swar/exchange-engine <pinned 40-character SHA> bash scripts/ws_target_job.sh
#
# OUT is the folder offload uploads; the result is OUT/wstarget.json. Release is the
# CMakeLists default build type.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"
sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake g++ libgrpc++-dev libprotobuf-dev protobuf-compiler \
  protobuf-compiler-grpc >/dev/null || { echo "APT FAILED"; exit 1; }
grep -m1 PRETTY_NAME /etc/os-release
cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_GRPC=ON -DEXCHANGE_BUILD_TESTS=OFF >/dev/null ||
  { echo "CONFIGURE FAILED"; exit 1; }
cmake --build build --target exchange_server md_ws_gateway md_fanout >/dev/null ||
  { echo "BUILD FAILED"; exit 1; }
exec scripts/ws_target_run.sh build "$OUT/wstarget.json"
