#!/usr/bin/env bash
# One scored job of the 1M auctions/s cell (bench/predictions/2026-12-17-auction-1m.md)
# on a free 4-vCPU GitHub runner through ~/Projects/bin/offload:
#
#   offload -t 30 Savi-Swar/exchange-engine <sha> bash scripts/auction_1m_job.sh
#
# Release build of the two binaries, then scripts/auction_1m.py. The raw result goes to
# $OUT/auction-1m.json after every round (offload uploads $OUT whether or not the
# command succeeds); logs and answers are written outside $OUT and deleted per round.
# Extra arguments go to auction_1m.py (a smoke: --blocks 1 --only bin-s2@500000).
set -euo pipefail
: "${OUT:?offload sets OUT}"
sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake libgrpc++-dev libprotobuf-dev protobuf-compiler \
  protobuf-compiler-grpc >/dev/null
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_GRPC=ON \
  -DEXCHANGE_BUILD_TESTS=OFF >/dev/null
cmake --build build --target auction_server auction_loadgen
nproc
grep -m1 "model name" /proc/cpuinfo
free -m
df -h /tmp | tail -1
uptime
python3 -B scripts/auction_1m.py --build build --out "$OUT/auction-1m.json" \
  --work /tmp/auction-1m-work "$@"
