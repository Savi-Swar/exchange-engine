#!/usr/bin/env bash
# One job of the faulty-week cell (scripts/auction_faults.py) on a free 4-vCPU GitHub
# runner through ~/Projects/bin/offload:
#
#   offload -t 45 Savi-Swar/exchange-engine <sha> bash scripts/auction_faults_job.sh --mode week ...
#
# Release build of the three binaries, then auction_faults.py with the arguments given.
# The raw result goes to $OUT/auction-faults.json after every round (offload uploads $OUT
# whether or not the command succeeds); logs are written outside $OUT.
set -euo pipefail
: "${OUT:?offload sets OUT}"
sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake libgrpc++-dev libprotobuf-dev protobuf-compiler \
  protobuf-compiler-grpc >/dev/null
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_GRPC=ON \
  -DEXCHANGE_BUILD_TESTS=OFF >/dev/null
cmake --build build --target auction_server auction_loadgen bidder_sim
nproc
grep -m1 "model name" /proc/cpuinfo
free -m
uptime
# FAULTS_OUT names the result file, so one job can run the harness more than once.
name="${FAULTS_OUT:-auction-faults.json}"
python3 -B scripts/auction_faults.py --build build --out "$OUT/$name" \
  --work "/tmp/auction-faults-work-${name%.json}" "$@"
