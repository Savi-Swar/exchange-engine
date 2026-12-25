#!/usr/bin/env bash
# One job of the 10-shard tail diagnosis (bench/predictions/2026-12-24-tenshard-diag.md;
# exploratory, not scored) on a free 4-vCPU GitHub runner through ~/Projects/bin/offload:
#
#   offload -t 60 Savi-Swar/exchange-engine <sha> bash scripts/tenshard_diag_job.sh
#
# Release build of the shard, loadgen and replay, the scored run's input (10M messages,
# 8 symbols), then scripts/tenshard_diag.py run. The raw result goes to
# $OUT/tenshard-diag.json after every round (offload uploads $OUT whether or not the
# command succeeds). It holds aggregates only: the per-request traces are reduced and
# deleted on the runner. Extra arguments go to tenshard_diag.py run (a smoke:
# --scale 0.02 --only r1m,r1m-pinned).
set -euo pipefail
: "${OUT:?offload sets OUT}"
sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake libgrpc++-dev libprotobuf-dev protobuf-compiler \
  protobuf-compiler-grpc >/dev/null
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_GRPC=ON \
  -DEXCHANGE_BUILD_TESTS=OFF >/dev/null
cmake --build build --target exchange_server loadgen replay
nproc
grep -m1 "model name" /proc/cpuinfo
lscpu | grep -E "^(Thread|Core|Socket|CPU\(s\))" || true
free -m
df -h /tmp | tail -1
uptime
cd tools
uv sync --frozen -q
uv run gen-flow /tmp/tenshard-flow.bin -n 10000000 -k 8 -s 1
uv run python -B ../scripts/tenshard_diag.py run --build ../build --input /tmp/tenshard-flow.bin \
  --out "$OUT/tenshard-diag.json" --work /tmp/tenshard-diag-work "$@"
