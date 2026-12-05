#!/usr/bin/env bash
# Every quiet-machine measurement in one run, in the order the README uses them.
# Run only while holding ~/Projects/.bench-lock (see ~/Projects/BENCH-PROTOCOL.md).
# Results land in bench/results/ (with machine state); README blocks are
# rewritten by each tool's --update-readme. Short runs first, the 1,000-kill
# chaos run last, so an early failure costs little.
#   scripts/bench-slot.sh [--skip-chaos-1000]
set -euo pipefail
cd "$(dirname "$0")/.."
ts() { date -u +%Y%m%dT%H%M%SZ; }
R=bench/results
step() { echo; echo "== $(date '+%H:%M:%S') $* (load: $(sysctl -n vm.loadavg 2>/dev/null || uptime))"; }
skip1000=0
[[ "${1:-}" == "--skip-chaos-1000" ]] && skip1000=1

step "machine"
uptime; sysctl vm.swapusage
ps -Axo pid=,pcpu=,rss=,comm= | awk '$2 > 50 || $3 > 1048576' || true

step "build (Release, gRPC) is current"
cmake --build build -j10 >/dev/null

step "in-process bench: 1M messages, both books, 11 processes x 10 runs"
(cd tools && uv run bench --replay ../build/src/replay/replay --input ../bench/flow_1m_4sym.bin \
  --repeat 10 --invocations 11 --book both --update-readme ../README.md)

step "scale study: 1 to 10 shards in process"
(cd tools && uv run scale --replay ../build/src/replay/replay --input ../bench/flow_1m_4sym.bin \
  --shards 1,2,4,6,8,10 --repeat 5 --out ../$R/scale-$(ts).json)

step "e2e: 3 shards, 150k/s offered, unary (no README update)"
(cd tools && uv run e2e --input ../bench/flow_600k_24sym.bin --shards 3 --symbols 24 --rate 150000 \
  --repeat 3 --mode unary --with-echo)

step "e2e: 3 shards, 150k/s offered, stream (README block)"
(cd tools && uv run e2e --input ../bench/flow_600k_24sym.bin --shards 3 --symbols 24 --rate 150000 \
  --repeat 3 --mode stream --with-echo --update-readme ../README.md)

step "auction throughput"
(cd tools && uv run auction-bench --build ../build --out ../$R/auction-$(ts).json)

step "chaos: 50 kills, fsync on"
(cd sdk/python && uv run chaos --build ../../build --kills 50 --fsync --out ../../$R/chaos-$(ts)-fsync.json)

if [[ $skip1000 == 0 ]]; then
  step "chaos: 1,000 kills"
  (cd sdk/python && uv run chaos --build ../../build --kills 1000 --out ../../$R/chaos-$(ts).json)
fi

step "done"
