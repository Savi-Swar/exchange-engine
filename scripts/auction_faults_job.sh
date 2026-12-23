#!/usr/bin/env bash
# One job of the faulty-week cell (scripts/auction_faults.py) on a free 4-vCPU GitHub
# runner through ~/Projects/bin/offload:
#
#   offload -t 45 Savi-Swar/exchange-engine <sha> bash scripts/auction_faults_job.sh --mode week ...
#
# Release build of the three binaries, then auction_faults.py with the arguments given.
# The raw result goes to $OUT/auction-faults.json after every round (offload uploads $OUT
# whether or not the command succeeds); logs are written outside $OUT.
#
# FAULTS_GATE_CPU (an extended regex, unset by default): run only on a runner whose CPU
# model matches it, else write $OUT/gate.json and exit 0 before building. For drawing a
# given runner family in exploration; every draw is logged by its offload run id.
set -euo pipefail
: "${OUT:?offload sets OUT}"
model=$(grep -m1 "model name" /proc/cpuinfo | cut -d: -f2- | sed 's/^ *//')
lsblk -d -o NAME,MODEL,SIZE,ROTA || true
if [ -n "${FAULTS_GATE_CPU:-}" ] && ! printf '%s\n' "$model" | grep -Eq "$FAULTS_GATE_CPU"; then
  echo "gate: '$model' does not match FAULTS_GATE_CPU='$FAULTS_GATE_CPU'; not run"
  printf '{"gate": "skipped", "cpu_model": "%s"}\n' "$model" >"$OUT/gate.json"
  exit 0
fi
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
# The line that marks the harness's start: a failure before it is infrastructure (a
# replaceable dispatch); any failure after it is scored (the prediction's runners rule).
echo "harness: start $name"
python3 -B scripts/auction_faults.py --build build --out "$OUT/$name" \
  --work "/tmp/auction-faults-work-${name%.json}" "$@"
