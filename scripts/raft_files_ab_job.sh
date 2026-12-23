#!/usr/bin/env bash
# One runner of the v2-vs-v1 Raft files A/B (bench/predictions/2026-12-23-raft-files-ab.md)
# on a free 4-vCPU GitHub runner through ~/Projects/bin/offload:
#
#   offload -L -n -t 60 Savi-Swar/exchange-engine <sha> bash scripts/raft_files_ab_job.sh
#
# The NVMe gate first: the runner's CPU must match RFAB_GATE_CPU (default 9V74|9V45)
# and the disk holding the work directory must be an "MSFT NVMe Accelerator"
# (lsblk MODEL), else $OUT/gate.json and exit 0 before building. RFAB_GATE=0 turns the
# gate off (exploration only). Then a Release build of exchange_server and replay, and
# scripts/raft_files_ab.py with the arguments given; its raw result goes to
# $OUT/raft-files-ab.json after every block (offload uploads $OUT whatever the exit).
set -euo pipefail
: "${OUT:?offload sets OUT}"
work=/tmp/rfab-work
mkdir -p "$work"
model=$(grep -m1 "model name" /proc/cpuinfo | cut -d: -f2- | sed 's/^ *//')
lsblk -d -o NAME,MODEL,SIZE,ROTA || true
src=$(findmnt -no SOURCE --target "$work" || true)
# The disk under the work directory's filesystem: its parent block device, or itself.
pk=$(lsblk -no PKNAME "$src" 2>/dev/null | head -1 || true)
disk=${pk:-$(basename "$src")}
disk_model=$(lsblk -dno MODEL "/dev/$disk" 2>/dev/null | sed 's/ *$//' || true)
echo "gate: cpu '$model', work on '$src', disk '$disk' model '$disk_model'"
gate_cpu=${RFAB_GATE_CPU:-9V74|9V45}
if [ "${RFAB_GATE:-1}" != 0 ]; then
  if ! grep -Eq "$gate_cpu" <<<"$model" || ! grep -q "MSFT NVMe Accelerator" <<<"$disk_model"; then
    echo "gate: not run (needs CPU /$gate_cpu/ and an MSFT NVMe Accelerator disk)"
    printf '{"gate": "skipped", "cpu_model": "%s", "work_device": "%s", "disk_model": "%s"}\n' \
      "$model" "$src" "$disk_model" >"$OUT/gate.json"
    exit 0
  fi
fi
sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake libgrpc++-dev libprotobuf-dev protobuf-compiler \
  protobuf-compiler-grpc >/dev/null
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_GRPC=ON \
  -DEXCHANGE_BUILD_TESTS=OFF >/dev/null
cmake --build build --target exchange_server replay
nproc
free -m
uptime
cd sdk/python
uv sync --frozen -q
# The line that marks the harness's start: a failure before it is infrastructure (a
# replaceable dispatch); any failure after it is scored (the prediction's runner rules).
echo "harness: start"
RFAB_COMMIT=$(git rev-parse HEAD) RFAB_DISK_MODEL="$disk_model" \
  uv run python -B ../../scripts/raft_files_ab.py --build ../../build --work "$work" \
  --out "$OUT/raft-files-ab.json" "$@"
