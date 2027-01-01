#!/usr/bin/env bash
# The offload job of scripts/repl_drop_diag.py: why our gRPC arm drops orders under load in the
# replication head-to-head. Exploratory, part of no claim; no etcd is fetched or run.
#
#   offload -L -t 60 Savi-Swar/exchange-engine <SHA> bash scripts/repl_drop_diag_job.sh [--smoke]
#
# The engine is the one the scored series ran (bench/h2h/repl-h2h-engine.trees), or this stops.
# OUT is public: aggregates only. Clusters, server logs and samples stay in the work dir.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"
extra=()
case ${1:-} in "") ;; --smoke) extra=(--smoke) ;; *) echo "repl_drop_diag_job: unknown argument $1"; exit 2 ;; esac
result() { echo "RESULT repl_drop_diag $*"; }

scripts/repl_h2h_engine_check.sh bench/h2h/repl-h2h-engine.trees || { result "ok=0 why=engine_tree"; exit 1; }
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/drop_diag.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
run="$work/run"
mkdir -p "$run" || exit 1

# The driver stops its own servers. Should it die first, its pid file names what is left.
cleanup() {
  local pids=() left=0 p
  [[ -f $run/pids ]] && mapfile -t pids <"$run/pids"
  for p in "${pids[@]}"; do [[ $p =~ ^[0-9]+$ ]] && kill -TERM "$p" 2>/dev/null && left=$((left + 1)); done
  if ((left)); then
    sleep 2
    for p in "${pids[@]}"; do [[ $p =~ ^[0-9]+$ ]] && kill -KILL "$p" 2>/dev/null; done
  fi
  echo "repl_drop_diag_job: stopped $left server(s) the driver left"
  rm -rf "$work"
}
trap cleanup EXIT

sudo apt-get update -q >/dev/null
# shellcheck disable=SC2046
sudo apt-get install -y -q $(grep -v '^#' .github/apt-grpc-packages.txt) g++ git curl >/dev/null ||
  { result "ok=0 why=apt"; exit 1; }
echo "cpu: $(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}'), nproc $(nproc)"
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_GRPC=ON >"$work/cfg.log" 2>&1 ||
  { tail -30 "$work/cfg.log"; result "ok=0 why=configure"; exit 1; }
cmake --build build -j "${BUILD_JOBS:-$(nproc)}" --target exchange_server repl_h2h_client >"$work/build.log" 2>&1 ||
  { tail -40 "$work/build.log"; result "ok=0 why=build"; exit 1; }
(cd tools && uv sync --frozen -q) >"$work/uv.log" 2>&1 || { tail -20 "$work/uv.log"; result "ok=0 why=uv_sync"; exit 1; }

(cd tools && uv run python ../scripts/repl_drop_diag.py --build ../build --work "$run" --out "$OUT" \
  --commit "$(git rev-parse HEAD)" "${extra[@]}") 2>"$work/driver.err"
rc=$?
((rc == 0)) || tail -20 "$work/driver.err"
result "ok=$((rc == 0)) rc=$rc"
exit "$rc"
