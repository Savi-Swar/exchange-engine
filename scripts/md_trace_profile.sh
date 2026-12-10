#!/usr/bin/env bash
# Fan-out timing study: where an update's time goes at 1,000 gRPC subscribers.
# Runs exchange_server with EXCHANGE_MD_TRACE_FILE and md_fanout --trace for each
# configuration below (REPEAT times, configurations alternating), joins the two
# traces with scripts/md_trace_report.py, and writes one JSON with every report.
# Linux runner only (taskset); never a benchmark on the Mac.
#
#   scripts/md_trace_profile.sh BUILD_DIR OUT.json [SECONDS] [REPEAT]
#
# Configurations (all one shard, 4 symbols, 10 channels, 10 orders/s):
#   base      1,000 subscribers, everything on every core
#   pinned    1,000 subscribers, server on cpus 0-1, md_fanout on cpus 2-3
#   senders4  1,000 subscribers, --md-fanout-threads 4
#   subs100   100 subscribers (reference)
set -euo pipefail
BUILD=$(cd "$1" && pwd)
OUT=$2
SECS=${3:-20}
REPEAT=${4:-2}
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=$(mktemp -d)
PORT=50061
SERVER=$BUILD/src/server/exchange_server
FANOUT=$BUILD/src/server/md_fanout

wait_port() {
  for _ in $(seq 1 100); do
    (echo >/dev/tcp/127.0.0.1/"$PORT") 2>/dev/null && return 0
    sleep 0.1
  done
  echo "server did not listen on $PORT" >&2
  return 1
}

run() {  # name rep subs server_prefix fanout_prefix extra_server_args
  local name=$1 rep=$2 subs=$3 spre=$4 fpre=$5 sargs=$6
  local d=$WORK/$name-$rep
  mkdir -p "$d/log"
  # shellcheck disable=SC2086
  EXCHANGE_MD_TRACE_FILE=$d/server.csv $spre "$SERVER" --port $PORT --shard 0 --shards 1 --symbols 4 \
    --log-dir "$d/log" $sargs 2>"$d/server.err" &
  local pid=$!
  wait_port
  # shellcheck disable=SC2086
  $fpre "$FANOUT" --target 127.0.0.1:$PORT --subscribers "$subs" --channels 10 --rate 10 \
    --seconds "$SECS" --symbols 4 --json "$d/fanout.json" --trace "$d/client.csv" | tee "$d/fanout.out"
  kill -TERM "$pid"
  wait "$pid" || true
  python3 "$HERE/md_trace_report.py" "$d/server.csv" "$d/client.csv" --label "$name/$rep" --json "$d/report.json"
}

echo "nproc $(nproc)"; uptime
for rep in $(seq 1 "$REPEAT"); do
  run base "$rep" 1000 "" "" ""
  run pinned "$rep" 1000 "taskset -c 0,1" "taskset -c 2,3" ""
  run senders4 "$rep" 1000 "" "" "--md-fanout-threads 4"
  run subs100 "$rep" 100 "" "" ""
done

COMMIT=$(git -C "$HERE/.." rev-parse HEAD 2>/dev/null || true)  # not GITHUB_SHA: under offload that is the offload repo
python3 - "$WORK" "$OUT" "$SECS" "$REPEAT" "$COMMIT" <<'EOF'
import json, os, platform, subprocess, sys
work, out, secs, repeat, commit = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
cpu = None
with open("/proc/cpuinfo") as f:  # readme-check compares results by CPU model
    for line in f:
        if line.startswith("model name"):
            cpu = line.split(":", 1)[1].strip()
            break
runs = []
for name in sorted(os.listdir(work)):
    d = os.path.join(work, name)
    rep = json.load(open(os.path.join(d, "report.json")))
    fan = json.load(open(os.path.join(d, "fanout.json")))
    runs.append({"config": name.rsplit("-", 1)[0], "repeat": int(name.rsplit("-", 1)[1]),
                 "stages_us": rep, "fanout": fan})
json.dump({"_source": "scripts/md_trace_profile.sh", "seconds": secs, "repeat": repeat,
           "offered_rate": 10, "nproc": os.cpu_count(), "commit": commit, "cpu_model": cpu,
           "kernel": platform.release(), "runs": runs}, open(out, "w"), indent=1)
print("wrote", out, len(runs), "runs")
EOF
