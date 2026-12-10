#!/usr/bin/env bash
# Fan-out timing study: where an update's time goes at 1,000 gRPC subscribers.
# Runs exchange_server with EXCHANGE_MD_TRACE_FILE and md_fanout --trace for each
# configuration below (REPEAT times, configurations alternating), joins the two
# traces with scripts/md_trace_report.py, and writes one JSON with every report.
# Linux runner only (taskset); never a benchmark on the Mac.
#
#   [CONFIGS=default|clientrate] scripts/md_trace_profile.sh BUILD_DIR OUT.json [SECONDS] [REPEAT]
#
# CONFIGS=default (all one shard, 4 symbols, 10 channels, 10 orders/s, callback client):
#   base      1,000 subscribers, everything on every core
#   pinned    1,000 subscribers, server on cpus 0-1, md_fanout on cpus 2-3
#   senders4  1,000 subscribers, --md-fanout-threads 4
#   subs100   100 subscribers (reference)
# CONFIGS=clientrate (1,000 subscribers, everything on every core; client x rate):
#   cb10      --client callback, 10 orders/s (the base above)
#   cq10      --client cq --cq-threads 1, 10 orders/s
#   cb100     --client callback, 100 orders/s
#   cq100     --client cq --cq-threads 1, 100 orders/s
# CONFIGS=pinned (1,000 subscribers, 100 orders/s; the shared-core baseline and
# the same with the server on cpus 0-1 and md_fanout on cpus 2-3):
#   cq100, cq100p, cb100, cb100p
# CONFIGS=corepinned: the same, pinned by physical core (server on cpu 0's
# hyperthread siblings, md_fanout on the rest): cq100, cq100c, cb100, cb100c.
# The JSON records each logical CPU's sibling list (cpu_siblings).
# CONFIGS=ab: BASE_SERVER=<base exchange_server> against BUILD's, core-pinned as
# corepinned, both clients at 100 orders/s, base and new alternating, the order
# reversed on even repeats: cqbase, cqnew, cbbase, cbnew. Every run row records
# cpu_model and the server binary it ran.
# Every run records the server process's CPU over the md_fanout run (server_cpu_s,
# /proc utime + stime; subscription setup included) and, from servers that write
# cpu_pass_ns, each write pass's sender-thread CPU (md_trace_report pass_cpu).
set -euo pipefail
BUILD=$(cd "$1" && pwd)
OUT=$2
SECS=${3:-20}
REPEAT=${4:-2}
CONFIGS=${CONFIGS:-default}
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

proc_cpu_ticks() {  # utime + stime of a process, in clock ticks (fields 14 and 15)
  awk '{ sub(/^.*\) /, ""); print $12 + $13 }' "/proc/$1/stat"
}

run() {  # name rep subs server_prefix fanout_prefix extra_server_args [rate] [fanout_args]
  local name=$1 rep=$2 subs=$3 spre=$4 fpre=$5 sargs=$6 rate=${7:-10} fargs=${8:-}
  local d=$WORK/$name-$rep
  mkdir -p "$d/log"
  echo "$spre|$fpre" > "$d/prefix"
  echo "${RUN_SERVER:-$SERVER}" > "$d/server_bin"
  # shellcheck disable=SC2086
  EXCHANGE_MD_TRACE_FILE=$d/server.csv $spre "${RUN_SERVER:-$SERVER}" --port $PORT --shard 0 --shards 1 --symbols 4 \
    --log-dir "$d/log" $sargs 2>"$d/server.err" &
  local pid=$!
  wait_port
  local cpu0; cpu0=$(proc_cpu_ticks "$pid")
  # shellcheck disable=SC2086
  $fpre "$FANOUT" --target 127.0.0.1:$PORT --subscribers "$subs" --channels 10 --rate "$rate" \
    --seconds "$SECS" --symbols 4 --json "$d/fanout.json" --trace "$d/client.csv" $fargs | tee "$d/fanout.out"
  local cpu1; cpu1=$(proc_cpu_ticks "$pid")
  echo "$(( cpu1 - cpu0 )) $(getconf CLK_TCK)" > "$d/server_cpu"
  kill -TERM "$pid"
  wait "$pid" || true
  python3 "$HERE/md_trace_report.py" "$d/server.csv" "$d/client.csv" --label "$name/$rep" --json "$d/report.json"
}

echo "nproc $(nproc)"; uptime
CB="--client callback"
CQ="--client cq --cq-threads 1"
for rep in $(seq 1 "$REPEAT"); do
  case $CONFIGS in
    default)
      run base "$rep" 1000 "" "" ""
      run pinned "$rep" 1000 "taskset -c 0,1" "taskset -c 2,3" ""
      run senders4 "$rep" 1000 "" "" "--md-fanout-threads 4"
      run subs100 "$rep" 100 "" "" ""
      ;;
    clientrate)  # order reversed on even repeats
      if [ $((rep % 2)) -eq 1 ]; then
        run cb10 "$rep" 1000 "" "" "" 10 "$CB"; run cq10 "$rep" 1000 "" "" "" 10 "$CQ"
        run cb100 "$rep" 1000 "" "" "" 100 "$CB"; run cq100 "$rep" 1000 "" "" "" 100 "$CQ"
      else
        run cq100 "$rep" 1000 "" "" "" 100 "$CQ"; run cb100 "$rep" 1000 "" "" "" 100 "$CB"
        run cq10 "$rep" 1000 "" "" "" 10 "$CQ"; run cb10 "$rep" 1000 "" "" "" 10 "$CB"
      fi
      ;;
    pinned)  # order reversed on even repeats
      S="taskset -c 0,1"; F="taskset -c 2,3"
      if [ $((rep % 2)) -eq 1 ]; then
        run cq100 "$rep" 1000 "" "" "" 100 "$CQ"; run cq100p "$rep" 1000 "$S" "$F" "" 100 "$CQ"
        run cb100 "$rep" 1000 "" "" "" 100 "$CB"; run cb100p "$rep" 1000 "$S" "$F" "" 100 "$CB"
      else
        run cb100p "$rep" 1000 "$S" "$F" "" 100 "$CB"; run cb100 "$rep" 1000 "" "" "" 100 "$CB"
        run cq100p "$rep" 1000 "$S" "$F" "" 100 "$CQ"; run cq100 "$rep" 1000 "" "" "" 100 "$CQ"
      fi
      ;;
    corepinned)  # server on cpu 0's physical core, md_fanout on the rest; order reversed on even repeats
      SIB=$(cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list)
      REST=$(python3 -c 'import os,sys; s=set();
for p in sys.argv[1].split(","):
    a,_,b=p.partition("-"); s.update(range(int(a),int(b or a)+1))
print(",".join(str(c) for c in sorted(os.sched_getaffinity(0)) if c not in s))' "$SIB")
      S="taskset -c $SIB"; F="taskset -c $REST"
      if [ $((rep % 2)) -eq 1 ]; then
        run cq100 "$rep" 1000 "" "" "" 100 "$CQ"; run cq100c "$rep" 1000 "$S" "$F" "" 100 "$CQ"
        run cb100 "$rep" 1000 "" "" "" 100 "$CB"; run cb100c "$rep" 1000 "$S" "$F" "" 100 "$CB"
      else
        run cb100c "$rep" 1000 "$S" "$F" "" 100 "$CB"; run cb100 "$rep" 1000 "" "" "" 100 "$CB"
        run cq100c "$rep" 1000 "$S" "$F" "" 100 "$CQ"; run cq100 "$rep" 1000 "" "" "" 100 "$CQ"
      fi
      ;;
    ab)  # BASE_SERVER (base) against $BUILD's server (new), core-pinned, alternating
      SIB=$(cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list)
      REST=$(python3 -c 'import os,sys; s=set();
for p in sys.argv[1].split(","):
    a,_,b=p.partition("-"); s.update(range(int(a),int(b or a)+1))
print(",".join(str(c) for c in sorted(os.sched_getaffinity(0)) if c not in s))' "$SIB")
      S="taskset -c $SIB"; F="taskset -c $REST"
      B=${BASE_SERVER:?CONFIGS=ab needs BASE_SERVER}
      if [ $((rep % 2)) -eq 1 ]; then
        RUN_SERVER=$B run cqbase "$rep" 1000 "$S" "$F" "" 100 "$CQ"; RUN_SERVER= run cqnew "$rep" 1000 "$S" "$F" "" 100 "$CQ"
        RUN_SERVER=$B run cbbase "$rep" 1000 "$S" "$F" "" 100 "$CB"; RUN_SERVER= run cbnew "$rep" 1000 "$S" "$F" "" 100 "$CB"
      else
        RUN_SERVER= run cbnew "$rep" 1000 "$S" "$F" "" 100 "$CB"; RUN_SERVER=$B run cbbase "$rep" 1000 "$S" "$F" "" 100 "$CB"
        RUN_SERVER= run cqnew "$rep" 1000 "$S" "$F" "" 100 "$CQ"; RUN_SERVER=$B run cqbase "$rep" 1000 "$S" "$F" "" 100 "$CQ"
      fi
      ;;
    *) echo "unknown CONFIGS=$CONFIGS" >&2; exit 2 ;;
  esac
done

COMMIT=$(git -C "$HERE/.." rev-parse HEAD 2>/dev/null || true)  # not GITHUB_SHA: under offload that is the offload repo
python3 - "$WORK" "$OUT" "$SECS" "$REPEAT" "$COMMIT" "$CONFIGS" <<'EOF'
import json, os, platform, subprocess, sys
work, out, secs, repeat, commit, configs = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], sys.argv[6]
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
    server_cpu_s = None
    prefix = open(os.path.join(d, "prefix")).read().strip() if os.path.exists(os.path.join(d, "prefix")) else ""
    if os.path.exists(os.path.join(d, "server_cpu")):
        ticks, hz = open(os.path.join(d, "server_cpu")).read().split()
        server_cpu_s = round(int(ticks) / int(hz), 2)
    runs.append({"config": name.rsplit("-", 1)[0], "repeat": int(name.rsplit("-", 1)[1]),
                 "offered_rate": fan.get("offered_rate", fan.get("rate")),
                 "client": fan.get("client", "callback"), "server_cpu_s": server_cpu_s,
                 "pinned": "taskset" in prefix, "prefix": prefix or None, "cpu_model": cpu,
                 "server_bin": open(os.path.join(d, "server_bin")).read().strip() if os.path.exists(os.path.join(d, "server_bin")) else None,
                 "stages_us": rep, "fanout": fan})
siblings = {}
for c in sorted(os.sched_getaffinity(0)):
    try:
        siblings[str(c)] = open(f"/sys/devices/system/cpu/cpu{c}/topology/thread_siblings_list").read().strip()
    except OSError:
        pass
rates = sorted({r["offered_rate"] for r in runs if r["offered_rate"] is not None})
json.dump({"_source": "scripts/md_trace_profile.sh", "configs": configs, "seconds": secs,
           "repeat": repeat, "offered_rate": rates[0] if len(rates) == 1 else rates,
           "nproc": os.cpu_count(), "commit": commit, "cpu_model": cpu,
           "kernel": platform.release(), "cpu_siblings": siblings, "runs": runs}, open(out, "w"), indent=1)
print("wrote", out, len(runs), "runs")
EOF
