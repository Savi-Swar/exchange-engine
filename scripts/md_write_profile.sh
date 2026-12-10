#!/usr/bin/env bash
# Where a fan-out write pass's CPU goes: profiles the server's sender threads
# (md-send-*) at 1,000 subscribers, 100 orders/s, pinned by physical core (server
# on cpu 0's hyperthread siblings, md_fanout on the rest), with each client.
# Linux runners only (taskset, /proc, perf or strace); never the Mac.
#
#   scripts/md_write_profile.sh BUILD OUT.json [SECS=30] [REPEAT=3]
#
# Per run, after 5 s of settling: 8 s of `perf record` on the sender threads
# (self time by library and symbol), then 8 s of `perf trace -s` on them
# (syscalls per thread). Without a working perf, strace -c on the same threads
# gives the syscall counts and nothing else. The server also writes its trace
# CSV (EXCHANGE_MD_TRACE_FILE) so each window's writes and pass CPU are known.
set -uo pipefail
BUILD=${1:?build dir}
OUT=${2:?out json}
SECS=${3:-30}
REPEAT=${4:-3}
HERE=$(cd "$(dirname "$0")" && pwd)
SERVER=$BUILD/src/server/exchange_server
FANOUT=$BUILD/src/server/md_fanout
PORT=50591
WORK=$(mktemp -d)
CQ="--client cq --cq-threads 1"
CB="--client callback"

SIB=$(cat /sys/devices/system/cpu/cpu0/topology/thread_siblings_list)
REST=$(python3 -c 'import os,sys; s=set()
for p in sys.argv[1].split(","):
    a,_,b=p.partition("-"); s.update(range(int(a),int(b or a)+1))
print(",".join(str(c) for c in sorted(os.sched_getaffinity(0)) if c not in s))' "$SIB")
echo "server cpus $SIB, md_fanout cpus $REST"

PERF=none
if sudo perf record -o /tmp/perf-probe.data -- true >/dev/null 2>&1; then PERF=perf
elif command -v strace >/dev/null; then PERF=strace; fi
echo "profiler: $PERF ($(sudo perf --version 2>/dev/null || true))"

wait_port() {
  for _ in $(seq 1 100); do
    (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null && return 0
    sleep 0.1
  done
  echo "server did not listen" >&2; return 1
}

sender_tids() {  # comma-separated tids of the md-send-* threads of $1
  local t out=""
  for t in /proc/"$1"/task/*; do
    [[ $(cat "$t/comm" 2>/dev/null) == md-send-* ]] && out+="${out:+,}$(basename "$t")"
  done
  echo "$out"
}

window_ns() { date +%s%N; }  # wall clock; the trace CSV is steady clock, so windows are matched by offset

run() {  # name rep fanout_args
  local name=$1 rep=$2 fargs=$3 d=$WORK/$1-$2
  mkdir -p "$d/log"
  EXCHANGE_MD_TRACE_FILE=$d/server.csv taskset -c "$SIB" "$SERVER" --port $PORT --shard 0 --shards 1 \
    --symbols 4 --log-dir "$d/log" 2>"$d/server.err" &
  local pid=$!
  wait_port || { kill "$pid"; return 1; }
  # shellcheck disable=SC2086
  taskset -c "$REST" "$FANOUT" --target 127.0.0.1:$PORT --subscribers 1000 --channels 10 --rate 100 \
    --seconds "$SECS" --symbols 4 --json "$d/fanout.json" --trace "$d/client.csv" $fargs > "$d/fanout.out" 2>&1 &
  local fpid=$!
  sleep 5
  local tids; tids=$(sender_tids "$pid")
  echo "$tids" > "$d/tids"
  [ -n "$tids" ] || echo "WARNING: no md-send-* threads in $pid" >&2
  python3 "$HERE/md_write_profile_report.py" mark "$d" "$pid" "$tids" rec0
  if [ "$PERF" = perf ]; then
    sudo perf record -q -F 2999 -t "$tids" -o "$d/perf.data" -- sleep 8 2>"$d/perf-record.err"
    python3 "$HERE/md_write_profile_report.py" mark "$d" "$pid" "$tids" rec1
    sudo perf trace -s -t "$tids" -o "$d/trace-s.txt" -- sleep 8 2>"$d/perf-trace.err"
  elif [ "$PERF" = strace ]; then
    python3 "$HERE/md_write_profile_report.py" mark "$d" "$pid" "$tids" rec1
    local args=(); IFS=, read -ra ts <<< "$tids"; for t in "${ts[@]}"; do args+=(-p "$t"); done
    sudo timeout -s INT 8 strace -c -S calls "${args[@]}" -o "$d/strace-c.txt" 2>"$d/strace.err"
  fi
  python3 "$HERE/md_write_profile_report.py" mark "$d" "$pid" "$tids" sys1
  wait "$fpid"
  kill -TERM "$pid"; wait "$pid" || true
  if [ -f "$d/perf.data" ]; then
    sudo perf report -i "$d/perf.data" --stdio --no-children --sort dso --percent-limit 0.5 > "$d/by-dso.txt" 2>/dev/null
    sudo perf report -i "$d/perf.data" --stdio --no-children --sort dso,sym --percent-limit 0.3 > "$d/by-sym.txt" 2>/dev/null
  fi
  echo "== $name/$rep tids $tids"
}

for rep in $(seq 1 "$REPEAT"); do
  if [ $((rep % 2)) -eq 1 ]; then run cq100c "$rep" "$CQ"; run cb100c "$rep" "$CB"
  else run cb100c "$rep" "$CB"; run cq100c "$rep" "$CQ"; fi
done

COMMIT=$(git -C "$HERE/.." rev-parse HEAD 2>/dev/null || true)
python3 "$HERE/md_write_profile_report.py" summarize "$WORK" "$OUT" "$COMMIT" "$PERF" "$SIB" "$REST" "$SECS" "$REPEAT"
