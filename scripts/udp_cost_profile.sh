#!/usr/bin/env bash
# UDP fan-out cost study: which side pays at N multicast subscribers, the shard's
# sendto (on the order path, under the engine lock; on loopback the kernel copies
# each packet to every joined socket inside it) or the readers (wake and drain).
# Runs exchange_server --md-udp with EXCHANGE_MD_UDP_TRACE_FILE and md_fanout
# --client udp --trace --udp-passes for each configuration (REPEAT times,
# alternating, the order reversed on even repeats), joins the three traces with
# scripts/udp_cost_report.py, and writes one JSON with every report.
# Linux runner only; never a benchmark on the Mac.
#
#   [CONFIGS=subs|pub] scripts/udp_cost_profile.sh BUILD_DIR OUT.json [SECONDS] [REPEAT]
#
# Configurations (one shard, 4 symbols, 100 orders/s, 3 reader threads):
#   CONFIGS=subs (default; the shard's default publisher)
#     u1000   1,000 subscribers (the target's cell)
#     u100    100 subscribers (reference: what one socket adds)
#   CONFIGS=target (the scored target run, bench/predictions/2026-12-21-udp-target.md)
#     u1000   1,000 subscribers only, REPEAT times, the shard's default publisher
#   CONFIGS=pub (publisher A/B, one binary, 1,000 subscribers;
#                bench/predictions/2026-12-11-udp-publisher.md)
#     inline  --md-udp-publisher inline: sendto on the order path, under the lock
#     thread  --md-udp-publisher thread: the publisher thread sends
set -euo pipefail
BUILD=$(cd "$1" && pwd)
OUT=$2
SECS=${3:-20}
REPEAT=${4:-3}
HERE=$(cd "$(dirname "$0")" && pwd)
CONFIGS=${CONFIGS:-subs}
WORK=$(mktemp -d)
PORT=50061
FEED=239.255.0.1:30200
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

run() {  # name rep subs [server args...]
  local name=$1 rep=$2 subs=$3
  shift 3
  local d=$WORK/$name-$rep
  mkdir -p "$d/log"
  EXCHANGE_MD_UDP_TRACE_FILE=$d/server.csv "$SERVER" --port $PORT --shard 0 --shards 1 --symbols 4 \
    --log-dir "$d/log" --md-udp $FEED "$@" 2>"$d/server.err" &
  local pid=$!
  wait_port
  "$FANOUT" --target 127.0.0.1:$PORT --subscribers "$subs" --rate 100 --seconds "$SECS" --symbols 4 \
    --client udp --udp $FEED --udp-threads 3 --json "$d/fanout.json" --trace "$d/client.csv" \
    --udp-passes "$d/passes.csv" | tee "$d/fanout.out"
  kill -TERM "$pid"
  wait "$pid" || true
  python3 "$HERE/udp_cost_report.py" "$d/server.csv" "$d/client.csv" --passes "$d/passes.csv" \
    --label "$name/$rep" --json "$d/report.json"
}

echo "nproc $(nproc)"; uptime
for rep in $(seq 1 "$REPEAT"); do
  if [ "$CONFIGS" = target ]; then
    run u1000 "$rep" 1000
  elif [ "$CONFIGS" = pub ]; then
    if [ $((rep % 2)) -eq 1 ]; then
      run inline "$rep" 1000 --md-udp-publisher inline; run thread "$rep" 1000 --md-udp-publisher thread
    else
      run thread "$rep" 1000 --md-udp-publisher thread; run inline "$rep" 1000 --md-udp-publisher inline
    fi
  elif [ $((rep % 2)) -eq 1 ]; then
    run u1000 "$rep" 1000; run u100 "$rep" 100
  else
    run u100 "$rep" 100; run u1000 "$rep" 1000
  fi
done
uptime

python3 - "$WORK" "$OUT" "$CONFIGS" "$HERE" <<'EOF'
import json, os, platform, socket, subprocess, sys, time
work, out, configs, here = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
commit = subprocess.run(["git", "-C", here, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip() or None
model = next((l.split(":", 1)[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")), None)
runs = []
for d in sorted(os.listdir(work)):
    name, rep = d.rsplit("-", 1)
    p = os.path.join(work, d)
    rep_json = json.load(open(os.path.join(p, "report.json")))
    fan = json.load(open(os.path.join(p, "fanout.json")))
    runs.append({"config": name, "repeat": int(rep), "cpu_model": model, "report": rep_json,
                 "fanout": {k: fan.get(k) for k in ("subscribers", "udp_threads", "offered_rate",
                     "achieved_rate", "complete", "udp_gaps", "dropped_subscribers", "latency_us", "latency_exact_us",
                     "order_rtt_us", "deliveries")}})
json.dump({"_source": "scripts/udp_cost_profile.sh", "configs": configs, "cpu_model": model, "nproc": os.cpu_count(),
           "commit": commit, "host": socket.gethostname(), "kernel": platform.release(), "runner_name": os.environ.get("RUNNER_NAME"),
           "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "runs": runs},
          open(out, "w"), indent=1)
print(f"wrote {out}: {len(runs)} runs on {model}")
EOF
