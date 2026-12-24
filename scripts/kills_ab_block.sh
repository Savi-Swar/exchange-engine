#!/usr/bin/env bash
# One block of the failover A/B (bench/predictions/2026-12-24-failover-fsync-loop-ab.md):
#
#   scripts/kills_ab_block.sh RUN BLOCK OUTDIR
#
# soaks.yml's kills_ab job calls it four times per runner (BLOCK 0..3). The arm comes
# from the runner's place in the matrix: an even RUN runs sync async async sync
# (ABBA), an odd one async sync sync async (BAAB). sync = --raft-fsync (fsync on the
# Raft loop, main's behaviour); async = --raft-fsync-async (fsync of appended entries
# on the store's LogSyncer thread, durable acks). Everything else is the row's
# harness: the chaos tool's plain leader kills, 3 replicas, 5 ms tick, Raft over
# TCP, the gRPC client with one call in flight, plus --raft-files v2 (the server's
# default) and --slow-pass-ms 20 (diagnostics) in both arms.
#
# Each block is a fresh group in its own directory, KILLS (default 500) kills. The chaos
# tool rewrites its --out file every 50 kills as a partial run, so a block that stops
# early leaves what it did. The block's rc, its place (run, block, arm, order), the
# runner's host name and the workflow run id are stamped into the JSON (the probe's start
# line carries the same host and run id); a failed block never stops the next one (the
# step exits 0).
set -uo pipefail

run=$1
block=$2
out=$3
kills=${KILLS:-500}
if ((run % 2 == 0)); then
  order=(sync async async sync)
else
  order=(async sync sync async)
fi
arm=${order[$block]}
case $arm in
  sync) flag=--fsync ;;
  async) flag=--fsync-async ;;
esac
logs=/mnt/kills-ab/b$block
f="$out/kills-ab-$run-$block-$arm.json"
mkdir -p "$out"
echo "kills_ab run $run block $block: $arm (order ${order[*]}), $kills kills, logs $logs"
(
  cd sdk/python || exit 2
  uv run chaos --build ../../build --kills "$kills" --logs "$logs" $flag \
    --raft-files v2 --slow-pass-ms 20 --out "$f"
)
rc=$?
echo "kills_ab run $run block $block: chaos rc=$rc"
if [ -f "$f" ]; then
  python3 - "$f" "$run" "$block" "$arm" "${order[*]}" "$rc" <<'EOF'
import json, os, socket, sys
p, run, block, arm, order, rc = sys.argv[1:]
d = json.load(open(p))
d["commit"] = os.environ.get("HEAD_SHA")
d["ab"] = {"run": int(run), "block": int(block), "arm": arm, "order": order.split(), "rc": int(rc),
           "host": socket.gethostname(), "gh_run_id": os.environ.get("GITHUB_RUN_ID")}
tmp = p + ".stamp"
json.dump(d, open(tmp, "w"), indent=1)
os.replace(tmp, p)
EOF
else
  echo "kills_ab run $run block $block: no result file"
fi
exit 0
