#!/usr/bin/env bash
# One scored block of the shared-disk floor run
# (bench/predictions/2026-12-25-failover-shared-disk-floor.md):
#
#   scripts/kills_floor_block.sh RUN BLOCK OUTDIR
#   scripts/kills_floor_block.sh RUN gate OUTDIR    (the gate: an unscored sync block of
#                                                    GATE_KILLS, default 100, kills)
#
# soaks.yml's kills_floor job calls it six times per runner (BLOCK 0..5), only after the
# runner passed the gate. The arm comes from a Latin square by RUN mod 3:
#   0: sync async short short async sync
#   1: async short sync sync short async
#   2: short sync async async sync short
# sync = --raft-fsync; async = --raft-fsync-async; short = --raft-fsync-async with
# --raft-tick-ms SHORT_TICK (a non-default configuration). Everything else is the row's
# harness: the chaos tool's plain leader kills, 3 replicas, Raft over TCP, the gRPC
# client with one call in flight, gap 1.0 s, restart 0.5 s, no seed, --raft-files v2,
# --slow-pass-ms 20. Each block is a fresh group in its own directory, KILLS (default
# 540) kills; the chaos tool rewrites --out every 50 kills, so a block that stops early
# leaves what it did. Place, rc, host and run id are stamped into the JSON; a failed
# block never stops the next one (exit 0).
set -uo pipefail

run=$1
block=$2
out=$3
kills=${KILLS:-540}
short_tick=${SHORT_TICK:?SHORT_TICK not set}
order=$(scripts/kills_floor_order.py "$run")
read -r -a arms <<<"$order"
if [ "$block" = gate ]; then
  arm=sync
  kills=${GATE_KILLS:-100}
else
  arm=${arms[$block]}
fi
case $arm in
  sync) flags=(--fsync) ;;
  async) flags=(--fsync-async) ;;
  short) flags=(--fsync-async --tick-ms "$short_tick") ;;
esac
logs=/mnt/kills-floor/b$block
f="$out/kills-floor-$run-$block-$arm.json"
[ "$block" = gate ] && f="$out/kills-floor-$run-gate.json"
mkdir -p "$out"
echo "kills_floor run $run block $block: $arm (order $order), $kills kills, logs $logs"
(
  cd sdk/python || exit 2
  uv run chaos --build ../../build --kills "$kills" --logs "$logs" "${flags[@]}" \
    --raft-files v2 --slow-pass-ms 20 --out "$f"
)
rc=$?
echo "kills_floor run $run block $block: chaos rc=$rc"
if [ -f "$f" ]; then
  python3 - "$f" "$run" "$block" "$arm" "$order" "$rc" "$short_tick" <<'PY'
import hashlib, json, os, socket, sys
p, run, block, arm, order, rc, tick = sys.argv[1:]
d = json.load(open(p))
d["commit"] = os.environ.get("HEAD_SHA")
pred = open("bench/predictions/2026-12-25-failover-shared-disk-floor.md", "rb").read()
d["floor"] = {"run": int(run), "block": block if block == "gate" else int(block), "arm": arm, "order": order.split(), "rc": int(rc),
              "short_tick_ms": int(tick), "host": socket.gethostname(), "gh_run_id": os.environ.get("GITHUB_RUN_ID"),
              "prediction": {"sha256": hashlib.sha256(pred).hexdigest(), "bytes": len(pred)}}
tmp = p + ".stamp"
json.dump(d, open(tmp, "w"), indent=1)
os.replace(tmp, p)
PY
else
  echo "kills_floor run $run block $block: no result file"
fi
exit 0
