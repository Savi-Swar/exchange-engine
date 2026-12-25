#!/usr/bin/env bash
# UNSCORED exploration for the websocket fan-out target (1,000 subscribers at p99
# under 2 ms): md_ws_gateway's original path (poll + per-connection copy) against the
# opt-in one (--writer-wait epoll + --write-mode shared), on one runner, before any
# prediction is written. Not a scored run; its JSON says so in `_label`.
# Linux runner only (epoll); never timed on the Mac.
#
#   scripts/ws_epoll_explore.sh BUILD_DIR OUT.json [SECONDS] [REPEAT]
#
# One shard, 1,000 subscribers in one md_fanout --client ws process, 100 orders/s,
# SECONDS (20) per run, REPEAT (3) repeats. Variants alternate within each repeat and
# the order reverses on odd repeats (mdfanout). K = gateway writers, T = md_fanout
# reader threads:
#   old_wKcT  poll + copy (today's default)       K, T in {2, 3}
#   new_wKcT  epoll + shared                      K, T in {2, 3}
#   ec_w2c3   epoll + copy    (which half helps)
#   ps_w2c3   poll + shared   (which half helps)
# mdfanout rewrites OUT.json after every run, so a killed job keeps what finished.
set -euo pipefail
BUILD=$(cd "$1" && pwd)
OUT=$2
SECS=${3:-20}
REPEAT=${4:-3}
HERE=$(cd "$(dirname "$0")" && pwd)
WS="--client ws --ws 127.0.0.1:30300"
variants=()
for k in 2 3; do
  for t in 2 3; do
    variants+=(--client-variant "old_w${k}c${t}=$WS --ws-threads $t --gateway-writers $k --gateway-wait poll --gateway-write copy")
    variants+=(--client-variant "new_w${k}c${t}=$WS --ws-threads $t --gateway-writers $k --gateway-wait epoll --gateway-write shared")
  done
done
variants+=(--client-variant "ec_w2c3=$WS --ws-threads 3 --gateway-writers 2 --gateway-wait epoll --gateway-write copy")
variants+=(--client-variant "ps_w2c3=$WS --ws-threads 3 --gateway-writers 2 --gateway-wait poll --gateway-write shared")

echo "MODEL: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ *//')"
echo "nproc $(nproc)"; uptime
ulimit -n 65536 || true
rc=0
(cd "$HERE/../tools" && uv run mdfanout --build "$BUILD" --subscribers 1000 --rate 100 \
  --seconds "$SECS" --repeat "$REPEAT" "${variants[@]}" --out "$OUT") || rc=$?
uptime

python3 - "$OUT" "$rc" <<'EOF'
import json, os, platform, socket, statistics, sys
out, rc = sys.argv[1], int(sys.argv[2])
d = json.load(open(out))
d["_label"] = ("UNSCORED exploration (scripts/ws_epoll_explore.sh): md_ws_gateway poll+copy vs "
               "epoll+shared before the prediction; never a scored result")
d["mdfanout_rc"] = rc
d["host"] = {"hostname": socket.gethostname(), "kernel": platform.release(),
             "runner_name": os.environ.get("RUNNER_NAME")}
json.dump(d, open(out, "w"), indent=1)

def per_delivery_us(r):
    c = r.get("cpu") or {}
    if not r.get("deliveries") or c.get("gateway_cores") is None:
        return None
    return c["gateway_cores"] * r["drive_s"] / r["deliveries"] * 1e6

print(f"\n### {d['machine'].get('cpu')} ({d['host']['hostname']}), mdfanout rc={rc}\n")
print("| variant | exact p99 per repeat (us) | worst | gw us/delivery (med) | "
      "pass p50/p99 us (med) | first write p50 us | queue->wake p50 us | loop p50 us | complete |")
print("|---|---|---:|---:|---|---:|---:|---:|---|")
for v in [x["name"] for x in d["variants"]]:
    rs = sorted((r for r in d["runs"] if r["variant"] == v), key=lambda r: r["repeat"])
    if not rs:
        print(f"| {v} | none | | | | | | | |")
        continue
    p99 = [r.get("latency_exact_us", {}).get("p99") for r in rs]
    gw = [x for x in (per_delivery_us(r) for r in rs) if x is not None]
    ws = [s for r in rs for s in ((r.get("ws_gateway") or {}).get("writer_stats") or [])]
    med = lambda k: statistics.median(s[k] for s in ws) if ws else float("nan")
    ok = all(r.get("complete") and not r.get("dropped_subscribers") and not r.get("sender_saturated")
             for r in rs)
    print(f"| {v} | {', '.join(f'{x:,.0f}' for x in p99 if x is not None)} | "
          f"{max((x for x in p99 if x is not None), default=float('nan')):,.0f} | "
          f"{statistics.median(gw) if gw else float('nan'):.2f} | "
          f"{med('pass_p50_us'):,.0f} / {med('pass_p99_us'):,.0f} | {med('first_write_p50_us'):,.1f} | "
          f"{med('queue_wake_p50_us'):,.1f} | {med('loop_p50_us'):,.1f} | {ok} |")
EOF
exit "$rc"
