#!/usr/bin/env bash
# The websocket fan-out target run (bench/predictions/2026-12-25-ws-target.md), one runner.
#
#   scripts/ws_target_run.sh BUILD OUT.json
#
# BUILD holds exchange_server, md_ws_gateway and md_fanout (Release, gRPC on). One shard, the
# websocket gateway with 4 writer threads, and 1,000 subscribers in one md_fanout process with
# 3 reader threads, at 100 orders/s for 20 s, 3 repeats of two variants:
#   old_w4c3: the original writer loop (poll, a copy of each frame per connection)
#   new_w4c3: --writer-wait epoll --write-mode shared (PR 200)
# mdfanout alternates the variants and reverses the order on odd repeats, and rewrites OUT
# after every run. scripts/ws_target_job.sh builds and calls this on each scored runner.
set -uo pipefail
if [ $# -ne 2 ]; then
  echo "usage: $0 BUILD OUT.json" >&2
  exit 2
fi
BUILD=$(cd "$1" && pwd) || exit 2
OUTJ=$2
case "$OUTJ" in /*) ;; *) OUTJ="$PWD/$OUTJ" ;; esac
REPO=$(cd "$(dirname "$0")/.." && pwd)
# mdfanout records this as the result's commit; the scorer requires it to equal the pin.
EXCHANGE_COMMIT=$(git -C "$REPO" rev-parse HEAD) || exit 1
export EXCHANGE_COMMIT
echo "commit $EXCHANGE_COMMIT"
echo "cpu $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ *//')"
nproc
ulimit -n 65536 || true
WS="--client ws --ws 127.0.0.1:30300 --ws-threads 3 --gateway-writers 4"
uptime
(cd "$REPO/tools" && uv sync --frozen -q && uv run mdfanout --build "$BUILD" \
  --subscribers 1000 --rate 100 --seconds 20 --repeat 3 \
  --client-variant "old_w4c3=$WS --gateway-wait poll --gateway-write copy" \
  --client-variant "new_w4c3=$WS --gateway-wait epoll --gateway-write shared" \
  --out "$OUTJ")
rc=$?
uptime
echo "mdfanout rc=$rc"
exit "$rc"
