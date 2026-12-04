#!/usr/bin/env bash
# Run a local build/test/smoke command only if the shared bench lock allows it.
#
#   scripts/lock-gate.sh <command> [args...]
#
# ~/Projects/.bench-lock holds "<session> <start> <mode> <what>" (bench protocol v2):
#   another session's HARD     -> refuse, exit 75 (EX_TEMPFAIL), run nothing
#   1-minute load >= LOCK_GATE_MAX_LOAD (default 6, the fan cap) -> refuse, exit 75
#   otherwise                  -> run it under `taskpolicy -b` (background QoS);
#                                 builds use -j2 (the caller passes it)
# The check happens immediately before the command starts, so a HARD lock taken
# earlier always stops it. With LOCK_GATE_WATCH=1 the gate also polls the lock
# every second while the command runs and stops it (SIGTERM to its process group,
# exit 75) if another session takes HARD mid-run.
set -euo pipefail
ME="${BENCH_LOCK_OWNER:-exchange-engine}"
LOCK="${BENCH_LOCK_FILE:-$HOME/Projects/.bench-lock}"
[ "$#" -gt 0 ] || { echo "usage: $0 <command> [args...]" >&2; exit 64; }
foreign_mode() {  # prints HARD/SOFT if another session holds the lock, else nothing
  [ -s "$LOCK" ] || return 0
  local owner start mode rest
  read -r owner start mode rest <"$LOCK" || true
  [ "$owner" != "$ME" ] && echo "$mode $owner $start"
  return 0
}
read -r mode owner start <<<"$(foreign_mode)" || true
if [ "${mode:-}" = HARD ]; then
  echo "lock-gate: $owner holds HARD since $start; not running: $*" >&2
  exit 75
fi
load1=$(sysctl -n vm.loadavg 2>/dev/null | awk '{print $2}')
max_load="${LOCK_GATE_MAX_LOAD:-6}"
if [ -n "$load1" ] && awk -v l="$load1" -v m="$max_load" 'BEGIN{exit !(l >= m)}'; then
  echo "lock-gate: 1-minute load $load1 >= $max_load (fan cap); not running: $*" >&2
  exit 75
fi
prefix=()
command -v taskpolicy >/dev/null && prefix=(taskpolicy -b)
[ "${LOCK_GATE_WATCH:-0}" = 1 ] || exec ${prefix[@]+"${prefix[@]}"} "$@"
set -m  # the command gets its own process group, so stopping it stops its children
${prefix[@]+"${prefix[@]}"} "$@" &
pid=$!
while kill -0 "$pid" 2>/dev/null; do
  read -r mode owner start <<<"$(foreign_mode)" || true
  if [ "${mode:-}" = HARD ]; then
    echo "lock-gate: $owner took HARD at $start; stopping: $*" >&2
    kill -TERM -- "-$pid" 2>/dev/null || true
    sleep 3
    kill -KILL -- "-$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    exit 75
  fi
  sleep 1
done
wait "$pid"
