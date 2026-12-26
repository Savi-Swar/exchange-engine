#!/usr/bin/env bash
# Project B's offload job (DECISIONS.md D17, D23, D29): one runner, one pass of itch_fillgrade,
# the reduction to aggregates on the runner, then everything per-order deleted.
#
#   offload -L -t 30 -n Savi-Swar/exchange-engine <40-character SHA> bash scripts/fillgrade_job.sh \
#       --synthetic EVENTS        # the dry run: a synthetic day, nothing downloaded
#   offload -L -t 30 -n Savi-Swar/exchange-engine <40-character SHA> bash scripts/fillgrade_job.sh \
#       --bx                      # the BX day: only after the prediction is pushed (D29)
#   options: --seed S (placement seed, default 1)  --boot B (bootstrap resamples, default 10000)
#
# OUT is the folder offload uploads, and it is public: only fillgrade-meta.json (the tool's
# aggregate counts), fillgrade.json (the reduction) and fillgrade-host.json go there. The
# ITCH file and the per-order rows live in their own directory under RUNNER_TEMP, outside
# OUT, and are deleted when the job ends, however it ends. Nothing per-stock is printed.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"

NAME="20191230.BX_ITCH_50.gz"
URL="https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/$NAME"
BYTES=390561039
SHA256=b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f

mode="" events=0 seed=1 boot=10000 insha=null
while (($#)); do
  case $1 in
    --synthetic) mode=synthetic events=$2; shift 2 ;;
    --bx) mode=bx; shift ;;
    --seed) seed=$2; shift 2 ;;
    --boot) boot=$2; shift 2 ;;
    *) echo "fillgrade_job: unknown argument $1"; exit 2 ;;
  esac
done
[[ -n $mode ]] || { echo "fillgrade_job: give --synthetic EVENTS or --bx"; exit 2; }

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/fillgrade.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
trap 'rm -rf "$work"' EXIT

sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake g++ zlib1g-dev time >/dev/null || { echo "APT FAILED"; exit 1; }
grep -m1 PRETTY_NAME /etc/os-release
cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_TESTS=OFF >/dev/null || { echo "CONFIGURE FAILED"; exit 1; }
# A failed build prints its log's tail: compiler output, no market data.
cmake --build build --target itch_fillgrade >"$work/build.log" 2>&1 ||
  { tail -40 "$work/build.log"; echo "BUILD FAILED"; exit 1; }

mem_low=$(awk '/MemAvailable/{print $2}' /proc/meminfo)
# A 1 s MemAvailable sampler; on TERM it stops its own sleep, so nothing is left behind.
(
  s=""
  trap 'kill $s 2>/dev/null; exit 0' TERM
  while :; do
    awk '/MemAvailable/{print $2}' /proc/meminfo
    sleep 1 &
    s=$!
    wait "$s"
  done >"$work/mem.txt"
) &
mem_pid=$!

if [[ $mode == bx ]]; then
  len=$(curl -sSfIL "$URL" | awk 'tolower($1)=="content-length:"{v=$2} END{print v}' | tr -d '\r')
  [[ $len == "$BYTES" ]] || { echo "HEAD content-length $len, expected $BYTES: stop"; exit 1; }
  mkdir "$work/in" || exit 1
  curl -sSfL --retry 3 -o "$work/in/$NAME" "$URL" || { echo "DOWNLOAD FAILED"; exit 1; }
  got=$(stat -c %s "$work/in/$NAME")
  [[ $got == "$BYTES" ]] || { echo "downloaded $got bytes, expected $BYTES: stop"; exit 1; }
  echo "$SHA256  $work/in/$NAME" | sha256sum -c --status || { echo "sha256 differs: stop"; exit 1; }
  echo "input: size and sha256 match DECISIONS.md D17"
  insha="\"$SHA256\""
  input=("$work/in/$NAME")
else
  input=(--synthetic "$events")
fi

t0=$(date +%s)
/usr/bin/time -f "%M %e" -o "$work/time.txt" build/src/itch/itch_fillgrade "${input[@]}" \
  --seed "$seed" --orders "$work/orders.csv" --json "$OUT/fillgrade-meta.json" >"$work/tool.log" 2>&1
rc=$?
t1=$(date +%s)
if ((rc != 0)); then
  # The tool's own messages carry no market data (usage, I/O and framing errors).
  cat "$work/tool.log"
  echo "itch_fillgrade rc=$rc"
  exit 1
fi
read -r tool_rss_kb tool_s <"$work/time.txt"
echo "itch_fillgrade done in $((t1 - t0)) s; peak RSS ${tool_rss_kb} KB"

python3 -I scripts/fillgrade_summarize.py --orders "$work/orders.csv" --meta "$OUT/fillgrade-meta.json" \
  --out "$OUT/fillgrade.json" --boot "$boot" --boot-seed 1 || { echo "SUMMARIZE FAILED"; exit 1; }
t2=$(date +%s)
kill "$mem_pid" 2>/dev/null
wait "$mem_pid" 2>/dev/null
mem_min=$(sort -n "$work/mem.txt" | head -1)
echo "summarize done in $((t2 - t1)) s"

cpu=$(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}')
cat >"$OUT/fillgrade-host.json" <<EOF
{"mode": "$mode", "synthetic_events": $events, "input_sha256": $insha, "seed": $seed, "boot": $boot,
 "cpu_model": "$cpu", "nproc": $(nproc), "mem_available_kb_start": $mem_low,
 "mem_available_kb_min": ${mem_min:-null}, "tool_peak_rss_kb": $tool_rss_kb,
 "tool_wall_s": $tool_s, "summarize_wall_s": $((t2 - t1)),
 "python": "$(python3 -I -c 'import platform; print(platform.python_version())')"}
EOF
python3 -I -c "import json,sys; json.load(open(sys.argv[1]))" "$OUT/fillgrade-host.json" || exit 1
/bin/ls -l "$OUT"
echo "fillgrade_job ok"
