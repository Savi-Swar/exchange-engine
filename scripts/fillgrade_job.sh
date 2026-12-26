#!/usr/bin/env bash
# Project B's offload job (DECISIONS.md D17, D23, D29): one runner, one pass of itch_fillgrade,
# the reduction to aggregates on the runner, then everything per-order deleted.
#
#   offload -L -t 30 -n Savi-Swar/exchange-engine <40-character SHA> bash scripts/fillgrade_job.sh \
#       --synthetic EVENTS        # the dry run: a synthetic day, nothing downloaded
#   offload -L -t 30 -n Savi-Swar/exchange-engine <40-character SHA> bash scripts/fillgrade_job.sh \
#       --bx                      # the BX day: only after the prediction is pushed (D29)
#   offload -L -t 30 -n Savi-Swar/exchange-engine <40-character SHA> bash scripts/fillgrade_job.sh \
#       --nasdaq                  # the Nasdaq main-exchange day (D30): after its prediction
#   --nasdaq --preflight: build, the HEAD size and the disk room, then stop; nothing downloaded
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
# D30: the one Nasdaq main-exchange day. Nasdaq publishes no checksum for it (the listed
# .md5sum answers 404), so the job checks the HEAD size and the size on disk, logs the
# sha256 it computes, and the tool checks the gzip stream's CRC-32 and length as it reads.
NQ_NAME="12302019.NASDAQ_ITCH50.gz"
NQ_URL="https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/$NQ_NAME"
NQ_BYTES=3524013057

mode="" events=0 seed=1 boot=10000 insha=null preflight=0
while (($#)); do
  case $1 in
    --synthetic) mode=synthetic events=$2; shift 2 ;;
    --bx) mode=bx; shift ;;
    --nasdaq) mode=nasdaq NAME=$NQ_NAME URL=$NQ_URL BYTES=$NQ_BYTES SHA256=""; shift ;;
    --seed) seed=$2; shift 2 ;;
    --boot) boot=$2; shift 2 ;;
    --preflight) preflight=1; shift ;;
    *) echo "fillgrade_job: unknown argument $1"; exit 2 ;;
  esac
done
[[ -n $mode ]] || { echo "fillgrade_job: give --synthetic EVENTS, --bx or --nasdaq"; exit 2; }
((preflight == 0)) || [[ $mode == nasdaq ]] || { echo "fillgrade_job: --preflight goes with --nasdaq"; exit 2; }

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/fillgrade.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
# Every exit path stops the MemAvailable sampler (below) and deletes the work dir: a failed
# check must not leave the sampler running with the job's output open.
mem_pid=""
stop_sampler() { [[ -n $mem_pid ]] && { kill "$mem_pid" 2>/dev/null; wait "$mem_pid" 2>/dev/null; mem_pid=""; }; return 0; }
trap 'stop_sampler; rm -rf "$work"' EXIT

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

if [[ $mode == bx || $mode == nasdaq ]]; then
  # One HEAD; with -L only the last response's headers count (each status line resets them).
  # A header the last response leaves out is "none".
  hdr=$(curl -sSfIL "$URL" | tr -d '\r') || { echo "HEAD FAILED"; exit 1; }
  head_value() { awk -v k="$1" '/^HTTP\//{v=""} tolower($1)==k":"{sub(/^[^:]*: */, ""); v=$0} END{print (v == "" ? "none" : v)}' <<<"$hdr"; }
  len=$(head_value content-length)
  etag=$(head_value etag)
  lastmod=$(head_value last-modified)
  # D30: the server's identifiers for the file, compared across dispatches by the scorer.
  [[ $mode == nasdaq ]] && echo "head: content-length $len etag $etag last-modified $lastmod (D30)"
  # "input check failed: ..." marks a dispatch the D30 scorer counts as void; it compares
  # the sha256 and head lines only across dispatches whose size and CRC checks passed.
  [[ $len == "$BYTES" ]] || { echo "HEAD content-length $len, expected $BYTES: stop"; echo "input check failed: size (D30)"; exit 1; }
  mkdir "$work/in" || exit 1
  # Room for the file twice over (the tool streams it, so nothing else of its size is written).
  free_kb=$(df -Pk "$work/in" | awk 'NR==2{print $4}')
  ((free_kb * 1024 > 2 * BYTES)) || { echo "disk: ${free_kb} KB free, need $((2 * BYTES / 1024)): stop"; exit 1; }
  if ((preflight)); then
    stop_sampler
    echo "preflight: HEAD content-length $len matches; ${free_kb} KB free; tool built; nothing downloaded"
    echo "fillgrade_job preflight ok"
    exit 0
  fi
  d0=$(date +%s)
  curl -sSfL --retry 3 -o "$work/in/$NAME" "$URL" || { echo "DOWNLOAD FAILED"; exit 1; }
  got=$(stat -c %s "$work/in/$NAME")
  [[ $got == "$BYTES" ]] || { echo "downloaded $got bytes, expected $BYTES: stop"; echo "input check failed: size (D30)"; exit 1; }
  if [[ $mode == bx ]]; then
    echo "$SHA256  $work/in/$NAME" | sha256sum -c --status || { echo "sha256 differs: stop"; exit 1; }
    echo "input: size and sha256 match DECISIONS.md D17"
  else
    SHA256=$(sha256sum "$work/in/$NAME" | cut -c1-64)
    [[ $SHA256 =~ ^[0-9a-f]{64}$ ]] || { echo "sha256 failed: stop"; exit 1; }
    echo "input: $NAME $got bytes sha256 $SHA256 (D30)"
  fi
  echo "download and checksum in $(($(date +%s) - d0)) s"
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
  # zlib's CRC-32 or length check on a gzip member failed, or the stream was cut short.
  grep -q "gzip stream" "$work/tool.log" && echo "input check failed: crc (D30)"
  exit 1
fi
# The tool read every gzip member to its end, so each member's CRC-32 and length matched.
[[ $mode == nasdaq ]] && echo "input: size and gzip CRC checked (D30)"
read -r tool_rss_kb tool_s <"$work/time.txt"
echo "itch_fillgrade done in $((t1 - t0)) s; peak RSS ${tool_rss_kb} KB"

python3 -I scripts/fillgrade_summarize.py --orders "$work/orders.csv" --meta "$OUT/fillgrade-meta.json" \
  --out "$OUT/fillgrade.json" --boot "$boot" --boot-seed 1 || { echo "SUMMARIZE FAILED"; exit 1; }
t2=$(date +%s)
stop_sampler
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
