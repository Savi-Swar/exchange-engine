#!/usr/bin/env bash
# Project B held out (DECISIONS.md D32): five Nasdaq days on one runner, each reduced to
# aggregates there, then pooled over stocks across days; everything per stock deleted.
#
#   offload -L -t 30 -n Savi-Swar/exchange-engine <SHA> bash scripts/fillgrade_heldout_job.sh \
#       --synthetic EVENTS [--days N] [--synth-stocks S] [--stocks N] [--per-stock K] [--boot B]
#                         the dry run: N synthetic days (seeds 1..N), nothing requested
#   ... --preflight       build, the five HEADs against the table below, disk room, and the
#                         pin gate's answer; no file's body is requested
#   ... --calibrate       D30's day only (the one seen Nasdaq file): a one-connection probe,
#                         the 4-range fetch, the sha256 D30 recorded, the frozen statistic
#   offload -L -t 300 -n Savi-Swar/exchange-engine <SHA> bash scripts/fillgrade_heldout_job.sh \
#       --scored          the five held-out days. Takes no option. Requests nothing unless
#                         the commit it runs is the one the annotated tag below names on
#                         the remote
#
# OUT is the folder offload uploads, and it is public. Only aggregates go there: per day
# day-K.meta.json (the tool's counts), day-K.json (the net reduction) and
# day-K.summary.json (the earlier studies' table), then heldout.json (the pooled
# reduction) and heldout-host.json. The ITCH files, the per-order rows, the stocks'
# identities and their per-stock sums live in a directory under RUNNER_TEMP, outside OUT,
# and are deleted when the job ends, however it ends. No stock is named in anything printed.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"

PIN_TAG="fill-grade-heldout-pin"
REMOTE="https://github.com/Savi-Swar/exchange-engine"
BASE="https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH"
# D32's table: name|bytes|ETag|Last-Modified, in the order the days are run.
DAYS=(
  '01302020.NASDAQ_ITCH50.gz|5597158940|"a80f0e8f5d7d51:0"|Fri, 31 Jan 2020 05:18:45 GMT'
  '10302019.NASDAQ_ITCH50.gz|3872931242|"9c7645c1a18fd51:0"|Thu, 31 Oct 2019 04:14:57 GMT'
  '08302019.NASDAQ_ITCH50.gz|4075649457|"5c572729b45fd51:0"|Sat, 31 Aug 2019 04:25:46 GMT'
  '07302019.NASDAQ_ITCH50.gz|3662140094|"4a372f9d5647d51:0"|Wed, 31 Jul 2019 04:15:40 GMT'
  '03272019.NASDAQ_ITCH50.gz|5510131732|"77ed56d293e5d41:0"|Thu, 28 Mar 2019 18:26:55 GMT'
)
# D30's day, for --calibrate only: the sha256 is the one its three scored dispatches logged.
SEEN='12302019.NASDAQ_ITCH50.gz|3524013057|"64b3281599bfd51:0"|Tue, 31 Dec 2019 05:13:48 GMT'
SEEN_SHA256=ef03df46a27e6bda4dead017f84c2e3979df7211f02c7868b51d53fceb99c689
# The scored job's fetch method, frozen in the prediction after the calibration run:
# single (one connection) or ranged (4 byte ranges at once, one connection after any
# refusal). --calibrate always tries ranged.
SCORED_FETCH=single
RANGES=4
PROBE_BYTES=67108864

mode="" events=0 days=5 synth_stocks=130 stocks=50 per_stock=1000 boot=10000 seed=1 nargs=$#
while (($#)); do
  case $1 in
    --synthetic) mode=synthetic events=${2:?}; shift 2 ;;
    --days) days=${2:?}; shift 2 ;;
    --synth-stocks) synth_stocks=${2:?}; shift 2 ;;
    --stocks) stocks=${2:?}; shift 2 ;;
    --per-stock) per_stock=${2:?}; shift 2 ;;
    --boot) boot=${2:?}; shift 2 ;;
    --preflight) mode=preflight; shift ;;
    --calibrate) mode=calibrate; shift ;;
    --scored) mode=scored; shift ;;
    *) echo "fillgrade_heldout_job: unknown argument $1"; exit 2 ;;
  esac
done
[[ -n $mode ]] || { echo "fillgrade_heldout_job: give --synthetic EVENTS, --preflight, --calibrate or --scored"; exit 2; }
# Only the dry run takes options: a real day always runs D32's configuration.
[[ $mode == synthetic ]] || ((nargs == 1)) || { echo "fillgrade_heldout_job: --$mode takes no option"; exit 2; }

# ---- the pin gate (D32): first, before anything is installed, built or requested
pin_gate() {
  local head tag
  head=$(git rev-parse HEAD 2>/dev/null) || { echo "pin gate: no commit to compare: refused (D32)"; return 1; }
  # "^{}" is the commit an annotated tag points to; a lightweight tag has no such line.
  tag=$(git ls-remote "$REMOTE" "refs/tags/$PIN_TAG^{}" 2>/dev/null | awk 'NR==1{print $1}')
  [[ $tag =~ ^[0-9a-f]{40}$ ]] || { echo "pin gate: no annotated tag $PIN_TAG on the remote: refused (D32)"; return 1; }
  [[ $tag == "$head" ]] || { echo "pin gate: this commit is not the one $PIN_TAG names: refused (D32)"; return 1; }
  echo "pin: commit $head is the one $PIN_TAG names on the remote (D32)"
}
if [[ $mode == scored ]]; then
  pin_gate || { echo "fillgrade_heldout: nothing requested"; exit 3; }
fi

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/fillgrade-heldout.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
mem_pid=""
stop_sampler() { [[ -n $mem_pid ]] && { kill "$mem_pid" 2>/dev/null; wait "$mem_pid" 2>/dev/null; mem_pid=""; }; return 0; }
trap 'stop_sampler; rm -rf "$work"' EXIT

sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake g++ zlib1g-dev time >/dev/null || { echo "APT FAILED"; exit 1; }
[[ -r /etc/os-release ]] && grep -m1 PRETTY_NAME /etc/os-release
cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_TESTS=OFF >/dev/null || { echo "CONFIGURE FAILED"; exit 1; }
# A failed build prints its log's tail: compiler output, no market data.
cmake --build build --target itch_fillgrade >"$work/build.log" 2>&1 ||
  { tail -40 "$work/build.log"; echo "BUILD FAILED"; exit 1; }
TOOL=build/src/itch/itch_fillgrade

# ---- small portable helpers (the job runs on Linux runners; its tests also on macOS)
file_bytes() { wc -c <"$1" | tr -d ' '; }
sha256_of() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -c1-64; else shasum -a 256 "$1" | cut -c1-64; fi; }
gnu_time=0
/usr/bin/time -f "%M %e" -o /dev/null true 2>/dev/null && gnu_time=1
timed() { # FILE CMD...: peak RSS (KB) and wall seconds of CMD into FILE, "0 0" without GNU time
  local tf=$1; shift
  if ((gnu_time)); then /usr/bin/time -f "%M %e" -o "$tf" "$@"; else echo "0 0" >"$tf"; "$@"; fi
}
mem_low=null
if [[ -r /proc/meminfo ]]; then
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
fi

# ---- requests
# One HEAD of a file, compared with its table row. With -L only the last response's
# headers count; a header it leaves out reads "none". Prints the line the scorer reads.
head_check() { # K ROW
  local k=$1 name bytes etag lastmod hdr len e lm
  IFS='|' read -r name bytes etag lastmod <<<"$2"
  hdr=$(curl -sSfIL "$BASE/$name" | tr -d '\r') || { echo "HEAD FAILED: day $k"; return 1; }
  hv() { awk -v k="$1" '/^HTTP\//{v=""} tolower($1)==k":"{sub(/^[^:]*: */, ""); v=$0} END{print (v == "" ? "none" : v)}' <<<"$hdr"; }
  len=$(hv content-length) e=$(hv etag) lm=$(hv last-modified)
  echo "head: day $k $name content-length $len etag $e last-modified $lm (D32)"
  [[ $len == "$bytes" && $e == "$etag" && $lm == "$lastmod" ]] ||
    { echo "input check failed: day $k head (D32)"; return 1; }
}

fetch_method=single  # what the next fetch tries; a refused ranged fetch sets it to single for good
fetch_single() { curl -sSfL --retry 3 -o "$2" "$1"; }
# RANGES byte ranges at once, each on its own connection, no retry. Any answer but 206, or
# any failed transfer, on any range: the parts are deleted and the caller falls back.
fetch_ranged() { # URL OUT BYTES
  local url=$1 out=$2 bytes=$3 i a b ok=1 codes="" pids=()
  local part=$(((bytes + RANGES - 1) / RANGES))
  for ((i = 0; i < RANGES; i++)); do
    a=$((i * part)) b=$(((i + 1) * part - 1))
    ((b < bytes)) || b=$((bytes - 1))
    curl -sS -L -o "$out.part$i" -w '%{http_code}' -r "$a-$b" "$url" >"$out.code$i" 2>/dev/null &
    pids+=($!)
  done
  for ((i = 0; i < RANGES; i++)); do
    wait "${pids[$i]}" || ok=0
    codes+=" $(cat "$out.code$i" 2>/dev/null)"
    [[ $(cat "$out.code$i" 2>/dev/null) == 206 ]] || ok=0
  done
  if ((ok)); then
    : >"$out"
    for ((i = 0; i < RANGES; i++)); do cat "$out.part$i" >>"$out" && rm -f "$out.part$i" "$out.code$i"; done
    return 0
  fi
  rm -f "$out".part* "$out".code*
  echo "fetch: a range was refused or failed (answers:$codes): one connection from here on, no parallel retry (D32)"
  return 1
}
fetch() { # K URL OUT BYTES
  local k=$1 t0 used=$fetch_method
  t0=$(date +%s)
  if [[ $fetch_method == ranged ]]; then
    fetch_ranged "$2" "$3" "$4" || { fetch_method=single used="single after a refused ranged fetch"; fetch_single "$2" "$3" || return 1; }
  else
    fetch_single "$2" "$3" || return 1
  fi
  echo "fetch: day $k $used, $(file_bytes "$3") bytes in $(($(date +%s) - t0)) s"
}

# ---- one day: the tool, then the reduction; per-stock files stay under $work
# Returns 0 reduced, 10 the gzip stream failed its CRC or length (the caller may fetch
# again), 11 the tool failed some other way (it may not have reached the stream's end),
# 12 the reduction failed after the tool read the whole stream.
: >"$work/host-days.txt"
run_day() { # K then the tool's input arguments
  local k=$1 rc rss wall t0 t1 t2
  shift
  t0=$(date +%s)
  timed "$work/time.txt" "$TOOL" "$@" --large-tick-only --stocks "$stocks" --per-stock "$per_stock" \
    --seed "$seed" --orders "$work/day-$k.orders.csv" --stock-ids "$work/day-$k.ids.csv" \
    --json "$work/day-$k.meta.json" >"$work/tool.log" 2>&1
  rc=$?
  t1=$(date +%s)
  if ((rc != 0)); then
    # The tool's own messages carry no market data (usage, I/O and framing errors).
    cat "$work/tool.log"
    rm -f "$work/day-$k.orders.csv" "$work/day-$k.ids.csv" "$work/day-$k.meta.json"
    grep -q "gzip stream" "$work/tool.log" && return 10
    echo "defect: day $k tool rc=$rc (D32)"
    return 11
  fi
  read -r rss wall <"$work/time.txt"
  cp "$work/day-$k.meta.json" "$OUT/day-$k.meta.json"
  python3 -I scripts/fillgrade_heldout_reduce.py day --day "$k" --orders "$work/day-$k.orders.csv" \
    --meta "$work/day-$k.meta.json" --ids "$work/day-$k.ids.csv" --sums "$work/day-$k.sums.json" \
    --out "$work/day-$k.json" --summary "$work/day-$k.summary.json" --boot "$boot" --boot-seed 1
  rc=$?
  rm -f "$work/day-$k.orders.csv" "$work/day-$k.ids.csv"
  if ((rc != 0)); then
    rm -f "$work/day-$k.sums.json" "$work/day-$k.json" "$work/day-$k.summary.json"
    echo "defect: day $k reduce rc=$rc (D32)"
    return 12
  fi
  # Both files passed the reduction's own aggregate-only check before they were written.
  mv "$work/day-$k.json" "$work/day-$k.summary.json" "$OUT/" || return 12
  t2=$(date +%s)
  echo "day $k: tool $((t1 - t0)) s, peak RSS $rss KB; reduction $((t2 - t1)) s"
  echo "$k $rss $wall $((t2 - t1))" >>"$work/host-days.txt"
  return 0
}

# A real day: fetch, size, sha256, the tool (which checks every gzip member's CRC-32 and
# length by reading the stream to its end). A size or CRC failure is fetched once more.
: >"$work/shas.txt"
real_day() { # K ROW -> 0 reduced, 1 not
  local k=$1 name bytes etag lastmod try got sha rc why=size
  IFS='|' read -r name bytes etag lastmod <<<"$2"
  mkdir -p "$work/in"
  for try in 1 2; do
    rm -f "$work/in/$name"
    fetch "$k" "$BASE/$name" "$work/in/$name" "$bytes" || { echo "DOWNLOAD FAILED: day $k"; rm -f "$work/in/$name"; return 1; }
    got=$(file_bytes "$work/in/$name")
    if [[ $got != "$bytes" ]]; then
      echo "input: day $k has $got bytes, expected $bytes (fetch $try of 2)"
      why=size
      continue
    fi
    sha=$(sha256_of "$work/in/$name")
    [[ $sha =~ ^[0-9a-f]{64}$ ]] || { echo "sha256 failed: day $k"; rm -f "$work/in/$name"; return 1; }
    echo "input: day $k $name $got bytes sha256 $sha (D32)"
    if [[ -n ${3:-} && $sha != "$3" ]]; then
      echo "input: day $k sha256 is not the recorded one (fetch $try of 2)"
      why=sha256
      continue
    fi
    run_day "$k" "$work/in/$name"
    rc=$?
    if ((rc == 10)); then
      echo "input: day $k failed its gzip CRC or length check (fetch $try of 2)"
      why=crc
      continue
    fi
    rm -f "$work/in/$name"
    # rc 0 or 12: the tool read the stream to its end, so every member's CRC was checked.
    ((rc == 0 || rc == 12)) && echo "input: day $k size and gzip CRC checked (D32)"
    ((rc == 0)) || return 1
    echo "$k $sha" >>"$work/shas.txt"
    return 0
  done
  rm -f "$work/in/$name"
  # The check that failed on the second fetch (a void reason for the scorer).
  echo "input check failed: day $k $why (D32)"
  return 1
}

disk_room() { # BYTES of the largest file: room for it twice over (a ranged fetch joins its parts)
  local free_kb
  free_kb=$(df -Pk "$work" | awk 'NR==2{print $4}')
  ((free_kb * 1024 > 2 * $1 + 1073741824)) || { echo "disk: ${free_kb} KB free, need $(((2 * $1 + 1073741824) / 1024)): stop"; return 1; }
  echo "disk: ${free_kb} KB free"
}

done_days=() failed_days=()
case $mode in
  synthetic)
    for ((k = 1; k <= days; k++)); do
      if run_day "$k" --synthetic "$events" --synth-seed "$k" --synth-stocks "$synth_stocks" --synth-names; then
        done_days+=("$k")
      else
        failed_days+=("$k")
      fi
    done
    ;;
  preflight)
    # The gate must refuse here: the preflight runs before the pin tag exists.
    if pin_gate; then echo "preflight: the pin gate passed (the tag already names this commit)"; else echo "preflight: the pin gate refused"; fi
    bad=0
    for ((k = 1; k <= ${#DAYS[@]}; k++)); do head_check "$k" "${DAYS[k - 1]}" || bad=1; done
    ((bad == 0)) || { echo "preflight: a HEAD differs from D32's table: stop"; exit 1; }
    disk_room 5597158940 || exit 1
    stop_sampler
    echo "preflight: five HEADs match D32's table; tool built; no file's body requested"
    echo "fillgrade_heldout preflight ok"
    exit 0
    ;;
  calibrate)
    days=1
    IFS='|' read -r name bytes _ _ <<<"$SEEN"
    head_check 1 "$SEEN" || exit 1
    disk_room "$bytes" || exit 1
    # One connection's rate on this runner: the file's first PROBE_BYTES, read and dropped.
    probe=$(curl -sS -L -o /dev/null -w '%{http_code} %{size_download} %{time_total}' -r "0-$((PROBE_BYTES - 1))" "$BASE/$name") ||
      { echo "PROBE FAILED"; exit 1; }
    echo "calibrate: one-connection probe (http, bytes, seconds): $probe"
    fetch_method=ranged
    if real_day 1 "$SEEN" "$SEEN_SHA256"; then done_days+=(1); else failed_days+=(1); fi
    echo "calibrate: the fetch method at the end was $fetch_method"
    ;;
  scored)
    bad=0
    for ((k = 1; k <= ${#DAYS[@]}; k++)); do head_check "$k" "${DAYS[k - 1]}" || bad=1; done
    ((bad == 0)) || { echo "fillgrade_heldout: a HEAD differs from D32's table: no file's body requested"; exit 1; }
    disk_room 5597158940 || exit 1
    fetch_method=$SCORED_FETCH
    days=${#DAYS[@]}
    # Every day is run whatever the earlier ones gave (D32).
    for ((k = 1; k <= days; k++)); do
      if real_day "$k" "${DAYS[k - 1]}"; then done_days+=("$k"); else failed_days+=("$k"); fi
    done
    ;;
esac

if ((${#failed_days[@]})); then
  echo "fillgrade_heldout incomplete: no result for day(s) ${failed_days[*]}"
  exit 1
fi
t0=$(date +%s)
sums=()
for k in "${done_days[@]}"; do sums+=("$work/day-$k.sums.json"); done
python3 -I scripts/fillgrade_heldout_reduce.py pool --days "$days" --out "$work/heldout.json" \
  --boot "$boot" --boot-seed 1 "${sums[@]}" || { echo "defect: pool rc=$? (D32)"; exit 1; }
mv "$work/heldout.json" "$OUT/heldout.json" || exit 1
echo "pooled reduction in $(($(date +%s) - t0)) s"
stop_sampler
mem_min=null
[[ -s $work/mem.txt ]] && mem_min=$(sort -n "$work/mem.txt" | head -1)
cpu=unknown
command -v lscpu >/dev/null && cpu=$(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}')
python3 -I - "$OUT/heldout-host.json" "$mode" "$days" "$events" "$seed" "$boot" "$stocks" "$per_stock" \
  "$fetch_method" "$cpu" "$(getconf _NPROCESSORS_ONLN)" "$mem_low" "$mem_min" "$work/host-days.txt" "$work/shas.txt" <<'PY' || exit 1
import json, platform, sys

out, mode, days, events, seed, boot, stocks, per_stock, fetch, cpu, nproc, mem0, mem1, per_day, shas = sys.argv[1:]
num = lambda s: None if s == "null" else int(s)
rows = [ln.split() for ln in open(per_day).read().splitlines()]
host = {
    "mode": mode, "days": int(days), "synthetic_events": int(events), "seed": int(seed),
    "boot": int(boot), "stocks": int(stocks), "per_stock": int(per_stock),
    "fetch_method_at_end": fetch, "cpu_model": cpu, "nproc": int(nproc),
    "mem_available_kb_start": num(mem0), "mem_available_kb_min": num(mem1),
    "tool_peak_rss_kb_by_day": [int(r[1]) for r in rows],
    "tool_wall_s_by_day": [float(r[2]) for r in rows],
    "reduce_wall_s_by_day": [int(r[3]) for r in rows],
    "input_sha256_by_day": [ln.split()[1] for ln in open(shas).read().splitlines()],
    "python": platform.python_version(),
}
json.dump(host, open(out, "w"), indent=1, sort_keys=True)
PY
/bin/ls -l "$OUT"
echo "fillgrade_heldout ok"
