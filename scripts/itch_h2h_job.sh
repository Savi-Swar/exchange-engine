#!/usr/bin/env bash
# The ITCH head-to-head's offload job (bench/predictions/2026-12-30-itch-h2h.md): this repo's
# ITCH handler against CppTrader's order books on one runner, on the same day file.
#
#   offload -L -t 40 Savi-Swar/exchange-engine <SHA> bash scripts/itch_h2h_job.sh --stage unit
#       fetch CppTrader and its modules at the pinned commits, build both trees (plain and
#       with link-time optimization), run the adapters' tests against the real library,
#       then rehearse every later step blind on a made-up day, ending with the attribution
#       step run as a drill; no market data
#   offload -L -t 90 Savi-Swar/exchange-engine <SHA> bash scripts/itch_h2h_job.sh --stage dry
#       the BX day: parity for every arm, then every block with --blind (counts, digests and
#       page faults only; no time, and every line and file time is held to the end)
#   offload -L -t 120 Savi-Swar/exchange-engine <SHA> bash scripts/itch_h2h_job.sh --stage scored
#       the same, timed: only at the prediction's pin tag
#   ... --stage nasdaq-dry | nasdaq-scored    the Nasdaq day, L3 arms only (own dispatches)
#
# Third-party code is fetched here, on the runner, never on a developer machine: nine
# repositories, each at one commit (git checks the commit id; one sha256 over every tracked
# file of each is then compared with bench/h2h/cpptrader-d9625c8.sha256, or printed when that
# file does not exist yet, which only the unit stage allows). The day file (D17, D30) goes
# into its own directory outside OUT, is checked against its size and sha256, is read only
# by the head-to-head programs and is deleted at the end, however the job ends. OUT is
# public: aggregates only go there, nothing per stock or per order.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"

MANIFEST=bench/h2h/cpptrader-d9625c8.sha256
CT_COMMIT=d9625c83e4d592eff65281b00e3e79348d413eeb
# name | repository | commit | path under the CppTrader root (as its .gitlinks files place them)
REPOS=(
  "CppTrader|https://github.com/chronoxor/CppTrader.git|$CT_COMMIT|."
  "CppCommon|https://github.com/chronoxor/CppCommon.git|b6b9927fc4cb3a7bcba499d7306961e720bdf59f|modules/CppCommon"
  "CppBenchmark|https://github.com/chronoxor/CppBenchmark.git|b3cfd0abef17a2da603cdf3a54aa4d53eda4d5c6|modules/CppBenchmark"
  "cpp-optparse|https://github.com/chronoxor/cpp-optparse.git|b90dd73f1d33fb36d782107c233e8f46e2ee40c3|modules/cpp-optparse"
  "Catch2|https://github.com/catchorg/Catch2.git|a1a991fee5f217b40035cb2f8ebc83864d66408d|modules/Catch2"
  "fmt|https://github.com/fmtlib/fmt.git|4ed3535092a96ac9f56fab80df83416d51bcc78e|modules/CppCommon/modules/fmt"
  "HdrHistogram|https://github.com/HdrHistogram/HdrHistogram_c.git|13a13ece0cf9246a36d8379698913fd5208e653f|modules/CppBenchmark/modules/HdrHistogram"
  "zlib|https://github.com/madler/zlib.git|99623ef7097352da7993ba614161fd6a311e046e|modules/CppBenchmark/modules/zlib"
  "CppCMakeScripts|https://github.com/chronoxor/CppCMakeScripts.git|7ce7602bfde7e81152186b697113e971439ec056|cmake"
)
# The CMake scripts are linked into each of their three projects.
CMAKE_COPIES=(modules/CppCommon/cmake modules/CppBenchmark/cmake)

BX_NAME="20191230.BX_ITCH_50.gz"
BX_URL="https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/$BX_NAME"
BX_BYTES=390561039
BX_SHA256=b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f
BX_MESSAGES=29156757
NQ_NAME="12302019.NASDAQ_ITCH50.gz"
NQ_URL="https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/$NQ_NAME"
NQ_BYTES=3524013057
NQ_SHA256=ef03df46a27e6bda4dead017f84c2e3979df7211f02c7868b51d53fceb99c689
NQ_RAW_BYTES=8251407909
NQ_MESSAGES=268744780

stage="" passes="" warmup=1 cpu=2
while (($#)); do
  case $1 in
    --stage) stage=$2; shift 2 ;;
    --passes) passes=$2; shift 2 ;;
    *) echo "itch_h2h_job: unknown argument $1"; exit 2 ;;
  esac
done
case $stage in
  unit | dry | scored | nasdaq-dry | nasdaq-scored) ;;
  *) echo "itch_h2h_job: --stage unit|dry|scored|nasdaq-dry|nasdaq-scored"; exit 2 ;;
esac
blind=0
[[ $stage == dry || $stage == nasdaq-dry ]] && blind=1

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/itch_h2h.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
sampler=""
# The job's only background process is its own memory sampler; everything else runs in the
# foreground. The cleanup stops the sampler and deletes the work dir: the third-party
# sources, both build inputs, the day file and logs.
cleanup() {
  [[ -n $sampler ]] && kill "$sampler" 2>/dev/null
  rm -rf "$work"
}
trap cleanup EXIT

held="$work/held.log"  # a blind run's per-process lines: printed together at the end
: >"$held"
result() { echo "RESULT itch_h2h_job stage=$stage $*"; }
# A blind stage must not show how long any one process took: its lines are held and its
# files are given one time before the job ends.
finish() {
  if ((blind)); then
    cat "$held"
    find "$OUT" -type f -exec touch -d @0 {} +
  fi
}

sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake g++ zlib1g-dev git binutils-dev uuid-dev libssl-dev \
  >/dev/null || { result "ok=0 why=apt"; exit 1; }
grep -m1 PRETTY_NAME /etc/os-release
g++ --version | head -1
cmake --version | head -1

# ---------------------------------------------------------------- CppTrader at the commits
ct="$work/CppTrader"
: >"$work/manifest"
for entry in "${REPOS[@]}"; do
  IFS='|' read -r name url commit path <<<"$entry"
  dir="$ct/$path"
  mkdir -p "$dir" || exit 1
  if [[ $path != . && -n $(ls -A "$dir") ]]; then
    result "ok=0 why=path_not_empty name=$name"
    exit 1
  fi
  if ! { git init -q "$dir" && git -C "$dir" fetch -q --depth 1 "$url" "$commit" &&
    git -C "$dir" -c advice.detachedHead=false checkout -q FETCH_HEAD; }; then
    result "ok=0 why=fetch name=$name"
    exit 1
  fi
  got=$(git -C "$dir" rev-parse HEAD)
  [[ $got == "$commit" ]] || { result "ok=0 why=commit name=$name got=$got"; exit 1; }
  # One sha256 over every tracked path of the checkout, in path order: a file's bytes, a
  # symlink's target, or (for a submodule entry, which is not fetched) the commit it names.
  read -r sum files < <(python3 - "$dir" <<'PY'
import hashlib, os, subprocess, sys
d = sys.argv[1]
out = subprocess.run(["git", "-C", d, "ls-tree", "-r", "-z", "HEAD"], check=True, capture_output=True)
entries = []
for e in out.stdout.split(b"\0"):
    if e:
        meta, path = e.split(b"\t", 1)
        mode, kind, oid = meta.split()
        entries.append((path, mode, kind, oid))
h = hashlib.sha256()
for path, mode, kind, oid in sorted(entries):
    full = os.path.join(os.fsencode(d), path)
    if kind == b"commit":
        body = oid
    elif mode == b"120000":
        body = os.fsencode(os.readlink(full))
    else:
        with open(full, "rb") as f:
            body = f.read()
    h.update(path + b"\0" + mode + b"\0" + hashlib.sha256(body).digest())
print(h.hexdigest(), len(entries))
PY
  )
  [[ ${#sum} == 64 && $files -gt 0 ]] || { result "ok=0 why=manifest name=$name"; exit 1; }
  # Licence files at the repository's top, by name and hash.
  lic=$(cd "$dir" && git ls-files | grep -iE '^(licen[cs]e|copying|copyright)[^/]*$' | LC_ALL=C sort |
    while read -r f; do printf '%s:%s ' "$f" "$(sha256sum "$f" | cut -c1-16)"; done)
  lic=${lic% }
  echo "$sum  $name $commit files=$files licences=${lic:-none}" >>"$work/manifest"
done
cm="$ct/cmake"
for copy in "${CMAKE_COPIES[@]}"; do
  [[ ! -e $ct/$copy ]] || { result "ok=0 why=cmake_copy_exists"; exit 1; }
  if ! { mkdir -p "$ct/$copy" && cp "$cm"/*.cmake "$ct/$copy/"; }; then
    result "ok=0 why=cmake_copy"
    exit 1
  fi
done
echo "cpptrader: ${#REPOS[@]} repositories at their pinned commits"
if [[ -f $MANIFEST ]]; then
  if ! cmp -s "$MANIFEST" "$work/manifest"; then
    diff "$MANIFEST" "$work/manifest"
    result "ok=0 why=manifest_sha256"
    exit 1
  fi
  pinned=1
  echo "cpptrader: every repository's sha256 matches $MANIFEST"
else
  [[ $stage == unit ]] || { result "ok=0 why=no_manifest"; exit 1; }
  pinned=0
  echo "cpptrader: no manifest committed yet; the lines to freeze:"
  cat "$work/manifest"
fi
cp "$work/manifest" "$OUT/cpptrader.sha256"

# ---------------------------------------------------------------- build: plain and LTO trees
# The same configure line twice; the second adds CMake's link-time optimization switch,
# which reaches every target: CppTrader's libraries and this repo's programs alike.
configure() {  # configure DIR [extra cmake args]
  local dir=$1
  shift
  cmake -S . -B "$dir" -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_TESTS="$tests" \
    -DEXCHANGE_ITCH_H2H_CPPTRADER_DIR="$ct" -DEXCHANGE_ITCH_H2H_CPPTRADER_COMMIT="$CT_COMMIT" "$@" \
    >"$work/cfg-$dir.log" 2>&1 || { tail -40 "$work/cfg-$dir.log"; result "ok=0 why=configure dir=$dir"; exit 1; }
}
build() {  # build DIR TARGETS...: every compiler error, not the first (compiler output only)
  local dir=$1
  shift
  cmake --build "$dir" -j "$(nproc)" --target "$@" -- -k 0 >"$work/build-$dir.log" 2>&1
  local brc=$?
  if ((brc != 0)); then
    grep -E 'error|note:|required from|In (member )?function|In instantiation|undefined reference|FAILED' \
      "$work/build-$dir.log" | head -200
    echo "--- build errors in $dir: $(grep -c 'error' "$work/build-$dir.log")"
    result "ok=0 why=build dir=$dir"
    exit 1
  fi
  echo "build ok ($dir): $*"
}
# The flags one object file was compiled with, paths and file names taken out.
flags_of() {  # flags_of DIR OBJECT-SUFFIX (target directory and source, as CMake names it)
  python3 - "$1/compile_commands.json" "$2" <<'PY'
import json, shlex, sys
cmds = [c for c in json.load(open(sys.argv[1])) if c.get("output", "").endswith(sys.argv[2])]
if len(cmds) != 1:
    sys.exit(f"{len(cmds)} commands for {sys.argv[2]}")
out, skip = [], False
for a in shlex.split(cmds[0]["command"])[1:]:
    if skip:
        skip = False
    elif a in ("-o", "-c", "-MF", "-MT", "-isystem", "-I"):
        skip = a != "-c"
    elif a.startswith(("-I", "-isystem", "/")) or a in ("-MD", "-MMD") or a.endswith((".cpp", ".c")):
        pass
    else:
        out.append(a)
print(" ".join(sorted(out)))
PY
}

unit_flags=()
tests=OFF
if [[ $stage == unit ]]; then
  unit_flags=(-DCMAKE_CXX_FLAGS=-fmax-errors=0)
  tests=ON
fi
tools=(itch_h2h_mm itch_h2h_opt itch_h2h_agg)
configure build "${unit_flags[@]}"
configure build-lto -DCMAKE_INTERPROCEDURAL_OPTIMIZATION=ON "${unit_flags[@]}"
if [[ $stage == unit ]]; then
  build build "${tools[@]}" itch_h2h_standin_mm_tests itch_h2h_standin_opt_tests itch_h2h_standin_agg_tests \
    itch_h2h_cpptrader_mm_tests itch_h2h_cpptrader_opt_tests itch_h2h_cpptrader_agg_tests
  build build-lto itch_h2h_mm itch_h2h_cpptrader_mm_tests
else
  build build "${tools[@]}"
  build build-lto itch_h2h_mm
fi
lib_obj=cpptrader.dir/source/trader/matching/market_manager.cpp.o
tool_obj=itch_h2h_mm.dir/mm_main.cpp.o
lib_flags=$(flags_of build "$lib_obj") || { result "ok=0 why=flags"; exit 1; }
lto_flags=$(flags_of build-lto "$lib_obj") || { result "ok=0 why=flags"; exit 1; }
tool_flags=$(flags_of build "$tool_obj") || { result "ok=0 why=flags"; exit 1; }
tool_lto_flags=$(flags_of build-lto "$tool_obj") || { result "ok=0 why=flags"; exit 1; }
echo "flags, CppTrader's market_manager.cpp, plain: $lib_flags"
echo "flags, CppTrader's market_manager.cpp, lto:   $lto_flags"
echo "flags, this repo's mm_main.cpp, plain: $tool_flags"
echo "flags, this repo's mm_main.cpp, lto:   $tool_lto_flags"
[[ $lto_flags == *-flto* && $tool_lto_flags == *-flto* ]] || { result "ok=0 why=lto_not_on"; exit 1; }
[[ $lib_flags != *-flto* && $tool_flags != *-flto* ]] || { result "ok=0 why=plain_has_lto"; exit 1; }
for b in mm opt agg; do build/src/itch_h2h/itch_h2h_$b --mode info --json "$OUT/info-$b.json" >/dev/null; done
build-lto/src/itch_h2h/itch_h2h_mm --mode info --json "$OUT/info-mm_lto.json" >/dev/null

# ---------------------------------------------------------------- unit stage
if [[ $stage == unit ]]; then
  # A stand-alone configure of CppTrader, as its README builds it: the library's flags in
  # this repo's tree must be the flags it gives itself.
  cmake -S "$ct" -B "$work/standalone" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_EXPORT_COMPILE_COMMANDS=ON "${unit_flags[@]}" >"$work/cfg-standalone.log" 2>&1 ||
    { tail -40 "$work/cfg-standalone.log"; result "ok=0 why=standalone_configure"; exit 1; }
  own_flags=$(flags_of "$work/standalone" "$lib_obj") || { result "ok=0 why=flags"; exit 1; }
  echo "flags, CppTrader's market_manager.cpp, its own tree: $own_flags"
  same_flags=0
  [[ $own_flags == "$lib_flags" ]] && same_flags=1
  bad=0
  for t in standin_mm standin_opt standin_agg cpptrader_mm cpptrader_opt cpptrader_agg; do
    build/tests/itch_h2h_${t}_tests >"$work/$t.log" 2>&1
    rc=$?
    # Test names, results and failure lines (counts and field names only).
    echo "$t: rc=$rc $(grep -E '^\[ +PASSED +\]|^\[ +FAILED +\] [0-9]' "$work/$t.log" | tr '\n' ' ')"
    if ((rc != 0)); then
      bad=$((bad + 1))
      grep -E '^\[ +FAILED +\]|Failure|Expected|Which is|Actual|Value of' "$work/$t.log" | head -60
    fi
  done
  build-lto/tests/itch_h2h_cpptrader_mm_tests >"$work/lto.log" 2>&1
  lrc=$?
  echo "cpptrader_mm (lto): rc=$lrc $(grep -E '^\[ +PASSED +\]|^\[ +FAILED +\] [0-9]' "$work/lto.log" | tr '\n' ' ')"
  ((lrc == 0)) || grep -E '^\[ +FAILED +\]|Failure|Expected|Which is|Actual|Value of' "$work/lto.log" | head -60
  unit_note="failed_test_programs=$bad lto_tests_rc=$lrc same_flags=$same_flags"
  if ((bad != 0 || lrc != 0 || same_flags != 1)); then
    result "ok=0 $unit_note pinned=$pinned"
    exit 1
  fi
fi

# ---------------------------------------------------------------- the day file
nasdaq=0
[[ $stage == nasdaq-* ]] && nasdaq=1
if ((nasdaq)); then
  name=$NQ_NAME url=$NQ_URL bytes=$NQ_BYTES sha=$NQ_SHA256 messages=$NQ_MESSAGES every=10000000
else
  name=$BX_NAME url=$BX_URL bytes=$BX_BYTES sha=$BX_SHA256 messages=$BX_MESSAGES every=1000000
fi
mkdir "$work/in" || exit 1
rehearsal=0
if [[ $stage == unit ]]; then
  # The rehearsal: every later step of this job on a made-up day (no market data), blind
  # like a dry run, so that the first run on a real day is not the first run of the
  # steps below. It ends with the attribution step run as a drill.
  rehearsal=1 blind=1
  name="made-up day" every=10000
  passes=${passes:-2}
  day="$work/in/day.itch"
  build/src/itch_h2h/itch_h2h_mm --mode synth --events 300000 --out "$day" \
    --json "$OUT/synth.json" >/dev/null || { result "ok=0 why=synth"; exit 1; }
  messages=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["input"]["messages"])' \
    "$OUT/synth.json") || { result "ok=0 why=synth_json"; exit 1; }
else
  hdr=$(curl -sSfIL "$url" | tr -d '\r') || { result "ok=0 why=head"; exit 1; }
  len=$(awk '/^HTTP\//{v=""} tolower($1)=="content-length:"{v=$2} END{print v}' <<<"$hdr")
  [[ $len == "$bytes" ]] || { result "ok=0 why=head_size len=$len"; exit 1; }
  room=$(df --output=avail -B1 "$work/in" | tail -1)
  if ((nasdaq)); then
    # D30: the server publishes no checksum for this file, so its HEAD facts are logged too.
    echo "input HEAD: $(grep -iE '^(etag|last-modified):' <<<"$hdr" | tr '\n' ' ')"
    # Too large to hold twice in memory, and with its .gz too large for some runners' disks:
    # the download is inflated as it arrives (every gzip member's CRC-32 and length checked
    # by zlib), its own bytes hashed on the way, and each process maps the inflated file.
    ((room >= NQ_RAW_BYTES + (2 << 30))) || { result "ok=0 why=disk room=$room"; exit 1; }
    day="$work/in/day.itch"
    got=""
    for attempt in 1 2 3; do
      got=$(curl -sSfL "$url" | python3 -c '
import hashlib, sys, zlib
h, n, raw, members = hashlib.sha256(), 0, 0, 0
d = zlib.decompressobj(31)
with open(sys.argv[1], "wb") as out:
    while True:
        data = sys.stdin.buffer.read(1 << 22)
        if not data:
            break
        h.update(data)
        n += len(data)
        while data:
            if d.eof:
                d = zlib.decompressobj(31)
            o = d.decompress(data)
            raw += len(o)
            out.write(o)
            data = d.unused_data if d.eof else b""
            members += d.eof
if not d.eof:
    sys.exit("gzip stream cut short")
print(n, h.hexdigest(), raw, members)
' "$day") && break
      got=""
      echo "download attempt $attempt failed"
      sleep 20
    done
    read -r got_bytes got_sha got_raw got_members <<<"$got"
    [[ $got_bytes == "$bytes" ]] || { result "ok=0 why=size got=${got_bytes:-none}"; exit 1; }
    [[ $got_sha == "$sha" ]] || { result "ok=0 why=day_sha256"; exit 1; }
    [[ $got_raw == "$NQ_RAW_BYTES" && $(stat -c %s "$day") == "$NQ_RAW_BYTES" ]] ||
      { result "ok=0 why=raw_size got=$got_raw"; exit 1; }
    echo "input: size, sha256 and inflated size match DECISIONS.md (gzip members: $got_members)"
  else
    ((room >= BX_BYTES + (1 << 30))) || { result "ok=0 why=disk room=$room"; exit 1; }
    day="$work/in/$name"
    curl -sSfL --retry 3 -o "$day" "$url" || { result "ok=0 why=download"; exit 1; }
    [[ $(stat -c %s "$day") == "$bytes" ]] || { result "ok=0 why=size"; exit 1; }
    echo "$sha  $day" | sha256sum -c --status || { result "ok=0 why=day_sha256"; exit 1; }
    echo "input: size and sha256 match DECISIONS.md"
  fi
fi

# MemAvailable every 5 s for the whole run; only its minimum leaves the runner.
(while :; do awk '/^MemAvailable:/{print $2}' /proc/meminfo; sleep 5; done) >"$work/mem.log" 2>/dev/null &
sampler=$!

PLAIN=build/src/itch_h2h
LTO=build-lto/src/itch_h2h
bad=0
failed=()       # every process that did not exit 0, with its exit code
timed=()
dropped=()
attribution=""  # set only when an L3 parity gate fails
cpu_model=$(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}')
# The job's own record: written at the end, and also when a parity gate stops the job.
write_job_json() {
  local mem_min
  mem_min=$(sort -n "$work/mem.log" 2>/dev/null | head -1)
  local IFS=,
  cat >"$OUT/job.json" <<JSON
{"tool":"itch_h2h_job","stage":"$stage","blind":$((blind)),"day":"$name","messages":$messages,
 "every":$every,"passes":${passes:-0},"warmup":$warmup,"cpu":$cpu,"cpu_model":"$cpu_model",
 "nproc":$(nproc),"mem_available_kb_min":${mem_min:-0},"timed_arms":"${timed[*]}",
 "dropped_arms":"${dropped[*]}","bad":$bad,"pinned":$pinned,"failed":[${failed[*]}],
 "parity_failed":"${1:-}","attribution":"$attribution"}
JSON
  ((blind)) && touch -d @0 "$OUT/job.json"
}
# Whose book is wrong when an L3 parity gate fails: the repo's own reference book (the
# Python converter's, tools/exchange_tools/itch_crosscheck.py) against this repo's handler
# on the same day, the 24 stocks with the most add orders, at the same checkpoints. Its
# output is aggregates only; its two duration fields are left on the runner.
attribute() {
  attribution=failed
  local brc xrc=-1 summary=""
  cmake --build build --target itch_handler >"$work/build-handler.log" 2>&1
  brc=$?
  if ((brc == 0)); then
    (cd tools && timeout 3600 uv run --frozen itch-crosscheck "$day" \
      --handler ../build/src/itch/itch_handler --top 24 --every "$every" \
      --out "$work/xcheck.json") >"$work/xcheck.log" 2>&1
    xrc=$?
    # The tool's own closing line (counts and EQUAL or DIFFERENT), when it got that far.
    summary=$(grep -E '^itch-crosscheck: [0-9]+ checkpoints x [0-9]+ stocks, [0-9]+ values compared: (EQUAL|DIFFERENT)$' \
      "$work/xcheck.log" | tail -1)
  fi
  # How the step itself went, kept whatever happens next: exit codes and the closing line.
  # The tool's full log is kept for the made-up day only; on a real day it stays here.
  cat >"$OUT/attribution-run.json" <<JSON
{"handler_build_rc":$brc,"crosscheck_rc":$xrc,"summary":"$summary",
 "log_lines":$(wc -l <"$work/xcheck.log" 2>/dev/null || echo 0)}
JSON
  if ((rehearsal)); then
    tail -c 20000 "$work/build-handler.log" >"$OUT/attribution-build.log" 2>/dev/null
    tail -c 20000 "$work/xcheck.log" >"$OUT/attribution-crosscheck.log" 2>/dev/null
  fi
  echo "attribution: handler build rc=$brc, cross-check rc=$xrc ${summary}" >>"$held"
  [[ -s $work/xcheck.json ]] || return
  python3 - "$work/xcheck.json" "$OUT/attribution-crosscheck.json" <<'PY' || return
import json, sys
d = json.load(open(sys.argv[1]))
d = {k: v for k, v in d.items() if not k.endswith("_seconds")}
json.dump(d, open(sys.argv[2], "w"), sort_keys=True)
PY
  ((blind)) && touch -d @0 "$OUT/attribution-crosscheck.json"
  attribution=$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print({True:"reference_equal",False:"reference_differs"}.get(d.get("equal"),"failed"))' "$OUT/attribution-crosscheck.json")
}
run() {  # run NAME COMMAND...: aggregates to OUT/NAME.json; the RESULT line held if blind
  local name=$1
  shift
  local line rc
  # Each process writes its own file into OUT as it ends, and offload uploads OUT however
  # the job ends: a killed runner loses at most the process that was running.
  line=$("$@" --json "$OUT/$name.json" 2>"$work/$name.err")
  rc=$?
  ((rc == 0)) || failed+=("{\"name\":\"$name\",\"rc\":$rc}")
  if ((blind)); then
    touch -d @0 "$OUT/$name.json" 2>/dev/null  # no file time to read a duration from
    echo "$name: $line" >>"$held"
  else
    echo "$name: $line"
  fi
  if ((rc != 0)) || [[ $line != *ok=1* ]]; then
    bad=$((bad + 1))
    head -5 "$work/$name.err" >>"$held"
  fi
  return "$rc"
}

# Parity first, for every arm that will be timed. An L3 arm that fails stops the job: the
# primary claim has nothing to stand on. An L2 variant that fails, or whose arrays the day
# does not fit (exit 3), loses its own block only.
arms=(mm mm_warm mm_lto mm_lto_warm)
((nasdaq)) || arms+=(opt agg)
declare -A bin=([mm]=$PLAIN/itch_h2h_mm [mm_warm]=$PLAIN/itch_h2h_mm [mm_lto]=$LTO/itch_h2h_mm
  [mm_lto_warm]=$LTO/itch_h2h_mm [opt]=$PLAIN/itch_h2h_opt [agg]=$PLAIN/itch_h2h_agg)
declare -A extra=([mm]="" [mm_warm]="--reuse" [mm_lto]="" [mm_lto_warm]="--reuse" [opt]="" [agg]="")
for arm in "${arms[@]}"; do
  before=$bad
  # shellcheck disable=SC2086
  if run "parity-$arm" "${bin[$arm]}" --mode parity --input "$day" --every "$every" ${extra[$arm]} &&
    grep -q '"parity":true' "$OUT/parity-$arm.json"; then
    timed+=("$arm")
  elif [[ $arm == mm* ]]; then
    attribute
    kill "$sampler" 2>/dev/null
    sampler=""
    write_job_json "$arm"
    finish
    result "ok=0 why=parity arm=$arm attribution=$attribution"
    exit 1
  else
    dropped+=("$arm")  # its parity file says why; the job itself has not failed
    bad=$before
  fi
done

# One arm per process. A block is one baseline arm against this repo's arm from the same
# binary: ours, base, base, ours (and again when scored on BX), so each arm runs first in
# as many pairs as it runs second.
if ((nasdaq)); then
  order=(ours base base ours)
  : "${passes:=3}"
else
  order=(ours base base ours ours base base ours)
  ((blind)) && order=(ours base base ours)
  : "${passes:=5}"
fi
bflag=()
((blind)) && bflag=(--blind)
for arm in "${timed[@]}"; do
  i=0
  for who in "${order[@]}"; do
    more=""
    [[ $who == base ]] && more=${extra[$arm]}
    # shellcheck disable=SC2086
    run "time-$arm-$i-$who" "${bin[$arm]}" --mode time --arm "$who" --input "$day" \
      --passes "$passes" --warmup "$warmup" --cpu "$cpu" "${bflag[@]}" $more
    i=$((i + 1))
  done
done
# How much of this repo's figure is its up-front sizing: the same handler starting small
# (a 16,384-slot reference table, as CppTrader's hash map starts, and pools of 2,048).
if ((!nasdaq)); then
  i=0
  for who in ours small small ours; do
    more=""
    [[ $who == small ]] && more="--order-cap 2048 --level-cap 2048 --ref-log2 14"
    # shellcheck disable=SC2086
    run "time-small-$i-$who" "$PLAIN/itch_h2h_mm" --mode time --arm ours --input "$day" \
      --passes "$passes" --warmup "$warmup" --cpu "$cpu" "${bflag[@]}" $more
    i=$((i + 1))
  done
fi

# The rehearsal's drill: the attribution step, which a real run reaches only when an L3
# parity gate fails. On the made-up day the reference book must agree with the handler.
((rehearsal)) && attribute
rm -f "$day"
kill "$sampler" 2>/dev/null
sampler=""
write_job_json
finish
echo "cpu: $cpu_model, nproc $(nproc)"
ok=$((bad == 0 ? 1 : 0))
if ((rehearsal)); then
  [[ $attribution == reference_equal && ${#dropped[@]} == 0 ]] || ok=0
  result "ok=$ok $unit_note rehearsal_bad=$bad rehearsal_timed_arms=${#timed[@]}" \
    "rehearsal_dropped_arms=${#dropped[@]} attribution_drill=$attribution pinned=$pinned"
else
  result "ok=$ok bad=$bad timed_arms=${#timed[@]} dropped_arms=${#dropped[@]} pinned=$pinned"
fi
((ok)) || exit 1
