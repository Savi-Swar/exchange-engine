#!/usr/bin/env bash
# The book head-to-head's offload job (bench/predictions/2026-12-30-book-h2h.md): this repo's
# matching core against Liquibook, one runner, both arms compiled into one binary.
#
#   offload -L -t 30 Savi-Swar/exchange-engine <SHA> bash scripts/book_h2h_job.sh --stage unit
#       compile against the real Liquibook and run the adapter's tests; no BX download
#   offload -L -t 60 Savi-Swar/exchange-engine <SHA> bash scripts/book_h2h_job.sh --stage dry
#       every stream, parity, the Liquibook counters, then the arms timed with --blind
#       (counters, hashes, rusage and the clock's residual only; no timing figure)
#   offload -L -t 60 Savi-Swar/exchange-engine <SHA> bash scripts/book_h2h_job.sh --stage scored
#       the same, timed with figures: only at a prediction's pin tag (the original: at most 3
#       dispatches; the rematch, bench/predictions/2026-12-31-book-h2h-rematch.md: at most 6)
#   offload -L -t 90 Savi-Swar/exchange-engine <SHA> bash scripts/book_h2h_job.sh --stage nq-dry|nq
#       the rematch's secondary stage (bench/predictions/2026-12-31-book-h2h-rematch.md): the
#       Nasdaq day of 2019-12-30 (D30), its 24 tickers with the most add orders, the one stream
#       nq; nq-dry times with --blind (before the pin), nq with figures (at the pin, at most 2)
#
# Liquibook is fetched here, on the runner, at one commit (git checks the commit id; each
# header's sha256 is then checked against bench/h2h/liquibook-c2bc8e6.sha256, or printed when
# that file does not exist yet, which only the unit stage allows). Nothing from it runs but
# its headers, compiled into the harness. The BX day (D17) is fetched into its own directory,
# checked against its size and sha256, read only by book_h2h (no Python, no extraction) and
# deleted at the end, however the job ends. OUT is public: aggregates only go there.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"

LB_REPO="https://github.com/enewhuis/liquibook.git"
LB_COMMIT=c2bc8e6541e49c598a66f4b24fb740e8193816b8
LB_MANIFEST=bench/h2h/liquibook-c2bc8e6.sha256
NAME="20191230.BX_ITCH_50.gz"
URL="https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/$NAME"
BYTES=390561039
SHA256=b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f
# The Nasdaq day (D30): no published checksum; this sha256 is the one both fill-grade
# dispatches logged (bench/predictions/2026-12-26-fill-grade-nasdaq.md, Results).
NQ_NAME="12302019.NASDAQ_ITCH50.gz"
NQ_URL="https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/$NQ_NAME"
NQ_BYTES=3524013057
NQ_SHA256=ef03df46a27e6bda4dead017f84c2e3979df7211f02c7868b51d53fceb99c689

stage="" passes=5 warmup=1 lat_passes=3 cpu=2
while (($#)); do
  case $1 in
    --stage) stage=$2; shift 2 ;;
    --passes) passes=$2; shift 2 ;;
    --lat-passes) lat_passes=$2; shift 2 ;;
    *) echo "book_h2h_job: unknown argument $1"; exit 2 ;;
  esac
done
case $stage in unit | dry | scored | nq-dry | nq) ;; *) echo "book_h2h_job: --stage unit|dry|scored|nq-dry|nq"; exit 2 ;; esac

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/book_h2h.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
# The job starts no process that outlives a step (each tool runs in the foreground), so the
# cleanup only deletes the work dir: the Liquibook copy, the BX day, flows and logs.
trap 'rm -rf "$work"' EXIT

result() { echo "RESULT book_h2h_job stage=$stage $*"; }

sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake g++ zlib1g-dev git >/dev/null || { result "ok=0 why=apt"; exit 1; }
grep -m1 PRETTY_NAME /etc/os-release
g++ --version | head -1

# ---------------------------------------------------------------- Liquibook at the commit
lb="$work/liquibook"
git init -q "$lb" && git -C "$lb" fetch -q --depth 1 "$LB_REPO" "$LB_COMMIT" &&
  git -C "$lb" -c advice.detachedHead=false checkout -q FETCH_HEAD || { result "ok=0 why=liquibook_fetch"; exit 1; }
got=$(git -C "$lb" rev-parse HEAD)
[[ $got == "$LB_COMMIT" ]] || { result "ok=0 why=liquibook_commit got=$got"; exit 1; }
(cd "$lb" && { find src/book -type f -name '*.h'; find . -maxdepth 1 -type f -iname 'licen*' | sed 's|^\./||'; } |
  LC_ALL=C sort | xargs sha256sum) >"$work/lb.sha256" ||
  { result "ok=0 why=liquibook_manifest"; exit 1; }
echo "liquibook: commit $got, $(wc -l <"$work/lb.sha256") files hashed"
if [[ -f $LB_MANIFEST ]]; then
  if ! cmp -s "$LB_MANIFEST" "$work/lb.sha256"; then
    diff "$LB_MANIFEST" "$work/lb.sha256"
    result "ok=0 why=liquibook_sha256"
    exit 1
  fi
  lb_pinned=1
  echo "liquibook: every header's sha256 matches $LB_MANIFEST"
else
  [[ $stage == unit ]] || { result "ok=0 why=no_manifest"; exit 1; }
  lb_pinned=0
  echo "liquibook: no manifest committed yet; the hashes, to freeze:"
  cat "$work/lb.sha256"
fi
cp "$work/lb.sha256" "$OUT/liquibook.sha256"

# ---------------------------------------------------------------- build
flags=()
[[ $stage == unit ]] && flags=(-DCMAKE_CXX_FLAGS=-fmax-errors=0)
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_TESTS=ON \
  -DEXCHANGE_H2H_LIQUIBOOK_DIR="$lb" -DEXCHANGE_H2H_LIQUIBOOK_COMMIT="$LB_COMMIT" "${flags[@]}" \
  >"$work/cfg.log" 2>&1 || { cat "$work/cfg.log"; result "ok=0 why=configure"; exit 1; }
targets=(book_h2h book_h2h_alloc h2h_standin_tests h2h_liquibook_tests)
# Every compiler error, not the first: the log is compiler output only (no market data).
cmake --build build -j "$(nproc)" --target "${targets[@]}" -- -k 0 >"$work/build.log" 2>&1
brc=$?
if ((brc != 0)); then
  grep -E 'error|note:|required from|In (member )?function|In instantiation' "$work/build.log"
  echo "--- build errors: $(grep -c 'error' "$work/build.log")"
  result "ok=0 why=build"
  exit 1
fi
echo "build ok: ${targets[*]}"

# ---------------------------------------------------------------- unit stage
if [[ $stage == unit ]]; then
  build/tests/h2h_standin_tests --gtest_brief=1 >"$work/standin.log" 2>&1
  src=$?
  build/tests/h2h_liquibook_tests >"$work/lbt.log" 2>&1
  lrc=$?
  tail -3 "$work/standin.log"
  # Test names, results and failure lines (op indices and field names only).
  grep -E '^\[ +(OK|FAILED|PASSED) +\]|Failure|Expected|Which is|seed|at [0-9]' "$work/lbt.log"
  # A short parity and timing smoke on generated streams (blind: no figure).
  for s in phases ptlike; do
    build/src/h2h/book_h2h --mode parity --stream "$s" --json "$OUT/unit-parity-$s.json" | tee -a "$work/smoke.log"
  done
  build/src/h2h/book_h2h --mode time --arm liquibook --stream phases --passes 1 --warmup 0 \
    --lat-passes 1 --blind --json "$OUT/unit-time-liquibook.json" | tee -a "$work/smoke.log"
  build/src/h2h/book_h2h --mode counters --stream phases --json "$OUT/unit-counters.json" | tee -a "$work/smoke.log"
  build/src/h2h/book_h2h_alloc --mode alloc --arm liquibook --stream phases \
    --json "$OUT/unit-alloc-liquibook.json" | tee -a "$work/smoke.log"
  smoke_bad=$(grep -c 'ok=0' "$work/smoke.log")
  smoke_n=$(grep -c 'RESULT book_h2h' "$work/smoke.log")
  ok=$((src == 0 && lrc == 0 && smoke_bad == 0 && smoke_n == 5 ? 1 : 0))
  result "ok=$ok standin_rc=$src liquibook_tests_rc=$lrc smoke=$smoke_n smoke_bad=$smoke_bad pinned=$lb_pinned"
  ((ok)) || exit 1
  exit 0
fi

# ---------------------------------------------------------------- inputs: BX day, flow (or the Nasdaq day)
if [[ $stage == nq-dry || $stage == nq ]]; then
  NAME=$NQ_NAME URL=$NQ_URL BYTES=$NQ_BYTES SHA256=$NQ_SHA256
fi
hdr=$(curl -sSfIL "$URL" | tr -d '\r') || { result "ok=0 why=head"; exit 1; }
len=$(awk '/^HTTP\//{v=""} tolower($1)=="content-length:"{v=$2} END{print v}' <<<"$hdr")
[[ $len == "$BYTES" ]] || { result "ok=0 why=head_size len=$len"; exit 1; }
mkdir "$work/in" || exit 1
free_kb=$(df -Pk "$work/in" | awk 'NR==2{print $4}')
((free_kb * 1024 > 2 * BYTES)) || { result "ok=0 why=disk free_kb=$free_kb"; exit 1; }
curl -sSfL --retry 3 -o "$work/in/$NAME" "$URL" || { result "ok=0 why=download"; exit 1; }
[[ $(stat -c %s "$work/in/$NAME") == "$BYTES" ]] || { result "ok=0 why=size"; exit 1; }
echo "$SHA256  $work/in/$NAME" | sha256sum -c --status || { result "ok=0 why=input_sha256"; exit 1; }
day="$work/in/$NAME"

if [[ $stage == nq-dry || $stage == nq ]]; then
  echo "input: $NAME size and sha256 match the fill-grade dispatches' (D30)"
  # The day is streamed twice (never held whole) into the 24 tickers' records, then deleted:
  # every later process reads those records (stream nq), not the day.
  t0=$(date +%s)
  line=$(build/src/h2h/book_h2h --mode dump --stream nq --input "$day" --top 24 --out "$work/nq.bin" 2>"$work/dump.err")
  drc=$?
  echo "nq dump: $line ($(($(date +%s) - t0)) s)"
  rm -f "$day"
  ((drc == 0)) && [[ $line == *ok=1* ]] || { head -5 "$work/dump.err"; result "ok=0 why=nq_dump"; exit 1; }
  streams=(nq)
else
  echo "input: size and sha256 match DECISIONS.md D17"
  bx=$day
  (cd tools && uv sync --frozen -q && uv run gen-flow "$work/flow_1m.bin" -n 1000000 -k 4 -s 1) >"$work/flow.log" 2>&1 ||
    { cat "$work/flow.log"; result "ok=0 why=gen_flow"; exit 1; }
  flow="$work/flow_1m.bin"
  echo "flow: $(sha256sum "$flow" | cut -c1-64) ($(stat -c %s "$flow") bytes)"
  streams=(bx flow phases ptlike)
fi
sargs() {
  case $1 in
    bx) echo "--stream bx --input $bx" ;;
    nq) echo "--stream nq --input $work/nq.bin" ;;
    flow) echo "--stream flow --input $flow" ;;
    phases) echo "--stream phases" ;;
    ptlike) echo "--stream ptlike" ;;
  esac
}
H=build/src/h2h/book_h2h
A=build/src/h2h/book_h2h_alloc
bad=0
run() {  # run NAME ARGS...: aggregates to OUT/NAME.json, the RESULT line to the log
  local name=$1
  shift
  local line
  line=$("$@" --json "$OUT/$name.json" 2>"$work/$name.err")
  local rc=$?
  echo "$name: $line"
  if ((rc != 0)) || [[ $line != *ok=1* ]]; then
    bad=$((bad + 1))
    head -5 "$work/$name.err"
  fi
}

# Parity first: a stream whose books differ is void, and nothing of it is timed.
parity_ok=1
for s in "${streams[@]}"; do
  # shellcheck disable=SC2046
  run "parity-$s" "$H" --mode parity $(sargs "$s")
  grep -q '"equal":true' "$OUT/parity-$s.json" 2>/dev/null || parity_ok=0
done
((parity_ok)) || { result "ok=0 why=parity"; exit 1; }

for s in "${streams[@]}"; do
  # shellcheck disable=SC2046
  run "counters-$s" "$H" --mode counters $(sargs "$s")
done

# One arm per process, ABBA per stream: ours, liquibook, liquibook, ours (twice when scored).
blind=()
[[ $stage == dry || $stage == nq-dry ]] && blind=(--blind)
order=(ours liquibook liquibook ours ours liquibook liquibook ours)
[[ $stage == dry ]] && order=(ours liquibook liquibook ours)
for s in "${streams[@]}"; do
  i=0
  for arm in "${order[@]}"; do
    # shellcheck disable=SC2046
    run "time-$s-$i-$arm" "$H" --mode time --arm "$arm" $(sargs "$s") --passes "$passes" \
      --warmup "$warmup" --lat-passes "$lat_passes" --cpu "$cpu" "${blind[@]}"
    i=$((i + 1))
  done
  for arm in ours liquibook; do
    # shellcheck disable=SC2046
    run "alloc-$s-$arm" "$A" --mode alloc --arm "$arm" $(sargs "$s")
  done
done

rm -f "$day" "$work/nq.bin"
cpu_model=$(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}')
echo "cpu: $cpu_model, nproc $(nproc)"
/bin/ls "$OUT" | wc -l
result "ok=$((bad == 0 ? 1 : 0)) bad=$bad parity=$parity_ok pinned=$lb_pinned streams=${#streams[@]} order=${#order[@]}"
((bad == 0)) || exit 1
