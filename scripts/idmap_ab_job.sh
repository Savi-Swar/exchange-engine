#!/usr/bin/env bash
# The id map's default starting size (BookConfig::initial_ids, 2026-12-30): main against this
# commit, on one runner per stage. Evidence for the change, not a pre-registered claim.
#
#   offload -L -t 60 Savi-Swar/exchange-engine <SHA> 'bash scripts/idmap_ab_job.sh --stage inproc'
#       builds book_h2h and replay at main (MAIN below) and at this commit; parity first (both
#       builds' fill and book hashes on the four h2h streams, this build against Liquibook,
#       and replay's event logs on five flows, the fixture's against its committed sha256);
#       only then the timed processes: book_h2h per stream main/change/Liquibook in a
#       balanced order, replay main/change ABBA twice on the 1M flow and a deep one-book flow
#   offload -L -t 60 Savi-Swar/exchange-engine <SHA> 'bash scripts/idmap_ab_job.sh --stage server'
#       one gRPC build of this commit; arm base = --initial-orders 65536 (every book built as
#       main builds it: pool and id map for 65,536 orders), arm change = the default. Binary
#       order entry at 50,000/s on a pinned shard (scripts/e2e_profile.py, 6 pairs, balanced
#       first arm) and an A/A of the default (4 pairs); memory per resting order
#       (scripts/mem_per_order.py, once per arm); one ten-shard cell at 1M/s for 10 s, ABBA,
#       with --book-stats
#   offload -L -t 60 Savi-Swar/exchange-engine <SHA> 'bash scripts/idmap_ab_job.sh --stage server --only e2e'
#       the binary order-entry A/B alone, 12 pairs, and its A/A, 6 pairs, on new seeds
#       (20261232, 20261233): the second e2e run, made because the first run's p99 pointed
#       against the change
#
# Liquibook and the BX day are fetched and checked exactly as scripts/book_h2h_job.sh does;
# only Liquibook's headers are compiled, into the harness. The BX day is read only by
# book_h2h and deleted at the end. OUT is public: every process writes its aggregates JSON
# there as it finishes; no per-order or per-stock row leaves the runner.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"

MAIN=86c326830cd179fe11d941aa169c33e19d291ece # main before the change (#248's merge)
LB_REPO="https://github.com/enewhuis/liquibook.git"
LB_COMMIT=c2bc8e6541e49c598a66f4b24fb740e8193816b8
LB_MANIFEST=bench/h2h/liquibook-c2bc8e6.sha256
NAME="20191230.BX_ITCH_50.gz"
URL="https://emi.nasdaq.com/ITCH/Nasdaq%20BX%20ITCH/$NAME"
BYTES=390561039
SHA256=b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f

# book_h2h, per stream: main/change pairs (0,1) (8,9) main first and (5,4) (7,6) change first;
# change/Liquibook pairs (1,2) change first and (4,3) Liquibook first.
H2H_ORDER=(main change liquibook liquibook change main change main main change)
# replay, per flow: ABBA then BAAB.
REPLAY_ORDER=(main change change main change main main change)

stage=""
only=""
while (($#)); do
  case $1 in
    --stage) stage=$2; shift 2 ;;
    --only) only=$2; shift 2 ;;
    *) echo "idmap_ab_job: unknown argument $1"; exit 2 ;;
  esac
done
case $stage in inproc | server) ;; *) echo "idmap_ab_job: --stage inproc|server"; exit 2 ;; esac
case $stage/$only in */ | server/e2e) ;; *) echo "idmap_ab_job: --only e2e goes with --stage server"; exit 2 ;; esac

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/idmap_ab.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
# Every tool runs in the foreground and the harnesses stop the servers they start, so the
# cleanup deletes the work dir (Liquibook, the BX day, flows, logs) and main's worktree.
trap 'git worktree remove --force "$work/main" 2>/dev/null; rm -rf "$work"' EXIT

result() { echo "RESULT idmap_ab_job stage=$stage${only:+ only=$only} $*"; }
cpu_model=$(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}')
echo "cpu: $cpu_model, nproc $(nproc)"
grep -m1 PRETTY_NAME /etc/os-release
bad=0
run() { # run NAME CMD...: CMD writes OUT/NAME.json; its RESULT line goes to the log
  local name=$1
  shift
  local line rc
  line=$("$@" 2>"$work/$name.err")
  rc=$?
  echo "$name: rc=$rc $line"
  if ((rc != 0)); then
    bad=$((bad + 1))
    head -5 "$work/$name.err"
  fi
  return $rc
}

flows() { # the synthetic inputs, made on the runner (gen-flow; the reuse variant)
  (cd tools && uv sync --frozen -q &&
    uv run gen-flow "$work/flow_1m.bin" -n 1000000 -k 4 -s 1 &&
    uv run gen-flow "$work/deep_1m.bin" -n 1000000 -k 1 -s 1 &&
    uv run gen-flow "$work/f600k_24.bin" -n 600000 -k 24 -s 3 &&
    uv run python ../scripts/idmap_flows.py reuse "$work/flow_1m.bin" "$work/reuse_1m.bin") \
    >"$work/flow.log" 2>&1 || { cat "$work/flow.log"; result "ok=0 why=gen_flow"; exit 1; }
  for f in flow_1m deep_1m f600k_24 reuse_1m; do
    echo "flow $f: $(sha256sum "$work/$f.bin" | cut -c1-64) ($(stat -c %s "$work/$f.bin") bytes)"
  done
}

if [[ $stage == inproc ]]; then
  sudo apt-get update -q >/dev/null
  sudo apt-get install -y -q ninja-build cmake g++ zlib1g-dev git >/dev/null || { result "ok=0 why=apt"; exit 1; }
  g++ --version | head -1

  # -------------------------------------------------------------- Liquibook at the commit
  lb="$work/liquibook"
  git init -q "$lb" && git -C "$lb" fetch -q --depth 1 "$LB_REPO" "$LB_COMMIT" &&
    git -C "$lb" -c advice.detachedHead=false checkout -q FETCH_HEAD || { result "ok=0 why=liquibook_fetch"; exit 1; }
  got=$(git -C "$lb" rev-parse HEAD)
  [[ $got == "$LB_COMMIT" ]] || { result "ok=0 why=liquibook_commit got=$got"; exit 1; }
  (cd "$lb" && { find src/book -type f -name '*.h'; find . -maxdepth 1 -type f -iname 'licen*' | sed 's|^\./||'; } |
    LC_ALL=C sort | xargs sha256sum) >"$work/lb.sha256" || { result "ok=0 why=liquibook_manifest"; exit 1; }
  cmp -s "$LB_MANIFEST" "$work/lb.sha256" || { diff "$LB_MANIFEST" "$work/lb.sha256"; result "ok=0 why=liquibook_sha256"; exit 1; }
  echo "liquibook: commit $got, every header's sha256 matches $LB_MANIFEST"
  cp "$work/lb.sha256" "$OUT/liquibook.sha256"

  # -------------------------------------------------------------- both builds
  { git cat-file -e "$MAIN^{commit}" 2>/dev/null || git fetch -q origin "$MAIN"; } &&
    git worktree add -q --detach "$work/main" "$MAIN" ||
    { result "ok=0 why=main_checkout"; exit 1; }
  [[ $(git -C "$work/main" rev-parse HEAD) == "$MAIN" ]] || { result "ok=0 why=main_commit"; exit 1; }
  for b in change main; do
    src=.
    [[ $b == main ]] && src="$work/main"
    cmake -S "$src" -B "$work/build-$b" -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_TESTS=OFF \
      -DEXCHANGE_H2H_LIQUIBOOK_DIR="$lb" -DEXCHANGE_H2H_LIQUIBOOK_COMMIT="$LB_COMMIT" \
      >"$work/cfg-$b.log" 2>&1 || { cat "$work/cfg-$b.log"; result "ok=0 why=configure_$b"; exit 1; }
    cmake --build "$work/build-$b" -j "$(nproc)" --target book_h2h replay >"$work/build-$b.log" 2>&1 ||
      { grep -E 'error|note:' "$work/build-$b.log" | head -30; result "ok=0 why=build_$b"; exit 1; }
  done
  echo "builds ok: change at $(git rev-parse HEAD), main at $MAIN"

  # -------------------------------------------------------------- inputs
  hdr=$(curl -sSfIL "$URL" | tr -d '\r') || { result "ok=0 why=head"; exit 1; }
  len=$(awk '/^HTTP\//{v=""} tolower($1)=="content-length:"{v=$2} END{print v}' <<<"$hdr")
  [[ $len == "$BYTES" ]] || { result "ok=0 why=head_size len=$len"; exit 1; }
  mkdir "$work/in" || exit 1
  curl -sSfL --retry 3 -o "$work/in/$NAME" "$URL" || { result "ok=0 why=download"; exit 1; }
  [[ $(stat -c %s "$work/in/$NAME") == "$BYTES" ]] || { result "ok=0 why=size"; exit 1; }
  echo "$SHA256  $work/in/$NAME" | sha256sum -c --status || { result "ok=0 why=bx_sha256"; exit 1; }
  echo "input: size and sha256 match DECISIONS.md D17"
  bx="$work/in/$NAME"
  flows

  streams=(bx flow phases ptlike)
  sargs() {
    case $1 in
      bx) echo "--stream bx --input $bx" ;;
      flow) echo "--stream flow --input $work/flow_1m.bin" ;;
      phases) echo "--stream phases" ;;
      ptlike) echo "--stream ptlike" ;;
    esac
  }
  hb() { echo "$work/build-$1/src/h2h/book_h2h"; }
  rp() { echo "$work/build-$1/src/replay/replay"; }

  # -------------------------------------------------------------- parity, before any timing
  parity=1
  for s in "${streams[@]}"; do
    # shellcheck disable=SC2046
    run "parity-$s" "$(hb change)" --mode parity $(sargs "$s") --json "$OUT/parity-$s.json" || parity=0
    grep -q '"equal":true' "$OUT/parity-$s.json" 2>/dev/null || parity=0
    for b in main change; do
      # shellcheck disable=SC2046
      run "hash-$s-$b" "$(hb "$b")" --mode time --arm ours $(sargs "$s") --passes 1 --warmup 0 \
        --lat-passes 1 --cpu 2 --blind --json "$OUT/hash-$s-$b.json" || parity=0
    done
    same=$(python3 -I -c 'import json, sys
a, b = (json.load(open(p)) for p in sys.argv[1:])
print(int(all(a.get(k) == b.get(k) for k in ("hash", "classes")) and a.get("hash") is not None))' \
      "$OUT/hash-$s-main.json" "$OUT/hash-$s-change.json" 2>/dev/null)
    echo "hashes $s: main == change: ${same:-0}"
    [[ $same == 1 ]] || parity=0
  done
  {
    echo "{\"replay_events_sha256\": {"
    sep=""
    for f in fixture flow_1m deep_1m f600k_24 reuse_1m; do
      inp="$work/$f.bin"
      [[ $f == fixture ]] && inp=fixtures/flow_20k.bin
      for b in main change; do "$(rp "$b")" "$inp" --out "$work/ev-$f-$b.bin" >/dev/null 2>"$work/ev-$f-$b.err" || parity=0; done
      m=$(sha256sum "$work/ev-$f-main.bin" | cut -c1-64)
      c=$(sha256sum "$work/ev-$f-change.bin" | cut -c1-64)
      [[ $m == "$c" && -s $work/ev-$f-main.bin ]] || parity=0
      [[ $f == fixture && $c != "$(cut -c1-64 fixtures/flow_20k.events.sha256)" ]] && parity=0
      echo "$sep\"$f\": {\"main\": \"$m\", \"change\": \"$c\", \"bytes\": $(stat -c %s "$work/ev-$f-change.bin")}"
      sep=","
      rm -f "$work/ev-$f-main.bin" "$work/ev-$f-change.bin"
    done
    echo "}, \"parity\": $parity}"
  } >"$OUT/replay-parity.json"
  python3 -I -m json.tool "$OUT/replay-parity.json" >/dev/null || parity=0
  echo "replay parity: $(tr -d '\n' <"$OUT/replay-parity.json" | grep -o '"parity": [01]')"
  ((parity)) || { rm -f "$bx"; result "ok=0 why=parity parity=0"; exit 1; }

  # -------------------------------------------------------------- timed, parity held
  for s in "${streams[@]}"; do
    i=0
    for b in "${H2H_ORDER[@]}"; do
      arm=ours bin=$b
      [[ $b == liquibook ]] && arm=liquibook bin=change
      # shellcheck disable=SC2046
      run "time-$s-$i-$b" "$(hb "$bin")" --mode time --arm "$arm" $(sargs "$s") --passes 5 --warmup 1 \
        --lat-passes 3 --cpu 2 --json "$OUT/time-$s-$i-$b.json"
      i=$((i + 1))
    done
  done
  rm -f "$bx"
  for f in flow_1m deep_1m; do
    i=0
    for b in "${REPLAY_ORDER[@]}"; do
      run "replay-$f-$i-$b" taskset -c 2 "$(rp "$b")" "$work/$f.bin" --repeat 5 --warmup 1 --latency \
        --json "$OUT/replay-$f-$i-$b.json"
      i=$((i + 1))
    done
  done
  /bin/ls "$OUT" | wc -l
  result "ok=$((bad == 0 ? 1 : 0)) bad=$bad parity=$parity streams=${#streams[@]} order=${#H2H_ORDER[@]}"
  ((bad == 0)) || exit 1
  exit 0
fi

# ---------------------------------------------------------------- server stage
sudo apt-get update -q >/dev/null
sudo apt-get install -y -q ninja-build cmake g++ git libgrpc++-dev libprotobuf-dev protobuf-compiler \
  protobuf-compiler-grpc >/dev/null || { result "ok=0 why=apt"; exit 1; }
g++ --version | head -1
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DEXCHANGE_BUILD_GRPC=ON -DEXCHANGE_BUILD_TESTS=OFF \
  >"$work/cfg.log" 2>&1 || { cat "$work/cfg.log"; result "ok=0 why=configure"; exit 1; }
cmake --build build -j "$(nproc)" --target exchange_server loadgen replay >"$work/build.log" 2>&1 ||
  { grep -E 'error|note:' "$work/build.log" | head -30; result "ok=0 why=build"; exit 1; }
echo "build ok at $(git rev-parse HEAD)"
if [[ -z $only ]]; then
  flows
  (cd tools && uv run gen-flow "$work/flow_8sym.bin" -n 1000000 -k 8 -s 1 &&
    uv run gen-flow "$work/flow_10m.bin" -n 10000000 -k 8 -s 1) >"$work/flow2.log" 2>&1 ||
    { cat "$work/flow2.log"; result "ok=0 why=gen_flow"; exit 1; }
  echo "flow flow_8sym: $(sha256sum "$work/flow_8sym.bin" | cut -c1-64); flow_10m: $(stat -c %s "$work/flow_10m.bin") bytes"
else
  (cd tools && uv run gen-flow "$work/flow_8sym.bin" -n 1000000 -k 8 -s 1) >"$work/flow2.log" 2>&1 ||
    { cat "$work/flow2.log"; result "ok=0 why=gen_flow"; exit 1; }
  echo "flow flow_8sym: $(sha256sum "$work/flow_8sym.bin" | cut -c1-64)"
fi

OLD="--initial-orders 65536"
BIN='--binary-port {BPORT}'
LG='--mode binary --targets 127.0.0.1:{BPORT}'
e2e() { # e2e NAME REPEAT SEED BASE_EXTRA CHANGE_EXTRA
  local name=$1 rep=$2 seed=$3 base=$4 change=$5
  run "$name" bash -c 'set -o pipefail; cd tools && uv run python ../scripts/e2e_profile.py --build ../build --input "$1" \
    --symbols 8 --cells sleep-engine-50000-pinned --repeat "$2" --seed "$3" --perf "" \
    --base-args "$4" --change-args "$5" --base-loadgen-args "$6" --change-loadgen-args "$6" \
    --out "$7" | tee "${7%.json}.stdout" | grep -c ROUND_JSON | sed "s/^/rounds=/"' _ "$work/flow_8sym.bin" "$rep" "$seed" \
    "$BIN $base" "$BIN $change" "$LG" "$OUT/$name.json"
}
if [[ $only == e2e ]]; then
  e2e e2e-ab 12 20261232 "$OLD" ""
  e2e e2e-aa 6 20261233 "" ""
  /bin/ls "$OUT" | wc -l
  result "ok=$((bad == 0 ? 1 : 0)) bad=$bad"
  ((bad == 0)) || exit 1
  exit 0
fi
e2e e2e-ab 6 20261230 "$OLD" ""
e2e e2e-aa 4 20261231 "" ""

i=0
for arm in change base; do
  extra=()
  [[ $arm == base ]] && extra=(--server-arg=--initial-orders --server-arg=65536)
  run "mem-$i-$arm" bash -c 'cd tools && uv run python ../scripts/mem_per_order.py --build ../build \
    --input "$1" --symbols 24 --loops 5 --label "$2" --out "$3" "${@:4}"' _ "$work/f600k_24.bin" \
    "$arm" "$OUT/mem-$i-$arm.json" "${extra[@]}"
  i=$((i + 1))
done

i=0
for arm in base change change base; do
  extra=(--server-arg=--book-stats)
  [[ $arm == base ]] && extra+=(--server-arg=--initial-orders --server-arg=65536)
  run "cell-$i-$arm" python3 -B scripts/ten_shards_cell.py --build build --input "$work/flow_10m.bin" \
    --out "$OUT/cell-$i-$arm.json" --cell 0 --rounds 1@1000000 --seconds 10 --work "$work/cell" \
    --omit-host "${extra[@]}"
  i=$((i + 1))
done
/bin/ls "$OUT" | wc -l
result "ok=$((bad == 0 ? 1 : 0)) bad=$bad"
((bad == 0)) || exit 1
