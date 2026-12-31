#!/usr/bin/env bash
# The replication head-to-head's offload job (bench/predictions/2026-12-30-repl-h2h-etcd.md):
# three etcd members and three of this repo's replicas on one runner, fsync on for both.
#
#   offload -L -t 60 Savi-Swar/exchange-engine <SHA> bash scripts/repl_h2h_job.sh --stage unit
#       builds against the runner's gRPC, runs the client's own tests, then the durability
#       check with its two negative controls, the hand-written PutRequest against the real
#       server, and one short rung per arm. No timing figure.
#   offload -L -t 90 Savi-Swar/exchange-engine <SHA> bash scripts/repl_h2h_job.sh --stage fill
#       the memory check, our side only: the longest rung's writes at the top rate, closed
#       loop, in a phase of fixed length. Booleans.
#   offload -L -t 150 Savi-Swar/exchange-engine <SHA> bash scripts/repl_h2h_job.sh --stage blind
#       the scored job's whole path at the lowest rate, steered by a made-up capacity. Booleans.
#   offload -L -t 150 Savi-Swar/exchange-engine <SHA> bash scripts/repl_h2h_job.sh --stage scored --dispatch N
#       the job: only at the prediction's pin tag, dispatch N of at most 8.
#
# etcd is fetched here, on the runner: the release archive (size and sha256 checked against
# bench/h2h/etcd-v3.7.5.sha256, then `etcd --version` against the tag's commit) and, for etcd's
# own benchmark tool, the source at that commit (git checks the commit id), built with the
# runner's Go. Both live in the work dir, outside OUT, and are deleted however the job ends.
# OUT is public: aggregates only, and in every stage but `scored` only what
# scripts/repl_h2h.py's public() lets through.
#
# Every stage first checks that the server's and the client's sources are the ones the
# prediction names (bench/h2h/repl-h2h-engine.trees): a commit of a later main with another
# engine stops here with why=engine_tree.
set -uo pipefail
: "${OUT:?OUT must name the folder offload uploads}"

ETCD_VERSION=3.7.5
ETCD_COMMIT=fa584c3d18508839a18415675572391aeacd0646
ASSET=etcd-v$ETCD_VERSION-linux-amd64.tar.gz
URL=https://github.com/etcd-io/etcd/releases/download/v$ETCD_VERSION/$ASSET
BYTES=23996548
MANIFEST=bench/h2h/etcd-v$ETCD_VERSION.sha256
ETCD_REPO=https://github.com/etcd-io/etcd.git

stage="" dispatch=1
while (($#)); do
  case $1 in
    --stage) stage=$2; shift 2 ;;
    --dispatch) dispatch=$2; shift 2 ;;
    *) echo "repl_h2h_job: unknown argument $1"; exit 2 ;;
  esac
done
case $stage in unit | fill | blind | scored) ;; *) echo "repl_h2h_job: --stage unit|fill|blind|scored"; exit 2 ;; esac
[[ $dispatch =~ ^[1-8]$ ]] || { echo "repl_h2h_job: --dispatch 1..8"; exit 2; }

# The engine is the one the prediction names, by content, before anything is fetched or built.
scripts/repl_h2h_engine_check.sh bench/h2h/repl-h2h-engine.trees ||
  { echo "RESULT repl_h2h_job stage=$stage ok=0 why=engine_tree"; exit 1; }

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/repl_h2h.XXXXXX") || exit 1
case $work/ in "$(cd "$OUT" && pwd)"/*) echo "work dir inside OUT"; exit 1 ;; esac
run="$work/run" # the driver's scratch: clusters, full records, its pid file
mkdir -p "$run" "$work/bin" "$work/dl" || exit 1

# Every server is started by the driver, which stops its own. Should the driver die first,
# its pid file names what is left: TERM, 2 s, KILL, by pid only.
cleanup() {
  local pids=() left=0 p
  [[ -f $run/pids ]] && mapfile -t pids <"$run/pids"
  for p in "${pids[@]}"; do [[ $p =~ ^[0-9]+$ ]] && kill -TERM "$p" 2>/dev/null && left=$((left + 1)); done
  if ((left)); then
    sleep 2
    for p in "${pids[@]}"; do [[ $p =~ ^[0-9]+$ ]] && kill -KILL "$p" 2>/dev/null; done
  fi
  echo "repl_h2h_job: stopped $left server(s) the driver left"
  rm -rf "$work"
}
trap cleanup EXIT

result() { echo "RESULT repl_h2h_job stage=$stage $*"; }

sudo apt-get update -q >/dev/null
# shellcheck disable=SC2046
sudo apt-get install -y -q $(grep -v '^#' .github/apt-grpc-packages.txt) g++ git curl strace >/dev/null ||
  { result "ok=0 why=apt"; exit 1; }
grep -m1 PRETTY_NAME /etc/os-release
g++ --version | head -1
cpu_model=$(lscpu | awk -F: '/Model name/{gsub(/^ +/, "", $2); print $2; exit}')
echo "cpu: $cpu_model, nproc $(nproc)"
df --output=fstype,target "$work" | tail -1

# ---------------------------------------------------------------- etcd, the release archive
curl -sSfL --retry 3 -o "$work/dl/$ASSET" "$URL" || { result "ok=0 why=download"; exit 1; }
[[ $(stat -c %s "$work/dl/$ASSET") == "$BYTES" ]] || { result "ok=0 why=size"; exit 1; }
[[ -f $MANIFEST ]] || { result "ok=0 why=no_manifest"; exit 1; }
(cd "$work/dl" && sha256sum -c --status "$OLDPWD/$MANIFEST") || { result "ok=0 why=etcd_sha256"; exit 1; }
tar -xzf "$work/dl/$ASSET" -C "$work/bin" --strip-components=1 \
  "etcd-v$ETCD_VERSION-linux-amd64/etcd" "etcd-v$ETCD_VERSION-linux-amd64/etcdctl" ||
  { result "ok=0 why=untar"; exit 1; }
reported=$("$work/bin/etcd" --version | tr '\n' ';')
echo "etcd: size and sha256 match $MANIFEST; it reports: $reported"
[[ $reported == *"etcd Version: $ETCD_VERSION;"* && $reported == *"Git SHA: ${ETCD_COMMIT:0:7}"* ]] ||
  { result "ok=0 why=etcd_version"; exit 1; }

# ---------------------------------------------------------------- etcd's own benchmark tool
src="$work/etcd-src"
git init -q "$src" && git -C "$src" fetch -q --depth 1 "$ETCD_REPO" "$ETCD_COMMIT" &&
  git -C "$src" -c advice.detachedHead=false checkout -q FETCH_HEAD || { result "ok=0 why=etcd_fetch"; exit 1; }
got=$(git -C "$src" rev-parse HEAD)
[[ $got == "$ETCD_COMMIT" ]] || { result "ok=0 why=etcd_commit got=$got"; exit 1; }
go version
(cd "$src" && GOFLAGS=-mod=readonly go build -o "$work/bin/benchmark" ./tools/benchmark) >"$work/go.log" 2>&1 ||
  (cd "$src/tools/benchmark" && go build -o "$work/bin/benchmark" .) >>"$work/go.log" 2>&1 ||
  { tail -20 "$work/go.log"; result "ok=0 why=tool_build"; exit 1; }
echo "etcd's benchmark tool: built from $got"

# ---------------------------------------------------------------- this repo
targets=(exchange_server repl_h2h_client)
flags=(-DEXCHANGE_BUILD_GRPC=ON)
if [[ $stage == unit ]]; then
  targets+=(exchange_tests)
  flags+=(-DEXCHANGE_BUILD_TESTS=ON)
fi
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release "${flags[@]}" >"$work/cfg.log" 2>&1 ||
  { tail -30 "$work/cfg.log"; result "ok=0 why=configure"; exit 1; }
cmake --build build -j "$(nproc)" --target "${targets[@]}" >"$work/build.log" 2>&1
brc=$?
if ((brc != 0)); then
  grep -E 'error|note:|required from|In (member )?function|In instantiation' "$work/build.log" | head -80
  result "ok=0 why=build"
  exit 1
fi
echo "build ok: ${targets[*]}"
(cd tools && uv sync --frozen -q) >"$work/uv.log" 2>&1 || { tail -20 "$work/uv.log"; result "ok=0 why=uv_sync"; exit 1; }

trc=0
if [[ $stage == unit ]]; then
  build/tests/exchange_tests --gtest_filter='ReplClient*' --gtest_brief=1 >"$work/gtest.log" 2>&1
  trc=$?
  tail -4 "$work/gtest.log"
  ((trc == 0)) || grep -E 'Failure|Expected|Which is|actual' "$work/gtest.log" | head -40
fi

# ---------------------------------------------------------------- the stage
commit=$(git rev-parse HEAD)
(cd tools && uv run python ../scripts/repl_h2h.py --stage "$stage" --build ../build \
  --etcd-dir "$work/bin" --tool "$work/bin/benchmark" --work "$run" --out "$OUT" \
  --dispatch "$dispatch" --commit "$commit" --etcd-reported "$reported") 2>"$work/driver.err"
drc=$?
# The driver's own complaints (which step failed, an exception's name). In the unit stage,
# where nothing is timed at more than the lowest rate, also the servers' last lines for a
# step that went wrong, without any line that states a duration and without the time each
# line was written (the log is public: when a step ended is not for it).
grep -E '^repl_h2h: ' "$work/driver.err" | head -40
if ((drc != 0)); then
  grep -vE '^repl_h2h: ' "$work/driver.err" | tail -15
  if [[ $stage == unit && -d $run/errors ]]; then
    for f in "$run"/errors/*/*; do
      echo "--- $(basename "$(dirname "$f")")/$(basename "$f")"
      grep -viE 'took|duration|latency|elapsed|slow|[0-9]ms|[0-9]µs|[0-9]s"' "$f" | tail -12 |
        sed -E 's/"ts":"[^"]*",?//; s/^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9:.]+Z? ?//' | cut -c1-400
    done
  fi
fi
ok=$((drc == 0 && trc == 0 ? 1 : 0))
result "ok=$ok driver_rc=$drc tests_rc=$trc dispatch=$dispatch commit=$commit"
((ok)) || exit 1
