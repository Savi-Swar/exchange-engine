#!/usr/bin/env bash
# Run the CI jobs' equivalents locally before pushing to main.
#   1. build-test on Linux GCC with -Werror inside Docker (the compiler CI uses;
#      macOS/Clang passing locally says nothing about GCC's warnings), then the
#      grpc-build job's Python suites and compete smoke against that Linux build
#      (Ubuntu's gRPC 1.51 behaves differently from Homebrew's; see
#      tools/tests/evidence/reconnect_backoff.md).
#   2. The runtime image build (the grpc-build job's last step).
#   3. The local Release build's full ctest, the determinism gate and the Python suites.
#   4. The grpc-build job's smokes: end-to-end log determinism, bot competition, chaos.
#   5. The debug-build job: ASan+UBSan build, ctest, determinism gate (build-asan/),
#      then the log syncer's tests under ThreadSanitizer (build-tsan/).
# Usage: scripts/ci-local.sh [--no-docker] [--no-python] [--no-smoke] [--no-asan]
# --no-docker first checks protoc and the gRPC and Protobuf CMake packages
# (scripts/ci-deps-check.sh) and exits 2 naming the install command if one is missing.
# Honors CMAKE_BUILD_PARALLEL_LEVEL (default 2: daytime quiet mode).
set -euo pipefail
cd "$(dirname "$0")/.."
export CMAKE_BUILD_PARALLEL_LEVEL="${CMAKE_BUILD_PARALLEL_LEVEL:-2}"
docker=1 python=1 smoke=1 asan=1
for a in "$@"; do
  case "$a" in
    --no-docker) docker=0 ;;
    --no-python) python=0 ;;
    --no-smoke) smoke=0 ;;
    --no-asan) asan=0 ;;
    *) echo "unknown arg $a" >&2; exit 2 ;;
  esac
done
# Without Docker the gRPC build runs on this machine: check its dependencies before
# building anything (exit 2 with the command to use instead; scripts/ci-deps-check.sh).
if [ "$docker" = 0 ]; then
  scripts/ci-deps-check.sh || exit $?
fi

# logged NAME CMD...: the whole output goes to /tmp/ci-local-NAME.log, never through a pipe
# (a `| tail` hid which test failed and how). On success print the summary line;
# on failure print every line that is not a passing test (ctest --output-on-failure
# puts each failing test's output there), say where the log is, and return CMD's rc.
logged() {
  local log="/tmp/ci-local-$1.log" rc=0
  shift
  "$@" >"$log" 2>&1 || rc=$?
  if [ "$rc" = 0 ]; then
    grep -m1 '% tests passed' "$log" || tail -1 "$log"
    return 0
  fi
  grep -v -E '^ *[0-9]+/[0-9]+ Test +#[0-9]+: .* Passed ' "$log" || true
  echo "FAILED (rc=$rc): $*; whole log: $log"
  return "$rc"
}

if [ "$docker" = 1 ]; then
  echo "== Linux GCC build with tests, -Werror (Docker build stage)"
  docker build --target build \
    --build-arg EXCHANGE_WERROR=ON --build-arg EXCHANGE_BUILD_TESTS=ON \
    --build-arg JOBS="$CMAKE_BUILD_PARALLEL_LEVEL" \
    -t exchange-engine:ci-build . >/tmp/ci-local-docker.log 2>&1 || {
      tail -40 /tmp/ci-local-docker.log; echo "Linux build FAILED"; exit 1; }
  echo "== Linux ctest"
  logged linux-ctest docker run --rm exchange-engine:ci-build ctest --test-dir build --output-on-failure -j"$CMAKE_BUILD_PARALLEL_LEVEL"
  echo "== Linux gRPC Python suites (grpc-build job's pytest list + compete smoke, in Docker)"
  docker build --target pytest \
    --build-arg EXCHANGE_WERROR=ON --build-arg EXCHANGE_BUILD_TESTS=ON \
    --build-arg JOBS="$CMAKE_BUILD_PARALLEL_LEVEL" \
    -t exchange-engine:ci-pytest . >>/tmp/ci-local-docker.log 2>&1 || {
      tail -40 /tmp/ci-local-docker.log; echo "Linux pytest image FAILED"; exit 1; }
  # the same list CI runs, read from the workflow so the two cannot drift apart
  suites=$(sed -n 's/^ *uv run pytest -q \(-rs \)\{0,1\}\(--basetemp="[^"]*" \)\{0,1\}\(tests\/test_fix_cert\.py .*\)$/\3/p' .github/workflows/ci.yml)
  [ -n "$suites" ] || { echo "grpc-build pytest list not found in ci.yml"; exit 1; }
  docker run --rm -e EXCHANGE_BUILD=/src/build -e SUITES="$suites" exchange-engine:ci-pytest bash -c '
    set -euo pipefail
    echo "gRPC $(dpkg-query -W -f="\${Version}" "libgrpc++1.51t64") on $(. /etc/os-release; echo "$PRETTY_NAME")"
    cd /src/tools
    # shellcheck disable=SC2086
    uv run --frozen pytest -q -rfE -p no:cacheprovider $SUITES >/tmp/py.log 2>&1 || { tail -60 /tmp/py.log; exit 1; }
    tail -1 /tmp/py.log
    cd /src/sdk/python
    uv run --frozen compete --build /src/build --shards 2 --symbols 4 --bots 6 --seconds 5 --out /tmp/compete.json >/tmp/compete.log 2>&1 \
      || { tail -40 /tmp/compete.log; exit 1; }
    python3 -c "import json; d=json.load(open(\"/tmp/compete.json\")); assert d[\"logs_replayed_identically\"] and not d[\"md_dropped\"] and d[\"trades\"] > 0 and not d[\"self_report_mismatches\"] and not d[\"fill_mismatches\"] and d[\"drop_copy_ready\"] and d[\"drop_copy_drained\"], d; print(\"compete ok (Linux)\")"
  '
  echo "== runtime image"
  docker build -q -t exchange-engine:ci . >/dev/null
fi

echo "== local Release build + ctest"
cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_GRPC=ON >/dev/null
cmake --build build 2>&1 | grep -E "error|warning" && { echo "local build has warnings/errors"; exit 1; } || true
logged ctest ctest --test-dir build --output-on-failure -j"$CMAKE_BUILD_PARALLEL_LEVEL"
gate() {  # determinism gate: byte-identical event log vs the committed hash
  local want; want=$(cat fixtures/flow_20k.events.sha256)
  for book in "$@"; do
    "$BUILD"/src/replay/replay fixtures/flow_20k.bin --book "$book" --out "$tmp/events_$book.bin" >/dev/null
    echo "$want  $tmp/events_$book.bin" | shasum -a 256 -c - >/dev/null
  done
  echo "determinism gate ok ($*)"
}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
BUILD=build gate fast map
./build/tests/raft_zone_study --failures 50 --json "$tmp/zones.json" >/dev/null && echo "zone study ok"

# pytest with failing tests named: -rfE gives one FAILED/ERROR line per test in
# the short summary, printed whole on failure; on success only the last line.
pytest_named() {
  local log="$tmp/pytest-$1.log"
  if uv run pytest -q -rfE >"$log" 2>&1; then
    tail -1 "$log"
  else
    if grep -q 'short test summary info' "$log"; then
      sed -n '/short test summary info/,$p' "$log"
    else
      tail -40 "$log"
    fi
    return 1
  fi
}
if [ "$python" = 1 ]; then
  echo "== python: tools and sdk (ruff + pytest)"
  (cd tools && uv run ruff check . && uv run ruff format --check . && logged readme-check uv run readme-check && pytest_named tools)
  (cd sdk/python && uv run ruff check . && uv run ruff format --check . && pytest_named sdk)
fi
if [ "$smoke" = 1 ]; then
  echo "== grpc smokes: end-to-end log determinism, competition, chaos"
  mkdir -p "$tmp/shard0"
  ./build/src/server/exchange_server --port 50951 --shards 1 --symbols 2 --log-dir "$tmp/shard0" 2>/dev/null &
  srv=$!
  sleep 1
  ./build/src/server/loadgen --targets 127.0.0.1:50951 --input fixtures/flow_20k.bin --rate 20000 --json "$tmp/lg.json" >/dev/null
  kill -TERM "$srv"; wait "$srv" || true
  ./build/src/replay/replay "$tmp/shard0/input.bin" --symbols 2 --out "$tmp/replayed.bin" >/dev/null
  cmp "$tmp/shard0/events.bin" "$tmp/replayed.bin"
  echo "event log reproduced by replay"
  mkdir -p "$tmp/mdf"
  ./build/src/server/exchange_server --port 50971 --shards 1 --symbols 4 --log-dir "$tmp/mdf" 2>/dev/null &
  srv=$!
  sleep 1
  ./build/src/server/md_fanout --target 127.0.0.1:50971 --subscribers 50 --channels 5 --rate 500 --seconds 3 --json "$tmp/mdf.json" >/dev/null
  kill -TERM "$srv"; wait "$srv" || true
  echo "md fan-out ok"
  (cd sdk/python \
    && uv run compete --build ../../build --shards 2 --symbols 4 --bots 6 --seconds 5 --out "$tmp/compete.json" >/dev/null \
    && python3 -c "import json,sys; d=json.load(open(sys.argv[1])); assert d['logs_replayed_identically'] and not d['md_dropped'] and d['trades'] > 0 and not d['self_report_mismatches'] and not d['fill_mismatches'] and d['drop_copy_ready'] and d['drop_copy_drained'], d; print('compete ok')" "$tmp/compete.json" \
    && uv run compete-week --build ../../build --shards 2 --symbols 4 --bots 12 --days 1 --day-messages 20000 --day-seconds 90 --target 20000 --out "$tmp/cw.json" >/dev/null \
    && uv run compete-week --build ../../build --shards 2 --symbols 4 --bots 12 --days 1 --day-messages 20000 --day-seconds 90 --target 20000 --host-impl cpp --out "$tmp/cw-cpp.json" >/dev/null \
    && echo "compete-week ok (python and cpp hosts)" \
    && uv run chaos --build ../../build --kills 3 --seconds-between 0.5 --restart-after 0.3 --raft-files v1 --out "$tmp/chaos.json" >/dev/null \
    && python3 -c "import json,sys; c=json.load(open(sys.argv[1]))['check']; assert c['lost_acknowledged'] == 0 and c['duplicate_accepts'] == 0 and c['logs_replay_identically'], c; print('chaos ok')" "$tmp/chaos.json" \
    && uv run chaos --build ../../build --kills 3 --seconds-between 0.5 --restart-after 0.3 --client binary --seed 1 --faults mixed --raft-files v2 --out "$tmp/chaos-bin.json" >/dev/null \
    && python3 -c "import json,sys; d=json.load(open(sys.argv[1])); c=d['check']; assert c['lost_acknowledged'] == 0 and c['duplicate_accepts'] == 0 and c['logs_replay_identically'] and d['binary_client']['acked_new'] > 0, c; print('binary chaos ok')" "$tmp/chaos-bin.json")
fi

if [ "$asan" = 1 ]; then
  echo "== debug build with ASan+UBSan (build-asan/), ctest, determinism gate"
  cmake -S . -B build-asan -G Ninja -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined -fno-omit-frame-pointer" >/dev/null
  cmake --build build-asan >/dev/null
  logged asan-ctest ctest --test-dir build-asan --output-on-failure -j"$CMAKE_BUILD_PARALLEL_LEVEL"
  BUILD=build-asan gate fast
  echo "== ThreadSanitizer on the log syncer (build-tsan/)"
  cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_FLAGS="-fsanitize=thread -fno-omit-frame-pointer" >/dev/null
  cmake --build build-tsan --target exchange_tests > /tmp/ci-local-tsan-build.log 2>&1 ||
    { tail -40 /tmp/ci-local-tsan-build.log; exit 1; }
  TSAN_OPTIONS=halt_on_error=1 ./build-tsan/tests/exchange_tests \
    --gtest_filter='LogSyncer*:SyncLedger*:FileLogStore*:RaftFilesV2*:MdUdpAsync*' --gtest_brief=1
fi
echo "== all CI equivalents passed"
