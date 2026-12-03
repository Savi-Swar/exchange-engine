#!/usr/bin/env bash
# Run the CI jobs' equivalents locally before pushing to main.
#   1. build-test on Linux GCC with -Werror inside Docker (the compiler CI uses;
#      macOS/Clang passing locally says nothing about GCC's warnings).
#   2. The runtime image build (the grpc-build job's last step).
#   3. The local Release build's full ctest and the Python suites.
# Usage: scripts/ci-local.sh [--no-docker] [--no-python]
# Honors CMAKE_BUILD_PARALLEL_LEVEL (default 2: daytime quiet mode).
set -euo pipefail
cd "$(dirname "$0")/.."
export CMAKE_BUILD_PARALLEL_LEVEL="${CMAKE_BUILD_PARALLEL_LEVEL:-2}"
docker=1 python=1
for a in "$@"; do
  case "$a" in
    --no-docker) docker=0 ;;
    --no-python) python=0 ;;
    *) echo "unknown arg $a" >&2; exit 2 ;;
  esac
done

if [ "$docker" = 1 ]; then
  echo "== Linux GCC build with tests, -Werror (Docker build stage)"
  docker build --target build \
    --build-arg EXCHANGE_WERROR=ON --build-arg EXCHANGE_BUILD_TESTS=ON \
    --build-arg JOBS="$CMAKE_BUILD_PARALLEL_LEVEL" \
    -t exchange-engine:ci-build . >/tmp/ci-local-docker.log 2>&1 || {
      tail -40 /tmp/ci-local-docker.log; echo "Linux build FAILED"; exit 1; }
  echo "== Linux ctest"
  docker run --rm exchange-engine:ci-build ctest --test-dir build --output-on-failure -j"$CMAKE_BUILD_PARALLEL_LEVEL" | tail -3
  echo "== runtime image"
  docker build -q -t exchange-engine:ci . >/dev/null
fi

echo "== local Release build + ctest"
cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_GRPC=ON >/dev/null
cmake --build build 2>&1 | grep -E "error|warning" && { echo "local build has warnings/errors"; exit 1; } || true
ctest --test-dir build -j"$CMAKE_BUILD_PARALLEL_LEVEL" 2>&1 | tail -1

if [ "$python" = 1 ]; then
  echo "== python: tools and sdk (ruff + pytest)"
  (cd tools && uv run ruff check . && uv run ruff format --check . && uv run pytest -q 2>&1 | tail -1)
  (cd sdk/python && uv run ruff check . && uv run ruff format --check . && uv run pytest -q 2>&1 | tail -1)
fi
echo "== all CI equivalents passed"
