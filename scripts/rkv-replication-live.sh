#!/usr/bin/env bash
# tools/tests/test_replication.py with every replica's Raft state in an rkv
# cluster (exchange_server --store rkv://..., rkv::RkvLogStore), a fresh
# namespace per test cluster. File-format tests skip themselves ("file backend
# only"). Needs the gRPC build in build/ and RKV_ADDRS (comma-separated client
# addresses, e.g. from storage-engine's .github/actions/rkv-cluster). Prints the
# put latency each replica reported when it was stopped (SIGTERM; a SIGKILLed one
# reports nothing).
set -euo pipefail
cd "$(dirname "$0")/.."
: "${RKV_ADDRS:?RKV_ADDRS is not set}"
bt=${RUNNER_TEMP:-/tmp}/rkv-replication
rm -rf "$bt"
rc=0
(cd tools && uv sync --frozen -q && EXCHANGE_TEST_STORE="rkv://$RKV_ADDRS" \
  uv run pytest -v -rs -p no:cacheprovider --basetemp="$bt" tests/test_replication.py) || rc=$?
echo "== rkv store put latency per stopped replica"
grep -rh "rkv store put latency" "$bt" || echo "(no latency lines)"
exit "$rc"
