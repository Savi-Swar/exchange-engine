# Known flaky tests

Every intermittent test failure seen locally or on CI, with how often it was seen,
what was done, and whether it is open. A failure is never fixed by raising a bound;
each one is counted (a stress run) before and after any change. Add a row when a
failure is not reproduced on rerun.

| Test | Seen | Count | Cause | Status |
|---|---|---|---|---|
| `tools/tests/test_fix_gateway_fill_order.py::test_fill_on_a_resting_order_is_reported_before_our_cancel_of_it` | Verifier's full grpc-build suite in the Linux image, machine load 5 to 6, while checking #28 (2026-12-06). Message not captured. | 1 of 4 full-suite runs; 6 of 6 alone; 70 of 70 in the next 3 full runs | Unknown; looks load-sensitive | Open. Stress run on Actions: branch `claude/stress-fill-order`, 100 runs of the file, half under 4 busy loops |
| `tools/tests/test_replication.py::test_replicated_shard_survives_leader_kill` | Local ci-local runs, background QoS | 2 of 20 single-test runs before #24 (verifier, under `guarded`) | The test's channels waited out gRPC's default reconnect backoff (up to 13.7 s) after the replica was back | Fixed in #24 (capped backoff on the test channels) |
| `tools/tests/test_replication.py::test_snapshots_compact_install_and_restore` | Verifier, once | 0 of 100 on Actions (run 47600487883) | Same gRPC backoff as above | Fixed in #24 |
| grpc-build compete smoke: `logs_replayed_identically` false, 827 bot rejects | CI run 47574195996 on #13 | Once; 6 of 6 identical locally | Suspected port race in `compete.free_port()` (bind, close, rebind) | Open |
| `tools/tests/test_fix_gateway_ambiguous.py::test_an_order_on_time_is_not_pending` | Verifier, 3 runs at load 5 to 7, background QoS | 1 of 3: `wait_port` timed out (10 s) before the gateway listened | Gateway startup slower than 10 s under that load | Open, left as is (`fix_gateway_ambiguous.md`) |
