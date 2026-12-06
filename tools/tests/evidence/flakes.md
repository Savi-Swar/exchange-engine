# Known flaky tests

Every intermittent test failure seen locally or on CI, with how often it was seen,
what was done, and whether it is open. A failure is never fixed by raising a bound.
A row says "fixed" only with a count after the change; otherwise it says what the
change addressed and that no after count exists. Add a row when a failure is not
reproduced on rerun.

"Background QoS" means the run went through `guarded` (`taskpolicy -b`); macOS then
coalesces timers, which stretches the 5 ms Raft ticks.

| Test | Seen | Count | Cause | Status |
|---|---|---|---|---|
| `tools/tests/test_fix_gateway_fill_order.py::test_fill_on_a_resting_order_is_reported_before_our_cancel_of_it` | Verifier's full grpc-build suite in the Linux image (gRPC 1.51) while checking #28, 2026-12-06. Machine load roughly 5 to 6, not recorded at the failure. Message not captured. | 1 of 7 full-suite runs (4 at #28's fix, 3 with the backup poll forced to 5000 ms); 6 of 6 with the file alone | Unknown. Load-sensitive or an interaction with another suite in the same run | Open. Actions run 47626445374 runs the file alone, 100 times, half under 4 busy loops; a pass there does not rule out a suite interaction |
| `tools/tests/test_replication.py::test_replicated_shard_survives_leader_kill` (failover over the 2.0 s bound) | Verifier, single-test runs, background QoS | 2 of 20 on a46db5c (before #24): 2.45 and 2.57 s. 2 of 20 on #24's head c0d5bfc (one is the next row) and 1 of 8 in an earlier series there: 2.64 s | Background QoS tick coalescing. gRPC's reconnect backoff (up to 13.7 s) explains only the failures of a mutant with the test channels' cap removed | Open. #24 capped the test channels' backoff; that did not change the count under background QoS |
| `tools/tests/test_replication.py::test_replicated_shard_survives_leader_kill` (`assert 2 == 1` at line 285) | Verifier, one of the 20 runs on c0d5bfc, background QoS | 1 of 20 | The replicas' `input.bin` or `events.bin` differed after `wait_converged` saw their commit indexes agree. Unexplained: a test race (logs compared before the last write lands) or a real divergence | Open |
| `tools/tests/test_replication.py::test_snapshots_compact_install_and_restore` | Verifier, once | 1 of 8 on a mutant with the test channels' backoff cap removed. 0 of 100 on Actions (run 47600487883, branch at 08cdb99, which predates #24) | gRPC reconnect backoff on the test channels (the mutant's case) | Mitigated in #24 for the no-cap case; not reproduced on Actions; no count after #24 |
| `tools/tests/test_replication.py::test_snapshot_install_drops_the_replaced_log_segment_by_default` | Verifier, the same no-cap mutant series | 3 of 8 on that mutant | Presumably the same backoff; not checked | Open; no count on unmodified code |
| grpc-build compete smoke: `logs_replayed_identically` false, 827 bot rejects | CI run 47574195996 on #13 | Once; 6 of 6 identical locally | Suspected port race in `compete.free_port()` (bind, close, rebind) | Open |
| `tools/tests/test_fix_gateway_ambiguous.py::test_an_order_on_time_is_not_pending` | Verifier, 3 runs at load 5 to 7, background QoS | 1 of 3: `wait_port` timed out (10 s) before the gateway listened | Gateway startup slower than 10 s under that load | Open, left as is (`fix_gateway_ambiguous.md`) |
