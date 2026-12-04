# Evidence: tests/test_fix_gateway_throttle.py

Recorded 2026-12-04 20:14Z to 20:17Z on an Apple Silicon Mac (macOS 27.2.1, 10 cores)
through `scripts/lock-gate.sh` (`taskpolicy -b`). Release build with `EXCHANGE_BUILD_GRPC=ON`,
built from the working tree committed as the "separate cancel bucket" commit on this
branch. Runs alternated on/off, each started only at a 1-min load average below 5.5.
The load after each run is in its JSON file and was 3.2 to 4.1.

The raw data is in `throttle/*.json`: every per-order latency of the quiet session alone
and beside the flooders, each flooder's accepted and rejected counts, and the gateway's
exit stats. To reproduce:

```bash
cd tools && FIX_THROTTLE_JSON=$PWD/tests/evidence/throttle uv run pytest -q -s tests/test_fix_gateway_throttle.py -k flooding
cd tools && FIX_THROTTLE_OFF=1 FIX_THROTTLE_JSON=$PWD/tests/evidence/throttle uv run pytest -q -s tests/test_fix_gateway_throttle.py -k flooding   # fails, as it should
```

## Scenario

- Four flooding sessions, each in its own process, send 5,000 NewOrderSingles as fast as the socket takes them.
- The gateway has an order bucket of 200/s with a burst of 50, or `--max-msg-rate 0` for "off".
- A quiet session sends 40 resting orders, one every 20 ms, first alone and then beside the flooders. Each order is timed from send to its ExecutionReport.

## Results (3 runs each way)

| run (JSON) | throttle | quiet median alone | quiet median beside flooders | quiet max beside | flooder orders accepted (of 20,000) | throttle rejects |
|---|---|---|---|---|---|---|
| throttle-on-20261204T201447Z | on | 1.75 ms | 1.74 ms | 219.5 ms | 1,127 | 18,873 |
| throttle-on-20261204T201531Z | on | 1.60 ms | 1.52 ms | 5.3 ms | 578 | 19,422 |
| throttle-on-20261204T201615Z | on | 1.61 ms | 1.56 ms | 4.4 ms | 597 | 19,403 |
| throttle-off-20261204T201509Z | off | 1.74 ms | 14.44 ms | 67.2 ms | 20,000 | 0 |
| throttle-off-20261204T201553Z | off | 1.56 ms | 23.08 ms | 74.4 ms | 20,000 | 0 |
| throttle-off-20261204T201637Z | off | 1.51 ms | 22.11 ms | 69.4 ms | 20,000 | 0 |

- **Throttle off:** all three runs fail the test, because every flooder order is accepted (the assertion on accepted orders). The quiet session's median beside the flooders is 14 to 23 ms. An earlier off run on the same machine, before the JSON dump existed, measured 38.2 ms, so the size of that slowdown varies from run to run.
- **Throttle on:** the quiet session's median beside the flooders equals its median alone, within 0.1 ms. The test asserts on the median (within 10 ms of alone), not on the max. The 219.5 ms max in the first on-run is one order among 40.
- **What a throttled flooder gets:** 35=j, 380=0, 58="throttle limit exceeded", 372=D and 379=its ClOrdID, and the message never reaches the shard. The gateway's `throttle_rejects` equals the sum of the flooders' rejects in every on-run.

## Other tests in the file (all passed in the same session; 11 tests)

- **`test_a_session_that_never_reads_is_disconnected`:** sends 50,000 orders (about 12 MB of replies) without reading, with `--max-out-bytes 65536`. The gateway closes the session, still serves a second one, and reports `slow_consumer_closes: 1`. Before this change the reply buffer had no cap (from reading the code, not measured).
- **`test_a_throttled_session_can_still_cancel`:** uses the order burst (5) on resting orders. The next 10 orders get 35=j. Three cancels still go through (ExecType 4) on their own bucket (`--cancel-burst 3`), and the fourth gets 35=j with 372=F.
- **`test_a_bad_limit_refuses_to_start`, 8 cases:** `abc`, `1000x`, empty, `-1`, `nan`, `inf`, a 0 burst, and `16M` for `--max-out-bytes`. Each one exits with status 2, and the error names the flag. Before this change `atof("abc")` read as 0 and turned the throttle off.
