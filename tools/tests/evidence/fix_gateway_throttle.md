# Evidence: tests/test_fix_gateway_throttle.py

Recorded 2026-12-04 ~20:40Z on an Apple Silicon Mac, macOS 27.2.1, 10 cores, through
`scripts/lock-gate.sh` (`taskpolicy -b`), Release, `EXCHANGE_BUILD_GRPC=ON`. Another
session's 12-bot competition smoke ran beside some of these runs; 1-min load
averages after each run are given.

Scenario: four flooding sessions, each its own process, send 5,000 NewOrderSingles
as fast as the socket takes them; the gateway runs with `--max-msg-rate 200
--msg-burst 50`. A quiet session sends 40 resting orders, one every 20 ms, first
alone and then beside the flooders, and times each to its ExecutionReport.

## Throttle off (same test, gateway started with `--max-msg-rate 0`): 1 failed

Every flooder order reaches the shard and the quiet session waits behind them.
Load after the run 4.56.

```text
quiet session median 1.59 ms alone, 38.21 ms beside 4 flooders (max 75.19 ms)
E           AssertionError: {'ers': 5000, 'rejects': 0, 'seconds': 6.632090375002008, 'bad': []}
```

## Throttle on: 3 of 3 passed (with the slow-consumer test and the fairness test)

Load after the runs: 4.76, 7.30, 9.17.

```text
quiet session median 1.57 ms alone, 1.59 ms beside 4 flooders (max 4.60 ms); throttle_rejects 19406; 3 passed in 17.45s
quiet session median 1.60 ms alone, 1.58 ms beside 4 flooders (max 243.18 ms); throttle_rejects 17752; 3 passed in 19.76s
quiet session median 1.66 ms alone, 4.90 ms beside 4 flooders (max 561.35 ms); throttle_rejects 16702; 3 passed in 23.24s
```

The max varies a lot between runs on this loaded machine, so the test asserts on
the median (within 10 ms of the median alone), not the max.
The flooders each got roughly the burst plus 200/s accepted and the rest
rejected with 35=j, 380=0, 58="throttle limit exceeded", 372=D.

## Slow consumer

`test_a_session_that_never_reads_is_disconnected` sends 50,000 orders (about 12 MB
of replies) without reading, with `--max-out-bytes 65536`: the gateway closes the
session, a second session is served afterwards, and the exit stats report
`slow_consumer_closes: 1`. Passed in all three runs above. Before this change
the reply buffer had no cap (read from the code; not measured).
