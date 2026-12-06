# Evidence: a late order is PendingNew, resolved once, never a reject

Recorded 2026-12-04 ~21:00Z on an Apple Silicon Mac (macOS 27.2.1, 10 cores), through
`scripts/lock-gate.sh` (`taskpolicy -b`). Release build with `EXCHANGE_BUILD_GRPC=ON`.
The 1-minute load average after each run was 3.0 to 3.3.

## Found by

The ladder days that requested 100 and 200 bots (Actions run 47416057004; the
200 rung ran 169, capped by memory) logged FIX bots whose own
counts fell short of the shard log by 5 to 8 accepted orders. The gateway's stderr had
`Submit to shard 0 failed: Deadline Exceeded` for each. The shard had applied those
orders after the gateway's 2 s deadline, and the gateway had told the client they were
rejected.

## Before (old gateway, fixed 2 s deadline; the shard applies a qty-7 order 2.6 s late)

The client is told the order was rejected and re-sends it with a new quantity. The
shard then holds two live orders, and the client knows of one:

```text
client got ER 150=8 39=8 58=shard unavailable
shard Accepted events: [(18374967954648334337, 7), (18374967954648334338, 1)]
gateway stats: {"sessions_total": 2, "orders": 2, "exec_reports": 2, "cancel_rejects": 0, "rpc_errors": 1, "drop_copy_fills": 0, "drop_copy_reconnects": 0, "drop_copy_sync_timeouts": 0, "throttle_rejects": 0, "slow_consumer_closes": 0}
```

The test file, run against the old gateway with the same delay and deadline, fails both
late-order cases. The first expects PendingNew and gets a reject (`OrderID=NONE`). The
second sees no report within its window.

```text
E           ValueError: invalid literal for int() with base 10: b'NONE'
>       assert got == [("8", "A", "A"), ("8", "0", "0"), ("8", "F", "1")], got
E       AssertionError: []
E       assert [] == [('8', 'A', '...8', 'F', '1')]
E
E         Right contains 3 more items, first extra item: ('8', 'A', 'A')
E         Use -v to get more diff
2 failed, 1 deselected in 10.26s
```

## After (this branch, same demo)

PendingNew, then New. The re-send is rejected as a duplicate ClOrdID (the third
ExecutionReport), and the shard holds one order:

```text
client got ER 150=A 39=A 58=shard did not answer in time; outcome follows
client got ER 150=0 39=0 58=
shard Accepted events: [(18374967954648334337, 7)]
gateway stats: {"sessions_total": 2, "orders": 1, "exec_reports": 3, "cancel_rejects": 0, "rpc_errors": 1, "drop_copy_fills": 0, "drop_copy_reconnects": 0, "drop_copy_sync_timeouts": 0, "throttle_rejects": 0, "slow_consumer_closes": 0, "ambiguous_submits": 1, "pending_resolved": 1, "pending_unresolved": 0, "pending_dropped": 0}
```

## Test: 3 of 3 runs passed (3 tests each)

```text
3 passed in 12.49s
3 passed in 14.29s
3 passed in 13.89s
```

## A cancel or replace of a PendingNew order is refused (review follow-up)

The verifier found that a cancel sent while the order was still PendingNew was answered
as if the order were filled (39=2), and the order then went live. Now the gateway
answers OrderCancelReject 39=A 102=99 "order is pending new; retry after its outcome"
for both a cancel (434=1) and a replace (434=2), sends nothing to the shard, and the
same cancel after the New report works. The new test checks this, the shard's events
(Accepted, then Cancelled, nothing else) and `pending_refusals == 2`.

With that test the file has 4 tests. 3 of 3 runs passed, at load 4.5 to 5.7 on 10 cores:

```text
4 passed in 17.44s
4 passed in 17.29s
4 passed in 15.97s
```

The verifier's own 3 runs of the file at 755232d (load 5 to 7, background QoS) passed
2 of 3. The failure was the older test `test_an_order_on_time_is_not_pending`:
`RuntimeError: port ... never opened` from `wait_port` (10 s) in `start()`, before
any order was sent. The gateway did not open its listening port within 10 s under
that load. That is a startup-timeout flake of the test harness, not of this change,
and it is left as is here rather than hidden by a longer timeout.

## Cost of the second lock per new order

The drop-copy queue lock is now taken twice per new order: once to watch the id, once
to drain. Measured as the round trip of 3,000 sequential limit orders through one FIX
session to the ExecutionReport (no delay hook firing). The old gateway is PR 7's
build (55d859b): main's gateway at e71a672 plus one stats line every 10 s, with the
same order path and one lock per order. It alternates with this branch's gateway, 3
runs each, against the same server build, on the 10-core dev Mac at load 4.5 to 5.5
under background QoS:

| run | old p50 / p90 / p99 (µs) | new p50 / p90 / p99 (µs) |
|---|---|---|
| 1 | 785.5 / 868.4 / 1,065.7 | 754.5 / 896.1 / 2,204.2 |
| 2 | 640.8 / 878.2 / 5,961.2 | 749.7 / 841.3 / 1,124.7 |
| 3 | 761.8 / 857.9 / 9,840.5 | 752.4 / 849.8 / 7,225.1 |

The run-to-run spread within one build (p50 641 to 786 µs for old, p99 1.1 to 9.8 ms)
is larger than any difference between builds, so the second lock costs less than this
machine can measure. The p99 column is load noise. This is not a quiet-machine
measurement; the claim is only "no visible cost", not a number.

The demo script is not committed. It is the first test case run as a script against
either build: `EXCHANGE_BUILD` pointing at a directory whose `src/server/` holds this
branch's `exchange_server`, which has the delay hook, and the gateway under test.
