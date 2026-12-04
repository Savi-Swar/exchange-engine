# Evidence: a late order is PendingNew, resolved once, never a reject

Recorded 2026-12-04 ~21:00Z on an Apple Silicon Mac (macOS 27.2.1, 10 cores), through
`scripts/lock-gate.sh` (`taskpolicy -b`). Release build with `EXCHANGE_BUILD_GRPC=ON`.
The 1-minute load average after each run was 3.0 to 3.3.

## Found by

The 100- and 200-bot ladder days (Actions run 47416057004) logged FIX bots whose own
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

The demo script is not committed. It is the first test case run as a script against
either build: `EXCHANGE_BUILD` pointing at a directory whose `src/server/` holds this
branch's `exchange_server`, which has the delay hook, and the gateway under test.
