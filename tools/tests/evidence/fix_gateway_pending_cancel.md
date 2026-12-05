# Evidence: a late cancel or replace is PendingCancel / PendingReplace, resolved once

Recorded 2026-12-04 ~22:40Z on an Apple Silicon Mac (macOS 27.2.1, 10 cores), through
`~/Projects/bin/guarded` (`taskpolicy -b`). Release build with `EXCHANGE_BUILD_GRPC=ON`.
The 1-minute load average was 4.3 to 6.4 during the runs.

## The problem

A cancel or replace whose Submit hit the gateway's deadline was answered with an
OrderCancelReject (39=8, 102=99), as a timed-out new order was before PR 11. The shard
can still apply it after the deadline. The client then believes its order is live
when it was cancelled, or at its old price and size when it was replaced.

## Before (PR 11's gateway at 09bea2d, this branch's shard)

The shard's test hook delays every Cancel (`EXCHANGE_TEST_SUBMIT_DELAY_CANCELS=1`) and
a Replace whose new quantity is the hook's quantity past the gateway's deadline. The
client is told both were rejected; the shard applied both:

```text
== late cancel
client got 35=9 11=c1 41=o1 150= 39=8 102=99
shard Cancelled events: [(18374967954648334337, 2)]
== late replace
client got 35=9 11=r1 41=o1 150= 39=8 102=99
shard Replaced events: [(18374967954648334337, 18374967954648334338, 101, 7)]
```

The new tests, run against the old gateway with the same hook, 5 of 6 fail (each
expects a pending report first and gets a reject or nothing):

```text
FAILED tests/test_fix_gateway_ambiguous.py::test_a_late_cancel_is_pending_then_cancelled_once
FAILED tests/test_fix_gateway_ambiguous.py::test_a_late_cancel_that_loses_to_a_fill_is_too_late
FAILED tests/test_fix_gateway_ambiguous.py::test_a_late_replace_is_pending_then_replaced_once
FAILED tests/test_fix_gateway_ambiguous.py::test_a_late_replace_that_crosses_reports_its_fill_once_to_both_sides
FAILED tests/test_fix_gateway_ambiguous.py::test_a_late_replace_the_engine_rejects_leaves_the_order_as_it_was
5 failed, 1 passed, 3 deselected in 32.83s
```

## After (this branch, same demo)

PendingCancel then Cancelled; PendingReplace then Replaced. One outcome each, matching
the shard:

```text
== late cancel
client got 35=8 11=c1 41=o1 150=6 39=6 102=
client got 35=8 11=c1 41=o1 150=4 39=4 102=
shard Cancelled events: [(18374967954648334337, 2)]
gateway stats: {..., "ambiguous_cancels": 1, "ambiguous_replaces": 0, "pending_x_resolved": 1, "pending_x_too_late": 0, "pending_x_unresolved": 0}
== late replace
client got 35=8 11=r1 41=o1 150=E 39=E 102=
client got 35=8 11=r1 41=o1 150=5 39=0 102=
shard Replaced events: [(18374967954648334337, 18374967954648334338, 101, 7)]
gateway stats: {..., "ambiguous_cancels": 0, "ambiguous_replaces": 1, "pending_x_resolved": 1, "pending_x_too_late": 0, "pending_x_unresolved": 0}
```

The same 6 tests against this branch: `6 passed, 3 deselected in 28.64s`.

## What the tests cover

- A late cancel: PendingCancel, then Cancelled once. A second cancel while it is
  pending gets 102=3 (already pending) with status 6.
- A late cancel that loses to a fill: the fill is reported, then the cancel is
  rejected as too late (39=2, 102=0).
- A late replace: PendingReplace, then Replaced once. A second replace while it is
  pending gets 102=3 with status E, and so does a cancel or replace of the
  replacement; once the replace has resolved, a cancel of the replacement works.
- A late replace that crosses: the taker sees PendingReplace, Replaced, then its fill;
  the maker sees its fill once.
- A late replace the engine rejects: the order stays as it was and is still
  cancellable.
- A cancel or replace of a PendingNew order is refused with 39=A (from PR 11).

## Test file: 3 of 3 runs passed (9 tests each)

```text
9 passed in 40.41s
9 passed in 40.17s
9 passed in 41.10s
```

## Review follow-up: the replacement of a pending replace

The verifier found that while a replace was pending, a cancel or replace of the
replacement's ClOrdID (registered before the shard applies the replace) went to the
shard and, arriving before the late replace, would come back UnknownOrder. Now it is
refused with 102=3 and status E, as for the original order. These refusals, and the 102=3
refusals of a second cancel or replace of a pending order, are counted in the
gateway's `pending_x_refusals` stat (PendingNew refusals stay in `pending_refusals`). The late-replace test
sends both (c0 cancels r1, r3 replaces r1) while r1 is pending and expects both
refused. With that, 3 of 3 runs at load 5 to 7 (10 cores, background QoS):

```text
9 passed in 43.73s
9 passed in 43.29s
9 passed in 51.11s
```

The demo script is not committed. It is the late-cancel and late-replace test bodies
run as a script against either build, through `EXCHANGE_BUILD` pointing at a directory
whose `src/server/` holds this branch's `exchange_server` (with the hook) and the
gateway under test.
