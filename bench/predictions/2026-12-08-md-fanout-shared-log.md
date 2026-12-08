# Prediction: market-data fan-out with one shared log (written before any run of the change)

Written 2026-12-08, before the first fan-out measurement on Actions and before
any run of the change. The results (`fanout` workflow, label `fanout-ab`: base and
change alternating on one runner) go to `bench/results/` and are compared
against this, whichever way they come out.

## Setup the numbers will come from

One `ubuntu-latest` runner (4 vCPU), one shard with 4 symbols, `md_fanout` with
100 and 1,000 subscribers over 10 channels in the same process, orders at
1,000/s for 20 s, 3 repeats, latency from an order's intended send time to each
subscriber's receipt of the update it caused. Every subscriber wants every
symbol, so each order reaches every subscriber.

## Where the time goes in the base server (from the code, not measured)

1. **Per-subscriber work under the engine lock.** `publish_md` runs inside
   `apply_locked`, under `mu_`, and for every subscriber takes its mutex, copies
   the update vector into its deque (one allocation) and calls `notify_one` (a
   futex wake, a syscall when the stream thread sleeps, which at 1,000 orders/s
   it almost always does). At 1,000 subscribers that is about 1,000 x (1 to 3 µs)
   = 1 to 3 ms per order with the engine lock held. The next order cannot be
   matched until it finishes, and with a 1 ms gap between orders the order path
   saturates: Submit round trips grow, and since latency is measured from the
   intended send time, the backlog shows up as queueing in every percentile.
2. **One wake-up and one Write per subscriber per order.** The sync API gives
   each stream its own server thread: 1,000 orders/s x 1,000 subscribers = 1M
   thread wake-ups, protobuf conversions and `Write`s per second on 4 vCPU,
   plus the subscriber process reading 1M messages/s on its side.

## The change

`MdLog` (`src/exchange/md_log.h`): `publish_md` appends one immutable entry
(one allocation, one `notify_all`) whatever the number of subscribers, and each
stream thread reads every entry after its cursor in one call and writes them as
one coalesced batch. Slow-subscriber semantics stay the same (more than
`md_queue_max` entries behind ends the stream with the dropped flag), and so
does the restore path (every stream ends and resubscribes). Market data is
still derived outside the matching core, so the shard log is unchanged.

## Expected

- **100 subscribers:** both variants well under 2 ms at p99 (prediction: base
  p99 under 1 ms). The change matters little here: 100 x ~2 µs = 0.2 ms under
  the lock per order.
- **1,000 subscribers, base:** misses the target: p99 above 2 ms, probably by
  a wide margin (tens of ms or more), with server CPU above 1 core on the
  thread holding the engine lock, and order RTT p99 above 1 ms.
- **1,000 subscribers, change:** engine-lock time per order drops from
  milliseconds to microseconds, and order RTT p99 should fall below 1 ms. p99
  fan-out latency should drop by at least 2x against base on the same runner.
  Whether it gets under 2 ms is the open question: the 1M wake-ups and writes per
  second (item 2) remain, and coalescing helps only when a stream is already
  behind. If the machine is saturated (machine cores near 4, with the subscriber
  process using as much as or more than the server), I expect the change to
  stay above 2 ms. Then the limit is the 4-vCPU runner hosting both sides, and
  the result will be reported that way, not tuned away.

Falsified if: base at 1,000 meets the target (then the change is not needed and
is dropped), or the change does not improve p99 by at least 2x on the same runner.
