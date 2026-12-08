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

## Addendum after the baseline run, before the before/after run

Written 2026-12-08 after `fanout` run 48081522418 (base server, commit
`4ac4c2a`) and before any run of the change. What the baseline showed that the
text above did not predict:

- **100 subscribers already misses, by seconds:** p99 12.3 to 12.9 s, complete.
  The order sender's round trip was 1.6 ms at p50 (above the 1 ms gap
  between orders), so 20 s of orders took 33 s to send and the backlog
  is most of the latency. The prediction above said 100 would be under 1 ms. That is
  falsified.
- **The subscriber process is a bottleneck of its own:** at 100 subscribers it
  used about 0.95 core (max 1.0) for about 2M received batches, about 15 µs of
  CPU per batch, and the order sender shares that process. The server used about
  2.5 cores for those 2M stream writes, about 40 µs per write including the
  per-stream thread handoffs (inferred: server CPU divided by writes).
- **1,000 subscribers:** 3.99 of 4 cores busy, 2,387 of 3,000 subscriber
  streams dropped, p99 56 to 129 s, as predicted in direction.

Revised expectation for the change (same runner, base and change alternating):

- Steady-state per-message cost is unchanged when a stream keeps up, so any
  gain comes from (a) less work under the engine lock per order and (b)
  coalescing: a stream that wakes late writes several orders' updates in one
  message, so both the server's writes and the client's reads per update fall
  exactly when the machine is overloaded.
- 1,000 subscribers, change: fewer streams dropped than base (prediction: at
  most a third of base's), and p99 at least 2x lower than base on the same
  runner. Still far above 2 ms: at 1,000 orders/s every order must reach
  every subscriber, about 1M stream messages per second with no coalescing,
  which at the measured ~40 µs server and ~15 µs client per message is tens of
  cores. Under 2 ms is not expected on a 4-vCPU runner holding both sides.
- 100 subscribers, change: p99 lower than base, but still seconds if the order
  sender keeps falling behind.
- 1 subscriber (control, new in this run): the order path with almost no
  fan-out. Prediction: order round trip p50 well under 1 ms and p99 under 2 ms
  for both variants. If it is not, the runner cannot sustain 1,000 synchronous
  orders/s at all, and that is the first limit.

## Rate ladder (added before the ladder run)

Written 2026-12-08, before any ladder run. Rows: offered 10, 100, 300 and
1,000 orders/s x subscribers 1, 100 and 1,000, base and change alternating on one
runner, 3 repeats. A row meets the target only if every repeat delivers every
update, drops no stream and has p99 under 2 ms.

Model: one order makes N stream messages, and the last subscriber has its update
only after all N have been written and read. The burst costs about N x (server
+ client CPU per message) / the cores left free. Per message the baseline
implies about 40 µs server + 15 µs client under saturation (inferred).
Unloaded it is probably 20 to 30 µs in total. Throughput needs rate x N messages/s
to fit on 4 vCPU: at ~55 µs, about 70k messages/s.

| subscribers | orders/s | messages/s | base p99 (predicted) | change p99 (predicted) | meets 2 ms |
|---:|---:|---:|---|---|---|
| 1 | all | rate | under 1 ms | under 1 ms | yes at 10..300; 1,000 only if the order path alone keeps up |
| 100 | 10 | 1k | 0.5 to 2 ms | 0.5 to 2 ms | likely yes, both |
| 100 | 100 | 10k | 1 to 3 ms | 1 to 3 ms | borderline, either way |
| 100 | 300 | 30k | 2 to 20 ms | 2 to 10 ms | no, both |
| 100 | 1,000 | 100k | seconds (measured: 12 s) | below base, still above 2 ms | no |
| 1,000 | 10 | 10k | 5 to 20 ms | 5 to 20 ms (within ~2 ms of base) | no, both |
| 1,000 | 100 | 100k | seconds, streams may drop | 10 ms to 1 s, complete | no, both |
| 1,000 | 300 | 300k | seconds, streams dropped | 100 ms to seconds | no |
| 1,000 | 1,000 | 1M | 56 to 129 s, drops (measured) | lower, still seconds | no |

Headline prediction: **no offered rate meets the target at 1,000 subscribers for
either variant.** Even 10 orders/s costs one 1,000-message burst per order, and
that burst alone takes about 5 to 15 ms on this runner. The change's effect
should show only where the runner is overloaded (100 orders/s and up at 1,000
subscribers): fewer drops, lower p99. At 10 orders/s the two should be within
noise. Falsified if any 1,000-subscriber row meets 2 ms, or if the change is
worse than base in any overloaded row.

## Outcome (written after `fanout-ab` run 48103898727; everything above is unchanged)

Base `ba956a7`, change `57254fb`, one 4-vCPU runner, 3 repeats per row, base and
change back to back in every cell. Result:
`bench/results/mdfanout-gha-48103898727-20261208T161833Z.json`.

Original prediction (before any run):

- 100 subscribers at 1,000 orders/s under 1 ms: **refuted** (base p99 11.8 to 12.9 s,
  change 7.5 s; the order sender's backlog, already refuted by the baseline).
- 1,000 subscribers at 1,000 orders/s, base far above 2 ms: **held** (43 to 133 s,
  2,362 streams dropped).
- Change: order round trip p99 below 1 ms at 1,000 subscribers: **refuted** (11.5 to
  13.1 ms at 1,000 orders/s, 14.2 to 15.2 ms at 10). Removing the per-subscriber
  copies under the engine lock was not enough: the Submit response still waits behind
  the 1,000 stream wake-ups and writes on 4 vCPU (inferred from the round trip
  tracking the fan-out p99, not measured per step).
- Change p99 at least 2x lower than base at 1,000 subscribers: **held** at 100, 300
  and 1,000 orders/s (base's best repeat over change's worst: 3.8x, 9.7x and 2.9x); at
  10 orders/s it is 1.4x (19.9 to 21.0 ms vs 14.2 to 14.7 ms).
- Under 2 ms not expected on a saturated runner: **held**.

Addendum (after the baseline):

- 1,000 subscribers, change drops at most a third of base's streams: **held** (0 vs
  2,362 at 1,000 orders/s).
- 100 subscribers at 1,000 orders/s, change lower but still seconds: **held** (7.5 s vs
  11.8 to 12.9 s).
- 1-subscriber control, round trip p50 well under 1 ms and p99 under 2 ms: **held**
  (p50 0.16 to 0.44 ms, p99 at most 0.56 ms; the sender keeps every offered rate).

Rate ladder:

| subscribers | orders/s | predicted | measured p99 base / change | verdict |
|---:|---:|---|---|---|
| 1 | all | meets, under 1 ms | at most 0.59 / 0.62 ms | held |
| 100 | 10 | 0.5 to 2 ms, likely meets | 2.6 to 2.9 / 2.4 ms, neither meets | refuted |
| 100 | 100 | 1 to 3 ms, borderline | 2.1 / 1.8 to 1.9 ms (change meets) | held |
| 100 | 300 | 2 to 20 / 2 to 10 ms, neither meets | 1.97 / 1.7 to 1.8 ms, both meet | refuted |
| 100 | 1,000 | seconds / lower | 11.8 to 12.9 s / 7.5 s | held |
| 1,000 | 10 | 5 to 20 ms, within ~2 ms of each other | 19.9 to 21.0 / 14.2 to 14.7 ms | miss held; "within noise" refuted |
| 1,000 | 100 | seconds, may drop / 10 ms to 1 s | 2.8 to 12.3 s, no drops / 143 to 738 ms | held |
| 1,000 | 300 | seconds, dropped / 100 ms to seconds | 30 to 77 s, 0 dropped but incomplete / 2.3 to 3.1 s | base "dropped" refuted (updates undelivered, not dropped); change held |
| 1,000 | 1,000 | measured / lower, still seconds | 43 to 133 s / 14.5 to 15.0 s | held |

Headline, no offered rate meets the target at 1,000 subscribers with either server:
**held**. "The change matters only where the runner is overloaded": **refuted** at 10
orders/s, where its p99 is lower in every repeat (its p50 is about 1 ms higher). Not
falsified: the change is better than base in every overloaded row. Low rates at 100
subscribers were slower than predicted and slower than 100 to 300 orders/s (round
trip p50 2.0 ms at 10/s vs 1.5 ms at 300/s); idle-wake cost is a guess, not measured.
