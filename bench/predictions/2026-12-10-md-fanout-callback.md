# Prediction: market data fan-out on the callback API, each update encoded once (written before the run)

Written 2026-12-10, before the Actions run that measures it. The run is the
`fanout` workflow dispatched on branch `claude/md-fanout-shared-bytes` with
`base_ref` = `main` at `44cc668`: one 4-vCPU runner, base and change servers
alternating, 1, 100 and 1,000 subscribers at 10, 100, 300 and 1,000 offered
orders/s, 20 s each, 3 repeats. The result goes in `bench/results/` and is
compared with the numbers here, whichever way it comes out.

## The change

`SubscribeMarketData` ran one thread per stream (sync API). Every update woke
every stream thread on MdLog's one condition variable, and each thread encoded
and wrote its own copy of the same updates. Now it is a raw callback method
(`src/server/md_publisher.h`): 2 sender threads each read MdLog, encode every
entry once, and start the next write of each stream they own; a stream's batch
is the concatenation of encodings it has not had, so the update bytes are not
copied per stream. One write in flight per stream.

## Data

- The last Actions fan-out run (`mdfanout-gha-48103898727-20261208T161833Z.json`,
  its `change` variant, which is the server on main today) at 1,000 subscribers:
  server CPU per delivered update 28.2 to 28.5 µs at 10 orders/s and 20.7 to
  20.9 µs at 100 orders/s (server cores x drive seconds / deliveries); the
  server took 0.43 cores at 10 orders/s and 3.1 of the runner's 4 at 100, the
  client 0.12 and 0.7 to 0.8. p99: 14.2 to 14.7 ms at 10 orders/s, 143 to 738 ms
  at 100, 2.3 to 3.1 s at 300, 14.5 to 15.0 s at 1,000 (the runner saturated
  from 100 orders/s). 100 subscribers: p99 2.36 ms at 10 orders/s, 1.8 to 1.9 at
  100, 1.7 to 1.8 at 300. 1 subscriber: p99 at most 0.62 ms at every rate.
- Local development A/B on this Mac (not a benchmark: macOS, 10 cores, client at
  nice 10 under the CPU gate, 8 s runs, 3 alternating repeats; a single
  subscriber already sees p99 about 10 ms at 10 orders/s here, so these
  latencies say nothing about the 2 ms target). Server CPU at 1,000 subscribers:
  11.5 to 13.0 s with the base against 1.0 to 1.2 s with the change at 10
  orders/s (9.6 to 11.4 times less), 162 to 171 s against 23.8 to 24.3 s at 300
  orders/s (6.7 to 7.2 times less). At 300 orders/s the base's p99 was 10 to 13 s
  (backlog) and the change's 13 to 14 ms. Every run delivered every update.

## Hypothesis

At 1,000 subscribers the server, not the client, is what the runner runs out
of, and most of its 28 µs per delivery is per-stream work the change removes
(waking a thread, encoding, a write of its own). With that gone, the runner
stops saturating at 100 orders/s and the queueing that dominated p99 there
goes. What remains at 10 orders/s is the cost of writing one update to 1,000
streams in one burst, on a machine that also runs the client: that is what the
2 ms target asks for, and it is not removed, only made cheaper.

## Predictions (ratios against the same run's base)

1. **Server CPU per delivered update at 1,000 subscribers falls at least 4
   times** at 10 and at 100 orders/s.
2. **1,000 subscribers at 10 orders/s: p99 between 3 and 10 ms** (base about
   14 ms). The 2 ms target is still missed.
3. **1,000 subscribers at 100 orders/s: p99 under 50 ms** (base 143 to 738 ms),
   with the runner no longer saturated (machine cores under 3 of 4).
4. **100 subscribers at 10 orders/s meets the target** (p99 under 2 ms; base
   2.36 ms), and 100 subscribers still meets it at 100 and 300 orders/s.
5. **No regression for one subscriber**: p99 at most 1.5 times the base's at
   every rate.
6. **Completeness as before**: every subscriber gets every update in every run,
   0 streams dropped, wherever the base had none.
7. At 300 and 1,000 orders/s with 1,000 subscribers the runner is still
   saturated (the client alone takes about 8 µs per delivery); p99 stays above
   the target there, likely in the hundreds of ms or worse.

## What would falsify it

- Server CPU per delivery at 1,000 subscribers falling less than 2 times:
  per-stream work was not most of the cost, and the hypothesis is wrong.
- Any incomplete subscriber or dropped stream where the base had none: a
  correctness bug, which outranks the rest.
- One subscriber's p99 worse than 1.5 times the base's: the callback path
  costs the common case latency.

## Limits known before the run

- One runner, 3 repeats per cell; server, client and order sender share its 4
  vCPUs, so client cost limits what any server can show at high rates.
- 2 sender threads is a default picked without measuring alternatives.
- The 2 ms target is for 1,000 subscribers; one machine holding the server
  and all 1,000 clients is not how a feed would be deployed, and this run does
  not test separate machines.
- Free: public-repo Actions minutes, no spend.

## Outcome (run 48473394482, dispatched 2026-12-10 04:37:51Z)

The prediction was committed at 04:17:59Z and pushed before the dispatch.
Result: `bench/results/mdfanout-gha-48473394482-20261210T043839Z.json` (the
artifact, unchanged). Base `44cc668` (main), change `fc738e0`, one 4-vCPU
runner, 3 alternating repeats. Two predictions missed and one falsifier was
hit; every run was complete.

| prediction | outcome | held |
|---|---|---|
| 1. Server CPU per delivery at 1,000 subscribers falls at least 4 times at 10 and 100 orders/s | fell 3.2 to 4.7 times at 10 orders/s (19.8, 21.8, 17.8 µs to 6.2, 5.4, 3.8 µs, paired by repeat) and 2.9 to 3.9 times at 100 (15.4, 16.6, 14.8 to 5.4, 4.2, 3.9 µs) | no |
| 2. 1,000 subscribers, 10 orders/s: p99 between 3 and 10 ms, target missed | 4.5 to 6.6 ms (base 11.5 to 13.6 ms); missed | yes |
| 3. 1,000 subscribers, 100 orders/s: p99 under 50 ms, machine under 3 of 4 cores | 4.5 to 5.0 ms (base 7.6 to 50.3 ms); 1.0 to 1.4 cores | yes |
| 4. 100 subscribers meets the target at 10, 100 and 300 orders/s | p99 0.82 to 1.38, 0.79 to 1.05 and 0.75 to 0.95 ms | yes, but the base met it too this time (1.44 to 1.70 ms at 10 orders/s, not the 2.36 of the earlier run) |
| 5. One subscriber's p99 at most 1.5 times the base's | up to 2.7 times at 10, 3.1 at 300 and 2.1 at 1,000 orders/s in single repeats; the worst change p99 was 0.88 ms | no: falsifier hit |
| 6. Every subscriber gets every update, 0 dropped | all 72 runs complete, 0 dropped | yes |
| 7. 1,000 subscribers at 300 and 1,000 orders/s: p99 above the target, likely hundreds of ms or worse | 7.9 to 8.9 ms at 300 (base 2.4 to 4.3 s) and 30 to 38 ms at 1,000 (base 9.1 to 45.1 s); above the target | the direction held, the size did not: it was far better than predicted |

What the run shows:

- At 1,000 subscribers the queueing is gone at every rate tried: p99 fell from
  seconds to 7.9 to 8.9 ms at 300 orders/s and to 30 to 38 ms at 1,000, where the
  base fell 9 to 45 s behind. The machine still used 2.8 to 3.6 of its 4 cores
  there, now more of it in the client (1.2 to 1.5 cores) than before.
- The 2 ms target at 1,000 subscribers is still missed at every rate, by 2.2 to 3.3
  times at 10 and 100 orders/s. No offered rate met it, with either server.
- 100 subscribers now meet the target at all four rates; the base missed it at
  1,000 orders/s (16.8 ms in one repeat).
- One subscriber got slower. Its server CPU per delivery rose 8 to 48% at 100,
  300 and 1,000 orders/s (45.3 to 64.0 µs at 1,000 orders/s, for example), and
  its p99 rose in most cells, though never past 0.88 ms. The likely cause is in
  the design: each of the 2 senders encodes every entry, so with a single stream
  the server encodes everything twice where the base encoded it once; and every
  append wakes both senders. Not measured separately.

Why prediction 1 missed: the base used 15 to 22 µs per delivery this time, not
the 28 µs of the earlier run, while the change landed at 3.8 to 6.2 µs, so the
ratio came out under 4 in 4 of the 6 paired repeats. The Mac's 9.6 to 11.4
times was total server CPU on a different machine and did not carry over.

Next: one encoder shared by the senders (or one sender at low stream counts),
measured with the same A/B, to remove the single-subscriber cost.

## Later note (2026-12-10, run 48492233500)

The 30 to 38 ms at 1,000 subscribers and 1,000 orders/s above holds only on a
runner that keeps the offered rate. In the next A/B, on an AMD EPYC 7763
runner, the same server (`0c9a6a3`, the same code as `fc738e0`) let the order
sender reach only 608 to 637 orders/s in that cell, and p99, counted from the
intended send time, was the backlog: 11.3 to 12.3 s, in every repeat. The
other cells were also slower there (p99 9.4 to 10.0 ms at 10 orders/s against
4.5 to 6.6 ms here). Details: `bench/predictions/2026-12-10-md-fanout-encode-once.md`.
