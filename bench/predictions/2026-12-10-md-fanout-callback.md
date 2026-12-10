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
