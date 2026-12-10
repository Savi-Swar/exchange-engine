# Prediction: a one-thread completion-queue client for md_fanout (2026-12-10)

Written before any run of the new client on a runner.

## Question

PR 85's trace put the fan-out's last receipt at 1,000 subscribers at 6.7 to 7.0 ms
and estimated that the benchmark client alone takes 1.6 to 1.7 ms of the 4-vCPU
runner per update (6.5 to 7.0 µs marginal per delivery), so the 2 ms target is
marked "not met, rig-limited (estimated)". The suggested free test: a much
cheaper client, one completion-queue thread reading all 1,000 streams on the same
10 channels (`md_fanout --client cq --cq-threads 1`), against the current one
(`--client callback`: the callback API, threads owned by gRPC).

## What the profile says first

`perf record -g` of md_fanout at 1,000 subscribers and 10 orders/s for 30 s
(offload run 48524626170, AMD EPYC 9V45, 4 vCPU, gRPC 1.51.1, protobuf 3.21.12;
2,778 client samples): 2.69 s of client CPU for 450,000 deliveries, 6.0 µs each.
88.6% of the samples are on gRPC's `nexting_thread` (the callback queue's threads).
By object: libgrpc 48%, the rest mostly kernel (TCP receive, futex wakeups) and
absl locks. Our own code is small: protobuf parsing about 3.3% (MessageLite::
ParseFromZeroCopyStream, MarketDataBatch::_InternalParse, ParseContext::
ParseMessage), Subscriber::OnReadDone 1.7%, the callback trampolines about 5%.
The rest is gRPC's per-message path: the filter stack (ClientCallData,
DynamicFilters, LoadBalancedCall, SubchannelCall StartTransportStreamOpBatch),
batch control, the call combiner, and chttp2 reads.

A completion-queue Read goes through the same filter stack and batch machinery
per message; only the callback dispatch (about 5% of samples) differs. So the
cost per delivery should barely move, and one thread reads the 1,000 deliveries
of each update one after another.

## Predictions

Cells: 1,000 subscribers at 10 and 100 orders/s, 10 channels, 20 s, 3 repeats,
variants `callback`, `cq1` (`--client cq --cq-threads 1`) and `cq2`
(`--cq-threads 2`), alternating in every cell, one runner, via
`mdfanout --client-variant`. Client CPU per delivery = client_cpu_s / deliveries.

1. **Not much cheaper.** cq1's client CPU per delivery is within 25% of
   callback's at 1,000 subscribers and 10 orders/s, in every repeat pair.
   Falsified if cq1 is at most 0.6 x callback's in 2 of 3 pairs (that would be
   the "much cheaper" client).
2. **No latency win at one thread.** cq1's p99 at 1,000 subscribers and
   10 orders/s is at least 0.8 x callback's in every repeat pair, and not
   below 2 ms in any repeat. Reason: one thread at about 6 µs per delivery needs
   about 6 ms to read one update for all 1,000 subscribers.
3. **The spread follows the thread.** cq1's first-to-last-subscriber p99
   (skew) is at least 5 ms at 1,000 subscribers and 10 orders/s in every repeat.
4. **Two threads land between.** cq2's skew p99 is below cq1's in at least 2 of
   3 repeats at 10 orders/s.
5. Every run is complete (every subscriber gets every update), all variants.

What would change the README: if P1 is falsified (a client at most 0.6 x the
cost) and the p99 then drops toward 2 ms, the "rig-limited" estimate stands
confirmed; if P1 and P2 hold, the free route does not buy a cheaper client in
gRPC 1.51, and the "rig-limited" status stays an estimate that only a client on
another machine can settle.

## Outcome

Run: offload `48526312120` at `52830d9`, Intel Xeon 6975P-C, 4 vCPU (the same
runner type as the timing study `48491078010`), 1,000 subscribers, 10 channels,
20 s, 3 repeats, the three clients alternating in every cell (ABC, CBA, ABC).
Result: `bench/results/mdfanout-cq-gha-48526312120-20261210T104124Z.json` (the
per-run CPU per delivery fields are derived after the run; see its
`_derived_note`). Every run was complete and kept the offered rate. p99 values
are histogram buckets (about 3 to 6% apart), so small differences are not
resolved.

| rate | client | client CPU µs/delivery | server CPU µs/delivery | p99 ms | skew p99 ms |
|---|---|---|---|---|---|
| 10/s | callback | 6.45 to 6.90 | 6.50 to 6.90 | 6.29 to 6.82 | 6.29 to 7.60 |
| 10/s | cq1 | 4.13 to 4.21 | 5.44 | 7.08 | 6.82 to 7.34 |
| 10/s | cq2 | 5.04 to 5.24 | 5.57 to 5.84 | 5.77 to 6.03 | 5.24 to 5.77 |
| 100/s | callback | 4.53 to 4.95 | 5.26 to 5.78 | 4.98 to 5.24 | 5.24 to 5.51 |
| 100/s | cq1 | 2.20 to 2.28 | 4.25 to 4.38 | 4.06 to 4.19 | 4.19 to 4.46 |
| 100/s | cq2 | 3.21 to 3.44 | 4.37 to 4.50 | 4.06 to 4.19 | 4.19 to 4.46 |

Paired ratios to callback, per repeat (client CPU, p99): cq1 at 10/s (0.63,
1.04), (0.65, 1.13), (0.61, 1.08); cq1 at 100/s (0.49, 0.84), (0.46, 0.80),
(0.45, 0.78); cq2 at 10/s (0.77, 0.85), (0.81, 0.92), (0.76, 0.92).

1. **Missed.** cq1's client CPU per delivery at 10/s is 0.61 to 0.65 x
   callback's, not within 25%. The falsifier (at most 0.6 x in 2 of 3 pairs) was
   not hit, but only just. At 100/s, which P1 did not cover, it is 0.45 to 0.49 x.
   The profile was read wrongly: the kernel samples I counted as transport work
   (futex wakeups, `_raw_spin_unlock_irqrestore`, `finish_task_switch`) are mostly
   the callback API handing every read to another thread; the completion-queue
   thread reads in place.
2. **Held.** cq1's p99 at 10/s is 1.04 to 1.13 x callback's and never below 2 ms.
3. **Held.** cq1's skew p99 at 10/s is 6.8 to 7.3 ms.
4. **Held.** cq2's skew p99 is below cq1's in 3 of 3 repeats at 10/s.
5. **Held.** Every run complete.

Not predicted: the server also spent less CPU per delivery beside the cheaper
client (0.75 to 0.83 x at 100/s, 0.79 to 0.90 x at 10/s; they share 4 cores),
and at 100/s one completion-queue thread lowered p99 by 15.8 to 22.5% (to 4.1 to
4.2 ms), as much as two threads did. At 10/s it raised p99 instead (by 0.26 to
0.79 ms), so the gain below holds at 100/s only.

What it says about the target: at 100/s a client at about half the CPU cost
lowered p99 by about 1 ms (5.0 to 5.2 ms to 4.1 to 4.2 ms). The timing study
gave the clients 1.6 to 1.9 ms of the runner per update at 10/s, so halving
their cost predicts about 0.8 to 0.95 ms; the measured gain is about that (an
inference across rates). The best p99 is still twice the target. In the study's
10/s trace with the callback client, the server's write pass (4.7 to 4.9 ms) was
the largest stage; the cq client and 100/s are not traced, so how the remaining
4.1 ms divides is not measured.

The README rule written before the run had two branches: P1 falsified with p99
moving toward 2 ms, or P1 and P2 both holding. Neither happened (P1 missed, but
p99 stayed far from 2 ms). Dropping "rig-limited" from the README status is
therefore a judgment the rule did not cover: the cheaper client removed most of
what the estimate attributed to the clients, and p99 stayed at twice the target,
so the rig no longer explains the gap. `md_fanout` keeps
`--client callback` as its default so earlier results stay comparable.
