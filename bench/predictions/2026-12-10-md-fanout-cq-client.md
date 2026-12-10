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

(filled in after the run)
