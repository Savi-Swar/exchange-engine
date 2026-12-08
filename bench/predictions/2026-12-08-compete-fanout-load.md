# Prediction: is market-data fan-out what loads a compete day? (written before the runs)

Written 2026-12-08 at about 20:55Z, before two runs report:
- compete-week run 48157683130: one 600 s day, 200 bots, on main `ed46244`
  (item 3: the first compete day with PR 59's shared market-data log and PR 69's
  think times together);
- the fan-out experiment below, which has not been dispatched yet.
Both results will be compared against this, whichever way they come out.

## What is known

- The 600 s day on `6306a3b` (before PR 59 reached main;
  `bench/results/week-day-48120332314.json`) carried 499 messages/s with a
  1-minute load median of 8.53 on 4 CPUs (limit 8).
- PR 59's ladder (`bench/results/mdfanout-gha-48103898727-20261208T161833Z.json`,
  one 4-vCPU runner, one shard) shows server CPU growing in proportion to
  orders/s x subscribers whenever the runner is not saturated, at about 40 µs of
  server CPU per delivered update. Change variant: 100 subscribers took 0.44
  cores at 100 orders/s and 1.19 cores at 300/s. 1 subscriber took 0.02 and
  0.06 cores. With 100 or fewer subscribers, the shared log changed that cost
  by at most 10% (base 0.48 to 0.51 and 1.29 to 1.34 cores in the same cells).
- Compete streams, from the code, not counted in any result: the 144 strategy
  bots run in compiled hosts of 8 (about 18 hosts), each with one market-data
  stream per shard. The Python participants add some more. Each message is
  delivered only to its own shard's streams, so each shard serves about 18 to
  35 streams.

## Expected

1. **Item 3 (main, 600 s day):** within ±20% of the 6306a3b day on both
   axes: 400 to 600 messages/s, and a load median of 6.8 to 10.2, so still
   `over_limit` (I put the chance of a median under 8 at about one in three).
   Reason: PR 59 did not change the per-delivery cost at these subscriber counts.
2. **Fan-out experiment:** `fanout` workflow on main, one shard, a fixed 300
   orders/s, subscribers 25, 50, 100 and 200, 60 s drives (so the 1-minute load
   average covers the drive), 3 repeats.
   - server cores about 0.3, 0.6, 1.2 and 2.4 (40 µs x 300/s x N), each within
     ±30%, roughly doubling with each doubling of N until the runner saturates;
   - machine cores about 0.4, 0.8, 1.6 and 3.1 (the subscriber process adds
     about 0.37 cores per 100 subscribers at 300/s);
   - `load_avg_1m_after` rising with N, above 2 at N = 200;
   - order RTT p99 flat (under 1 ms) through N = 100, and rising at N = 200 as
     the machine nears 4 busy cores.
3. **What it means for the compete day:** at about 500 messages/s and 18 to 35
   streams per shard, fan-out costs about 0.4 to 1.4 server cores (counting 1
   to 2 updates per message). That is a real share of 4 vCPUs, but not a load
   of 8.5. **Prediction: fan-out is not the main cost of a compete day.**
   Coalescing or batching market data would cut it by at most about a third,
   and would not bring the day under the limit by itself. The rest, I expect, is
   the number of busy processes on 4 vCPUs: about 18 hosts plus about 56 Python
   participants, the gateways and 3 shards.

## Falsified if

- server cores in the experiment are not roughly linear in N below saturation
  (N = 200 under 1.5x N = 100 while machine cores are under 3.5): then fan-out
  cost is not per delivery, and the 40 µs figure does not transfer;
- or the experiment puts fan-out at over 2 cores for the compete day's rate
  and stream count: then fan-out is the main cost and coalescing comes first,
  as control proposed.

## Not covered

The experiment's subscribers are threads in one client process on 10 channels.
Compete's are separate processes, so the client-side cost per stream differs.
The stream counts above come from reading the code, not from a measurement.
