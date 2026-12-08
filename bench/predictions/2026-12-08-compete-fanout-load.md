# Prediction: is market-data fan-out what loads a compete day? (written before the runs)

Written 2026-12-08 and committed at 20:48:32Z (`d4c8f17`; the first version of
this line said "about 20:55Z", which was wrong), before two runs report:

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

## Results (added after both runs reported; nothing above changed except the time line)

Timing: the compete-week run was dispatched at 20:46:58Z, 94 s before this file
was committed, and reported at 20:58:56Z. The fan-out run was dispatched at
20:48:45Z, 13 s after the commit. Both ran on `ed46244`.

### 1. Item 3: one 600 s day on main

Run 48157683130, `bench/results/week-day-48157683130.json`, 200 bots, 4 vCPUs.

|                         | 6306a3b day (before) | ed46244 day (item 3) | predicted   |
| ----------------------- | -------------------- | -------------------- | ----------- |
| messages                | 301,205              | 302,853              |             |
| messages/s              | 499                  | 502                  | 400 to 600  |
| 1-min load median       | 8.53                 | 10.36                | 6.8 to 10.2 |
| 1-min load p90 / max    |                      | 21.75 / 26.11        |             |
| share of samples over 8 |                      | 64%                  |             |
| `over_limit`            | yes                  | yes                  | yes         |

No incidents, no unanswered malformed-FIX case, every log replayed
identically, 184 account-days reconciled with no mismatch.

The rate and `over_limit` held. The load median came in 0.16 above the
predicted band, so prediction 1 was right on direction and slightly wrong
on the load. Same rate as before, load median higher by about a fifth: the
same day's load differs that much between runners.

CPU the harness measured per process over the day (cores, of 4):

| group                                                               | cores                       |
| ------------------------------------------------------------------- | --------------------------- |
| 3 shards (`exchange_server`, matching, log and market-data fan-out) | 0.314 (0.117, 0.116, 0.081) |
| FIX gateway / websocket gateway                                     | 0.035 / 0.064               |
| 12 compiled hosts on the gRPC feed                                  | 0.340                       |
| 7 compiled hosts on the websocket feed / 5 FIX hosts                | 0.095 / 0.032               |
| Python singles: 4 flood / 8 vanish / 8 slowws                       | 0.263 / 0.095 / 0.003       |
| sum                                                                 | 1.24                        |

### 2. Fan-out experiment

Run 48158018505,
`bench/results/mdfanout-gha-48158018505-20261208T204917Z.json`: one shard,
a fixed 300 orders/s, 60 s drives, the order 25, 50, 100, 200 repeated 3
times, on one 4-vCPU runner (AMD EPYC 9V74). Every drive completed, and no
subscriber was dropped. Ranges are over the 3 repeats. RTT p99 values are
histogram bucket edges.

| subscribers | server cores (predicted) | machine cores (predicted) | order RTT p99 µs | 1-min load after each drive |
| ----------- | ------------------------ | ------------------------- | ---------------- | --------------------------- |
| 25          | 0.27 (0.3 ±30%)          | 0.43 to 0.56 (0.4)        | 524 to 557       | 2.5, 7.9, 9.7               |
| 50          | 0.46 (0.6 ±30%)          | 0.56 to 0.72 (0.8)        | 754 to 786       | 1.8, 5.1, 4.4               |
| 100         | 0.84 to 0.86 (1.2 ±30%)  | 1.09 to 1.17 (1.6)        | 1,180 to 1,245   | 5.5, 13.0, 8.7              |
| 200         | 1.61 to 1.63 (2.4 ±30%)  | 2.03 to 2.04 (3.1)        | 2,032 to 2,097   | 18.9, 24.7, 26.9            |

The drives ran back to back. The 1-minute average decays over about a
minute, so each reading also carries the drive before it. The 25-subscriber
drives that followed a 200 read 7.9 and 9.7.

- **Server cores were linear in N:** 200 took 1.9x the cores of 100. That
  is about 27 µs of server CPU per delivered update (1.61 cores / (300 x
  200)); the marginal cost from 25 to 200 is 26 µs. The 40 µs basis
  overstated the cost by about a third. So 25, 50 and 100 landed inside the
  ±30% band (100 only just) and 200 fell below it.
- **Machine cores were lower than predicted** at every N above 25, 35% under
  at 200. `machine_cores` counts steal time as busy, so the machine was at
  most about half busy throughout.
- **Load rose with N, as predicted, and far past 2:** it was 19 to 27 at
  200 subscribers, with 2.0 cores busy.
- **RTT p99 was not flat through 100 (wrong):** it was already 1.18 to 1.25
  ms at 100. It grew steadily with N, about 9 µs per added subscriber, on a
  machine that was never near 4 busy cores. So the rise comes from fan-out
  work on the order's path, not from saturation.

### 3. Fan-out in a compete day

Stream count, corrected:

- The bots run in 24 compiled host processes, not about 18. Only 12 of
  them take the gRPC feed: 7 use the websocket feed, and the 5 FIX hosts use
  it too.
- Each shard therefore serves the 12 host streams, the websocket gateway's
  one, and at most 20 Python singles (4 flood, 8 badfix, up to 8 vanish).
  That is **13 to 33 streams per shard**. This is read from the code, and I
  did not check that every single subscribes.

Measured ceiling: the three shards used 0.31 cores in all for everything
they do. Fan-out in a compete day therefore costs **at most 0.31 cores**,
against the predicted 0.4 to 1.4. At 27 µs per update, the model gives 0.18
to 0.89 cores (502 messages/s x 1 to 2 updates x 13 to 33 streams), so the
measurement sits at its low end.

Prediction 3 held on what matters: fan-out is not the main cost of a
compete day, and coalescing it would save at most 0.31 cores. Its
magnitude was too high. Neither falsification condition was met: cost is
linear per delivery, and compete's fan-out is nowhere near 2 cores.

### What the runs show that was not predicted

The 1-minute load is not tracking busy CPU on these runners:

- The compete day's load median was 10.36, while the processes it measures
  summed to 1.24 cores.
- At 200 subscribers the fan-out runner read 19 to 27 with 2.0 cores busy,
  steal included.
- In the fan-out run, load grew with the server's thread count (N + 21:
  one thread per stream, each woken per update) far faster than with its
  CPU.

I have not identified the mechanism. Two candidates are untested: how the
kernel samples many short wakeups, and tasks in uninterruptible sleep.

### Answer to the question this was for

Fan-out does scale with messages x subscribers: CPU linearly, the load
average faster. But a compete day has 13 to 33 streams per shard, and its
fan-out costs at most 0.31 of the 1.24 cores measured, so cutting fan-out
would not bring the day under the load limit. **Splitting the population
across runners comes before coalescing market data.**

The load gate itself needs a look. A day can be `over_limit` while the processes it
measures use under a third of the CPU. Recording machine CPU busy (from `/proc/stat`, as mdfanout
does) through each day would show whether the runner is actually short of
CPU.

### Limits

- One runner per experiment. The two ran on different hosts: AWS for the
  day, an Azure AMD EPYC 9V74 for fan-out.
- The fan-out drives ran back to back, so each load reading carries the
  drive before it.
- The compete day's process CPU covers the processes the harness launches,
  not the harness itself or the kernel. Machine-wide CPU was not recorded
  for the day.
