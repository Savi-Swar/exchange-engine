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

| | 6306a3b day (before) | ed46244 day (item 3) | predicted |
|---|---|---|---|
| messages | 301,205 | 302,853 | |
| messages/s | 499 | 502 | 400 to 600 |
| 1-min load median | 8.53 | 10.36 | 6.8 to 10.2 |
| 1-min load p90 / max | | 21.75 / 26.11 | |
| share of samples over 8 | | 64% | |
| `over_limit` | yes | yes | yes |

The day had no incidents and no unanswered malformed-FIX case, every log
replayed identically, and 184 account-days reconciled with no mismatch.

`over_limit` here is the gate in force on `ed46244`: a 1-minute load median
above 2 x the CPU count. Machine-wide busy CPU was not recorded for this day.
PR 73 replaces that gate with one on busy CPU from `/proc/stat`.

The rate and `over_limit` held. The load median came in 0.16 above the
predicted band. At the same rate, the load median was about a fifth higher
than on the earlier day.

CPU the harness measured per process over the day (cores, of 4):

| group | cores |
|---|---|
| 3 shards (`exchange_server`: matching, log, gRPC market-data fan-out) | 0.314 (0.117, 0.116, 0.081) |
| FIX gateway / websocket gateway | 0.035 / 0.064 |
| 12 compiled hosts on the gRPC feed | 0.340 |
| 7 compiled hosts on the websocket feed / 5 FIX hosts | 0.095 / 0.032 |
| Python singles: 4 flood / 8 vanish / 8 slowws | 0.263 / 0.095 / 0.003 |
| sum | 1.24 |

### 2. Fan-out experiment

Run 48158018505, `bench/results/mdfanout-gha-48158018505-20261208T204917Z.json`.

- **Setup:** one shard, a fixed 300 orders/s, 60 s drives, the order 25, 50,
  100, 200 repeated 3 times, on one 4-vCPU runner (AMD EPYC 9V74).
- **Completeness:** every drive completed and no subscriber was dropped. Each
  subscriber got 1.5 updates per order: 2 for an order that trades, 1 for one
  that rests.
- **Reading the table:** ranges are over the 3 repeats. RTT p99 values are
  histogram bucket edges.

| subscribers | server cores (predicted) | machine cores (predicted) | order RTT p99 µs | 1-min load after each drive |
|---|---|---|---|---|
| 25 | 0.27 (0.3 ±30%) | 0.43 to 0.56 (0.4) | 524 to 557 | 2.5, 7.9, 9.7 |
| 50 | 0.46 (0.6 ±30%) | 0.56 to 0.72 (0.8) | 754 to 786 | 1.8, 5.1, 4.4 |
| 100 | 0.84 to 0.86 (1.2 ±30%) | 1.09 to 1.17 (1.6) | 1,180 to 1,245 | 5.5, 13.0, 8.7 |
| 200 | 1.61 to 1.63 (2.4 ±30%) | 2.03 to 2.04 (3.1) | 2,032 to 2,097 | 18.9, 24.7, 26.9 |

The drives ran back to back, and the 1-minute average decays over about a
minute, so each reading also carries the drive before it. The 25-subscriber
drives that followed a 200 read 7.9 and 9.7. Repeat 0 started from 2.08.

- **Server cores were linear in N:** 200 took 1.9x the cores of 100.
  - In the prediction's unit, that is about 27 µs of server CPU per order
    per subscriber (1.61 / (300 x 200)), against the predicted 40 µs. The
    prediction overstated the cost by about a third.
  - Per delivered update it is 18 µs at 200 and 24 µs at 25.
  - Against the ±30% bands: 25, 50 and 100 landed inside (100 only just),
    and 200 fell below.
- **Machine cores were lower than predicted** at every N above 25, and 35%
  under at 200. `machine_cores` counts steal time as busy, so the machine had
  idle CPU throughout: the largest half-second sample at 200 was 2.46 of 4.
- **Load rose with N, as predicted, and far past 2:** it read 19 to 27 at 200.
- **RTT p99 was not flat through 100, so that part was wrong:** it was
  already 1.18 to 1.25 ms at 100. It grew by about 9 µs per added
  subscriber, on a machine that was never near 4 busy cores.

### 3. Fan-out in a compete day

**Stream count, corrected.** The verifier read this from the code, and I
checked it. The prediction said about 18 to 35 streams per shard. It is 17 to
24.
- **Compiled hosts:** 24 in all. 12 take the gRPC feed and 7 the websocket
  feed. The 5 FIX hosts run every `fix` and `badfix` bot and also use the
  websocket.
- **Python singles:**
  - 4 flood bots always subscribe on gRPC: `BotRunner` opens one stream per
    shard when it has no websocket URL.
  - 8 vanish bots: 7 on gRPC. Each leaves after 40 to 160 s and is not
    relaunched.
  - 8 slowws bots use the websocket.
- **Gateway:** the websocket gateway holds one reader per shard.
- **Result:** 13 + 4 + up to 7 = 17 to 24 streams per shard. It is 24 for
  at most the first 160 s and 17 after.

**Server-side ceiling.** The three shards used 0.31 cores in all, for
everything they do. Server-side gRPC fan-out in a compete day therefore
costs at most 0.31 cores. Two parts sit outside that bound:
- The websocket leg's fan-out is in the gateway, which used 0.064 cores in
  all.
- The receive side is in the hosts' and singles' CPU. The 4 Python flood
  processes used 0.263 cores, more than any shard, and how much of that is
  applying updates is not measured.

In the fan-out run, machine minus server minus client was 0.03 cores at 200,
so per-process CPU captured nearly all of the cost there.

**Model.** The two ways of counting agree with each other and bracket the
0.31 ceiling:
- 502 messages/s x 17 to 24 streams x 27 µs per order per subscriber gives
  0.23 to 0.33 cores.
- 502 x 1 to 2 updates x 17 to 24 x 18 µs per update gives 0.15 to 0.43.

The first version of this section multiplied 27 µs by 1 to 2 updates per
message, which counts updates twice (0.18 to 0.89). The prediction's 0.4 to
1.4 made the same double count, on top of the higher 40 µs and stream
count.

**Load, in the gate's own terms.** Repeat 0 started from a load of 2.08:

| subscribers | updates/s | load after |
|---|---|---|
| 25 | 11,251 | 2.49 |
| 50 | 22,501 | 1.83 |
| 100 | 45,002 | 5.49 |
| 200 | 90,002 | 18.88 |

A compete day delivers about 8,500 to 24,000 updates/s across its shards
(502 x 1 to 2 x 17 to 24). That is the 25 to 50 range, where the load did
not move off its baseline. This is an inference: compete's receivers are
separate processes, some of them Python, not threads in one client.

**Verdict.** Prediction 3 held: server-side fan-out is not the main cost of
a compete day. Its magnitude was too high, for the reasons above. Neither
falsification condition was met: cost is linear per delivery, and compete's
server-side fan-out is far from 2 cores.

### What the runs show that was not predicted

The 1-minute load is not a CPU measure. On Linux it counts runnable plus
uninterruptible tasks, sampled every 5 s.

| run | 1-min load | busy cores | measured as |
|---|---|---|---|
| compete day | median 10.36 | 1.24 | sum of the processes it launched |
| fan-out at 200 subscribers | 19 to 27 | 2.0 | machine-wide, steal included |

The verifier's inference on the mechanism, which I have not tested: at 200
subscribers, each update wakes about 200 per-stream server threads and 200
client threads, 450 times a second. So tens of threads are
runnable for a good share of each 2.2 ms even at half utilization. That is
real queueing: order RTT p99 reached 2 ms.

### Answer to the question this was for

Fan-out cost does scale with messages x subscribers. But at compete's 17 to
24 streams per shard, server-side fan-out costs at most 0.31 of the 1.24
cores measured. The fan-out run's load did not rise at the update rates a
compete day produces. **Splitting the population across runners comes before
coalescing market data.**

The load gate did not measure CPU: a day was `over_limit` while its
processes used under a third of the CPU. The load did track real queueing
in the fan-out run (RTT p99 four times higher at 2 of 4 cores busy). PR 73
moves the gate to busy CPU from `/proc/stat` and keeps the load as data.

### Limits

- One runner per experiment, on different hosts: AWS for the day, an Azure
  AMD EPYC 9V74 for fan-out.
- The fan-out drives ran back to back, so each load reading carries the
  drive before it.
- The compete day's process CPU covers the processes the harness launches,
  not the harness itself or the kernel. Machine-wide CPU was not recorded for
  the day.
- Stream counts and updates per message in a compete day come from the code,
  not from a count in the run.
