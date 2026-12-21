# Prediction: 3 shards over gRPC, RTT p99 under 1 ms at 50,000 orders/s each, one shard per runner

Written 2026-12-20 after seven unscored probe jobs (below) and before any run of the
harness, workflow or scorer this file is pushed with. The text is frozen once pushed;
the outcome goes below it, and corrections go in a dated addendum.

## Why

The roadmap's Dec to Feb row asks for "End to end over gRPC: p99 under 1 ms at 50k
orders/s per shard, 3 shards". The README does not meet it:

- 1.05 to 1.25 ms RTT p99 for 3 shards plus a callback-API client, all on one Apple M4
  over loopback (2026-12-17). Without matching, on the echo server, 2 of 3 runs were
  under 1 ms. A Spotlight process held a core through the run.
- 9.96 ms for one shard plus the sync stream client on one 4-vCPU runner at 50,000/s
  (2026-12-10). That run was before the server moved to gRPC's callback API (2026-12-11),
  and its client spun between sends.

A second run on the M4 is not possible today: the Mac is on battery, and timed local
runs need AC power and the HARD bench lock. The 10-shard run (2026-12-19) built the
other way to do it: one shard and its load generator per hosted runner, every runner's
load generator started on one wall-clock instant. This run is that harness with a gRPC
client.

## Exploration (unscored)

Seven offload jobs on `7e7c1b9` (main after #141) ran `scripts/e2e_profile.py` with one
shard (8 symbols, `flow_600k_8sym.bin`) at 50,000 orders/s and `--warmup 30000`, as an
A/B. The base arm was today's default stream client (`--stream-client sync`, a sender
and a reader thread per symbol). The change arm was `--stream-client callback
--stream-channels per-target`. Each cell ran 2 runs per arm. The runs were offload
50597807303, 50597817876 and 50597827834 (three cells: sleep-engine, sleep-echo and
spin-engine), then 50598283089, 50598293699, 50598304093 and 50598315730 (sleep-engine
only). Only two CPU models came up.

RTT p99 with the engine and sleeping pacers (`--wait sleep`):

| CPU (runners)                  | callback client, runs | callback RTT p99 | sync client RTT p99 |
| ------------------------------ | --------------------- | ---------------- | ------------------- |
| Intel Xeon 6975P-C (4 runners) | 8                     | 197 to 221 µs    | 311 to 360 µs       |
| AMD EPYC 9V74 (3 runners)      | 6                     | 426 to 508 µs    | 1,049 to 1,376 µs   |

Other things the probes showed:

- **Response time.** The callback client's response p99, measured from each order's
  intended send, was 295 to 328 µs on the Xeon and 524 to 655 µs on the EPYC.
- **Achieved rate.** Every run achieved 49,611 to 49,615 orders/s of the 50,000 offered,
  with 0 errors and every log replayed identically. The shortfall is the input: each
  symbol is paced at R / 8, and the busiest symbol holds 75,582 of the 600,000 messages,
  so its last order is due at 12.093 s (49,615/s).
- **CPU.** The callback client left the runner more idle than the sync one: 2.60 to 2.91
  busy cores against 3.18 to 3.63. That client used 1.26 to 1.36 cores in 13 threads;
  the sync client used 1.91 to 2.25 cores in 33 threads, which waited 2.85 to 4.13 s per
  second runnable but not running.
- **Spinning.** Spinning pacers raised the callback client's RTT p99 to 623 to 754 µs
  on the Xeon and 1.11 to 1.51 ms on the EPYC. The sync client spinning reached 3.0 to
  4.1 ms on the Xeon and 336 to 369 ms on the EPYC (4.0 of 4 cores busy).

The difference from 2026-12-10's 9.96 ms is the server's callback API and a client that
sleeps; the probes do not separate the two.

## Definitions

- **Cell:** one hosted runner (4 vCPUs) running one unreplicated `exchange_server`
  (`--shard 0 --shards 1 --symbols 8`, no binary port) and one `loadgen` over loopback:
  `--mode stream --stream-client callback --stream-channels per-target --wait sleep
--rate R --warmup 30000 --count R x S` (`scripts/ten_shards_cell.py --client grpc`).
  Every symbol is paced at R / 8, loadgen's default for this client. The input is
  `gen-flow -n 2000000 -k 8 -s 1`, the first R x S messages per round.
- **Round table** (`.github/workflows/grpc-shards.yml` defaults, `EXPECTED_ROUNDS` in
  `scripts/grpc_shards_score.py`): seven rounds on 3 cells, each 20 s, started 35 s
  apart from T0 = plan time + 900 s. Rounds 0 to 4 run at 50,000/s per cell (the target
  rounds). Rounds 5 and 6 run at 75,000 and 100,000/s per cell and are reported only.
  A fresh shard starts for each cell-round.
- **OK cell-round:**
  - loadgen exit 0, with 0 errors, 0 status frames and 0 failed streams;
  - messages sent equal the count;
  - the predicted client, wait and warmup in loadgen's JSON;
  - the shard's input log replays to its events log byte for byte (SHA-256).
- **RTT p99 / response p99:** loadgen's `rtt.p99_ns` and `response_time.p99_ns` over
  every answer after the first 30,000 (3% of a target round). RTT runs from the actual
  send; response time runs from the intended send, so it includes any lateness.
  - **Resolution:** loadgen's histogram has 16 buckets per power of two and reports a
    bucket's bound. Near 1 ms the buckets are 65.5 µs wide, so "under 1 ms" means a
    reported 983,040 ns or less.
- **Answered rate:** (messages - errors - status frames) / loadgen's own `seconds`.
  - **Expected value:** from the input's split, a target round is expected to answer
    about 49,740/s per cell. The busiest symbol holds 125,653 of the first 1,000,000
    messages, so its last order is due at 20.104 s.
- **Aggregate:** messages answered by the 3 cells / (latest cell's last answer - the
  round's common start), on the runners' NTP clocks, as in the 10-shard run.

## Claims

All five need the run to be this table on 3 cells with `--client grpc` and warmup 30,000
(`rounds_as_predicted`), and all 15 target cell-rounds present. Claims 2 to 5 also need
claim 1.

1. **Every target cell-round is OK and answers at least 99% of 50,000/s** (49,500/s):
   15 of 15.
2. **RTT p99 under 1 ms in every target cell-round:** 15 of 15. This is the roadmap's
   bar. Predicted on every CPU model a runner may have, including the three the probes
   did not see (AMD EPYC 7763, 9V45, Intel Xeon Platinum 8573C). The EPYC 7763 is the
   risk: it was the slowest cell in the 10-shard run.
3. **Response p99 under 1 ms in every target cell-round:** 15 of 15. This is stricter
   than claim 2: it counts time an order waited before it was sent.
4. **Each target round's aggregate is at least 148,500 orders/s** (99% of 150,000) in
   one window from the common start: 5 of 5.
5. **RTT p99 per CPU model, from the probes:** at most 350 µs on every Xeon 6975P-C
   cell-round, and at most 800 µs on every EPYC 9V74 cell-round. A model with no cell in
   the run is not scored. The claim fails if neither model appears.

Rounds 5 and 6 (75,000 and 100,000/s per cell) are reported with the same figures and
no claim: no probe ran above 50,000/s.

## What it would mean

- If claims 1 and 2 hold, the roadmap's gRPC row is met for 3 shards on 3 machines,
  each with its client on its own machine over loopback. That is not 3 shards behind
  one client over a network, and not in-cluster. The README states it in those words.
- If claim 2 misses only on a model the probes did not see, the row is met on some
  machines and not others, and the README says which.
- The M4 single-host cell stays as measured (1.05 to 1.25 ms), not met.

## The scored run

Procedure:

1. This file, the cell's `--client grpc`, the workflow and the scorer go in one PR.
   It merges after a verifier pass and green CI.
2. Before the merge, one offload job on the PR head runs the cell alone on one runner
   to check the harness on Linux (unscored).
3. After the merge, `gh workflow run grpc-shards.yml` runs with no inputs, from main.
   The frozen commit is the merge commit.
4. The aggregate job writes `grpc-shards-gha-<run>.json`.
   `scripts/grpc_shards_score.py check` recomputes every verdict from the raw cells it
   keeps.

When the run is void:

- A run whose plan or cells fail before T0 for reasons outside the code (a runner that
  never came, a cell not ready by T0) is void and is rerun once, the void run listed in
  the outcome.
- A run that starts is scored as it ran.

Cost: free hosted runners only, 3 cell jobs of about 10 minutes plus the plan and
aggregate jobs.

## Addendum (2026-12-20, before the scored run): the Linux smoke landed on an EPYC 7763

The smoke in "The scored run" step 2 (offload 50599062712, on `4896b90`, one cell, rounds
1@50000 then 1@100000, 20 s each, unscored) ran on an AMD EPYC 7763, a model no probe
saw. At 50,000/s:

- **Answered rate:** 49,393/s, against the 49,740/s the input allows.
- **Latency:** RTT p50 125.8 ms and p99 209.7 ms; response p99 209.7 ms.
- **The sender kept its schedule:** at most 5.75 ms behind. So the queue built up after
  the send, in the server or on the client's receive path; this run does not say which.
- **CPU:** 3.14 of 4 cores busy. The shard used 30.45 µs of CPU per message and the
  client 29.95 µs; the shard's two `nexting_thread`s used 1.03 cores together.

At 100,000/s it answered 48,121/s, with RTT p99 10.2 s. On this CPU the cell's path
carries a little under 50,000/s.

The claims above stand as written. If any cell lands on an EPYC 7763, claims 2, 3 and 5
are expected to miss, and claims 1 and 4 may miss too (49,393 is under claim 1's 49,500).
The 10-shard run had 2 of 10 cells on that model.

## Outcome (2026-12-20, written after the run)

**The scored run** is `grpc-shards` run 50693803425, a `workflow_dispatch` with no
inputs on main at `425aa04` (PR 142 merged), plan job at 23:18:40Z, T0 = 23:33:41.551Z.
It is the first run, and all 3 cells reached round 0, so nothing is void. Verifier 2
cleared `72dabd6`, whose tree is the run's; the code under review changed after this
text was frozen (the 0.249 s test bound and the claim 5 test edge), the scorer and the
cell did not. Result: `bench/results/grpc-shards-gha-50693803425.json`, rebuilt from the
cells' raw JSON by `scripts/grpc_shards_score.py check`. The smoke's cell is committed
beside it as `bench/results/grpc-shards-smoke-offload-50599062712.json`.

The cells were ready 822 to 836 s before T0. `chronyc tracking` put every runner's clock
within 1.6 µs of NTP (System time) and its last correction within 60 µs (Last offset).
All three runners were an **AMD EPYC 9V45**, a model no probe saw.

**4 of 5 claims held.**

| Claim | Held | Measured |
|---|---|---|
| 1 every target cell-round OK at 49,500/s or more | yes | 15 of 15 OK, answered 49,739.4 to 49,739.8/s (the input allows about 49,740) |
| 2 RTT p99 under 1 ms | yes | 221.2 to 524.3 µs in all 15 |
| 3 response p99 under 1 ms | yes | 327.7 to 720.9 µs in all 15 |
| 4 aggregate at least 148,500/s in one window | yes | 149,218.2 to 149,219.1/s, windows 20.105 s |
| 5 RTT p99 per probed model | no | no cell on a Xeon 6975P-C or EPYC 9V74, so nothing to score; the claim says it fails then |

**The roadmap's gRPC row is met for 3 shards on 3 machines, each with its client on its
own machine over loopback**, on EPYC 9V45 runners. It is not 3 shards behind one client
over a network, and not in-cluster. Claim 5 missed only because the pool handed out no
runner of either probed model; it says nothing about those models.

**Other figures at 50,000/s, the 15 target cell-rounds.** RTT p50 98.3 to 106.5 µs, p99.9
426.0 µs to 2.36 ms, max 1.79 to 5.89 ms. Response p50 180.2 to 188.4 µs. The runners
had 2.47 to 2.56 of 4 cores busy. The shard used 23.65 to 24.58 µs of CPU per message
(its two `nexting_thread`s 0.921 to 0.955 cores together) and the client 23.68 to 24.12 µs.
The sleeping pacers fell behind their schedule by 1.24 to 5.93 ms in 12 cell-rounds and by
17.9, 52.0 and 96.0 ms in three; response p99 stayed under 1 ms in those three (344.1 to
409.6 µs), so the lateness was in fewer than 1% of orders.

**Above the target, reported and not claimed.** At 75,000/s per cell every message was
answered (74,789.6 to 74,789.8/s, every log replayed) with RTT p99 0.72, 1.25 and 2.62 ms on
the three cells. At 100,000/s the cells answered 97,952.6 to 99,696.2/s (the input allows
about 99,698), every message answered and every log replayed, with RTT p99 39.8 to 436.2 ms:
the queue builds between those two rates on this CPU.

**On an EPYC 7763 the row is not met.** The smoke (addendum above) answered 49,393/s with
RTT p99 209.7 ms on that model. This run had no such cell, so it does not retest that.

The M4 single-host cell stays as measured (1.05 to 1.25 ms), not met.
