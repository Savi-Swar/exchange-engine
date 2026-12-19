# Prediction: 10 shards, 10M orders/s aggregate end to end, one shard per runner

Drafted 2026-12-18, frozen 2026-12-19 when first pushed with the client change, the
harness and the scorer, before any timed run of them. "Changes from the draft" lists
what moved between the draft and this text. The outcome goes below it, and corrections
go in a dated addendum.

## Why

The roadmap's Mar to May row asks for "10 shards, 10M orders/s aggregate, near-linear
scaling plotted". The README meets the aggregate only in process on one Apple M4,
with sublinear scaling past four shards (efficiency cores, shared memory bandwidth),
and says "one shard per machine is the run that would settle it". No committed run
measures one shard's end-to-end ceiling over binary order entry.

Two unscored probes on free 4-vCPU runners, at main 0ea9f08, with one unreplicated
shard (`exchange_server --shards 1 --symbols 8 --binary-port`) and `loadgen --mode
binary` on the same runner, 2M synthetic messages over 8 symbols:

- **The shared client caps the cell, not the shard.** With the default shared client
  (one sender thread, one 64-byte `send()` per order), the answered rate was 191,069
  to 198,075/s at every offered rate from 200,000 to 1,600,000/s (offload 50358443506,
  AMD EPYC 9V45), and 147,313 to 181,352/s at 800,000/s offered (offload 50370930998,
  AMD EPYC 9V74). Its sender thread used a full core.
- **The shard has room.** With the per-symbol client (8 sender threads) the same shard
  answered 627,990/s, its one binary worker using 1.95 s of CPU for 2M orders, about
  1.0 µs per order (offload 50370930998). RTT p99 was 973 ms there because the
  runner's 4 vCPUs were oversubscribed (9 client threads and the worker); the client
  could not keep the offered rate, so that latency is its backlog.
- With the shared client the worker used a full core at 181,352/s, about 6 µs per
  order: one frame per read makes the server pay a syscall per order. Batches are
  what make the server cheap.

At 1M orders/s a 4-vCPU runner has 4.0 µs of CPU per order for the shard and its
client together. The change: a client that, like `auction_loadgen --mode binary`
(DESIGN 11.3; 1,049,960 to 1,049,980 auctions/s with two shards and the client on one
runner), wakes every 50 µs and writes every request due by then to its connection in
one send, so each server read carries a batch.

## Definitions

- **Cell.** One runner: one `exchange_server --shard 0 --shards 1 --symbols 8
  --binary-port P --binary-threads 1`, unreplicated, and one `loadgen --mode binary
  --binary-client tick --binary-tick-us 50` (new: the shared client's connections and
  pacing, but one `send()` per connection per 50 µs tick carrying every request due by
  then) driving it over loopback, open loop: message n of the input is due at
  start + n / R. A fresh shard per round.
- **Run.** One `ten-shards` workflow run (`.github/workflows/ten-shards.yml`): 10
  matrix jobs on 10 hosted runners, each builds the server, loadgen and replay at the
  frozen commit and generates its own input (`gen-flow -n 10000000 -k 8 -s 1`, the same
  10M messages on every runner). Then 7 rounds, round k starting on every runner at one
  wall-clock instant, T0 + 45 k s (`loadgen --start-at-unix-ms`, the runners' NTP
  clocks), T0 = the plan job's clock + 900 s. A round names how many cells run it, the
  per-cell rate and the window:

  | Round | Cells | Per-cell rate | Window |
  |---|---|---|---|
  | 0 | 1 (cell 0) | 1,000,000/s | 10 s |
  | 1 | 2 (cells 0, 1) | 1,000,000/s | 10 s |
  | 2 | 4 | 1,000,000/s | 10 s |
  | 3 | 10 | 1,000,000/s | 10 s |
  | 4 | 10 | 1,250,000/s | 5 s |
  | 5 | 10 | 1,500,000/s | 5 s |
  | 6 | 10 | 2,000,000/s | 5 s |

  A cell's round sends rate × window messages from the start of the input.
- **Answered rate** of a cell's round = requests answered with events ÷ loadgen's
  `seconds` (message 0's due time to the last answer). **Aggregate rate** of a round =
  requests answered by every cell that ran it ÷ (the latest last answer − the round's
  common start), the last answers on each runner's wall clock (loadgen
  `end_unix_ns`). One coordinated window, never a sum of separately timed cells.
- **OK round.** loadgen exit 0, 0 errors and 0 status frames, every message sent, and
  the shard's admitted input replayed by `replay` to events whose SHA-256 equals the
  shard's events log.
- **Messages** are new orders, cancels and replaces, the README's unit.
- Scored by `scripts/ten_shards_score.py build|check` from the cells' raw JSON (kept
  whole in the result). A cell that never reports, or a missing figure, makes every
  claim that needs it false.

## Claims

1. **One cell sustains 1M/s.** Every cell-round at 1,000,000/s offered (rounds 0 to 3:
   17 cell-rounds on 10 runners) is OK and answers at least 990,000/s.
2. **Its ceiling.** A cell's ceiling is the highest rung of 1.0 (round 3), 1.25, 1.5
   and 2.0M/s (rounds 4 to 6) at which it is OK and answers at least 0.99 of offered,
   with every lower rung passed too. The ceiling is 1.25 to 2.0M/s on every one of
   the 10 cells. The ladder ends at 2.0M: a ceiling of 2.0M means at least that.
   Expected cost: 0.6 to 1.0 µs of server CPU per message with batched reads, and 0.4
   to 0.7 µs of client CPU (the auction client's measured range); recorded, not scored.
3. **Latency at 1M/s.** RTT p99 under 2 ms in every cell-round of claim 1 (and claim 1
   holds). Less certain than claims 1 and 2: a 50 µs tick adds up to 50 µs to response
   time (RTT starts at the batch's send), and two busy cores of four leave little slack.
4. **10M/s aggregate.** Round 3 (10 cells at 1M/s each) is complete, every cell OK,
   and its aggregate rate is at least 9,900,000 messages/s.
5. **Scaling.** Rounds 0 to 3 (N = 1, 2, 4, 10 at 1M/s per cell): each complete, every
   cell OK, and aggregate ÷ N within 2% of 1,000,000/s for every N. Plotted.

What claim 5 shows and does not: shards share nothing by design (each symbol lives on
one shard), so with one shard per runner the scaling is linear unless a runner falls
short. It checks that 10 cells keep the rate at the same time on whatever runners the
pool hands out, not a contended resource. It says nothing about one host with 10
shards, which the in-process table covers, nor about clients and shards on different
machines (the cross-host cell measured that at 150,000/s).

## The scored run

The first `ten-shards` run at the frozen commit with the defaults above (a push of
that commit to `claude/ten-shards-run`, or a dispatch with no inputs) is scored. If a
cell job never reaches round 0 (no runner assigned before T0, a failed build or input,
a runner that never came), the run is void: it is listed in the outcome with its id and
the cause, and the next such run is scored. A run in which every cell reached round 0
is scored as it is, whatever happens after.

Before it, one smoke on one runner through offload at 200,000/s for 2 s checks the
pipeline (build, input, harness, scorer); it is not scored and its id goes in the
outcome. Clock skew between runners is recorded (`chronyc tracking` per job), not
corrected; a skew of 1 ms moves a 10 s window by 0.01%.

## Changes from the draft

- Settled: the client is a new `--binary-client tick` (shared stays the default);
  each cell generates the same 10M-message input; one run of 10 runners carries every
  claim (rounds with 1, 2, 4 and 10 active cells) instead of separate runs per N.
- Claim 1 covers every cell-round at 1M/s on 10 runners (the draft said at least 3);
  claim 2's upper rungs run 5 s windows (10M messages, like the 1M rounds) and need
  every lower rung passed; claim 3 needs claim 1.
- Added the void-run rule, the smoke, and the OK-round definition.

## Outcome (2026-12-19, written after the run)

**The scored run** is `ten-shards` run 50549981570, a `workflow_dispatch` with no
inputs on main at `d34b71a` (PR 140 merged), plan job at 22:49Z, T0 = 23:04:36Z. No
run before it was void: it is the first. The smoke was offload run 50533750664 at
`89ebb65` (one runner, 200,000/s for 2 s, unscored).
"The frozen commit" was read as the commit that merged this text, not the first push
at `89ebb65`. Between the two, the code under review changed and the text did not:
the cell waits for the start instant before it samples CPU (`af34d29`); the cell
passes `--pace file`, which the Definitions' "message n of the input is due at
start + n / R" says and `89ebb65` did not do; the scorer counts the round table above
cell by cell (claims 1 and 3 need all 17 cell-rounds, claim 2 every cell); loadgen's
JSON gained `start_steady_ns` (its start on the trace's clock, for its tests; no change
in behaviour) and a comment in `src/server/loadgen_main.cpp` moved; and the loadgen
tests gained bounds. Verifier 2 cleared `a98cf07`, whose tree is the run's.
Result: `bench/results/ten-shards-gha-50549981570.json`, rebuilt from the cells' raw
JSON by `scripts/ten_shards_score.py check`.

All 10 cells reached round 0. Each was ready 153 to 492 s before T0. `chronyc
tracking` put every runner's clock within 4.1 µs of NTP (System time) and its last
correction within 81 µs (Last offset); those offsets bound the start skew between
runners (each loadgen starts on its own clock at the planned instant).
Every round started on time, so the per-round teardown fit in the 35 s between
windows. The 10 runners were 5 CPU models: AMD EPYC 7763 (cells 3, 8), EPYC 9V45 (1, 5,
7), EPYC 9V74 (0, 4, 6), Intel Xeon Platinum 8573C (2), Xeon 6975P-C (9).

**3 of 5 claims held.**

| Claim | Held | Measured |
|---|---|---|
| 1 one cell sustains 1M/s | yes | 17 of 17 cell-rounds OK, answered 995,720 to 999,778/s |
| 2 ceiling 1.25 to 2.0M/s on every cell | no | 1.25M on 7 cells, 1.5M on cell 5, 1.0M on cells 3 and 8 (both EPYC 7763: 1,220,381 and 1,220,349/s at 1.25M offered, 0.976 of it) |
| 3 RTT p99 under 2 ms at 1M/s | no | p99 62.9 to 218.1 ms in the 17 cell-rounds; p50 90 to 1,311 µs |
| 4 10M/s aggregate | yes | round 3: 100,000,000 answered in one 10.036 s window, 9,964,045/s, every cell OK |
| 5 scaling within 2% | yes | aggregate ÷ N: 999,418 (N = 1), 999,306 (2), 995,720 (4), 996,405 (10) |

**Claim 4's bound for the roadmap row (9.9M/s) is met: 10 shards, one per runner,
answered 9.96M of the 10M orders/s offered**, in one coordinated window rather than a
sum of cells timed apart, and every shard's log replayed to the same events. The row
also asks for near-linear scaling, plotted: the scaling held (claim 5); the plot is
not done.

**The latency claim missed by 31 to 109 times.** The bulk of requests was
fast (p50 under 0.3 ms on 8 of 10 cells, p90 under 3 ms in 13 of 17 cell-rounds), but
the slowest 1% took 62.9 to 218.1 ms or more, with maxima 99.5 to 242.2 ms. The sender was at
most 1.3 ms behind its schedule in any 1M cell-round, so the wait is after the send:
in the shard, its log writes or the client's reader. This run does not say which.
The two EPYC 7763 cells, the ones with the lowest ceiling, had the worst tails (p99
130.0 to 218.1 ms, p90 up to 159.4 ms). The p99 under 2 ms holds for these cells only
well below 1M/s per shard; this run did not measure where.

**Above the ceiling.** At 1.5M/s offered the 10 cells answered 12,408,536/s together
(window 6.04 s for 5 s of input); at 2.0M/s, 13,455,666/s (7.43 s). Those rounds are
OK by the definition (every message answered, logs identical) but the cells fell
behind: the tick sender was up to 3.5 s behind its schedule at 2.0M.

**Cost, recorded and not scored.** The prediction expected 0.6 to 1.0 µs of server
CPU per message. The shard's CPU was one core for the whole window at every rate
(0.999 to 1.004 µs per message at 1M/s, 0.559 to 0.729 at 2.0M), so it measures a
thread that never sleeps, not the cost of a message. The client used 1.10 to 1.27 µs
per message at 1M/s, above the expected 0.4 to 0.7: the tick sender spins between
ticks (seen in the smoke).

**Not done.** Claim 5 says "Plotted"; the site has no plot of it yet. The table above
is the series.
