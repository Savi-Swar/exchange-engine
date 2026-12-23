# Prediction: a faulty week through the auction service (bidder timeouts under load, pacing over 7 days)

Written 2026-12-23, before any scored run. Pushed with the harness
(`scripts/auction_faults.py`, `scripts/auction_faults_job.sh`), the scorer
(`scripts/auction_faults_score.py`) and its tests (`tools/tests/test_auction_faults_score.py`).
This text is frozen once pushed; the outcome goes below it, and corrections go in a dated
addendum.

## Why

The roadmap row asks for "1M auctions/s aggregate, bidder timeout handling, budget pacing
within 1% of daily target over a 7-day run". Audit at e573169:

- **1M auctions/s: met as restated, not re-run here.** 1M/s per core in process, and
  1,049,960 to 1,049,980/s over binary entry with in-process bidders
  (`bench/predictions/2026-12-17-auction-1m.md`). With remote bidders each auction costs
  one bid call per bidder; exploration below measured about 1.0 to 1.1 ms of CPU per
  auction with 4 remote bidders on one 4-vCPU runner, so 1M/s that way is about a
  thousand cores: a fleet, as DESIGN 11.3 says.
- **Bidder timeouts: built and tested, never measured under load.** The fan-out deadline,
  the deadline timer and the circuit breaker pass `tools/tests/test_auction_service.py`
  and `test_auction_deadline_timer.py` at about 80 auctions. Every committed service row
  has 0 bidder timeouts; the callback A/B and the EBA1 cell used in-process bidders.
- **Pacing: met in `pacing_sim`, never through the service.** The README's 4 runs and a
  re-check this session (seeds 1 to 10 at 20 and 100 advertisers: 8,400 of 8,400
  advertiser-days within 1%, worst 0.76%) run the core with synthetic bids. Through the
  service, bids arrive over the network, time out, and a bidder can vanish for part of a
  day.

This cell measures the open parts on the real service: what a publisher sees when a bidder
hangs, dies or flakes at a steady rate, and whether every advertiser still lands within 1%
of its daily budget on each of 7 simulated days.

## What runs

Each scored job is one offload run on one free 4-vCPU GitHub runner, default label
(ubuntu-24.04, as the earlier auction series):

    offload -t 45 Savi-Swar/exchange-engine <sha> "bash scripts/auction_faults_job.sh --mode week"

`<sha>` is the commit that adds this file (it holds the harness, scorer and tests as frozen
here). Each runner is scored with
`python3 scripts/auction_faults_score.py build OUT.json RUN=auction-faults.json ...` at the
same commit, and `check OUT.json` must pass on the committed result.

A Release build of `auction_server`, `bidder_sim` and `auction_loadgen`, then
`scripts/auction_faults.py --mode week` with its defaults, which are the scored config:

- **One `auction_server`** (gRPC callback API), `--tmax-ms 50`, `--breaker-failures 5`,
  `--breaker-ms 1000`, `--auctions-per-day 400000`, `--pacing-interval 1000` (400 controller
  steps a day), `--seed 1`, its log on the runner's disk.
- **4 in-process bidders** (advertisers 0 to 3) and **4 remote `bidder_sim` processes**
  (advertisers 4 to 7), each its own process on loopback:
  - B0 (4) healthy, mean price 1.0 units: the control.
  - B1 (5) flaky: hangs past tmax on 5% of its calls (`--drop-prob 0.05`), all week.
  - B2 (6) faulted: healthy except on days 1 and 3 (below).
  - B3 (7) always slow: answers after 80 ms (`--delay-ms 80`), past tmax on every call.
- **One `auction_loadgen`**, gRPC, 512 blocking threads, `--schedule even` (calls due one
  every 1/R; PR 160), R = **2,000 auctions/s**, except day 5 (below).
- **Budgets.** First a calibration server, every budget unlimited, 100,000 auctions at R,
  with the same bidders; its log gives each advertiser's unthrottled spend per auction.
  Budgets for the week = a fraction of that x 400,000: B0 0.5, B1 0.4, B2 0.4, B3 0.5, and
  the 4 local bidders (one shared `--budget`) 0.5 of the lowest local's.
- **The week.** One server for all 7 days of 400,000 auctions each; the server rolls the day
  over every 400,000 auctions. Consecutive loadgen runs (phases) whose counts add up to
  exactly one day each:
  - day 1: B2 is sent SIGSTOP at 40% of the day, inside a running phase (by time: 80 s after
    the phase starts), and SIGCONT at 60%, before the next phase starts (a hang: the
    connection stays up, no answers);
  - day 3: B2 is sent SIGKILL at 40% (inside a phase), and restarted on the same port at 60%,
    before the next phase starts (dead: connection refused);
  - day 5: `--schedule burst` with 64 threads, the load generator's old default (bursts of
    64 calls every 32 ms), to show the breaker's burst sensitivity (Limits);
  - days 0, 2, 4, 6: no new fault. B1 flaky and B3 slow all week.
- **Recorded:** per phase, the loadgen's JSON, the server's Stats as the loadgen prints them
  (per bidder requests, bids, timeouts, errors, skipped, breaker state) and their change over
  the phase, every process's CPU (/proc), busy cores, bidder threads, the server's RSS; at the
  end, `auction_loadgen --verify-log` on the server's log, and the scorer's `logtable` on the
  same log (budgets, spend per advertiser per day, auctions per day, seq order, first bid of
  each advertiser after each recovery phase starts, the log's sha256). The log itself (about
  300 MB) is deleted on the runner after it is read.

**Runners.** Three scored runners, each its own dispatch, one in flight at a time; runners
are never pooled, and each claim holds only if it holds on all three.

- *Replaceable (infrastructure only), named in advance:* no runner assigned; the runner
  lost (offload.log has no `--- rc=` line); offload's time limit reached before the harness
  starts; apt-get or cmake failing. "Before the harness starts" means offload.log has no
  `harness: start` line (the job script prints it just before `auction_faults.py`).
- *Scored, never replaced:* any failure after `harness: start`, whatever its cause: a server,
  bidder, loadgen or harness crash, a non-zero exit, the time limit, a partial result. That
  runner's raw result goes to the scorer as it is; with no raw result it is scored as an
  empty one, and every claim is false for it.
- *Cap:* at most 3 replacements (6 dispatches). If they run out, the missing runners are
  scored as empty results (every claim false).
- *Log:* the outcome lists every dispatch: offload run id, CPU model, block devices (`disks`
  in the raw result, or `lsblk` in offload.log), and outcome (scored, or replaced and why).

## Claims

Every bound is in `scripts/auction_faults_score.py` as written here, and
`tools/tests/test_auction_faults_score.py` pins each one to the number below. The bounds
that depend on the config (claims 4 to 6 and 11) are computed by the scorer from the raw
result's own args (R, tmax, fault start and end, day, breaker window), and the scorer
scores only the config above: a raw result with any other args fails every claim, as does
one without the 9 phases in order (d0, d1-before, d1-after, d2, d3-before, d3-after, d4,
d5, d6) or without `partial: false`. "Even phases" are the phases of days 0 to 4 and 6. A
missing figure makes its claim false.

The confidence after each claim is for the claim holding on all 3 runners together.
"Pinned" means at least 95%.

1. **Every auction answered once, and the log replays (pinned, ≥95%).** Every phase's loadgen exits
   0 with 0 errors; 2,800,000 auctions answered; the log holds 2,800,000 auctions with seqs
   1, 2, 3, ... in order, and `--verify-log` prints `identical`.
2. **The deadline holds under load and faults (pinned, ≥95%).** In every even phase, the stall's
   onset and the kill included, RTT p99.9 is at most **54,525 µs** as the loadgen reports it
   (a bucket's lower bound; the true p99.9 is under 56.62 ms, tmax + 6.6 ms). Exploration:
   50,331 µs in all 8 even phases of all three weeks (E2, E3, E4).
3. **No answer is late by more than 20 ms (less sure, 75%).** In every even phase the
   largest RTT is at most **70 ms** (exact). Exploration: 52.1 to 55.4 ms (E2, E3, E4).
4. **A hang costs about one tmax of auctions, then the breaker holds (pinned, ≥95%).** In day 1's
   stall phase B2's timeouts are at most 1.5 x R x (tmax + 5 ms) + stall seconds / breaker
   window + 10 = **215** (1.5 x 2,000 x 0.055 = 165, plus 40 s / 1 s = 40, plus 10; the
   stall is 20% of a 400,000-auction day at R: 40 s, 80,000 auctions), and B2 is skipped on at least 0.9 of
   the stall's R x 40 s = 80,000 auctions. Without the breaker it would time out on all
   80,000. Exploration: 141 timeouts, 79,887 of 80,000 skipped (E3, 40 s); 141 and
   79,886 (E4); 109 and
   19,925 of 20,000 (E2, 10 s). R x tmax = 100 plus about one probe a window.
5. **A dead bidder costs as little (pinned, ≥95%).** In day 3's kill phase B2's errors are at most
   the same **215**, and B2 is skipped on at least 0.9 x 80,000 auctions. Exploration:
   73 errors, 79,956 of 80,000 skipped (E3); 69 and 79,957 (E4); 52 and 19,981 of 20,000 (E2, 10 s).
6. **A bidder that comes back is used again within 2.5 s of auctions (pinned, ≥95%).** After the
   SIGCONT and after the restart, the first auction in the log with a bid from B2 comes at
   most **5,000** auctions (R x 2.5 s) after the recovery phase's first seq, counted in the
   log's seqs from the server's own auction count at the phase start (the log has no
   timestamps, so this is a count of auctions, not seconds). Exploration: 97, 90 and 98 after
   SIGCONT, 2,091, 2,098 and 2,088 after the restart (one breaker window) (E3, E4, E2).
7. **A healthy bidder is not hurt (pinned, ≥95%).** B0's timeouts plus errors are at most **0.1%**
   of its requests over the even phases. Exploration: 0 in all three.
8. **The flaky bidder is counted right (pinned, ≥95%).** B1's timeouts are **4.5% to 5.5%** of its
   requests over the even phases, and it is skipped on at most **5%** of the even phases'
   auctions. Exploration: 4.977% and 0.38% skipped (E3); 4.978% and 0.23% (E4); 5.008% and
   1.21% (E2).
9. **The breaker's burst sensitivity shows (less sure, 80%).** On day 5 (burst, 64
   threads) B1 is skipped on at least **5%** of the day's 400,000 auctions (20,000). Exploration: 20.4% (E3), 20.4% (E4), 17.9% (E2). This is a
   limit being shown, not a feature.
10. **Every advertiser-day within 1%, from the exchange log (less sure, 85%).** For the
    7 advertisers that bid in time (all but B3) on each of the 7 days, |spend / budget - 1|
    is at most **1%**, B2's fault days included: 49 of 49; and no advertiser-day over budget.
    Spend is summed by the scorer from the log's clearing prices, not read from the server's
    counters. Exploration (budget fraction 0.6 for B2, day 100,000): 48 of 49, worst of the
    48 0.17%; the miss was B2 on its kill day, 1.73% under (see Limits: feasibility).
    Scored config: 49 of 49 in E3 (worst 0.093%) and E4 (worst 0.10%).
11. **Keeps up (pinned, ≥95%).** Every phase answers at least 0.98 x the config's R (1,960/s),
    the loadgen's count over its own seconds. Exploration: 0.997 to 0.9999; at least 0.99926 in E3 and E4.

## Resolution of each figure

- **RTT p99.9** (2): `LatencyHistogram` returns the lower bound of the bucket the p99.9 falls
  in; between 33.55 and 67.11 ms a bucket is 2.097 ms wide (1/16 of the power of two). The
  bucket lower bounds near tmax are 50,331, 52,428 and 54,525 µs; a p99.9 that passes is
  under 56,623 µs.
- **RTT max** (3) is the exact largest value in ns, written in µs (integer division).
- **Counts** (1, 4 to 8, 9) are exact counters: the server's Stats per bidder, the loadgen's
  counts, the log's records. Phase deltas are differences of cumulative counters read after
  each phase.
- **Fault timing** (4, 5): the fault is sent by a timer in the harness 80 s into the phase,
  so the stall's length in auctions is known to within the harness's timer and the
  loadgen's start-up (milliseconds, a few auctions at R); the bounds are wider than that by
  far.
- **Recovery** (6) is counted in auctions in the log, exactly; it is not a wall-clock
  measurement.
- **Pacing** (10) is exact integer micros from the log; 1% of a day's budget is tens of
  millions of micros.
- **Rates** (11) are the loadgen's count over its steady-clock seconds, printed with 6
  significant digits: far finer than 0.98.

## The disk in the answer path

The exchange writes its log in the answer path. Each auction's record (87 bytes on
average in E3) is appended, under the engine mutex, to a `std::ofstream` with a 1 MiB
buffer (`src/auction/auction_log.h`). So about every 6 s at R, one 1 MiB `write()` goes to
the page cache while the mutex is held. Nothing calls fsync; the log is flushed once, at
shutdown. A buffered write normally returns in well under a millisecond, but it can block
when the kernel throttles dirty pages or the filesystem's journal waits on a slow device.
A 1.2 s block (the fsync stalls the exchange lane measured on the "MSFT NVMe Accelerator"
runners, EPYC 9V74/9V45) would hold every auction behind the mutex: at 2,000/s about 2,400
auctions, more than 0.1% of any phase, so claims 2 and 3 would fail on that runner, and 6
and 11 could too. The loadgen writes its JSON only after its run; `bidder_sim` writes
nothing. The calibration server and the week's server each write one log; the scorer's
`logtable` reads it after the server exits.

So before freezing, one runner of that family was drawn on purpose: the job script's
`FAULTS_GATE_CPU='9V74|9V45'` skips any other CPU before building. The rule was written
into the session notes before the first draw: claims 2, 3, 6 and 11 keep the wording below
only if that run completes and, in every phase each reads, p99.9 is at most 52,428 µs, the
largest RTT at most 62 ms, recovery at most 3,000 auctions and keep-up at least 0.99 x R;
anything else, or no such runner in 4 draws, would have moved all four down (2 to 80%, 3 to
60%, 6 and 11 to 90%). Draw 1 (51254713722) was an EPYC 7763 and skipped. Draw 2 (E4,
51255559834) was an AMD EPYC 9V45 with a "MSFT NVMe Accelerator v1.0" disk holding the
work directory, and ran the scored config: p99.9 50,331 µs in every even phase, largest
RTT 52.4 to 54.5 ms, recovery 90 and 2,098 auctions, keep-up at least 0.99934, all 11
claims held. The rule was met, so 2, 6 and 11 stay pinned and 3 stays at 75%. One run
does not rule out a stall on another runner of that family; Limits says what one would do.

## Noise and how a difference is read

Every claim is a threshold, scored on every phase or fault of every runner, so there is no
A/B. Runner families explored: AMD EPYC 7763 (E1, E2), Intel Xeon 6973P-C (E3), and AMD EPYC 9V45 with the
MSFT NVMe Accelerator disk (E4).
The scored runners are whatever the default label assigns; the outcome records each one's
CPU and disks. At R = 2,000/s the machine was 1.8 to 2.2 of 4 cores busy on the EPYC 7763
(E2), 1.09 to 1.21 on the Xeon 6973P-C (E3) and 0.85 to 1.04 on the EPYC 9V45 (E4). The EPYC 7763 ceiling (E2) kept healthy
bidders at 0 timeouts up to 4,000/s offered; at 5,000/s it ran out of cores.

## Exploration (unscored)

Offload runs at the harness's commits, ids and labels as in the session notes:

- E1 (51236896163, AMD EPYC 7763, commit 0a04f96, burst schedule, 512 threads, ceiling with
  4 healthy remote bidders): bursts of 512 auctions made RTT p50 56 to 67 ms
  at 2,000/s, over tmax, with healthy bidders timing out: why the cell uses `--schedule even`.
- E2 (51241845320, AMD EPYC 7763, commit 05dfb34, even schedule): the ceiling with 4 healthy remote bidders: 997/s at 1,000 offered
  (RTT p50 0.49 ms, p99.9 1.4 to 1.7 ms), 1,993 to 1,994/s at 2,000 (p99.9 3.5 to 5.0 ms),
  3,976 to 3,981/s at 4,000, still 0 bidder timeouts; at 5,000 offered 3.8 cores busy and
  5,532 to 7,534 timeouts. Then a short week: day 100,000 auctions (not the 50,000 the
  notes' plan said), interval 250, B2's budget 0.6 of unthrottled; a 10 s stall and kill.
  The scorer scores it as all false (another config); the figures quoted under each claim
  were read from it with the same summaries.
- E3 (51244247867, Intel Xeon 6973P-C, the scored config at 0967a6f): rc=0 in 24.75 min;
  all 11 claims held (scored with the final scorer). Figures below each claim.
- E4 (51255559834, AMD EPYC 9V45, MSFT NVMe Accelerator disk, the scored config at
  8447975, drawn by the CPU gate; draw 1, 51254713722, was an EPYC 7763 and skipped):
  rc=0 in 24.6 min; all 11 claims held. Figures below each claim, after E3's.
- E3 and E4 ran the burst day with the PR 160 head of that time, whose burst arm computed
  `1e9 * (i / p)`: 1 ns off the old schedule on about 2% of due times. The scored runs use
  the exact old expression (PR 160's final head).
- A functional smoke on the Mac (tiny rates) found the burst schedule's effect on the
  breaker (Limits).

## Limits, known before

- **The breaker counts consecutive failures in the order they are judged.** A burst's
  successes are judged within milliseconds and its hangs together at the deadline, so bursty
  arrivals open the breaker on a bidder that fails only 5% of the time (claim 9). Measured on
  the Mac (functional, 500/s, 64-call bursts): 56 to 71% of auctions skipped the flaky
  bidder; computed, not measured: about 22% of 64-call bursts at p = 0.05 have 5 or more
  drops. Even arrivals also open it about once a day (1.21% of even-phase auctions skipped in E2,
  0.38% in E3). A
  breaker that judges by a time window is a later row; the server is unchanged here.
- **Pacing feasibility.** Pacing only holds bids back; it never raises them, so an
  advertiser that loses part of the day can catch up only up to its unthrottled rate.
  Let f be its budget as a fraction of its unthrottled daily spend. B2 is paced evenly at
  f until the fault at 40% of the day (it has spent 0.4 f), spends nothing for the next
  20%, and has the last 40% to spend the remaining 0.6 f: a rate of 0.6 f / 0.4 = 1.5 f of
  unthrottled. At f = 0.4 (scored) that is 60%; at f = 0.6 (E2) it is 90%, with the
  controller's lag on top, and B2 missed by 1.73% on the kill day. Even a controller that
  knew the outage was coming would need f / 0.8 for the 80% of the day it can bid (50% at
  0.4, 75% at 0.6). Budgets above about 1 / 1.5 = 0.67 of unthrottled cannot be met
  after this outage at all.
- **The log write is in the answer path.** The exchange appends each auction's record under
  its engine mutex; one buffered `write()` of 1 MiB goes to the page cache about every 6 s
  at R, with no fsync. A page-cache stall there (dirty-page throttling, a journal waiting
  on a slow disk) stalls every auction behind the mutex. A dedicated writer thread fed by
  a queue would take it off the path; that is a later row, and the server is unchanged here.
- **The day is a count of auctions** (`--auctions-per-day`), known to the controller, not
  wall-clock time with a traffic forecast. Real pacing has to predict the day's volume; this
  cell does not test that.
- **One runner, loopback.** Bidders, exchange and load generator share 4 vCPUs; no network
  between them. `bidder_sim` is a sync gRPC server.
- **Remote bidders are 4.** The roadmap's 1M/s is not measured with them (see Why).
- **The log is not kept** (deleted on the runner after `--verify-log` and `logtable` read it);
  its sha256 and the table are in the result.

## Addendum 1: review corrections, before any scored run (2026-12-23)

Written after review of the first pushed text (043a39c), before any scored dispatch. The
text above is unchanged; these lines correct or sharpen it. No claim, bound or
probability changes.

- **The scorer now enforces what the claims section says.** At 043a39c only a different
  config failed every claim; a partial result or a missing or reordered phase failed only
  claim 1. The scorer now fails all 11 for a runner unless all of these hold: its args
  equal the scored config as a whole (same keys, values and JSON types, so `rate: 2000.0`
  or an extra key is another config); its `partial` is false; it has the 9 phases in order;
  and its raw `commit` equals the scored commit given to `build --commit SHA`. A raw result
  that is missing, empty, truncated or not a JSON object is scored as an empty one. The
  cell needs exactly 3 runners with distinct run ids: fewer, more or a repeated id fails
  every claim. `check` also verifies each runner's commit, disks and work device. Claim
  10 is compared in integer micros (`100 x |spend - budget| <= budget`), so exactly 1%
  holds. The harness writes its raw result atomically (temporary file, then rename).
- **The scored SHA is recorded.** The outcome gives the dispatched commit, and `build`
  is run with `--commit` set to it.
- **Pacing feasibility.** "Budgets above about 1 / 1.5 = 0.67 of unthrottled cannot be met
  after this outage at all" holds for the evenly paced controller only. A controller that
  knew the outage was coming could meet budgets up to 0.8 of unthrottled.
- **The even arm changed too.** Besides the burst arm, PR 160's final head changed the
  even arm from `1e9 * (k / R)` to `1e9 * k / R`; due times differ by at most 1 ns from
  what E3 and E4 ran.
- **CPU per auction.** "About 1.0 to 1.1 ms of CPU per auction" is the EPYC 7763's figure
  (E2's ceiling). Summed over every process in the week's even phases it was 0.50 to 0.59 ms
  on the Xeon 6973P-C (E3) and 0.43 to 0.53 ms on the EPYC 9V45 (E4); 1M/s with remote
  bidders is still hundreds of cores.
- **E1's RTT p50** was 56.6 to 67.1 ms (bucket lower bounds 56,623 and 67,108 µs), not
  "56 to 67".

## Outcome (2026-12-23)

**11 of 11 claims held on all 3 runners.** No runner was replaced.

The scored commit is `ec4f3d8185010440a94c5265a87765444a54446a`, the PR head that review
cleared, merged as `caf0cf0` with the same tree. Each runner was one dispatch of
`offload -n -t 45 Savi-Swar/exchange-engine ec4f3d8185010440a94c5265a87765444a54446a "bash scripts/auction_faults_job.sh --mode week"`
on the default label, one in flight at a time. The score is
`bench/results/faults-week-auction-score-gha-51284793698-51289663917-51294615086.json`, built with
`build OUT --commit ec4f3d8185010440a94c5265a87765444a54446a` from the three raw results
(byte copies in `bench/results/faults-week-auction-gha-<run>.json`); `check` passes on it.

Every dispatch:

| Offload run | CPU | Disk holding the work directory | Started (harness, UTC) | Result |
|---|---|---|---|---|
| 51284793698 | Intel Xeon 6975P-C | not recorded: `/dev/mapper/cow-root`, with an EBS volume, instance NVMe and zram present | 08:18:40 | scored: `--- rc=0`, 1,508 s |
| 51289663917 | AMD EPYC 9V74 | MSFT NVMe Accelerator v1.0 150G (`/dev/nvme0n1p1`) | 08:44:39 | scored: `--- rc=0`, 1,481 s |
| 51294615086 | AMD EPYC 7763 | Virtual Disk 150G (`/dev/sda1`) | 09:11:07 | scored: `--- rc=0`, 1,487 s |

All three logs have the `harness: start` line, every raw result has `partial` false, its
commit is the scored one and its build path is `/home/runner/work/offload/offload/build`.
Their log sha256 values and start times differ, so they are three runs, not one result
counted three times.

| Claim | Held | Measured (Xeon 6975P-C / EPYC 9V74 / EPYC 7763) | Bound |
|---|---|---|---|
| 1 answered, logged, replayed | yes | 2,800,000 of 2,800,000 answered on each, 0 errors, log in order, replay identical | all |
| 2 RTT p99.9, even phases | yes | 50,331 µs in all 24 even phases | ≤ 54,525 µs |
| 3 largest RTT, even phases | yes | 55.4 / 58.9 / 56.6 ms | ≤ 70 ms |
| 4 hang | yes | 141 / 140 / 136 timeouts; 79,883 / 79,894 / 79,906 skipped | ≤ 215; ≥ 72,000 |
| 5 kill | yes | 69 / 78 / 77 errors; 79,956 / 79,960 / 79,965 skipped | ≤ 215; ≥ 72,000 |
| 6 recovery (after hang, after kill) | yes | 92 and 2,099 / 90 and 2,095 / 87 and 1,775 auctions | ≤ 5,000 |
| 7 healthy bidder B0 | yes | 0 failures in 2,400,000 requests on each | ≤ 0.1% |
| 8 flaky bidder B1 | yes | timeouts 4.977% / 4.979% / 4.982%; skipped 0.231% / 0.242% / 0.227% | 4.5% to 5.5%; ≤ 5% |
| 9 burst-day B1 skips | yes | 18.52% / 9.46% / 5.94% | ≥ 5% |
| 10 pacing, from the log | yes | 49 of 49 advertiser-days within 1% on each; worst 0.098% / 0.280% / 0.113%; none overspent | all within 1% |
| 11 keep-up | yes | lowest phase 0.9993 / 0.9994 / 0.9992 of R | ≥ 0.98 |

What the result says and does not:

- **Claim 9 was closest to its bound.** The EPYC 7763 skipped B1 on 5.94% of the burst day,
  against a floor of 5%. In this draw the burst-day skip share fell as the runner got
  busier: the EPYC 7763 had the most cores busy (1.40 to 1.99 of 4 per phase) and opened
  the breaker least. Limits says why bursts open the breaker; three runners show the
  order, not a cause.
- **The runner draw.** The three runners were three CPU families, and one was the EPYC 9V74
  family on which Raft loop stalls were common in other series; no stall reached a claim
  here. The Xeon 6975P-C ran on AWS with its work directory on a copy-on-write root, a disk
  layout this series had not explored. No runner was a Xeon 6973P-C (E3) or EPYC 9V45 (E4).
- **The roadmap's row.** Bidder timeout handling under load, and budget pacing within 1% of
  each day's target over a 7-day run, are met as this prediction defines them: a day of
  400,000 auctions at 2,000/s through one gRPC exchange, 4 remote bidders and the load
  generator on one 4-vCPU runner over loopback. The 1M auctions/s part of the row is
  not measured here (see Why).
- **Claim 9 against exploration.** E2, on the same CPU model as the scored EPYC 7763,
  skipped B1 on 17.9% of the burst day, and exploration ran 17.9% to 20.4%, against 9.46%
  and 5.94% here on the EPYC 9V74 and EPYC 7763. An ordering, not a cause.
- **The NVMe rule held on the EPYC 9V74 too.** The rule written before draw 1 (Disk and
  answer path) asked of a runner of that family: p99.9 at most 52,428 µs, the largest RTT at
  most 62 ms, recovery at most 3,000 auctions and keep-up at least 0.99 x R in every phase
  each claim reads. The scored EPYC 9V74 had p99.9 50,331 µs, largest RTT 58,856 µs (59,327
  µs on the burst day, which claim 3 does not read), recovery 2,095 auctions and keep-up at
  least 0.99944.
- **One auction settled by the deadline timer.** The EPYC 9V74's server reported
  `settled_by_timer` 1 at exit: for one auction, gRPC had not yet delivered a late call's
  status 5 ms after the deadline, so the timer settled it. It is the first non-zero count
  in a week run of this series (E3 and E4 had 0; E2's ceiling sweep, run past that CPU's
  capacity, had 3,984). It touches no claim: the auction was answered and logged like any
  other.
