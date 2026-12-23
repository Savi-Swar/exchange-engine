# Prediction: 100M New orders in one competition week, two chained parts per day

Written 2026-12-23, before the scored week is dispatched. It is pushed with the scorer
(`scripts/compete_week_score.py`) and its tests (`tools/tests/test_compete_week_score.py`).
This text is frozen once pushed. The outcome goes below it, and corrections go in a dated
addendum.

## Why

The roadmap row is "100M orders processed in competition week, no incident". The met
week (run 48311845440, `bench/predictions/2026-12-09-compete-week-rate.md`) processed
100,050,995 messages, of which 63,402,397 were New orders. Control decided that "orders"
means New orders. At the met week's mix, 100M New orders is about 158M messages, which is
more than one 4-vCPU runner can carry in a day inside a job's time limit. So each
simulated day now runs as two chained jobs (#158 `--resume`, #161 parts). Part 0 trades
the day's first half of New orders and stops, keeping its resting orders. Its shard logs
and a carry file travel to part 1 as an artifact. Part 1 starts the same venue from those
logs on a fresh runner, and the bots adopt their orders and positions back. Part 1 then
trades to the day's total.

## What runs

One `compete-week` workflow run, dispatched by hand:

    gh workflow run compete-week.yml -R Savi-Swar/exchange-engine --ref profile/try-compete-100m-week \
      -f days=7 -f parts=2 -f unit=new_orders -f target=100000000

`profile/try-compete-100m-week` is pushed at `<sha>`, the commit on main that adds this
file. That commit holds the harness, the scorer and the tests as frozen here, and it is a
descendant of 52187af (#161); see Limits for what main added since.

Every other input is the workflow's default, which is the met week's configuration:

- 200 bots per day: the mix mm 0.2, noise 0.2, momo 0.1, meanrev 0.12, arb 0.1, fix 0.14,
  flood 0.02, vanish 0.04, badfix 0.04, slowws 0.04.
- cpp hosts, seed 1, tick 50 ms.
- Think times: mm, noise and vanish 150 ms, fix 225 ms, flood 300 ms. flood_burst 5.
- badfix_delay_s 300; 3 shards, 8 symbols, max_open_orders 500.
- day_seconds 18,000 (a cap; each part ends on New orders), incidents_fail true.

The plan sets day_orders = ceil(100,000,000 / 7) = 14,285,715. Seven days at that close
give 100,000,005, which leaves 5 New orders of headroom. Part 0 closes at 7,142,858 of the
day's New orders and part 1 at 14,285,715. Both count every New record in the day's shard
logs.

The workflow runs the day matrix (7 part-0 jobs) and then the day2 matrix (7 part-1 jobs);
every day2 job waits for the whole day matrix. Both matrices run at most 4 jobs at once, so
there are never more than 4 compete jobs in flight. A merge job then builds the week.

**Expected time.** At full size, three parts have run: 51250573655's part 0 and both
parts of 51298056582 (below). They traded 7.14M New orders in 12,425.6, 12,453.0 and
12,494.9 s (575, 574 and 572 New/s), and their jobs took 12,555, 12,588 and 12,688 s of
the 21,000 s limit. Per part:

- expected about 12,450 s of trading and a job of about 12,600 s;
- worst case allowed by claim 9 (500 New/s): 14,286 s of trading;
- claim 12 caps the job at 17,850 s, 0.85 of the timeout. The cut-to-3-parts rule (a part
  within 15% of the timeout) is the same line.

The week runs on whatever CPUs GitHub assigns to each job (exploration drew AMD EPYC
7763, Intel Xeon 6975P-C and Intel Xeon Platinum 8573C), and each part's result records its
CPU model (`machine_before`, `machine_after`). Wall clock is two waves of part 0 and then
two waves of part 1. That is about 4 x 12,600 s,
so about 14 h plus queueing.

**Recorded** in every part's result JSON (`day-N.json`, `day-N-part1.json`, each with
`dbg/`):

- the day line: wall, New orders, messages, busy CPU, ended_by, barrier, resumed,
  adopted_orders;
- checks: replay, reconcile, part_end_mismatches, adopt_mismatches, badfix;
- the carry's size;
- the commit and the run id.

Each part's `dbg/` also holds the barrier files (`sync-partN/`) and their mtimes in ns
(`sync-partN.mtimes`). Each job uploads its timings (`timings-day-N`, `timings-day2-N`).
The merge job writes `compete-week/compete-week-*.json`.

## Scoring

A verifier downloads every artifact of the scored run into an empty directory and scores
it at `<sha>`:

    gh run download <RUN_ID> -R Savi-Swar/exchange-engine -D art
    python3 -I scripts/compete_week_score.py build week-score.json --commit <sha> --run <RUN_ID> art
    python3 -I scripts/compete_week_score.py check week-score.json

The scorer uses the standard library only and needs no build. `build` keeps everything the
claims read: the 14 part results whole, the 14 barrier mtime lists, the 14 timings and the
merged week. It adds a summary per part and each claim's verdict. `check` recomputes them
from what it kept and exits 1 if anything differs.

**The gate.** Every claim is false unless all of the following hold:

- all 14 part results and exactly one merged week are present, and nothing else;
- every part's `config` equals the scored config above. The scorer's `SCORED_PART_CONFIG`
  holds the config without `part`, `day_index` and the prose `think_ms_reason`. Each part
  must also name its own day and part.
- `--commit` is the full 40-hex `<sha>`;
- every part and every one of the week's 14 jobs records a commit of 7 or more hex digits
  that is a prefix of `<sha>`, and the run id `<RUN_ID>`;
- the week says target 100,000,000, unit new_orders, 7 days expected, none missing, 2 parts
  per day, and commits = [the first 7 digits of `<sha>`].

A missing figure makes its claim false. A missing, empty, truncated or non-object part or
week file fails the gate, and so does a part field of the wrong type. A figure of the wrong
type fails its own claim. None of these crash the scorer, and the tests cover each case.

**Which New-order figure counts.** It is each part's top-level, log-derived `new_orders`,
summed over the 14 parts. That is the figure the merge sums and the unit the close
counts: `new_total()`, every New record in `input.bin`. It includes the sizing probes'
New orders, which reach the shards before the day loop. In part 0 the probes add about 288
a day, 0.004% (288 in both full-size and small exploration runs). Part 1 has no probes.
The day line starts its count after the probes, so the day lines alone would close about
288 a day short and land about 2,000 under 100M.

## What "met" means for the roadmap row

The row "100M orders processed in competition week, no incident" is met if claims 1, 3, 4
and 5 hold together: at least 100M New orders, incident-free, every log replays
identically, and every account reconciles. Claims 2 and 6 to 12 test the two-part design
and the sizing. A miss on one of them is a finding about the design or the runners, not on
its own a failed row, unless it also breaks 1, 3, 4 or 5.

## Claims

Each claim is for the whole week (all 14 parts or all 7 days), and the probability is for
it holding on this one run.

1. **target_met (0.85).** The week's `new_orders` equals the sum of the 14 parts' top-level
   `new_orders`, is at least 100,000,000, and the week says `target_met: true`.
2. **Every part ends by its New-order target (0.9).** Every part's `ended_by` is "new-order
   target", never the 18,000 s cap.
3. **Incident-free (0.6).** The week's incidents are [] with `incident_free: true`, and
   every part's incidents are [].
   - The met week ran 0, and so did the full-size part 0 and both small-run parts.
   - The boundary checks are new: barrier exits, part-end and adopt checks, a second FIX
     gateway id.
   - This is the first full week through them.
4. **Logs replay identically (0.95).** Every part's `logs_replay_identically` is true, and
   so is the week's.
5. **Every account reconciles (0.85).** In every part, `mismatches` and `harness_failures`
   are [].
   - Part 0 reconciles 184 accounts: the 200 bots less the 8 badfix and the 8 slowws.
   - Part 1 reconciles at least 176, because the 8 vanishers stay gone.
   - The week's `reconciled_account_days` is the sum.
6. **Part-end and adopt mismatches are 0 (0.85).**
   - `part_end_mismatches` is [] in all 14 parts.
   - `adopt_mismatches` is [] in all 7 part-1s, each checking 148 accounts (every gRPC
     trading account).
   - Part 0 adopts nothing.
7. **Barrier files complete and ordered (0.9).** For every part:
   - `go` and `drain` exist;
   - there are as many `ready.<pid>` files as the barrier's processes, and as many
     `stopped.<pid>` files as the processes it signalled, so missing_phase over the
     signalled set is empty;
   - no `ready.<pid>` is newer than `go`, and no `stopped.<pid>` is newer than `drain`.
8. **Part 1 resumes exactly part 0 (0.9).** For every day:
   - part 1's three shards each print a "resumed N messages" line, and the Ns sum to part
     0's messages;
   - the resume takes at most 60 s;
   - part 1 adopts exactly part 0's carried open orders.
   - The full-size day resumed 11,270,337 messages in 2.5 s, and the small run resumed
     473,911 in 0.3 s. 60 s is 24 times the full-size figure.
9. **New/s per part 500 to 680 (0.8).** For every part, day-line New orders over its
   trading wall falls in this range.
   - Exploration: 575, 574 and 572 (the three full-size parts), 597 (600 s day), 614 and
     567 (small run).
   - The met week was 568 to 596.
   - Runner CPUs vary: EPYC 7763, Xeon 6975P-C, Xeon Platinum 8573C.
10. **Busy-CPU median 1.3 to 3.4 of 4, never over_limit (0.8).**
    - Exploration: 2.22, 2.70 and 2.59 (the three full-size parts), 2.20 (600 s), 3.02 and
      1.60 (small).
    - The met week was 1.99 to 3.07.
    - over_limit is a median above 3.6.
11. **badfix answered (0.9).** `badfix_unanswered` is 0 in every part.
12. **Every job under 0.85 of its timeout (0.9).** Every part's `timings` `total_s` is at
    most 17,850 s. Full-size jobs so far: 12,555, 12,588 and 12,688 s.

The tests pin each bound to the numbers above, and they show that each bend of one figure
breaks its claim and only that one.

## Failure rules (named before the run)

- **Part 1 that cannot resume.** A refused `--resume` (an unclean stop of part 0, a carry
  whose logs do not replay or do not match its checksums) fails that day2 job in its
  trading step. The step "A part that cannot resume fails the day" raises an error that
  names the week as failed. That day has no part-1 result, so the gate fails and every
  claim is false. Part 1 is never rerun on fresh logs.
- **No job of the scored run is rerun.** `gh run rerun` is never used on it: rerunning one
  day job would rerun every day2 job, since all of them depend on the whole day matrix, and
  that would change days that already ran.
- **What may be re-dispatched, and how often.** A new workflow run at the same `<sha>`, with
  the same inputs, on the same branch, replaces the whole run only if every job that failed
  in it failed before its trading step (`day-N` or `day-N-part1`) started, for an
  infrastructure cause:
  - no runner was assigned, or the runner was lost;
  - checkout, apt-get, the cmake build, setup-uv or `download-artifact` failed (the service,
    not a missing carry).

  At most 2 re-dispatches (3 runs). A replaced run is not scored and none of its parts are
  reused. Any run in which a trading step started and then failed, for any cause, is scored
  as it is.

- **The log.** The outcome lists every dispatch:
  - its run id;
  - each job's CPU model (`machine_before` in the part's result);
  - whether it was scored, or replaced and why.

  It names the one scored run, and that run's id is the `--run` given to the scorer.

## Exploration (unscored)

| run         | commit                                                     | what                                        | result                                                                            |
| ----------- | ---------------------------------------------------------- | ------------------------------------------- | --------------------------------------------------------------------------------- |
| 51141316095 | 79a2d78 (main 3d87352 + a probe)                           | one 600 s day, carry probe and resume probe | 597 New/s, busy median 2.20; a carried log replayed identically on a fresh runner |
| 51250573655 | 3663736 (before #161's barrier, part-end and adopt checks) | full-size day, parts=2                      | part 0 ran clean (below); part 1 failed loudly on a pack bug fixed in #161        |
| 51308278727 | 00944f2 (#161's final tree)                                | small day, target 600,000, parts=2          | green through day, day2 and merge (below)                                         |
| 51298056582 | 00944f2 | full-size day, parts=2 | green through day, day2 and merge; the day's target met (below) |

- **51250573655, part 0.**
  - Ended by "new-order target" after 12,425.6 s of trading: 7,142,968 New orders (575/s)
    and 11,273,796 messages (907/s).
  - Busy median 2.22 of 4 (p90 2.87), not over_limit; free memory min 59%.
  - 0 incidents, replay identical, 184 accounts reconciled.
  - Carry: 6,093 open orders from 92 accounts, positions for 140 accounts; logs 1.21 GB raw.
  - The job took 12,555 of 21,000 s.
  - The inline pack step then globbed `shard*/...` outside the logroot. tar exited 2 inside
    a pipe without pipefail, so the archive held carry.json alone. Part 1's checksum check
    failed and the day2 step raised its annotation. #161 replaced the step with
    `scripts/compete_carry_pack.sh` under `defaults: run: shell: bash`.
  - Run offline afterwards, the part-end check on part 0 found 0 mismatches over 148 gRPC
    accounts.
- **51298056582**, the full-size day at the scored tree. Both parts ended by "new-order
  target" on AMD EPYC 7763 runners:

  | part | trading wall | New orders (day line) | New/s | msgs/s | busy median (p90) | job total_s |
  |---|---|---|---|---|---|---|
  | 0 | 12,453.0 s | 7,142,771 | 573.6 | 905 | 2.70 (3.28) | 12,588 |
  | 1 | 12,494.9 s | 7,142,973 | 571.7 | 902 | 2.59 (2.88) | 12,688 |

  - Carry: 6,096 open orders from 92 accounts, positions for 138 accounts.
  - Pack: 186,819,203 B of 1,207,494,442 raw (6.5x) in 3.4 s.
  - Download: 3 s. Unpack: 2.818 s, sha256 10 of 10 OK.
  - Resume: 2.5 s. The shards replayed 4,266,546, 4,264,874 and 2,738,917 messages, which
    sum to part 0's 11,270,337.
  - Part 1 adopted all 6,096 orders; adopt_mismatches [] over 148 accounts; part_end 0 in
    both parts.
  - Barrier files: part 0 had 36 ready and 28 stopped (= signalled), part 1 had 28 and 28,
    none out of order.
  - Both parts had 0 incidents, logs that replay identically, 184 and 176 accounts
    reconciled, and 0 badfix unanswered.
  - The day: 14,286,032 New orders (288 probes) against 14,285,715, so target_met and
    incident-free.
  - The scorer scores it as all false (another config and 1 day). Its summaries match
    these figures.
- **51308278727.** Both parts ended by "new-order target":
  - part 0: 488.3 s, 299,970 New (614/s), busy median 3.02;
  - part 1: 529.1 s, 299,972 New (567/s), busy median 1.60.
  - Pack: 8,239,173 B of 50,838,983 raw. Unpack: 0.108 s, sha256 10 of 10 OK.
  - Resume: 0.3 s for 473,911 messages, equal to part 0's.
  - Adopted 6,154 open orders from 92 accounts, positions for 182 accounts;
    adopt_mismatches [] over 148 accounts; part_end 0 in both parts.
  - Barrier files: part 0 had 36 ready and 28 stopped, which equals the signalled count;
    part 1 had 28 and 28; none out of order.
  - Week: target_met, 600,230 New (288 of them probes), incident-free, 360 account-days
    reconciled.
  - The scorer scores it as all false (another config and 1 day); its summaries match the
    figures above.

## Limits, known before

- **Exploration code.** Two runs used 00944f2, the tree of 52187af: the small run
  51308278727 and the full-size day 51298056582. The first full-size part 0 (51250573655)
  and the 600 s day ran earlier code: 3663736, before #161's barrier, part-end, adopt and
  pack fixes, and 79a2d78.
- **What `<sha>` adds to 52187af.** Besides this file, the scorer and its tests, `<sha>`
  carries what main merged after 52187af up to this PR's base, 36bedcb:
  - #164: the faulty-week auction outcome (a prediction, bench results, README and
    readme-numbers lines, a test);
  - #166 and #167: tests only (tools/tests/test_replication.py,
    sdk/python/tests/test_ports.py);
  - #165: the Raft loop times its run-queue wait around each log rewrite
    (src/raft/rewrite_profile.h, src/raft/stage_stats.h, src/server/replica.h), with
    comment-only changes to proto/exchange.proto and a test.

  None of it touches the compete path. #165's only product change is in `RaftHost`
  (src/server/replica.h), which server_main.cpp builds only when `--replicas` is given.
  compete-week starts unreplicated shards: `git grep -n replica
  sdk/python/exchange_sdk/compete.py` finds nothing at 36bedcb, and server_main.cpp refuses
  `--resume` together with `--replicas`, so part 1 cannot run replicated either. All full-size parts at either
  code ran on AMD EPYC 7763 or Intel Xeon Platinum 8573C runners. A week drawing other CPUs
  is exploration this cell has not done.
- **The vanishers in part 0's barrier files are inferred.** Part 0's 8 ready pids without
  a stopped line are taken to be the 8 vanishers, which exit before the close. The count
  equals the carry's vanished count, and part 1 starts 8 fewer processes. The dbg rows do
  not record pids, so the scorer checks counts (stopped = signalled), not identities.
- **The boundary.** A day runs on two runners in sequence, with a pause of minutes to hours
  between its parts (day2 waits for the whole day matrix). The venue continues: books,
  positions, risk, id history, sequence numbers and logs. The processes and connections do
  not.
  - gRPC traders keep and adopt their resting orders and positions.
  - FIX traders adopt nothing: their orders cancel and they log out, as a FIX session that
    ends.
  - Strategy warm state (a market maker's last mid, a momentum streak) restarts from
    market data in part 1.
- **Days are independent.** Each day is a fresh venue, as in the met week.
- **Probe orders.** About 288 New orders a day come from the sizing probes and count toward
  the 100M, 0.004%. The 5-order headroom means the week can miss only by a part ending
  short of its close, not by rounding.
- **One run.** The claims are about this one run on whatever runners GitHub assigns. A run
  on other CPUs could land outside the New/s or CPU bands without the venue being wrong.
