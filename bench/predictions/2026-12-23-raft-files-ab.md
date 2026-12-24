# Prediction: Raft files v2 against v1 on NVMe runners (appends, rewrites, failover)

Written 2026-12-23 and 24, before any scored run. Pushed with the harness
(`scripts/raft_files_ab.py`, `scripts/raft_files_ab_job.sh`), the scorer
(`scripts/raft_files_ab_score.py`), its tests (`tools/tests/test_raft_files_ab_score.py`)
and the power simulation (`scripts/raft_files_ab_power.py`). This text is frozen once
pushed; the outcome goes below it, and corrections go in a dated addendum.

## Why

PR 163 added a second set of Raft files behind `exchange_server --raft-files v2`
(DESIGN.md "Raft files, v2"): `raft.log` kept preallocated with written zeros, so an append
is a write into blocks that exist at an unchanged size followed by `fdatasync`, and
`raft.meta` as two checksummed slots written in place. The aim was the failover tail: 12 of
the 14 kills over 100 ms in the scored failover row (run 50984031518, 2,986 of 3,000) had a
survivor's Raft loop stalled, and the stalls were fsyncs that waited on an ext4 journal
commit. v1 appends to a growing file (every fsync carries metadata) and saves a term by a
rename plus a directory fsync.

The scored commit is on main after PR 163 (merged as 6d4c7dd) **and** PR 169 (merged as
bbd7d66), the fix that sizes v2's preallocation from the snapshot interval. The one
diagnostic (D8, Exploration) found the fixed 4 MiB step behind v2's rewrite-phase loss.
The bands below come from runs at 81a03eb, the fix on PR 163's head db82fc6, and
`git diff 81a03eb bbd7d66 -- src/` is empty: after the band runs PR 169 added tests and
DESIGN text only (`tests/raft_files_v2_test.cpp`, `DESIGN.md`), so B1 to B3 measured the
product code that is scored. This file's base is bbd7d66; main had merged nothing else
since 5fc7751 (#168).

Control's decision: main keeps v1 as the default until this A/B scores v2 a **net win**
(the rule below). A miss leaves v1 the default and v2 behind the flag.

What is known before the run, all unscored:

- **Three band runners of the scored config at the fixed code** (81a03eb), dispatched
  2026-12-23 23:20Z to 2026-12-24 00:05Z: B1 (offload 51462287409, EPYC 9V74), B2
  (51466340577, EPYC 9V45) and B3 (51469560128, EPYC 9V45), each with the work directory
  on the "MSFT NVMe Accelerator", from 6 dispatches (51461922314, 51465631421 and
  51465987928 drew an EPYC 7763 on a "Virtual Disk" and were gated out). Each ran the
  harness and job script byte for byte as frozen here (`scripts/raft_files_ab.py` sha256
  f56b7d0d..., `scripts/raft_files_ab_job.sh` adc0ff8b..., written into the checkout by
  the offload command, as the files were not yet on main). Their raw files
  are the power inputs and set the bands, so they are not evidence for the claims; the
  scored runners are new draws.
- **Before the fix**: D4 (51424083225) and D6 (51431504011), EPYC 9V74 on the NVMe disk at
  9e3384c, had v2 slower in the rewrite phase (orders 0.46x and 0.47x, append mean
  2.60x); D8 (51438831487, 2026-12-23) traced it to the step (Exploration). They set no
  band now.
- **Steady phase: v2 is faster.** Per order (v1-first, v2-first), B1 to B3: append mean
  0.47x in both, orders acknowledged 1.54x and 1.50x (v1 553 to 760 orders a second, v2
  749 to 1,165). Append-dominated slow passes 115 v1 against 132 v2, and 103 against
  126: no worse in both orders.
- **Rewrite phase: v2 is faster in time, not in slow passes.** Append mean 0.55x and
  0.56x, orders acknowledged 1.40x and 1.36x (v1 500 to 719 a second, v2 537 to 1,065),
  the rewrite's own mean 0.46x and 0.42x. Append-dominated slow passes are worse: 97
  against 164 and 50 against 75, mostly on B1 (the 9V74: 58 against 149, and 41 against
  63; the two 9V45 runners together 39 against 15, and 9 against 12). Rewrite-dominated
  slow passes 5 against 9 and 2 against 3.
- **Failover: even.** Median 1.00x and 0.99x; kills of 100 ms or more 8 against 7 and 6
  against 7; append-stall kills 27 against 32 and 25 against 21. Every block of the three
  runs was safe.
- **So the net win is predicted to miss, on one count** (below). Every ratio margin and
  the gain (steady orders 1.50x) pass with room, but the rewrite phase's append-dominated
  slow passes failed the count rule in the v1-first order (164 against a limit of 145)
  and sat on it in the other (75 against 75). **The miss prediction rests on B1, the
  9V74**: 58 against 149 there, while the two 9V45 runners pass the rule alone (39
  against 15, and 9 against 12). So the outcome may depend on which CPUs draw; that is
  what the scorer's `by_cpu` split is for. Of the 10 NVMe runners logged so far 5 were
  9V74, so at least one 9V74 among three is likely (0.875 if p = 1/2), and the miss is
  predicted as a judgment on the counts, not a simulation.

## What runs

Each scored runner is one offload dispatch on one free 4-vCPU GitHub runner (the default
label, ubuntu-latest):

    offload -L -n -t 60 Savi-Swar/exchange-engine <sha> "bash scripts/raft_files_ab_job.sh"

`<sha>` is this prediction PR's merge commit on main, a descendant of bbd7d66, as PR 168's
was: the harness, the job script, the scorer and its tests as frozen here, on the
product code of the PR's final base. If main moves before this PR merges, the PR is
updated onto main and its description lists every commit that landed between bbd7d66 and
the final base (the drift list); the verifier checks each for changes to the scored path
(`src/raft/`, `src/server/replica.h`, `src/server/server_main.cpp`, the build, the
harness and job script, `sdk/python/exchange_sdk/chaos.py`). A drift item that changes
the scored path makes the band runs stale, and the PR does not merge on them.

The job script first applies the **NVMe gate**:
the disk under the work directory (`/tmp/rfab-work`, findmnt then lsblk's parent device)
must have a model naming "MSFT NVMe Accelerator", whatever the CPU. Any other runner
writes `gate.json` (with its CPU and disk) and exits 0 before building: that dispatch is
*gated out* and holds no data. The finding under test is that disk's journal behaviour,
and every figure is a paired ratio within one runner, so the CPU family mostly cancels;
each runner's CPU model is recorded in its raw file (`cpu_model`), and **the claims cover
"MSFT NVMe Accelerator" runners of whatever CPU models the draw gives**. The outcome
reports every ratio split by CPU model (the scorer's `by_cpu`), as description only,
never scored. On a runner that passes: apt, a Release
build of `exchange_server` and `replay`, `uv sync` of the SDK, the line `harness: start`,
then `scripts/raft_files_ab.py` with its defaults, which are the scored config:

- **One binary, both arms**: `exchange_server --raft-files v1` or `--raft-files v2`. Every
  other flag is the same in both arms, the snapshot cadence included.
- **Blocks in ABBA order, two cycles**: v1 v2 v2 v1 v1 v2 v2 v1. Each block is one arm and
  runs three phases, each on 3 fresh replicas of shard 0 (2 symbols) in a fresh directory
  on the runner's disk, Raft over TCP, pipelined, `--raft-fsync`:
  - **steady**: 5 ms tick, the server's snapshot cadence (`--snapshot-every` 100,000, so
    no image and no log rewrite in 30 s), the chaos client (one call in flight, each order
    cancelled 64 acknowledgements later) for 30 s. Then each replica's Info
    (`raft_stages`: pass, append, rewrite, and on v2 fdatasyncs, extensions,
    extension_stalls) and each Raft loop pass of 20 ms or more
    (`EXCHANGE_RAFT_SLOW_PASS_MS=20`, split into its parts).
  - **rewrite**: the same with `--snapshot-every 40` and a 10 ms tick (PR 163's loop-time
    config: an image and a log rewrite every 40 entries; on v2 each rewrite's spare is
    twice the interval at a 256 KiB floor plus 256 KiB, written and synced) for 15 s.
  - **failover**: `exchange_sdk.chaos.run`, 50 leader kills (SIGKILL, restart 0.5 s
    later, 1 s apart), `--raft-fsync`, 5 ms tick, the server's snapshot cadence, slow passes
    on; per kill the failover (kill to the first success of a call started after it) and
    election times and each survivor's slow passes from 500 ms before the kill to the
    failover; and the run's check (nothing acknowledged lost, accepted twice or reordered;
    replicas identical; logs replay identically).
- The raw result is written atomically (a temporary file, then a rename) after every
  block, `"partial": true` until the last block is in. Each block takes 134 to 149 s (B1 to
  B3), so the harness takes about 19 minutes and the job about 20 (1,170 to 1,186 s with
  the build); the offload limit is 60.

The scorer:

    python3 scripts/raft_files_ab_score.py build OUT.json --commit <sha> DIR ...
    python3 scripts/raft_files_ab_score.py check OUT.json

Each DIR is one dispatch's artifact directory as `offload wait` downloads it, in dispatch
order, with `run.json` beside it: `gh api repos/Savi-Swar/offload/actions/runs/<id>`,
saved after the run ends. Every dispatch at `<sha>` is listed, gated out or not.

## How a figure is read

Pairs are formed within one runner by arm order: in v1 v2 v2 v1 v1 v2 v2 v1 the
**v1-first** pairs are blocks (0, 1) and (4, 5), the **v2-first** pairs (3, 2) and (7, 6).
A **ratio** is v2 / v1 of one figure in one pair; the scored ratio of an order is the
geometric mean of that order's 6 pair ratios (3 runners x 2 pairs). **Every ratio claim
must hold in each order separately**, so a drift across the run (the disk filling, the
runner's neighbours) cannot make a gain: it would favour one order and cost the other.
A **count** (slow passes, failovers over 100 ms) is summed over an order's v1 blocks and
its v2 blocks across the runners; "no worse" means v2's sum is at most v1's plus the
larger of 3 and half of v1's, in each order.

- *Append mean*: one phase's `append` stage pooled over its 3 replicas, sum_ns over count
  (exact). On v1 an append is write + fsync; on v2 pwrite + fdatasync (and the rare inline
  extension).
- *Rewrite mean*: the `rewrite` stage the same way (the loop's whole `replace_log`).
- *Orders acknowledged*: the orders the client had acknowledged in the phase's fixed time
  (`acked`). With one call in flight it is the phase's length over the mean order round
  trip, so its ratio is the inverse of the mean latency ratio: every stall of the loop
  (append, rewrite, extension wait, or anything else on it) shows in it once, wherever
  inside the loop the time went.
- *Slow pass* (exact, from the slow-pass lines): a Raft loop pass of 20,000 us or more
  (`pass_us`, its own duration; a late wake does not count) that woke at or after the
  phase's load started (`t_ns` >= `t_load_ns`), attributed to its largest named part.
  *Append-dominated*: append_us or extend_us (a wait for, or an inline, extension is
  append time on v2); *rewrite-dominated*: rewrite_us; *every slow pass*: any largest
  part.
- *Failover median*: the median of the block's 50 failover times; *over 100 ms*: how many
  of them are 100 ms or more. *Append-stall kills*: kills where any survivor logged an
  append-dominated slow pass from 500 ms before the kill to the failover.
- *Slow passes per 1,000 acknowledged orders* (the scorer's `slow_per_1000_orders`, also
  in `by_cpu`): each counted slow pass over its phase's acknowledged orders, per arm order
  and arm. Description only, never scored: the count rules use the fixed-time counts, and
  this shows how much of a count is load (a faster arm makes more appends in the same
  time).
- Medians and tails from Info histograms (powers of two) are reported in the outcome, not
  scored.

## Claims

Each ratio claim is a band on the scored per-order statistic, both orders; each count
claim is the "no worse" rule. A band is the 5th to 95th percentile of the simulated
per-order statistic from B1 to B3, both orders together, rounded outward to 0.05
(`raft_files_ab_power.py`; the chance in brackets is that simulation's chance that
both orders land in the band).

| Claim | Figure | Predicted | Chance |
|---|---|---|---|
| S_safety | every block safe | met | |
| A1_steady_append_mean_ratio_in_band | steady append mean, v2/v1 | 0.35 to 0.60 | 0.981 |
| A2_steady_append_slow_passes_no_worse | steady append-dominated slow passes | met | |
| A3_rewrite_phase_append_mean_ratio_in_band | rewrite-phase append mean | 0.35 to 0.85 | 0.871 |
| T1_steady_orders_ratio_in_band | steady orders acknowledged | 1.35 to 1.70 | 0.910 |
| T2_rewrite_phase_orders_ratio_in_band | rewrite-phase orders acknowledged | 1.10 to 1.75 | 0.884 |
| R1_rewrite_mean_ratio_in_band | rewrite mean | 0.30 to 0.60 | 0.968 |
| R2_rewrite_slow_passes_no_worse | rewrite-dominated slow passes | **not met** | |
| F1_failover_median_ratio_in_band | failover median | 0.95 to 1.05 | 0.909 |
| F2_failover_over_100ms_no_worse | failovers of 100 ms or more | met | |
| NW_net_win | the rule below | **not met** | a count, not simulated |

The direction of each claim is stated as the band runs showed it, not as hoped: v2 is
predicted faster in both load phases (A3 and T2 are now gains), even on failover, and no
better on slow passes in the rewrite phase. R2 is a count of 2 to 10 per order and arm;
the band runs missed its rule by one pass (9 against a limit of 8), so it is close to a
coin flip. R1's band no longer contains 1 (the rewrite itself about 2.3x faster); F1's
does.

## The net-win rule (pinned)

v2 becomes main's default only if **NW** holds; otherwise v1 stays the default and v2 stays
behind `--raft-files v2`. NW is computed by the scorer (`NW_net_win`) from the figures
above, and is true only when all four parts hold, each **in each arm order**:

1. **Safety (S)**: every block of every runner is safe.
2. **Both load phases no worse.** In the steady phase **and** in the rewrite phase: the
   append-mean ratio at most **1.10**; the orders-acknowledged ratio at least **0.91**
   (1/1.10; with one call in flight this is the inverse of the mean order latency, so it
   is what a client sees of every loop stall, the rewrite's own time included); and the
   append-dominated slow passes no worse (the count rule above).
3. **Failover no worse**: the failover-median ratio at most **1.05**, and failovers of
   100 ms or more and append-stall kills each no worse.
4. **A gain, measured as a total**, in at least one of: orders acknowledged at least
   **1.25x** in the steady phase or in the rewrite phase; every slow pass of a phase
   (any largest part) halved, v2 at most half of v1 with v1 at least 4; the
   failover-median ratio at most **0.80**; failovers of 100 ms or more halved (v1 at
   least 4). A single stage that got faster (the rewrite mean, the append mean) is
   **never** a gain: its time could have moved into another part of the same loop, as
   the rewrite's work moves into the extender's spare and from there into the appends
   beside it. Each gain above counts the whole loop or the client, so a cost moved
   inside the loop cannot show as one.

So rewrites alone cannot pass it, and neither can a gain in one phase bought with a loss
in the other. The margins are wider than one pair's noise averaged over 6 pairs (Power)
and narrower than any change a user would call a regression (the failover row's median
was 65.8 to 68.3 ms; 5% is about 3 ms).

## Runners, dispatches and failures (named before the run)

- **Three scored runners**, from **at most 12 dispatches** at `<sha>`, one in flight at a
  time. The cap comes from the measured gate rate: of the 19 runners in this
  repository's offload logs whose work disk is known, 10 had it on the "MSFT NVMe
  Accelerator" (51255559834, 51407561090, 51466340577 and 51469560128 EPYC 9V45;
  51289663917, 51424083225, 51431504011, 51438831487 and 51462287409 EPYC 9V74;
  51417646051 Xeon Platinum 8573C) and 9 on a "Virtual Disk" (51294615086, 51423271482,
  51430692549, 51438111476, 51461922314, 51465631421 and 51465987928 EPYC 7763;
  51407958856 Xeon Platinum 8573C; 51254713722, CPU not logged). With p = 10/19 = 0.53
  the chance of at least 3 NVMe runners in n dispatches is 1 - P(Binomial(n, p) <= 2):
  0.887 for n = 8, 0.933 for 9, 0.988 for 12. Nine would meet control's 90% at the
  observed rate; 12 keeps it at 0.9 or more down to p = 0.386 (nineteen draws give a
  one-sided 90% lower bound of 0.358, where 12 gives 0.86). Infra failures also spend dispatches. Every dispatch is listed to the scorer in dispatch order, and each is one of:
  - *gated out*: the gate refused the runner (`gate.json`, no `harness: start`). It holds
    no data and counts toward the 12.
  - *infra*: no `gate.json` and no `harness: start` (apt, the build or `uv sync` failed,
    or the runner died before the harness). Replaceable; counts toward the 12.
  - *scored*: the log has `harness: start`. **The first three scored dispatches are the
    scored runners, whatever happens after that line**: a crash, a hang to the 60-minute
    limit, a missing or partial raw file, a block that does not summarize. Any of those on
    any of the three fails the gate, and every claim is false. No scored dispatch is
    re-run or replaced, and no fourth is made.
- If 12 dispatches give fewer than three scored runners, the prediction is unscored: every
  claim false, the outcome says so, and v1 stays the default.
- **The run's API record** (`gh api repos/Savi-Swar/offload/actions/runs/<id> >
  run.json`, as PR 168 does), for every dispatch, gated out or not: `id` is the run,
  `run_attempt` is 1 (no re-run of a job), `path` is `.github/workflows/run.yml`,
  `head_branch` is `main`, and `display_title` ends with
  `Savi-Swar/exchange-engine@<sha>`. `head_sha` is the offload repository's own commit,
  kept and not compared. offload.json's `commit` must be `<sha>`.
- **The scorer's gate**: three scored runners within 12 dispatches, no dispatch of
  another class (a `gate.json` beside a raw file is malformed), every record above, and
  for each scored runner a complete raw file (`partial` false, schema 1, commit `<sha>`,
  the run's id and attempt 1, the scored arguments, the ABBA order, a CPU model
  recorded (any) and a disk model naming "MSFT NVMe Accelerator", 8 blocks, each summarizing: 3
  replicas per load phase with their stages and slow passes, something acknowledged, the
  failover lists and check). Anything else makes every claim false. A missing, truncated
  or mistyped field never crashes the scorer.

## Power

`python3 scripts/raft_files_ab_power.py B1.json B2.json B3.json --sims 20000 --seed 1` with
the bands and the net-win bounds (each B is its run's `raft-files-ab.json`, from the
offload artifact: `offload wait <id>` or `gh run download <id> -R Savi-Swar/offload`). Per metric: the effect per order (geometric mean of
that order's pair ratios over B1 to B3), the pair noise (standard deviation of a pair's
log ratio about its runner and order mean, 6 cells of 2 pairs), the runner spread
(standard deviation of the 3 runners' means: three runners, so a rough figure), and the
minimum detectable effect: the smallest true ratio that the scored statistic puts past
1.05 in both orders 80% of the time.

| Metric | v1-first | v2-first | Pair sd (log) | Runner sd (log) | MDE |
|---|---|---|---|---|---|
| steady append mean | 0.465 | 0.472 | 0.161 | 0.134 | 1.20 |
| rewrite-phase append mean | 0.546 | 0.556 | 0.297 | 0.363 | 1.43 |
| rewrite mean | 0.456 | 0.424 | 0.188 | 0.192 | 1.26 |
| steady orders | 1.536 | 1.495 | 0.082 | 0.079 | 1.13 |
| rewrite-phase orders | 1.403 | 1.361 | 0.155 | 0.182 | 1.22 |
| failover median | 1.003 | 0.993 | 0.026 | 0.039 | 1.08 |

What this buys:

- Every ratio part of the net-win rule clears its bound in both orders with a simulated
  chance of 0.957 or more: the append means (at most 1.10) 1.000 steady and 0.995 in the
  rewrite phase, rewrite-phase orders (at least 0.91) 0.999, the steady gain (orders at
  least 1.25) 0.999, the failover median (at most 1.05) 0.957. So the outcome turns on
  the counts, which are not simulated.
- The runner spread is as large as the pair noise or larger on every ratio but steady
  orders: B1 (the 9V74) is slower than B2 and B3 on both arms and gains less
  (rewrite-phase orders 1.10x and 1.14x on B1). Three runners give a rough runner
  spread, and the scored draw's CPU mix moves the statistics more than the pairs do.
- A failover change smaller than about 1.08x either way is below what 6 pairs per order
  can see; the band (0.95 to 1.05) is about that width.
- Counts, per order and arm over the three runs: steady append-dominated slow passes 103
  to 132, rewrite-phase append-dominated 50 to 164, rewrite-dominated 2 to 9, failovers
  of 100 ms or more 6 to 8, append-stall kills 21 to 32. B1's are several times the
  9V45 runners' in both arms, so a sum over three runners is dominated by any 9V74 among
  them. The count that fails the rule (rewrite-phase append-dominated, 164 against a
  limit of 145 in the v1-first order) comes from B1 (58 against 149); the claimed ones
  (A2, F2) pass with room (A2's closest: 126 against a limit of 154).

## Exploration (unscored)

- **The one diagnostic before the freeze** (control approved one dispatch): offload
  51438831487, 2026-12-23, AMD EPYC 9V74 with the work directory on the "MSFT NVMe
  Accelerator", PR 163's head 9e3384c plus a three-line diagnostic switch
  (`EXCHANGE_TEST_NO_SPARE`, carried in the offload command, sha256 4bd0cb16...), harness
  `scripts/raft_files_ab_diag.py`. Four arms: v1; v2 as is; v2 with no spare file (the
  extender grows the live file instead); v2 with a 256 KiB log step instead of 4 MiB
  (the existing `EXCHANGE_TEST_LOG_STEP_BYTES` hook), so a rewrite asks for about 0.75
  MiB of zeros instead of 8.25. 12 rounds in a 4x4 Williams square repeated three times
  (each arm before and after v1 in 6 rounds each), steady 15 s and rewrite 15 s per
  block, the rewrite cadence and client as above. An earlier dispatch (51438111476) drew
  a Virtual Disk runner and was gated out. Sized for the rewrite-phase orders ratio
  within 10% at 90%: per-round sd 0.195 (log, D4 and D6), so (1.645 x 0.195 / ln 1.1)^2
  = 11.3, rounded up to 12. The measured per-round sd was 0.20 to 0.28, so each arm's
  12-round interval came out at about 10% to 13%.
  Rewrite-phase orders, arm over v1 in the same round (v1 first / arm first, 6 rounds
  each, geometric mean, 90% interval):

  | Arm | v1 first | arm first | rewrite-phase append mean | steady orders |
  |---|---|---|---|---|
  | v2 | 0.364 (0.296 to 0.448) | 0.398 (0.344 to 0.461) | 3.88 / 3.30 | 1.61 / 1.58 |
  | v2, no spare | 0.384 (0.351 to 0.421) | 0.383 (0.322 to 0.456) | 3.73 / 3.64 | 1.69 / 1.19 |
  | v2, 256 KiB step | 1.299 (1.081 to 1.560) | 1.246 (1.011 to 1.534) | 0.66 / 0.73 | 1.39 / 1.42 |

  v2's miss reproduces. Turning the spare off does not help: the extender then grows the
  live file to the same goal under the append lock (about 13 s of extension stalls per
  15 s block). The smaller step removes the miss and turns it into a gain: the
  rewrite-phase cost was the 4 MiB step floor on the preallocation, written on every
  rewrite whatever the interval's size. The fix (81a03eb) sets the step from the last
  interval, 256 KiB to the log step; the band runs (above) are on it.

- **Per CPU model**: the outcome repeats every figure for each CPU model's runners
  (`by_cpu`), as description only. With three runners, a CPU model with one runner is
  one runner's figures, not a finding.
- The outcome also reports, unscored: each phase's append and rewrite medians and p99
  from the Info histograms (powers of two), v2's extension stalls and fdatasync counts,
  dropped ticks, and per kill the survivors' slow passes by part.
- The rewrite phase's loss is the one to explain before v2 is worth another A/B: a
  follow-up would compare the rewrite phase with the extender's spare build off (the
  loop writes the zeros) and on, and read whether the appends' extra time is the spare's
  writes on the shared disk. That needs a new prediction.

## Limits, known before

- **One disk model, any CPU.** The gate scores only runners whose work disk is the "MSFT
  NVMe Accelerator", on which the survivor stalls were most common in exploration, with
  whatever CPUs drew (EPYC 9V74 and 9V45 and Xeon Platinum 8573C have carried it). Three
  runners cannot separate a CPU effect: the per-CPU split is description. A net win there
  says nothing about the "Virtual Disk" runners or production disks; a miss there does
  not mean v2 is slower everywhere.
- **Three replicas share one disk.** Every replica's fsync goes to the same device, as in
  every replicated measurement in this repository. On separate machines the jbd2 commits
  of one replica would not delay another's.
- **No jbd2 trace.** The A/B measures loop time and failover, not the journal. Whether v2's
  appends commit the journal is inferred from timings, not observed (bpftrace is out of
  scope).
- **Kills, not power cuts.** The failover phase SIGKILLs a replica; nothing here tests what
  a power cut leaves (DESIGN.md "Raft files, v2" says what v2 claims there).
- **The rewrite phase is a stress config.** `--snapshot-every` defaults to 100,000 entries;
  40 is PR 163's loop-time study config, chosen to make rewrites frequent. At 25,000 orders a second the default makes an image and a log rewrite about
  every 4 s (DESIGN.md, the image thread's problem statement); at the 500 to 1,165 orders
  a second of the band runs it would be one every 86 to 200 s. A rewrite every 40
  entries is 2,500 times more often: here 25 to 53 rewrites a second per replica (B1 to
  B3: 373 to 538 in 15 s on v1, 400 to 797 on v2). A real deployment would keep the default or raise it (the image
  is the whole state machine, so a smaller cadence costs CPU and disk for nothing), and
  would see this phase's per-rewrite costs a few hundred to a few thousand times less
  often. The rewrite phase is in the net-win rule anyway: the rewrite window is the one
  this work set out to shorten, and a v2 that slows the appends in it has moved the
  stall, not removed it. A reader weighing the result should read the steady and
  failover phases as the deployment case and the rewrite phase as a worst case.
- **The failing count is per second, not per order.** A count in a fixed time rises with
  throughput, and v2 acknowledges more orders in the rewrite phase: over B1 to B3, 1.44x
  and 1.39x v1's (sums per order). Per 1,000 acknowledged orders, v2's rewrite-phase
  append-dominated slow passes were 2.01 against v1's 1.71 (1.18x) and 0.89 against 0.82
  (1.09x). On B1, where the count fails, v2 acknowledged only 1.11x and 1.14x v1's orders,
  and per 1,000 orders its count was 7.98 against 3.43 (2.33x) and 3.08 against 2.29
  (1.34x): there the extra slow passes are more than the extra load. The rule stays the
  fixed-time count (more slow passes per second of wall time is a cost on the loop);
  the outcome reports the per-order figure beside it, unscored, so a reader can judge
  how much of a miss is load and how much is v2.
- **Histogram resolution.** Info stage histograms are powers of two (bucket b is
  [2^(b-1), 2^b) us), so medians and tails from them are read to a factor of two. The
  ratio claims use the exact means (sum over count); the tail claims count slow passes,
  exact from the slow-pass lines.
- **The client is one call in flight.** The load is 500 to 1,165 orders a second in the
  band runs (by arm and phase), far below
  the replicated ceiling: the A/B measures latency under light load, where a single sync
  stall shows, not throughput.

## Addendum 1 (2026-12-24, before any scored run; Verifier 2 on PR 170 at 04558db)

Everything above is unchanged, byte for byte as pushed at 04558db. No band, chance, claim
or part of the net-win rule changes. Where the scorer and the text above disagreed, the
text holds and the scorer was brought to it. That was before any scored run, at commit
958836b, and these are the only scorer changes, all in the gate:

1. **An infra dispatch may have no offload.json.** The text calls infra dispatches
   replaceable, but it also asked for offload.json with commit `<sha>` from every
   dispatch, and the scorer required it. A cancelled run uploads only offload.log
   (offload 51448451880, 51417333461 and 51407561090), and a run that never started
   uploads nothing. So one such dispatch would have failed the gate and made every claim
   false. Now an infra dispatch with no offload.json is bound to `<sha>` by its run.json
   alone: `display_title` ends with `Savi-Swar/exchange-engine@<sha>`, and run.json is
   still required from every dispatch. An offload.json that is there must still name
   `<sha>`. Gated-out and scored dispatches still need one. The test uses a copy of
   51448451880's directory (`tools/tests/evidence/raft_files_ab_cancelled`: its
   offload.log byte for byte and its API record).
2. **The dispatches are distinct and in dispatch order.** The text says every dispatch is
   listed in dispatch order, but the scorer did not check it. One scored run listed three
   times, the runs listed in reverse, or a gated-out run listed twice all passed. Now the
   run.json ids must rise strictly in the order given.
3. **A gate.json beside a raw file is malformed, whatever the log says**, as "The
   scorer's gate" above states. The scorer had classed such a dispatch as scored when its
   log had `harness: start`, and could then score it. The job writes gate.json only when
   it refuses the runner and exits before the harness. So the two files together mean a
   mixed-up directory, and every claim is false. That is also what "scored" above gives
   for a broken scored runner, so no outcome under the text changes. Only the class
   printed for that dispatch does.
4. **A scored runner must exit 0.** The text says a crash fails the gate, but the scorer
   never read the exit code, so a scored runner with a complete raw file and a non-zero
   exit passed. Now the log's `--- rc=` line must say 0. A scored runner with no such
   line (cancelled at the time limit) fails too. The harness returns 0 whenever it
   finishes, unsafe blocks included, so this cannot turn an S miss into a gate failure.
   The exit codes of gated-out and infra dispatches are not read.

New tests cover each probe above and pin nine edges that hand mutants found unpinned
(the code was already right on each):

- a band includes its lower edge;
- "halved" holds only in each order;
- the v2-first order reads its pair (7, 6);
- rewrite-phase orders of 1.25x or more are a gain on their own;
- failovers of 100 ms or more, halved, are a gain on their own;
- a gate.json beside a gated-out dispatch's raw file is malformed;
- an append-stall kill needs an append-dominated slow pass;
- the median of an even count is the mean of the middle two. Every block has 50 kills,
  so this one moves F1 and the net win on real data;
- a pass with `t_ns` equal to `t_load_ns` counts ("at or after").

Run on the six real band dispatches at 81a03eb, the scorer gives the verdicts above: R2
and NW false, every other claim true.

**Checked by the outcome's verifier, not the scorer:**

- The verifier lists every offload run whose title ends `@<sha>` from the API and
  compares that list with the scorer's input. So an omitted dispatch is caught, such as a
  crashed scored run left out and replaced by a fourth.
- "One in flight": each dispatch was created after the previous run's last update
  (`created_at` and `updated_at` in run.json).

**Corrections and additions to the text** (no claim, band or chance changes):

- **T2's band.** "Claims" says each band is the 5th to 95th percentile with both orders
  together. For T2 that method gives 1.10 to 1.70. The 1.75 is the wider of the two
  per-order ranges: the v1-first order's 95th percentile is 1.714, rounded outward to
  1.75. T2 keeps 1.75 because its 0.884 chance was computed against 1.75, so the chance
  still matches the band. T2 is the only band where the two methods differ.
- **A2 depends on B1 too.** On their own, the two 9V45 runners fail the steady
  append-dominated count in the v2-first order, 1 against 15 (B2 0 against 5, B3 1
  against 10; the limit is 4). A2's "met" with room (126 against 154) rests on B1's
  counts, as the rewrite-phase miss does. An all-9V45 draw would miss A2, and the net
  win would then miss on the steady count instead. A2's prediction stays "met". NW "not
  met" holds under either mix: with a 9V74 drawn, the rewrite-phase count is predicted to
  fail; with none, the steady one is.
- **The cadence** ("The rewrite phase is a stress config"). Each acknowledged order is
  about 2 Raft entries: the order and its cancel, sent 64 acknowledgements later (commit
  index over acknowledged orders was 1.992 to 1.998 in every phase of B1 to B3). So at
  the band runs' 500 to 1,165 orders a second, the default `--snapshot-every` makes one
  image every 43 to 100 s, not every 86 to 200 s. The comparison with 40 entries counts
  entries, and stands.
- **The order round trip** ("How a figure is read", *Orders acknowledged*). The one call
  in flight carries the cancels as well as the orders. So the "mean order round trip" is
  the time per acknowledged order, including its cancel's call. The ratio is still the
  inverse of that mean time per order.
- **The gain quantifier.** "In at least one of", read with "each in each arm order",
  means that one gain item holds in both orders. Two different items, each holding in
  one order only, are no gain. The scorer does this: each item is tested over both
  orders, and then the items are combined.
- **Fewer than 50 kills.** A block whose kill log or `kill_detail` has fewer than 50
  entries is scored unsafe (S and NW false), not a gate failure. A kill list that is
  missing or not a list fails the gate.
- **R2's range** is 2 to 9 per order and arm (the Power section has it right), not "2 to
  10".
- **Run 51254713722's CPU** was logged: an AMD EPYC 7763 (its gate line). The tally's
  p = 10/19 is unchanged.
- **"The failing count is per second"**: the v2-first per-1,000 ratio is 0.893 / 0.824 =
  1.083, shown as 1.09x.
- **Power table**: the steady append runner sd is 0.1335, printed as 0.134.
- **Power simulation**: it draws the runner effects for each order separately. A real run
  shares its three runners between the two orders, which correlates them, so the
  simulated both-orders chances are conservative.
- **D8's intervals** are normal intervals (z = 1.645) on 6 rounds per order. Student t
  intervals (df 5, t = 2.015) are wider, for rewrite-phase orders over v1:

  | Arm | v1 first | arm first |
  |---|---|---|
  | v2 | 0.282 to 0.470 | 0.333 to 0.477 |
  | v2, no spare | 0.344 to 0.430 | 0.310 to 0.474 |
  | v2, 256 KiB step | 1.037 to 1.626 | 0.965 to 1.608 |

  With t, the 256 KiB arm's arm-first interval includes 1. The conclusion that v2's
  miss came from the 4 MiB step floor does not change: the bands rest on B1 to B3 at the
  fixed code, not on D8.

## Outcome (2026-12-24, three scored runners at 3e55b61)

**The net win is met, so v2 passes the pinned rule for becoming main's default. v2
wins throughput in both load phases (orders 1.55x to 1.60x steady, 1.39x to 1.46x in the
rewrite phase) and passes every slow-pass rule.** 10 of 11 claims held. F1 missed low: v2's
failover median came out at 0.94x of v1's in the v2-first order, below the band's 0.95,
so v2 was faster than predicted. Three of the predictions were wrong:

- R2 and NW were predicted "not met", and both held.
- F1 was predicted in its band, and missed it.

This outcome does not switch the default. The rule says when v2 may become the default;
switching it is a separate code change, and this PR does not make it.

**Scored commit and command.** `<sha>` is `3e55b61bae5fe4ecb1b75509d1437cad66f81f09`,
the merge commit of the prediction PR (#170), tree 3b92b10d. Main had no commit after it
when the runs were made, so the drift list is empty. Each dispatch was this command, one
in flight at a time:

    offload -L -n -t 60 Savi-Swar/exchange-engine 3e55b61bae5fe4ecb1b75509d1437cad66f81f09 "bash scripts/raft_files_ab_job.sh"

Every dispatch, from the API (run.json fetched after the last one ended) and its log:

| # | Offload run | Created to updated (UTC) | CPU | Work disk | Class |
|---|---|---|---|---|---|
| 1 | 51517717930 | 05:26:45 to 05:27:06 | AMD EPYC 7763 | Virtual Disk (`/dev/sda1`) | gated out, `--- rc=0` |
| 2 | 51518020034 | 05:28:56 to 05:29:14 | AMD EPYC 7763 | Virtual Disk (`/dev/sda1`) | gated out, `--- rc=0` |
| 3 | 51518343797 | 05:31:07 to 05:51:21 | AMD EPYC 9V74 | MSFT NVMe Accelerator v1.0 (`/dev/nvme0n1p1`) | scored, `--- rc=0`, 1,196 s |
| 4 | 51521586800 | 05:53:26 to 06:13:27 | AMD EPYC 9V74 | MSFT NVMe Accelerator v1.0 (`/dev/nvme0n1p1`) | scored, `--- rc=0`, 1,182 s |
| 5 | 51524621358 | 06:13:44 to 06:14:05 | Intel Xeon Platinum 8573C | Virtual Disk (`/dev/sda1`) | gated out, `--- rc=0` |
| 6 | 51524956481 | 06:15:54 to 06:35:55 | Intel Xeon Platinum 8573C | MSFT NVMe Accelerator v1.0 (`/dev/nvme0n1p1`) | scored, `--- rc=0`, 1,181 s |

The dispatch record:

- Six dispatches of the 12 allowed, every one at `run_attempt` 1.
- The ids rise, and each run was created after the previous one's last update.
- No dispatch was re-run, cancelled or replaced, and none was infra.
- Every title ends `Savi-Swar/exchange-engine@3e55b61bae5fe4ecb1b75509d1437cad66f81f09`.
- Each scored raw file has `partial` false, commit 3e55b61, its run's id and 8 blocks.

The six directories are in `bench/results/raft-files-ab-gha-3e55b61/`, each holding the
artifact as `offload wait` downloaded it plus run.json.

**The score.** The file is
`bench/results/raft-files-ab-score-gha-51518343797-51521586800-51524956481.json`. It came
from the frozen scorer at 3e55b61:

    python3 scripts/raft_files_ab_score.py build OUT --commit 3e55b61bae5fe4ecb1b75509d1437cad66f81f09 bench/results/raft-files-ab-gha-3e55b61/0*

Rebuilding from the committed directories gives the same bytes, and `check` passes.

- **Gate:** passed.
- **Classes:** gated out, gated out, scored, scored, gated out, scored.
- **Scored runners:** dispatches 3, 4 and 6.

Per order, v1-first / v2-first:

| Claim | Figure | Bound | Held |
|---|---|---|---|
| S | every one of the 24 blocks safe | all | yes |
| A1 | steady append mean 0.4311 / 0.4417 | 0.35 to 0.60 | yes |
| A2 | steady append-dominated slow passes, v1 against v2: 290 against 171, 280 against 172 | no worse | yes |
| A3 | rewrite-phase append mean 0.5456 / 0.5151 | 0.35 to 0.85 | yes |
| T1 | steady orders 1.6041 / 1.5494 | 1.35 to 1.70 | yes |
| T2 | rewrite-phase orders 1.3937 / 1.4593 | 1.10 to 1.75 | yes |
| R1 | rewrite mean 0.4066 / 0.3797 | 0.30 to 0.60 | yes |
| R2 | rewrite-dominated slow passes 12 against 4, 10 against 3 | no worse | yes (predicted not met) |
| F1 | failover median 0.9554 / 0.9388 | 0.95 to 1.05 | **no** (predicted met): under the band in the v2-first order |
| F2 | failovers of 100 ms or more 8 against 3, 24 against 10 | no worse | yes |
| NW | the rule | all four parts | **yes** (predicted not met) |

The net win, part by part:

1. **Safety** held: every block was safe.
2. **Both load phases** held:
   - the append mean was at most 0.5456 of v1's against the 1.10 limit;
   - orders acknowledged were at least 1.3937 of v1's against the 0.91 floor;
   - the append-dominated slow passes were no worse in each order and phase. The steady
     counts are above. The rewrite phase's were 140 against 116 (limit 210) and 141
     against 52. That rewrite-phase count is the one the prediction expected to fail, at
     164 against 145 in the band runs.
3. **Failover** held:
   - the median was at most 0.9554 of v1's against 1.05;
   - failovers of 100 ms or more were fewer, as in F2;
   - append-stall kills were 50 against 43 and 86 against 46.
4. **The gain** held, on three items, each in both orders:
   - steady orders at least 1.25x;
   - rewrite-phase orders at least 1.25x;
   - failovers of 100 ms or more halved (8 to 3, 24 to 10).

   Every slow pass of the steady phase halved in one order only (368 to 172), so that
   item is no gain.

**Against the prediction and its CPU notes.** These are descriptions; the verdicts above
are only what the frozen rule gives.

- **The miss was predicted to rest on B1, the EPYC 9V74, and it did not reproduce.** Two
  of the three scored runners were EPYC 9V74s, the draw the prediction expected to fail.
  Their rewrite-phase append-dominated counts (`by_cpu`) were:

  | Runners | v1-first, v1 against v2 | v2-first, v1 against v2 |
  |---|---|---|
  | B1 (band run, EPYC 9V74) | 58 against 149 | 41 against 63 |
  | The two scored EPYC 9V74s | 104 against 97 | 131 against 33 |

  So the two scored 9V74s did not repeat B1's count.
- **A2's dependence on the CPU mix was never tested.** Addendum 1 noted that the two 9V45
  runners alone failed the steady count. No 9V45 was drawn, and A2 held on the 9V74s and
  the Xeon.
- **Dispatch 6 was the only scored runner that was not a 9V74:** an Intel Xeon Platinum
  8573C, a CPU model no band run had. Its own figures (`by_cpu`), v1-first and v2-first:
  it gained less in the rewrite phase, and its failover median was even:
  - orders 1.26x and 1.22x;
  - append mean 0.67x and 0.73x;
  - failover median 0.99x and 1.01x;
  - rewrite-phase append-dominated count 36 against 19 and 10 against 19. Alone, the
    second would fail the count rule (limit 15).

  One runner of a model is that runner's figures, not a finding, and nothing here is
  scored per CPU.
- **Per 1,000 acknowledged orders** (description), v1 against v2:

  | Slow passes | v1-first | v2-first |
  |---|---|---|
  | Rewrite-phase append-dominated | 3.151 against 1.862 | 3.207 against 0.809 |
  | Steady append-dominated | 3.162 against 1.164 | 2.944 against 1.173 |

  Measured either way, per second or per order, v2 had fewer slow passes.
- **F1 missed in v2's favour.** The two 9V74s' failover medians were 0.9375x v1-first
  and 0.9047x v2-first (`by_cpu`, per order); per runner, over both orders, they were
  0.932x and 0.910x. The Xeon's was even. The band was built from B1 to B3, whose failover medians were
  1.00x and 0.99x. Fewer failovers of 100 ms or more (32 against 13 over both orders)
  point the same way. This is unscored: the miss is the band's, not the net win's.
