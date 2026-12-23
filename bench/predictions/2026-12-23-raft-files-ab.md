# Prediction: Raft files v2 against v1 on NVMe runners (appends, rewrites, failover)

Written 2026-12-23, before any scored run. Pushed with the harness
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

Control's decision: main keeps v1 as the default until this A/B scores v2 a **net win**
(the rule below). A miss leaves v1 the default and v2 behind the flag.

What is known before the run, all unscored:

- **Two diagnostic runners of the scored config**, both EPYC 9V74 with the work directory
  on the "MSFT NVMe Accelerator", at PR 163's head 9e3384c: D4 (offload 51424083225) and
  D6 (51431504011). Their raw files are the power inputs. The bands below are set from
  them, so they are not evidence for the claims; the scored runners are new draws.
- **Steady phase: v2 is faster.** Per order (v1-first, v2-first), D4 and D6 together:
  append mean 0.62x and 0.47x, orders acknowledged 1.54x and 1.82x (v1 234 to 359
  orders a second, v2 345 to 646). Append-dominated slow passes about the same (843 v1
  against 998 v2, and 936 against 851).
- **Rewrite phase: v2 is slower.** Append mean 2.60x in both orders, orders acknowledged
  0.46x and 0.47x (v1 188 to 339 a second, v2 94 to 151), append-dominated slow passes
  2.6x and 2.9x (482 against 1,260, 453 against 1,331). The rewrite's own mean is not
  clearly different (0.91x and 1.07x; pair ratios 0.68 to 2.34). Not examined here,
  and only a guess: with a rewrite every 40 entries the extender writes and syncs a
  spare of several MiB of zeros for every rewrite, on the disk the three replicas'
  appends share, so the work leaves the rewrite and lands on the appends beside it.
- **Failover: v2 slightly faster, no fewer stalls.** Median 0.85x and 0.96x; kills of 100
  ms or more 73 against 52 and 60 against 52; kills with an append-stall in a survivor 170
  against 167 and 145 against 153. Every block of both runs was safe.
- **So the net win is predicted to miss** (below): the rewrite phase's orders ratio of
  about 0.46 is far under the 0.91 bound, with no simulated chance of reaching it.

## What runs

Each scored runner is one offload dispatch on one free 4-vCPU GitHub runner (the default
label, ubuntu-latest):

    offload -L -n -t 60 Savi-Swar/exchange-engine <sha> "bash scripts/raft_files_ab_job.sh"

`<sha>` is the commit that adds this file. The job script first applies the **NVMe gate**:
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
    config: an image and a log rewrite every 40 entries, so on v2 a spare of several MiB
    written and synced each time) for 15 s.
  - **failover**: `exchange_sdk.chaos.run`, 50 leader kills (SIGKILL, restart 0.5 s
    later, 1 s apart), `--raft-fsync`, 5 ms tick, the server's snapshot cadence, slow passes
    on; per kill the failover (kill to the first success of a call started after it) and
    election times and each survivor's slow passes from 500 ms before the kill to the
    failover; and the run's check (nothing acknowledged lost, accepted twice or reordered;
    replicas identical; logs replay identically).
- The raw result is written atomically (a temporary file, then a rename) after every
  block, `"partial": true` until the last block is in. Each block takes 139 to 154 s (D4 and
  D6), so the harness takes about 20 minutes and the job about 21 (D6: 1,220 s with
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
- Medians and tails from Info histograms (powers of two) are reported in the outcome, not
  scored.

## Claims

Each ratio claim is a band on the scored per-order statistic, both orders; each count
claim is the "no worse" rule. A band is the 5th to 95th percentile of the simulated
per-order statistic from D4 and D6, both orders together, rounded outward to 0.05
(`raft_files_ab_power.py`; the chance in brackets is that simulation's chance that
both orders land in the band).

| Claim | Figure | Predicted | Chance |
|---|---|---|---|
| S_safety | every block safe | met | |
| A1_steady_append_mean_ratio_in_band | steady append mean, v2/v1 | 0.30 to 0.90 | 0.955 |
| A2_steady_append_slow_passes_no_worse | steady append-dominated slow passes | met | |
| A3_rewrite_phase_append_mean_ratio_in_band | rewrite-phase append mean | 2.15 to 3.15 (worse) | 0.812 |
| T1_steady_orders_ratio_in_band | steady orders acknowledged | 1.20 to 2.30 | 0.919 |
| T2_rewrite_phase_orders_ratio_in_band | rewrite-phase orders acknowledged | 0.35 to 0.60 (worse) | 0.980 |
| R1_rewrite_mean_ratio_in_band | rewrite mean | 0.60 to 1.50 | 0.919 |
| R2_rewrite_slow_passes_no_worse | rewrite-dominated slow passes | met | |
| F1_failover_median_ratio_in_band | failover median | 0.75 to 1.10 | 0.965 |
| F2_failover_over_100ms_no_worse | failovers of 100 ms or more | met | |
| NW_net_win | the rule below | **not met** | 0.000 |

The direction of each claim is stated as the diagnostics showed it, not as hoped: v2 is
predicted faster in the steady phase, slower in the rewrite phase, and about even on
failover. A3 and T2 are predictions of a loss. R1's band contains 1 (the rewrite's own
time is not predicted to change); F1's contains 1 too.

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
  time. The cap comes from the measured gate rate: of the 11 runners in this
  repository's offload logs whose work disk is known, 6 had it on the "MSFT NVMe
  Accelerator" (51255559834 and 51407561090 EPYC 9V45; 51289663917, 51424083225 and
  51431504011 EPYC 9V74; 51417646051 Xeon Platinum 8573C) and 5 on a "Virtual Disk"
  (51294615086, 51423271482 and 51430692549 EPYC 7763; 51407958856 Xeon Platinum 8573C;
  51254713722, CPU not logged). With p = 6/11 = 0.55 the chance of at least 3 NVMe
  runners in n dispatches is 1 - P(Binomial(n, p) <= 2): 0.907 for n = 8, 0.947 for 9,
  0.991 for 12. Eight would meet control's 90% at the observed rate; 12 keeps it at 0.9
  or more down to p = 0.386, because eleven draws pin p loosely (a one-sided 90% lower
  bound of 0.32, where 12 gives 0.79). Infra failures also spend dispatches. Every dispatch is listed to the scorer in dispatch order, and each is one of:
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

`python3 scripts/raft_files_ab_power.py D4.json D6.json --sims 20000 --seed 1` with the
bands and the net-win bounds. Per metric: the effect per order (geometric mean of that
order's pair ratios over D4 and D6), the pair noise (standard deviation of a pair's log
ratio about its runner and order mean, 4 cells of 2 pairs), the runner spread (standard
deviation of the 2 runners' means: two runners, so a rough figure), and the minimum
detectable effect: the smallest true ratio that the scored statistic puts past 1.05 in
both orders 80% of the time.

| Metric | v1-first | v2-first | Pair sd (log) | Runner sd (log) | MDE |
|---|---|---|---|---|---|
| steady append mean | 0.617 | 0.472 | 0.448 | 0.144 | 1.34 |
| rewrite-phase append mean | 2.601 | 2.599 | 0.258 | 0.082 | 1.22 |
| rewrite mean | 0.906 | 1.066 | 0.494 | 0.064 | 1.35 |
| steady orders | 1.541 | 1.817 | 0.285 | 0.134 | 1.25 |
| rewrite-phase orders | 0.462 | 0.465 | 0.195 | 0.111 | 1.19 |
| failover median | 0.846 | 0.961 | 0.146 | 0.016 | 1.13 |

What this buys:

- The net-win bounds that decide the outcome sit far from the effects on the two that
  fail: rewrite-phase orders 0.46 against a floor of 0.91 and rewrite-phase appends 2.6
  against a ceiling of 1.10. The per-order statistic's standard deviation (pair sd over
  the root of 6, runner sd over the root of 3) is 0.10 and 0.12 in log terms, and the
  bounds are 0.68 and 0.86 away, more than 6 of them.
  The simulated chance that both orders clear either bound is 0.000, so the miss is
  predicted with high confidence, as long as the scored runners resemble D4 and D6.
- The failover median bound (1.05) is cleared in both orders with chance 0.929; a true
  failover change smaller than about 1.13x in either direction is below what 6 pairs
  per order can see.
- The rewrite mean is the noisiest figure (pair sd 0.49: a single pair went 2.34x), so a
  change in the rewrite's own time under 1.35x is not detectable; it is not in the
  rule.
- Counts are not simulated. Every count claim uses the slack rule (v2 at most v1 plus the
  larger of 3 and half of v1). Per order and arm in one run the slow-pass counts are 200
  to 798 except rewrite-dominated passes (7 to 19); failovers of 100 ms or more are 20
  to 45 and append-stall kills 63 to 85. The count that fails the rule
  (rewrite-phase append-dominated passes, 2.6x to 2.9x) fails it by far; the claimed
  ones (A2, R2, F2) passed it in both runs with room (A2's closest: 998 against a
  limit of 1,264).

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
  = 11.3, rounded up to 12. The measured per-round sd was 0.20 to 0.31, so each arm's
  12-round interval came out at about 10% to 14%.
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
  rewrite whatever the interval's size.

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
  every 4 s (DESIGN.md, the image thread's problem statement); at the 94 to 646 orders a
  second of these runs it would be one every few minutes. A rewrite every 40 entries is
  2,500 times more often: here 7 to 17 rewrites a second per replica (D6: 254 in 15 s on
  v1, 103 to 112 on v2). A real deployment would keep the default or raise it (the image
  is the whole state machine, so a smaller cadence costs CPU and disk for nothing), and
  would see this phase's per-rewrite costs a few hundred to a few thousand times less
  often. The rewrite phase is in the net-win rule anyway: the rewrite window is the one
  this work set out to shorten, and a v2 that slows the appends in it has moved the
  stall, not removed it. A reader weighing the result should read the steady and
  failover phases as the deployment case and the rewrite phase as a worst case.
- **Histogram resolution.** Info stage histograms are powers of two (bucket b is
  [2^(b-1), 2^b) us), so medians and tails from them are read to a factor of two. The
  ratio claims use the exact means (sum over count); the tail claims count slow passes,
  exact from the slow-pass lines.
- **The client is one call in flight.** The load is 94 to 646 orders a second in the
  diagnostics (by arm and phase), far below
  the replicated ceiling: the A/B measures latency under light load, where a single sync
  stall shows, not throughput.
