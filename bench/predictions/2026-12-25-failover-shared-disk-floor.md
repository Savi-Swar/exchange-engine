# Failover on a stalling shared disk: a probe-derived floor, and short detection (prediction, 2026-12-25)

Frozen when pushed: later corrections go in dated addenda below the text, which stays a byte
prefix. The harness, the scorer (`scripts/failover_floor_score.py`) and its tests come in the same
PR. The scored commit is **main at this PR's squash commit**. The dispatcher reads it from
`git ls-remote` at dispatch. Each job records the commit it ran and this file's sha256 and length
at that commit. The scorer refuses a job whose commit differs from the scored one, or whose
prediction is not a byte prefix of this file as pushed.

Scope, everywhere below: **three replicas on one shared disk, fsync on.**

## Why

The README's failover row, "every one under 100 ms", is **not met**. The last scored run
(`85233c1`, 2026-12-24, run 51657856929) put 3,000 of 3,000 sync and 2,999 of 3,000 async
failovers under 100 ms, on three runners whose probes saw 2, 0 and 7 syncs of 20 ms or more in
66 to 68 minutes each. It tested nothing about a stalling disk. The same server, store and
fsync flags had 13 of 600 kills of 100 ms or more in the Raft files A/B (predicted 2026-12-23,
run 2026-12-24), all on one of its three runners, an EPYC 9V74. A second EPYC 9V74 and a Xeon
8573C, all three with the MSFT NVMe Accelerator disk, had none in 200 kills each.

**Saves off the loop: analysed, not built.** A failover must wait for two phases of durable
writes, whatever thread syncs them: the term and vote saves (the candidate's and the voter's),
then the entry saves (the new leader's and the follower's). The code at `85233c1` does them in
this order: `become_candidate` and `handle_vote_request` mark the node dirty, `loop()` persists
before anything leaves, `save_meta` writes and fdatasyncs, and entries follow with
`append` (synced on the loop with `--raft-fsync`, by the syncer with `--raft-fsync-async`).
The safe form of moving the term save off the loop sends RequestVote while the candidate's own
save is in flight, but doesn't count its vote until the save returns. On one shared disk both
saves wait for the same release. That saves about one normal fdatasync and one round trip
(about 1 ms). The committed records:
- In 7 of 7 slow kills where both survivors were in a store wait at the kill, the two waits
  ended 0.0 to 0.5 ms apart, despite different start times.
- In run 51657856929's one slow async kill (133.7 ms), the probe's own sync on another file
  ran 55.2 to 84.9 ms after the kill, against the candidate's term save at 56.4 to 85.4 ms. A
  second probe stall ended at 133.4 ms; the first success came at 133.7 ms.
- Of v2's 1,299 ms over 100 ms in its 13 slow kills, 79% lies inside this device-wait bound
  (83% counting adaptive timeout stretch).

So the design below doesn't test the saves off the loop. It tests (1) the floor the bound
predicts from each job's own probe, (2) what `--raft-fsync-async` removes beyond it, and (3)
whether shorter failure detection, a flag that exists today, lowers the floor enough to matter.

## What runs

- **Workflow.** This repo's `soaks.yml`, a new `kills_floor` job beside `kills_ab` (unchanged),
  `ubuntu-latest`, suites=kills_floor, kills_runs=3 (three jobs per dispatch), `max-parallel: 1`,
  dispatched on main at this PR's squash commit. The gate file, the kill-free files, each block's
  file and the probe are uploaded as they finish. Timeout 240 minutes.
- **Harness.** `scripts/kills_floor_block.sh` per block (the chaos tool as `kills_ab_block.sh` ran
  it for run 51657856929, plus the arm's flags), `scripts/kills_floor_order.py` (the Latin
  square), `scripts/kills_floor_gate.py` (the gate) and `scripts/kills_floor_killfree.py` (the
  kill-free blocks). The job builds `exchange_server` and `replay`.
  - Chaos plain leader kills, 3 replicas, Raft over TCP, gRPC client with one call in flight,
    gap 1.0 s, restart 0.5 s, no seed, `--raft-files v2`, `--slow-pass-ms 20`.
  - Data under `/mnt/kills-ab` on the root ext4. The disk probe
    (`scripts/kills_disk_probe.py`, period 10 ms, record 10 ms) runs for the whole job.
- **Arms.**
  - sync: `--raft-fsync`, tick 5 ms (default)
  - async: `--raft-fsync-async`, tick 5 ms (default)
  - short: `--raft-fsync-async --raft-tick-ms 2` (a non-default configuration; flags only,
    no new code). The tick scales everything counted in ticks: the heartbeat (3 ticks: 6 ms at
    tick 2) and the election timeout (10 to 17 ticks: 20 to 34 ms at tick 2); the adaptive
    timeout reacts to passes of 5 ticks or more (10 ms at tick 2, against 25 ms at tick 5); each
    replica's loop wakes 500 times a second at tick 2, against 200. `--raft-tick-ms` has no input
    check: 0 divides by zero (a known bug, fixed separately), so 1 is the smallest working value.
- **Order.** A Latin square by job index mod 3: sync async short short async sync /
  async short sync sync short async / short sync async async sync short. Six blocks of 540
  kills, so 1,080 per arm per job.
- **The dry suite.** `kills_floor_dry` (20 kills per block, 30 s kill-free blocks) runs only after
  this file is pushed. It may check that the gate's output, the kill-free files, the block files
  and the uploads work. Nobody reads from it, before the scored run, any figure a claim reads: gate
  stalls, F0, kill or election counts, probe rates. Neither suite ran before this file was pushed,
  so a workflow bug found by the dry run costs its time, and one found by a scored dispatch costs
  that dispatch slot.
- **Settle (a scoring exclusion).**
  - A kill counts only if its `t_kill_ns` is at least 60 s after its group's start t0. t0 is
    kill 0's `t_kill_ns` minus its `t_kill_s` (chaos.run's `t_start`, before the replicas
    spawn). PR 190's figures were measured from kill 0, so they are about 1.2 s smaller.
  - At least 1,000 scored kills per arm per job; otherwise the job fails its run condition.
  - A block whose logs did not replay identically fails, and so does one where replay did not
    run (`logs_replay_identically` None is not a pass). The same holds for any lost, duplicated
    or reordered acknowledged order.
  - The scorer also prints an unexcluded reading per arm, labelled secondary and never on the
    verdict line.
  - On informative (stalling) runners the exclusion is expected to change counts by about its
    share of time, about 30 of 540 kills per block. On quiet runners it removes the
    start-of-group cluster that held 12-24's only slow kill. On the moderate staller, the
    30-40 s bin after group start was only modestly above the others; the Accelerator-like
    exploration runner showed no peak.
- **Gate (a filter only, under load).**
  - Before block 0: an unscored sync block of about 90 kills. Stalls of 20 ms or more are
    counted from t0 + 45 s to t0 + 180 s (135 s).
  - At least 7: continue. Below 7: the job is "gated out". It uploads the probe and the gate
    file, records its gate figures, and stops. It counts as a dispatch slot used, and the
    scorer refuses to score it.
  - Pass probability if stalls were Poisson: about 0 at 6/h, 0.09 at 100/h, 0.62 at 200/h,
    0.93 at 300/h, 1.00 at 2,000/h. The moderate runner's eight v2 rounds, scaled to 135 s,
    read 8.9 to 14.3, so all pass.
  - The gate runs under load because idle can't see this kind of runner: before load the
    moderate runner showed 0 syncs of 20 ms or more and 38 of 10 ms or more.
- **Kill-free blocks (spurious elections).** After the gate, one 5-minute block per arm with the
  client load and no kills (15 minutes), in the job's Latin-square order (the same order as its
  kill blocks' first three, so the short arm isn't always measured last on a disk that may be
  changing): each replica's term and role sampled every 2 s, and the
  loop-pass histogram (`stages.pass`) kept. A gated-out job runs the same three blocks before it
  stops, description only: the only reading of the short tick's spurious-election rate on a
  quiet disk, for Savi's eventual decision on the default.
- **Post-run condition ("informative").** Over a job's scored blocks, excluding each group's
  first 60 s, the probe saw at least 100 syncs of 20 ms or more per hour.
  - Judged on the sync blocks alone if any arm's probe rate is outside 0.5x to 2x of sync's and
    differs from it by 20 or more stalls. The probe's rate depends on what the replicas write:
    on the moderate runner, v2 rounds ran at 318/h against v1's 97/h, and idle was 0.
  - A description-only line per job gives the probe's rate in each arm.
- **Run-level condition (one condition, so F is scored whenever the run counts).** At least 3
  informative jobs AND the pooled async μ_lo / 1.5 of at least 3 (μ_lo: the floor below with
  one exposure, L = d, from each job's own probe and kills). In runner terms: one
  Accelerator-like job (μ_lo about 55; 55 / 1.5 = 36.9), or four moderate ones (about 1.27 each;
  four give 3.39, three give 2.54, not enough).
  - If the cap is reached with at least 3 informative jobs but F untestable: "F not testable on
    this draw"; P, the row lines and the election rule are still reported.
  - Fewer than 3 informative jobs: "not informative", said plainly.
- **Dispatch limit.** At most 4 dispatches of 3 jobs from the scored commit. Stop after the dispatch
  that meets the run-level condition; every job is reported.
- **Selection.** Jobs are selected and weighted only by their probe, never by any arm's kill
  results. Selecting on the sync arm's slow kills would select runners where sync happened to
  draw stalls, and would manufacture a difference between arms.
- No scored dispatch without the coordinator's word (Control is told first).
- Time per informative job: build about 8 min, gate about 3.5, kill-free 15, six blocks of about
  1,070 s (about 107 min): about 134 minutes, against a 240-minute timeout. A gated-out job takes
  about 0.3 h plus the 15 kill-free minutes, about 0.55 h.

## The floor (the main claim's basis)

On a single shared disk, a stall that is in progress at the first required durable write, and
has more than h = 100 − F0 ms left, makes the kill slow whatever thread syncs. F0 is the kill's
no-stall failover. The phases are milliseconds apart, so a kill has one exposure. With stalls at
rate λ and length L from the job's own probe, under load and settle-excluded (μ_lo):

    floor per 1,000 kills = 1000 x λ x E_F0[ E_L[ (L − (100 − F0))+ ] ]

- F0 comes from the arm's own scored kills in the same job that no probe stall touched: no
  recorded probe sync (10 ms or more) meets [t_kill, t_kill + failover]. Chosen by the probe, not
  by the kill's duration. The formula has no free parameter after that.
- The order's own entry saves may come after the no-op's (kill 14's came about 8 ms later). μ_hi
  allows for that and for the instrument: L = d + 10, and a second exposure 30 ms after the
  first. A stall then makes a kill slow over (L − h)+ + min((L − h)+, 30) ms of kill times, not
  (L − h)+. (The draft simulated this as a third phase g ms later; the scorer uses the
  two-exposure form, and the figures below are its own.)
- Instrument: the probe sleeps 10 ms between syncs, so it reads a stall's length minus
  U(0, 10) ms. The floor is given as a range from L = d to L = d + 10. No claim is finer than
  10 ms in L.
- Worked figures, per 1,000 kills, computed with the scorer's own functions (μ_lo / L = d + 10
  one exposure / μ_hi). Stall series from exploration offload runs 51689938438 (Accelerator-like)
  and 51694841742 (moderate), v2 rounds under load, and 12-24's scored run 51657856929 (quiet).
  F0 from run 51657856929's kills under 100 ms. These artifacts are public but not committed
  here, so no test recomputes these figures:

  | Class | Stalls ≥ 20 ms per hour | Tick 5 | Tick 2 (F0 − 36 ms) |
  |---|---|---|---|
  | Accelerator-like (EPYC 9V74, MSFT NVMe Accelerator) | 3,511 | 55 / 64 / 86 | 34 / 39 / 52 |
  | moderate (Xeon 8573C, Virtual Disk) | 310 | 1.27 / 1.87 / 3.16 | 0.36 / 0.48 / 0.70 |
  | quiet runner 2 of 12-24 | 6 | 0.045 / 0.059 / 0.092 | 0.014 / 0.021 / 0.040 |

- Checked by simulation on the same series (kill times uniform under load, phases 1 ms apart;
  different code from the scorer's), against the draft's own formula code: Accelerator-like 55.4
  against 55.4 uncorrected, and 59.1 against 64.0 with each stall started up to 10 ms early;
  moderate 1.07 against 1.27, and 1.20 against 1.87. On these series the scorer's function gives
  the draft formula's figures exactly (55.4 and 1.27; 64.0 and 1.87 at L = d + 10).
- Check on existing data (different runners from the ones whose kills are compared, so a
  check, not a test):
  - 12-24's quiet runners: predicted about 0, 0 and 0.05 per 1,000 per arm; observed 0 of 3,000
    sync and 1 of 3,000 async. The one was on the 0.05 runner, in the group-start cluster, where
    the uniform-timing assumption fails; the settle exclusion removes that case.
  - Accelerator-like: predicted 55 to 64 per 1,000, against the Raft files A/B's bad runner at
    65 (13 of 200, no probe) and the soaks dry run's 50 and 150 (2 of 40, 6 of 40; unscored).
- At `--raft-tick-ms 2` the base falls from about 64 ms to about 28 ms, and h rises by about
  36 ms (the tick exploration's quiet runner: F0 median 66.65 at tick 5, 28.65 at tick 2). Floor:
  Accelerator-like 34 to 39, moderate 0.36 to 0.48, quiet about 0.02 or less.
- What this means for the row:
  - On an Accelerator-like runner, no arm can meet it at either tick (about 34 slow kills per
    1,000 at best: tick 2's μ_lo).
  - On a moderate runner, P(no slow kill in 1,000) is 0.15 to 0.28 at the default tick and 0.62
    to 0.70 at tick 2 (Poisson zero at the L = d + 10 and L = d floors).
  - Quiet runners: on the 12-24 run's quiet runners, sync had 3,000 of 3,000 under 100 ms and
    async 2,999. This prediction's gate removes quiet runners, so it doesn't test them again,
    except in the description-only kill-free blocks of gated-out jobs.

## Claims

- **F (floor), async arm, per class and pooled.** μ_lo and μ_hi are the job's floor with
  one exposure, L = d, and with L = d + 10 and a second exposure 30 ms later, summed over its
  informative jobs.
  - Lower edge: the 5% Poisson quantile of μ_lo / 1.5. The 1.5 is model error: simulation
    against formula differs by up to 1.56x (moderate, corrected), and the one cross-runner point
    (12-24's bad runner) sits at 1.17x μ_lo (1.02x at L = d + 10). That is one point, not a
    calibration.
  - The claim can be refuted only when μ_lo / 1.5 is at least 3: below the lower edge refutes.
    Three moderate jobs (μ_lo about 1.27 each) can't refute it, which is why the run-level
    condition requires it; four can, and one Accelerator-like job can (μ_lo about 55, 55 / 1.5 =
    36.9: refuted at 26 or fewer slow async kills).
  - Above μ_hi: description (sync-like extras in async: stretch, extra elections, unexplained).
- **P (paired), pooled over informative jobs.** "Async removed slow kills" only if sync has at
  least 3 more slow kills than async AND the one-sided binomial split of their total is under 5%;
  otherwise "no difference shown". The same for short against async. Per-job counts are
  description.
  - Power at the class floors (async at its floor; P(rule fires) at sync 0 / 25 / 50 / 100 / 200%
    above it): one Accelerator-like job 0.04 / 0.31 / 0.74 / 1.00 / 1.00; three 0.04 / 0.68 /
    0.99 / 1.00 / 1.00; four moderate jobs 0.02 / 0.06 / 0.11 / 0.28 / 0.68. A moderate-only draw
    will show little.
  - Short against async at the floors (async 55, short 34 per Accelerator-like job; 1.27
    against 0.36 per moderate one): 0.69 for one Accelerator-like job, 0.99 for three, 0.24 for
    four moderate ones.
  - The "at least 3 more" clause is kept, but at these counts the 5% split implies it: 5 against 0
    is the smallest pair that passes. It does no separate work. The same holds for the election
    rule below.
- **Row lines, per arm:** "this run met the row" for an arm only at 0 slow kills among scored
  kills, with both the arm's and async's absolute spurious-election rates beside it. The short
  arm's line is dated and separate; the default row is unchanged. Any change of default is a
  proposed, unsigned DECISIONS.md entry for Savi.
- **Spurious elections (short arm):** unusable if, over the pooled kill-free minutes, it has at
  least 3 more elections than the default-tick async arm AND the one-sided binomial split of the
  total (P(Binomial(n, 1/2) ≥ short) with n = short + async) is under 5%. An arm that meets the row
  while electing spuriously hasn't met it. E1 to E4 of the 12-24 prediction apply to the short
  arm too, scaled to its kills.
  - Power at 15 pooled minutes (three jobs), P(called unusable) at a true excess of 0 / 20 / 60
    per hour: async at 0/h 0.00 / 0.56 / 1.00; at 20/h 0.02 / 0.28 / 0.91; at 100/h 0.04 / 0.14
    / 0.54. Weak when async's own rate is high: 0.54 at an excess of 60/h on a 100/h baseline.
  - Fewer jobs: the same rule on the pooled minutes there are (10 or 5); its power falls with them
    (at 9 minutes: 0.00 / 0.19 / 0.95 at 0/h, 0.04 / 0.10 / 0.37 at 100/h). The count is never
    rescaled.
- **Recorded, not scored:** sync's excess over the floor (adaptive stretch; serial W3 then W4);
  per-arm probe rates; the unexcluded reading; slow-pass parts.

## Odds of an informative run (stated before the run)

**Factor 1: the draw.** Every draw on record, by the runner label its job asked for, with CPU and
disk per runner. Neither model stands in for "stalling". Draws cluster by hour, so they are not
independent.

| Label | When (UTC) | Run | CPU | Disk |
|---|---|---|---|---|
| ubuntu-latest (soaks.yml) | 12-22 05:46 | 50984031518 | Xeon 8370C, EPYC 9V45, EPYC 9V45 | not recorded |
| ubuntu-latest (soaks.yml) | 12-24 18:32 | 51644473435 (dry run) | EPYC 9V74 | Accelerator |
| ubuntu-latest (soaks.yml) | 12-24 20:02 | 51657856929 | Xeon 6975P-C x2, EPYC 7763 | device-mapper x2, Virtual Disk |
| ubuntu-latest (offload) | 12-24 05:26, 05:28 | 51517717930, 51518020034 | EPYC 7763 x2 | Virtual Disk |
| ubuntu-latest (offload) | 12-24 05:31, 05:53 | 51518343797, 51521586800 | EPYC 9V74 x2 | Accelerator |
| ubuntu-latest (offload) | 12-24 06:13 | 51524621358 | Xeon 8573C | Virtual Disk |
| ubuntu-latest (offload) | 12-24 06:15 | 51524956481 | Xeon 8573C | Accelerator |
| ubuntu-latest (offload) | 12-24 17:29 | 51634652556 | EPYC 9V45 | Accelerator |
| ubuntu-latest (offload) | 12-24 23:56 | 51689938438 | EPYC 9V74 | Accelerator |
| ubuntu-latest (offload) | 12-25 00:13 | 51692120695 | not recorded | Virtual Disk |
| ubuntu-latest (offload) | 12-25 00:16, 00:20, 00:27 | 51692525017, 51693017496, 51693965507 | not recorded | Accelerator |
| ubuntu-latest (offload) | 12-25 00:34 | 51694841742 | Xeon 8573C | Virtual Disk |
| ubuntu-24.04 (offload) | 12-25 01:26 | 51701633324 (commit=10 round) | Xeon 6975P-C | device-mapper |
| ubuntu-24.04 (offload) | 12-25 02:07 | 51706904072 (tick exploration) | Xeon 6975P-C | device-mapper |
| ubuntu-latest (offload, image ubuntu26 20261214.36.1) | 12-25 02:36, 02:45, 03:00 | 51710580286, 51711734917, 51713512492 (gated tries) | EPYC 7763 x2, Xeon 6975P-C | Virtual Disk x2, device-mapper |

- ubuntu-latest, soaks.yml: the Accelerator disk on 1 of 4 runners whose disk is known.
- ubuntu-latest, both repos: 9 of 20.
- ubuntu-24.04: 0 of 2.

**Factor 2: stalling, given the runner** (probe readings, syncs of 20 ms or more, under load):

| Class | Runner | Label | Disk | Under load (v2) |
|---|---|---|---|---|
| quiet | Xeon 6975P-C x2 (12-24 scored run) | ubuntu-latest | device-mapper | 2/h, 0/h |
| quiet | EPYC 7763 (12-24 scored run) | ubuntu-latest | Virtual Disk | 6/h |
| quiet | EPYC 7763 x2, Xeon 6975P-C (gated tries) | ubuntu-latest | Virtual Disk x2, device-mapper | 0 in each gate window (135 s) |
| quiet | Xeon 6975P-C x2 (commit=10 round, tick exploration) | ubuntu-24.04 | device-mapper | 0 of 10 ms or more in about 26 and 30 min |
| moderate | Xeon 8573C | ubuntu-latest | Virtual Disk | 310/h (v1 97/h), 0 idle |
| Accelerator-like | EPYC 9V74 | ubuntu-latest | Accelerator | 3,511/h |
| Accelerator-like | EPYC 9V74 (soaks dry run) | ubuntu-latest | Accelerator | about 4,000/h |
| Accelerator-like | EPYC 9V45 (offload dry run) | ubuntu-latest | Accelerator | about 2,000/h |

On ubuntu-latest, 1 of 7 probed non-Accelerator runners was moderate (1 of 9 counting
ubuntu-24.04). Before the gated tries it was 1 of 4. 3 of 3 probed Accelerator runners stalled.

**Odds of meeting the run-level condition** (3 informative jobs AND pooled async μ_lo / 1.5 ≥ 3).
Simulated with beta posteriors (uniform priors), updated with the gated tries. Inputs:
- P(stalling | Accelerator) from 3 of 3.
- P(moderate | not Accelerator) from 1 of 7 (ubuntu-latest).
- A moderate runner passes the gate with probability 0.93.
- μ_lo 55 per Accelerator-like job and 1.27 per moderate one.

P(Accelerator) is taken two ways: from soaks.yml's draws alone (1 of 4; A), and from every
ubuntu-latest draw in both repos (9 of 20; B). A is the primary figure: this prediction runs on
soaks.yml, and whether the two repos draw from one pool is not established. B is the reading if
they do. The dispatch limit stays at 4.

| Cap | A: P(informative and F testable) | A: P(3 informative, F untestable) | A: runner-hours mean / p90 / max | B: P(informative and F testable) | B: runner-hours mean / p90 / max |
|---|---|---|---|---|---|
| 4 | 0.81 | 0.02 | 10.8 / 15.0 / 26.8 | 0.92 | 10.9 / 15.0 / 26.8 |
| 5 | 0.88 | 0.01 | 11.5 / 15.0 / 33.5 | 0.96 | 11.2 / 15.0 / 31.8 |
| 6 | 0.92 | 0.01 | 11.8 / 16.6 / 40.1 | 0.98 | 11.4 / 16.7 / 36.8 |

- Before the tries, with moderate at 1 of 4 and A's P(Accelerator), cap 4 read 0.87.
- The inputs are thin: 4 or 20 draws for the disk, 3 probed Accelerator runners, 7 probed
  others.
- The odds rest mostly on drawing one Accelerator-like runner. Moderate-only draws rarely reach
  F (four moderate jobs are needed).
- Cost: about 2.2 runner-hours per informative job and about 0.55 per gated-out one. The hours
  are conservative: the simulation charges a full job to an Accelerator runner that doesn't
  stall, which the gate would stop at about 0.55 h.

## What has been seen (before this text)

- **The ~30 s event.** In run 51657856929, 8 of the 9 probe syncs of 20 ms or more fell 29.4 to
  33.1 s after a group's start, in 5 of 12 groups; after 60 s there was 1 in about 3.1 hours.
  On the moderate staller, stalls recur at about 28 to 30 s spacing through every round under
  load. Cause: not established; consistent with ext4's journal commit interval (commit=30),
  tested in the gated tries below, which drew no stalling runner: not established.
- **Restarts.**
  - By the rule written before exploration run 2: "undecided", in both the committed run and
    the moderate staller. The rule's minimum of 5 stalls was set for the Accelerator class and is
    larger than the event on quiet disks (at most 3 at 20 ms per group start).
  - Read directly: 0 of 5,640 restarts into a group older than 60 s were followed by a burst,
    and on the moderate staller a restart added nothing over a fresh group of the same age.
    Start and early restarts are not separated.
- **Spurious elections at today's tick.** A rate in kill-free time with the current files: the
  Raft files A/B's kill-free phases (sync, `--raft-fsync`, fresh groups, about 6 minutes per job)
  show term growth with no kill, read from slow-pass terms as lower bounds, each group's first
  election (term 1) left out: v2 218, 476 and 60 per hour on its three runners; v1 3,278, 298
  and 139. Main already reports elections with no fault with fsync on the loop (`chaos-ab`: 758 on
  5 of 10 runners, 0 with fsync off the loop). E1 to E4's "between kills" counts from kill blocks
  are a different measure; the two are never compared as one number.
- **Slow kills against the bound.** Of the 46 committed slow kills, 41 are explained by the
  device-wait bound plus adaptive stretch and extra elections. 5 are not explained by the
  records (v2 kills of 115 to 136 ms with no survivor store wait in the window; v1 kills of 101
  and 105 ms). Most of the data is one runner (job 03).

- **Seen before the freeze, and what it set.**
  - The tick exploration (offload 51706904072, unscored, on ubuntu-24.04, not the ubuntu-latest
    soaks.yml draws) set the short arm's tick to 2 by its pre-written outcomes: on a quiet Xeon
    6975P-C, 0 kill-free elections at ticks 5, 3 and 2 in 5 minutes each; F0 median 66.65,
    40.85 and 28.65 ms; 0 slow kills and 1.000 terms per kill in 100 kills each. Log replay was
    not run there. Its default-tick async spurious-election baseline, 0 per hour, is a quiet
    runner's and says nothing about a stalling one. The scored run measures each arm's own F0 on
    its own runner, so the floor doesn't inherit the image; the choice between tick 2 and tick 3
    does. A gated try on ubuntu-latest that contradicts it by the same rule decides instead.
  - The commit=10 round (offload 51701633324, ubuntu-24.04, Xeon 6975P-C, device-mapper) drew a
    quiet runner and was not read.
  - Three gated tries, each opening with this prediction's gate under load, then (had it passed)
    commit=30 and commit=10 rounds and kill-free blocks at ticks 5, 3 and 2. All on
    ubuntu-latest, image ubuntu26 20261214.36.1, and all stopped at the gate with 0 stalls of
    20 ms or more in its window (7 needed): 51710580286 (EPYC 7763, Virtual Disk), 51711734917
    (EPYC 7763, Virtual Disk), 51713512492 (Xeon 6975P-C, device-mapper over EBS and
    instance-store NVMe).
  - So whether the ~30 s spacing follows the journal commit interval, and the default-tick
    spurious-election baseline on a stalling runner, are both not established. No claim rests on
    either.
  - The floor's factor (one exposure per kill) was fixed after a simulation. The earlier form,
    n_phases x λ x E[(L − h)+] with n of 2 or 3, overstated it by 2 to 3x. μ_hi's second exposure
    replaced the draft's simulated third phase before this text was frozen; the worked figures
    above are the scorer's. The moderate upper end rose from 2.3 (third phase at g = 30) to 3.16
    (second exposure 30 ms later, L = d + 10), and the Accelerator-like one from 81 to 86; every
    figure derived from them (runner terms, forecasts, F's example edge, P's power, the odds)
    was recomputed by script from the scorer's functions. The lane note's earlier figures are
    the draft's.

## Limits, known before

- The bound and the floor hold for three replicas sharing one disk. With one disk per replica
  (untested reasoning), both phases still need both survivors' disks; only five replicas would
  let a stalled disk be outvoted.
- A group's start and its first 15 or so restarts are not separated. The excluded 60 s
  contains both by construction, and the secondary reading keeps them visible.
- The gate and the post-run thresholds rest on three Accelerator-like readings, three quiet ones
  and one moderate one. A verdict holds for runners whose probe saw at least 100 stalls per hour,
  not for the pool.
- The floor's checks compare different runners. Its one exposure per kill assumes the client's
  order follows the commit within a few ms; a later order phase would add exposure.
- The bound model's timer term is approximate (T_fire = 5 ms x fired ticks − 7.5 ms), and store
  waits are visible only where a survivor wrote, so the bound is conservative.
- The short arm's false-election cost has no kill-free async data on a stalling runner yet; this
  run is the first.


## Addendum (2026-12-25 04:07 UTC, before any kills_floor run and before the pin)

The text above was pushed at 7c0dc48 and stays a byte prefix. Two changes to the harness, and
one to how the worked figures are held, made after that push:

- **The gate block runs 100 kills, not about 90.** On the committed sync kills1000 runs
  (50984031518), kill 89 came 174.8 to 176.7 s after the group's start; on 12-24's scored run, 173.4
  to 181.7 s. So a 90-kill gate block can end its load inside the t0 + 45 s to t0 + 180 s window,
  and the window's tail would be read unloaded. 100 kills reach past 194 s on those runs. A gate
  block passes only if its load spans the window: its last kill plus that kill's failover ends at
  or after t0 + 180 s. A test pins both facts on the committed timings.
  - The three gated tries (51710580286, 51711734917, 51713512492) used the 90-kill form, called in
    process with the same chaos arguments (sync, v2, tick 5, gap 1.0 s, restart 0.5 s, gRPC client,
    slow passes 20 ms). Their gate blocks ended 0.7 to 5.4 s after the window's end, and their last
    kills were within 5 s of it. So up to about 5 s of each 135 s window may have been unloaded.
    Their "quiet" readings (0 stalls of 20 ms or more in each window) were taken under that older
    form.
- **The gate runs through `scripts/kills_floor_block.sh RUN gate`**, because `soaks.yml` passes
  `--raft-files` only through its input. The block script writes `kills-floor-R-gate.json`, which
  is never read as a scored block. A gate-stamped file under a block's name is refused by its
  stamp.
- **The worked figures' inputs are committed** as `bench/results/failover-floor-worked-series.json`:
  each class's stall durations and window length, and the F0 sample. A test recomputes the table
  and the figures derived from it with the scorer's functions, and compares them with this text.
  The figures above are unchanged.


## Addendum (2026-12-25 05:05 UTC, before any kills_floor run and before the pin)

The text above, up to and including the 04:07 addendum, was pushed and stays a byte prefix.

- **Could the older gate form have changed any try's reading? No.** Each try counted 0 stalls of
  20 ms or more in its 135 s window, against 7 needed. At most 5.4 s of a window was unloaded, so at
  least 129.6 s was under load and showed 0. An unloaded tail can only lower the count. Loading it
  instead would need 7 stalls in 5.4 s to reach the threshold, a rate of about 4,700 per hour.
  That is above every runner on record (the Accelerator-like ones: about 2,000 to 4,000 per hour)
  and against 0 in the loaded 129.6 s. So the three quiet readings, and the odds that use them,
  stand as stated.


## Addendum (2026-12-25 12:02 UTC, before any kills_floor run and before the pin)

The text above, up to and including the 05:05 addendum, was pushed and stays a byte prefix.
Verifier 2's scorer pass before the pin found five items and four remarks. What follows changes
the scorer and the harness, and says how the text above is read where it left a choice open. No
band, cap or threshold changes.

- **A missing gate result, or a file the scorer did not read, is a run problem.** The scorer
  recomputes each job's gate with `kills_floor_gate.judge` from the gate block and the probe, and
  compares it with the stored gate result. Any of these is a run problem:
  - a missing gate block, gate result or probe;
  - a stored result whose pass or stall count differs from the recomputed one;
  - scored blocks behind a failed gate.
  A job is "gated out" only when none of these holds. Before, a job whose gate result was missing
  read "gated out", with no problem.
  - The scorer finds files by name anywhere under a dispatch directory. So the layout
    `gh run download` writes (one subdirectory per artifact) loads as a flat directory does.
    Before, that layout loaded nothing and every job read "gated out".
  - Any kills-floor file no job read, including a second copy of one name, is a run problem.
    Tests cover both layouts.
- **The election rule compares equal minutes.** It pools the kill-free blocks of informative
  jobs whose three kill-free blocks are all usable; a job with any unusable block adds none.
  Before, one unusable block left unequal minutes. Example: 15 short minutes against 5 async
  minutes at equal true rates (48 per hour) gives 12 against 4, a split of p = 0.038, which read
  "unusable". "Fewer jobs" in the election rule above means fewer jobs with all three blocks
  usable.
- **Two claims are description, not scored.** The text above never says how "F (floor), async
  arm, per class" is decided per class. Nor does it say how "E1 to E4 of the 12-24 prediction
  apply to the short arm too, scaled to its kills" scale. A scaling chosen now would be a new
  threshold, so both are reported and not scored:
  - F is scored pooled over informative jobs only, as above. For each job, the scorer reports the
    async arm's μ_lo, μ_hi and slow kills, with the job's CPU and disk model.
  - For the short arm, with async beside it, the scorer reports E1 to E4's counts over the scored
    blocks of informative jobs. It counts every kill of each block, each block being a fresh
    group, as the 12-24 scorer does:
    - extra elections between kills;
    - extra elections inside a failover;
    - their sum;
    - terms per kill.
  - Beside these it gives per-kill rates for reference:
    - the 12-24 baseline's: 38 and 5 per 3,000 kills, and 1.0143 terms per kill;
    - the 12-24 bounds': 62 and 12 per 3,000 kills, and 1.0247 terms per kill.
  - These lines sit in the scorer's output under "description", marked as such, and are never on
    the verdict line. A test changes everything they read, then checks that the verdict, every
    claim and the pooled arms are unchanged. The scorer's "every claim is decided here" now reads
    "every scored claim".
- **No replica outlives a block.** `chaos.Group.stop_all` sends SIGTERM and waits up to 10 s for
  every replica. It then SIGKILLs any still alive, waits for it, and records the replica, pid and
  signal. Before, a replica still alive after 10 s raised an error and kept running into the
  next block on the same disk, where the scorer never saw it. The records (`stop_sigkill`) are
  kept in the kill-free blocks and in every chaos and chaos-soak result. The scorer reports
  them per block as description. A test uses a real child process that ignores SIGTERM.
- **Rules now pinned by tests**, each one a hand mutant that had survived:
  - the sync-only fallback also needs the stall counts to be 20 or more apart, not only the rates
    to be outside 0.5x to 2x;
  - a kill-free block counts only at exactly 300 s, so a dry suite's 30 s block does not;
  - F0's touch window is the whole failover, not the instant of the kill;
  - the probe must reach the end of a block;
  - μ_lo / 1.5 of exactly 3 makes F testable;
  - exactly 100 stalls per hour is informative.

Remarks:

- The job keeps its data under `/mnt/kills-floor`, not `/mnt/kills-ab` as "What runs" says. It is
  the same root ext4.
- The tick-2 worked figures floor F0 − 36 ms at 20 ms (`f0_min_ms` in the committed series). The
  text did not say so. Without that floor, moderate's μ_hi reads 0.69, not 0.70; quiet's μ_lo
  reads 0.013, not 0.014, and its μ_hi 0.039, not 0.040. The table gives the floored figures.
- The scorer prints the unexcluded reading per arm (slow kills including each group's first
  60 s), pooled over informative jobs, as well as per block. It is secondary and never on the
  verdict line.
- The scorer checks every job against the commit it is given. Checking that commit against this
  PR's squash commit is a step done by hand. Runbook:
  1. After the merge, read main's head with `git ls-remote`. Confirm it is this PR's merge commit
     (`gh pr view 198 --json mergeCommit`).
  2. Dispatch `soaks.yml` with `suites=kills_floor` on main at that commit.
  3. Download each dispatch with `gh run download RUN -D DIR/RUN`.
  4. Run `python3 scripts/failover_floor_score.py build OUT --commit SHA DIR`, with SHA the commit
     from step 1, then `check OUT`.

## Outcome (2026-12-25, three scored dispatches at `8ca9afd`)

The text above, up to and including the 12:02 addendum, was pushed and stays a byte prefix.

**F held.** 8 slow async kills against a pooled μ_lo / 1.5 of 5.76: not below the
lower edge (P(Poisson(5.76) ≤ 8) = 0.871; the lower edge is 2, so only
1 or fewer would have refuted it), and not above μ_hi (32.98).

**The README row is still NOT MET in all three arms: sync 1, async 8 and short 6 slow kills of 100 ms or more**
among 3,055, 3,058 and 3,054 scored kills. The row needs 0. Beside each, as the text
prescribes: each arm's spurious elections in kill-free time, sync 28.0, async 0.0 and short 16.0 an hour,
and async's, 0.0. Each arm's line reads "this run did not meet the row"; the short
arm's is the separate, dated line, and the default row is unchanged.

- **P, sync against async: no difference shown.** Sync 1, async 8; split p = 0.998.
- **P, async against short: no difference shown.** Async 8, short 6; split p = 0.395.
- **Short arm's spurious elections: not shown unusable.** Short 4, async 0, over
  15 pooled kill-free minutes per arm from 3 jobs; split p = 0.0625.

**Route to the scored commit.** The scored commit is `8ca9afd9c255206e8354652cccdaa789faddb22e`, PR 198's
squash commit. Scored dispatch 1 ran on main at that commit. Main then moved past it (to `b4b884e`,
PR 204, then `d2f3e1d`, PR 201), so later dispatches used the annotated tag `failover-floor-pin`
(object `af7db8a5f2fe9dedc28b5df021fd68f9df1eb2ca`), which peels to `8ca9afd` and carries that
commit's own `soaks.yml`. The tag was pushed once and never moved. Its message, which states this
rule and its reason, is quoted in PR 198's comment of 2026-12-25T16:24:25Z, before dispatch 2
(https://github.com/Savi-Swar/exchange-engine/pull/198#issuecomment-8071030453). No band, cap, threshold, job count, input or scorer changed.

**Series rules (set by Control before dispatch 2).** Dispatches 3 and 4 run only after the pooled score
of the dispatches so far reads "not informative"; the series stops at the first informative pooled score,
whatever its claims; a dispatch whose head commit is not `8ca9afd` uses its slot and is not read. Before
each dispatch: no bench lock, the tag peels to `8ca9afd`, the prediction there has sha256 `7944b831…`, and
the workflow's runs at `8ca9afd` are exactly the planned ones. After it: the run's head commit is `8ca9afd`
before anything is downloaded or read.

**Dispatches** (`bench/results/failover-floor-jobs-8ca9afd.json`, GitHub's records). Each ran
`soaks.yml` with `suites=kills_floor`, `kills_runs=3`; every job succeeded. The dry run
51801856119 (`kills_floor_dry`, on main at `8ca9afd`) is not a slot; nothing from it a claim reads was
read before the scored runs.

| slot | run | ref | head commit | pooled verdict after it | informative jobs |
|---|---|---|---|---|---|
| 1 | 51805907211 | `main` | `8ca9afd` | not informative | 0 of 3 |
| 2 | 51814131329 | `failover-floor-pin` | `8ca9afd` | not informative | 1 of 6 |
| 3 | 51834561433 | `failover-floor-pin` | `8ca9afd` | informative | 3 of 9 |
| 4 | not sent | | | | |

**Score.** `bench/results/failover-floor-score-8ca9afd.json`, the pinned scorer's unedited output, built
from the run files as downloaded (`bench/results/failover-floor-8ca9afd/`, one directory per run):

    python3 scripts/failover_floor_score.py build bench/results/failover-floor-score-8ca9afd.json \
      --commit 8ca9afd9c255206e8354652cccdaa789faddb22e bench/results/failover-floor-8ca9afd

`check` on it passes. Run problems: 0. Files read: 72.

**Runners.**

| job | CPU | disk | gate: stalls of 20 ms or more | status | probe stalls an hour, scored blocks |
|---|---|---|---|---|---|
| 51805907211-0 | AMD EPYC 7763 | Virtual Disk | 0 | gated out | – |
| 51805907211-1 | Intel Xeon 6975P-C | none recorded (device-mapper root) | 0 | gated out | – |
| 51805907211-2 | AMD EPYC 7763 | Virtual Disk | 0 | gated out | – |
| 51814131329-0 | Intel Xeon 6973P-C | MSFT NVMe Accelerator v1.0 | 66 | informative | 1,738.2 |
| 51814131329-1 | Intel Xeon 6975P-C | none recorded (device-mapper root) | 0 | gated out | – |
| 51814131329-2 | Intel Xeon 6975P-C | none recorded (device-mapper root) | 0 | gated out | – |
| 51834561433-0 | Intel Xeon 6973P-C | MSFT NVMe Accelerator v1.0 | 68 | informative | 1,737.4 |
| 51834561433-1 | Intel Xeon 6975P-C | none recorded (device-mapper root) | 0 | gated out | – |
| 51834561433-2 | Intel Xeon Platinum 8573C | Virtual Disk | 61 | informative | 1,615.0 |

**Pooled arms** (informative jobs only).

| arm | scored kills | slow kills | μ_lo | μ_hi | kill-free elections (15 min) | unexcluded slow kills (secondary) |
|---|---|---|---|---|---|---|
| sync | 3,055 | 1 | 6.57 | 29.04 | 7 | 2 |
| async | 3,058 | 8 | 8.64 | 32.98 | 0 | 15 |
| short | 3,054 | 6 | 1.47 | 3.15 | 4 | 7 |

**Recorded, not scored.**

- Sync's slow kills against its own floor: 1, against μ_lo 6.57 and μ_hi 29.04.
- Slow kills, in ms: sync 135.7; async 110.4, 114.2, 129.8, 130.3, 153.8, 101.0, 112.5, 122.5; short 129.1, 105.8, 125.7, 101.6, 108.5, 250.5.
  One async slow kill (51834561433-2) was touched by no probe stall; every other slow kill was.
- Per-arm probe rates are in each job's `arms` in the score; the unexcluded reading is in the table above;
  slow-pass parts are in the block files (`slow_pass_counts`), not summarized here.

**Observations, not scored.**

- Async had 8 slow kills against sync's 1. No cause is claimed.
- Each informative job's async μ_lo was 2.64 to 3.08, against the working figure of about 55 for an
  Accelerator-like job in "Run-level condition" above. The gap is unexplained by any recorded field.

**Description (addendum 3; never on the verdict).**

- F per job, async arm: 51814131329-0 (Intel Xeon 6973P-C, MSFT NVMe Accelerator v1.0): μ_lo 2.64, μ_hi 10.65, 3 slow; 51834561433-0 (Intel Xeon 6973P-C, MSFT NVMe Accelerator v1.0): μ_lo 2.91, μ_hi 11.24, 2 slow; 51834561433-2 (Intel Xeon Platinum 8573C, Virtual Disk): μ_lo 3.08, μ_hi 11.08, 3 slow.
- E1 to E4 over 3,240 kills per arm: short 2 extra elections between kills and
  16 inside a failover (0.00494 per kill), 1.0056 terms per kill; async 3 and
  12 (0.00370 per kill), 1.0046. Short's within-failover rate is above the 12-24
  bound's 0.004 per kill; addendum 3 made this description only, so it is not scored.
- Kill-free blocks of the 6 gated-out jobs (quiet disks): 0 of 18 had an election.
- No replica needed SIGKILL at a block's stop (`stop_sigkill` empty in every block).

**Scope.** As "Limits, known before" says, the verdict holds for runners whose probe saw at least 100
stalls of 20 ms or more per hour, not for the pool.
