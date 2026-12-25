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
  one exposure, L = d, from each job's own probe and kills). In runner terms: one Accelerator-like job
  (μ_lo about 55), or about four moderate ones (about 1.3 each; three give about 3.9 / 1.5 = 2.6,
  not enough).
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
  | Accelerator-like (EPYC 9V74, MSFT NVMe Accelerator) | 3,594 | 57 / 66 / 88 | 35 / 40 / 53 |
  | moderate (Xeon 8573C, Virtual Disk) | 316 | 1.29 / 1.91 / 3.21 | 0.37 / 0.49 / 0.71 |
  | quiet runner 2 of 12-24 | 6 | 0.045 / 0.059 / 0.092 | 0.014 / 0.021 / 0.040 |

- Checked by simulation on the same series (kill times uniform under load, phases 1 ms apart;
  different code from the scorer's): Accelerator-like 55.4 against the formula's 55.4 uncorrected,
  59.1 against 64.0 with each stall started up to 10 ms early; moderate 1.07 against 1.27, and
  1.20 against 1.87.
- Check on existing data (different runners from the ones whose kills are compared, so a
  check, not a test):
  - 12-24's quiet runners: predicted about 0, 0 and 0.05 per 1,000 per arm; observed 0 of 3,000
    sync and 1 of 3,000 async. The one was on the 0.05 runner, in the group-start cluster, where
    the uniform-timing assumption fails; the settle exclusion removes that case.
  - Accelerator-like: predicted 57 to 66 per 1,000, against the Raft files A/B's bad runner at
    65 (13 of 200, no probe) and the soaks dry run's 50 and 150 (2 of 40, 6 of 40; unscored).
- At `--raft-tick-ms 2` the base falls from about 64 ms to about 28 ms, and h rises by about
  36 ms (the tick exploration's quiet runner: F0 median 66.65 at tick 5, 28.65 at tick 2). Floor:
  Accelerator-like 35 to 40, moderate 0.37 to 0.49, quiet about 0.02 or less.
- What this means for the row:
  - On an Accelerator-like runner, no arm can meet it at either tick (about 35 slow kills per
    1,000 at best).
  - On a moderate runner, P(no slow kill in 1,000) is about 0.30 at the default tick and about
    0.70 at tick 2.
  - Quiet runners: on the 12-24 run's quiet runners, sync had 3,000 of 3,000 under 100 ms and
    async 2,999. This prediction's gate removes quiet runners, so it doesn't test them again,
    except in the description-only kill-free blocks of gated-out jobs.

## Claims

- **F (floor), async arm, per class and pooled.** μ_lo and μ_hi are the job's floor with
  one exposure, L = d, and with L = d + 10 and a second exposure 30 ms later, summed over its
  informative jobs.
  - Lower edge: the 5% Poisson quantile of μ_lo / 1.5. The 1.5 is model error: simulation
    against formula differs by up to 1.56x (moderate, corrected), and the one cross-runner point
    (12-24's bad runner) sits at 1.2x. That is one point, not a calibration.
  - The claim can be refuted only when μ_lo / 1.5 is at least 3: below the lower edge refutes.
    Three moderate jobs (μ_lo about 1.3 each) can't refute it, which is why the run-level
    condition requires it; four can, and one Accelerator-like job (μ_lo about 55; lower edge
    about 27) can.
  - Above μ_hi: description (sync-like extras in async: stretch, extra elections, unexplained).
- **P (paired), pooled over informative jobs.** "Async removed slow kills" only if sync has at
  least 3 more slow kills than async AND the one-sided binomial split of their total is under 5%;
  otherwise "no difference shown". The same for short against async. Per-job counts are
  description.
  - Power at the class floors (async at its floor; P(rule fires) at sync 0 / 25 / 50 / 100 / 200%
    above it): one Accelerator-like job 0.04 / 0.31 / 0.73 / 1.00 / 1.00; three 0.04 / 0.67 /
    0.99 / 1.00 / 1.00; four moderate jobs 0.02 / 0.06 / 0.11 / 0.29 / 0.69. A moderate-only draw
    will show little.
  - Short against async at the floors (async 55, short 35 per Accelerator-like job; 1.3 against
    0.37 per moderate one): 0.64 for one Accelerator-like job, 0.98 for three, 0.25 for four
    moderate ones.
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

**Factor 1: the draw.** Every draw on record, with disk model and CPU per runner. Neither
model stands in for "stalling".
- This repo's `soaks.yml`, `ubuntu-latest`:
  - 12-22 05:46Z (50984031518): Xeon 8370C, EPYC 9V45, EPYC 9V45; disk not recorded.
  - 12-24 18:32Z (51644473435, dry run): EPYC 9V74, Accelerator.
  - 12-24 20:02Z (51657856929): Xeon 6975P-C (AWS; device-mapper over EBS and instance-store
    NVMe) x2, EPYC 7763 Virtual Disk.
  - Accelerator: 1 of 4 known.
- The offload repo, `ubuntu-latest` (another pool, for comparison):
  - 12-24: 05:26Z 7763 VD, 05:28Z 7763 VD, 05:31Z 9V74 Acc, 05:53Z 9V74 Acc, 06:13Z 8573C VD,
    06:15Z 8573C Acc, 17:29Z 9V45 Acc, 23:56Z 9V74 Acc.
  - 12-25: 00:13Z VD, 00:16Z Acc, 00:20Z Acc, 00:27Z Acc, 00:34Z 8573C VD.
  - Accelerator: 8 of 13.
- Draws cluster by hour, so they are not independent.

**Factor 2: stalling, given the runner** (probe readings, syncs of 20 ms or more, under load):

| Class | Runner | Disk | Idle | Under load (v2) |
|---|---|---|---|---|
| quiet | Xeon 6975P-C x2 | device-mapper | not measured | 2/h, 0/h |
| quiet | EPYC 7763 | Virtual Disk | not measured | 6/h |
| moderate | Xeon 8573C | Virtual Disk | 0 | 310/h (v1 97/h) |
| Accelerator-like | EPYC 9V74 | Accelerator | not measured | 3,511/h |
| Accelerator-like | EPYC 9V74 (soaks dry run) | Accelerator | - | about 4,000/h |
| Accelerator-like | EPYC 9V45 (offload dry run) | Accelerator | - | about 2,000/h |

**Odds of meeting the run-level condition** (3 informative jobs AND pooled async μ_lo / 1.5 ≥ 3).
Simulated with beta posteriors: P(Accelerator) from 1 of 4 soaks draws, P(stalling | Accelerator)
from 3 of 3 probed Accelerator draws, P(moderate | not Accelerator) from 1 of 4, and a moderate
runner passing the gate with probability 0.93. The dispatch limit stays at 4.

| Cap | P(informative and F testable) | P(3 informative, F untestable) | Runner-hours mean | p90 | max |
|---|---|---|---|---|---|
| 4 | 0.87 | 0.02 | 10.8 | 15.0 | 26.8 |
| 5 | 0.93 | 0.01 | 11.2 | 15.0 | 33.5 |
| 6 | 0.95 | 0.01 | 11.5 | 15.0 | 38.5 |

The inputs are thin: 1 of 4 soaks draws with the Accelerator disk, 3 of 3 probed Accelerator
draws stalling, 1 of 4 probed non-Accelerator runners moderate. The hours are conservative: the
simulation charges a full job to an Accelerator runner that doesn't stall, which the gate would
stop at about 0.55 h. The exposure minimum adds a second way to fail: a
draw of only moderate runners gives an expected sync floor of about 4 to 6, which passes, but a
single moderate runner with two quiet-but-gated-in ones might not. How thin this is:
p(Accelerator) rests on 1 of 4 draws (90% interval 0.01 to 0.75), and factor 2 on six probed
runners. Cost: about 2.2 runner-hours per informative job and about 0.55 per gated-out one. At cap 4,
mean about 10.8 runner-hours with early stop, p90 15.0, worst case 26.8 (a conservative figure:
the simulation charges a full job to an Accelerator runner that doesn't stall, which the gate
would stop at about 0.55 h).

## What has been seen (before this text)

- **The ~30 s event.** In run 51657856929, 8 of the 9 probe syncs of 20 ms or more fell 29.4 to
  33.1 s after a group's start, in 5 of 12 groups; after 60 s there was 1 in about 3.1 hours.
  On the moderate staller, stalls recur at about 28 to 30 s spacing through every round under
  load. Cause: not established; consistent with ext4's journal commit interval (commit=30),
  under test in step 3.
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
  - The commit=10 round (offload 51701633324) drew a quiet runner and was not read; any later
    gated tries are reported here with their class.
  - The floor's factor (one exposure per kill) was fixed after a simulation. The earlier form,
    n_phases x λ x E[(L − h)+] with n of 2 or 3, overstated it by 2 to 3x. μ_hi's second exposure
    replaced the draft's simulated third phase before this text was frozen; the worked figures
    above are the scorer's.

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
