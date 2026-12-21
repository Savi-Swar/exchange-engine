# Prediction: pod kill on a warm node (2026-12-21)

Written and pushed before any run of `podkill.yml` with `warm_s=30`. The text is frozen
once pushed; corrections go in a dated addendum below it.

## Why

The roadmap row asks that a pod kill recovers in under 5 s. The scored cold run
(`podkill` run 50772755866, `bench/results/podkill-score-50772755866.json`) missed it.
11 of its 16 first kills took 5 s or more: 3.53 to 6.04 s on the change, 3.71 to 7.33 s
on base. Every one of its 464 later kills was under 5 s, at most 4.27 s.

Its first kills came right after the rollout on a node that had just come up. There,
containerd's `StopContainer` was called 1.6 to 1.7 s after the delete. On later kills
it was called within about 0.1 s.

A diagnostic after that prediction was frozen (offload 50755030183, one runner, change
image only) found:

- kill 0 recovered in 3.83 and 4.00 s with no wait after the rollout;
- in 2.03 and 2.03 s with a 30 s wait;
- in 2.43 and 1.95 s with a 90 s wait.

This run scores the row on a node that has had 30 s after the rollout. A shard pod on a
real cluster is usually killed on a node that has been up much longer than that.

## What runs

The cold run's design, with one change: each block waits `WARM_S` = 30 s after
`kubectl rollout status` returns before its first kill (`k8s/podkill_cell.sh`, fifth
argument).

- **Workflow:** `.github/workflows/podkill.yml`, dispatched from main with
  `warm_s=30`, `kills` left at 30.
- **Runners:** 4 hosted runners (`ubuntu-latest`, 4 vCPUs). Runners 0 and 2 run base,
  change, change, base (ABBA); runners 1 and 3 run change, base, base, change (BAAB).
- **Blocks:** 16, each on a fresh kind cluster with 30 kills of `exchange-1`. That
  makes 240 kills per arm, 4 blocks per arm in each order.
- **Base:** main at `b92ba0a90ae0ef6b3e96d773b01e1a003d680180`, before PR 145. The
  server's 200 ms stop waits are still there, with the 2 s readiness probe.
- **Change:** the dispatched commit, which includes PR 145: the shard stops on a
  self-pipe, and the readiness probe runs every 1 s.
- **Scoring:** `scripts/podkill_warm_score.py build`, then `check`, in the workflow's
  last job. The run is complete only if all of these hold:
  - all 4 cells are there, each with its order;
  - every cell has `warm_s` = 30, the pinned base, and the dispatched commit as its
    change;
  - there are 16 blocks of 30 kills, each kill with a `ready` time, and each block's
    label is its order's arm.

  An incomplete run makes every claim false. The cold scorer
  (`scripts/podkill_score.py`) refuses a warm cell, and this one refuses a cold cell.

## Definitions

- **Kill and recovery:** as in `bench/predictions/2026-12-21-podkill.md`. A kill is
  `kubectl delete pod exchange-1 --wait=false`, with the 5 s grace period. Recovery is
  the time from the delete returning to the first poll that sees a pod with a new uid
  and Ready True (`k8s/podkill_phases.py`, one `kubectl get` per poll every 20 ms).
- **First kill:** kill 0 of a block, 30 s after its rollout.
- **Later kills:** kills 1 to 29 of each block, 2 s apart, as in the cold run.

## Claims

| #   | Claim                                                                                                                                                                            | Probability |
| --- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- |
| 1   | **The row, after warm-up.** Every one of the change arm's 240 kills recovers in under 5 s.                                                                                       | 0.80        |
| 2   | **First kills.** Every one of the change arm's 8 first kills recovers in under 3.5 s.                                                                                            | 0.60        |
| 3   | **Recovery.** The change arm's median recovery is at least 0.10 s below the base arm's in each order (ABBA runners' kills, BAAB runners' kills).                                 | 0.70        |
| 4   | **No first-kill penalty.** The median of the 16 first kills is at most 0.5 s above the median of the 464 later kills, both arms together. The gap is rounded to the millisecond. | 0.75        |
| 5   | **Base after warm-up.** Every one of the base arm's 240 kills recovers in under 5 s.                                                                                             | 0.75        |

**Expected figures, not scored:**

- **Change:** median recovery 1.9 to 2.2 s, first kills 1.9 to 3.1 s.
- **Base:** median recovery 2.2 to 2.9 s, first kills 1.9 to 3.0 s.
- **First kills against later kills:** the first kills' median 0.0 to 0.3 s above the
  later kills'. The first kill will still be the slowest of its block in several blocks:
  the scorer reports that count, and claims nothing on it.

**Reasoning:**

- **Claims 1 and 5.** Their risk is a slow later kill, not a first kill. The cold run's
  later kills reached 4.27 s (change) and 4.10 s (base), both on EPYC 9V74 runners. 240
  kills per arm leaves room for one more.
- **Claim 2 is the weakest.** One of the four warm change first kills in the probes took
  3.02 s, and the probes saw only two CPU models.
- **Claim 3.** It held in the cold run, but its BAAB margin was 0.21 s. Both BAAB runners
  there were EPYC 9V74, where the change's old object was removed later.

## Exploration before this text (unscored)

**Offloads 50786384492 and 50786430354.** One runner each, on commit `8820fd4`: the cell
script with `ORDER=ABBA`, 10 kills per block and `WARM_S=30`.

| Runner             | First kills                            | Block medians                          | Slowest kill  |
| ------------------ | -------------------------------------- | -------------------------------------- | ------------- |
| Intel Xeon 6975P-C | change 2.08, 2.00 s; base 1.97, 1.96 s | change 1.93, 1.93 s; base 2.22, 2.19 s | 3.64 s (base) |
| Intel Xeon 6973P-C | change 3.02, 2.33 s; base 2.36, 2.97 s | change 1.91, 1.91 s; base 2.46, 2.88 s | 3.64 s (base) |

The change's first kill was the slowest of its block in 3 of its 4 blocks; base's in
none. That is why claim 4 compares medians, not ranks.

**Earlier runs.** Offload 50755030183 is the warm-up diagnostic above. The cold run
50772755866 is scored in `bench/predictions/2026-12-21-podkill.md`.

## How the README states the result

- **The row:** "under 5 s after a 30 s node warm-up", never a bare "met".
- **The cold first-kill figure beside it:** 3.53 to 7.33 s from run 50772755866, both
  arms, on a node that had just come up.
- **If claim 1 misses:** the row stays missed after warm-up too, with this run's slowest
  kill.

## Limits

- **kind, not GKE.** Every node is a container on one hosted runner.
- **30 s is a choice.** The diagnostic saw no first-kill penalty after 30 or 90 s, on one
  runner model. This run does not find the shortest wait that removes it, and a real
  node's warm-up may differ.
- **Recovery means Ready.** The new shard starts with an empty book. Persistence and
  replication are separate rows.
- **Resolution.** A phase time can be late by up to one poll plus one `kubectl get`.
  The cold run's polls took 37.5 to 52.2 ms (block medians), and the worst single one
  573.6 ms.

## Addendum, 2026-12-21, before any run with `warm_s=30`

Verifier 2's review of PR 147 at `3edb498` found that the data did not show the wait.
`cell.json`'s `warm_s` only echoes the argument, so a cell script that skipped `sleep` would
still have scored as warm. Three changes, all made before any run of `podkill.yml` with
`warm_s=30`. The claims, thresholds and probabilities above are unchanged.

1. **The wait is recorded.** `k8s/podkill_cell.sh` takes the wall time right after
   `kubectl rollout status` returns, and `k8s/podkill_phases.py` stores it in the block as
   `rollout_done_unix_s`.
2. **The scorer requires it.** The run is complete only if each of the 16 blocks has
   `rollout_done_unix_s` and its kill 0 has `delete_unix_s`, with kill 0's delete at least
   30 s after the rollout. Both times come from the same runner's wall clock. The result
   lists each block's wait as `first_kill_after_rollout_s`. A block that fails this makes
   every claim false.
3. **Two more tests** pin how claim 4 is scored, as written above: the gap is rounded to
   the millisecond (2.003 − 1.503 s scores 0.500 s and holds), and it compares medians,
   not means.

## Addendum 2, 2026-12-21, before any run with `warm_s=30`

**Each block's wait is rounded to the millisecond**, as `delete_unix_s` is, before it is
compared with 30 s. The rollout time is recorded to the nanosecond, so a true 30 s wait can
subtract to 29.9996 s, which scores as 30.000 s and counts. A test pins this (Verifier 2's
second review of PR 147). Nothing else changes.

## Outcome (run 50795854026, 2026-12-21)

`podkill.yml` was dispatched from main at `517e3ba` (the merge of PR 147) with `warm_s=30`,
at 12:00:27Z, the only run with that input. The result is
`bench/results/podkill-warm-score-50795854026.json`, and `podkill_warm_score.py check`
recomputes it.

- **Complete:** all 4 cells and 16 blocks of 30 kills are there, on the pinned base and the
  dispatched commit.
- **The wait:** each block's first kill came 30.159 to 30.274 s after its rollout.
- **Runners:** four runners of four CPU models:
  - cell 0 (ABBA): Intel Xeon 6973P-C;
  - cell 1 (BAAB): Intel Xeon 6975P-C;
  - cell 2 (ABBA): AMD EPYC 9V74;
  - cell 3 (BAAB): AMD EPYC 9V45.

| # | Claim | P | Result |
|---|---|---|---|
| 1 | Every change kill under 5 s after the warm-up | 0.80 | **Held:** 240 of 240, at most 4.143 s |
| 2 | Every change first kill under 3.5 s | 0.60 | **Missed:** 7 of 8; the eighth took 4.143 s, on the EPYC 9V74 |
| 3 | Change median ≥ 0.10 s below base, each order | 0.70 | **Held:** ABBA 2.0525 vs 2.6385 s, BAAB 1.922 vs 2.597 s |
| 4 | First kills' median ≤ 0.5 s above the later kills' | 0.75 | **Held:** 2.6735 vs 2.224 s, gap 0.449 s |
| 5 | Every base kill under 5 s after the warm-up | 0.75 | **Held:** 240 of 240, at most 4.28 s |

**Figures:**
- **Change:** median recovery 1.93 s, p90 2.764 s; first kills 1.857 to 4.143 s; later kills
  at most 3.851 s. The old container is seen stopped at a median 0.137 s.
- **Base:** median recovery 2.6165 s, p90 3.008 s; first kills 2.106 to 3.56 s; later kills
  at most 4.28 s. The old container is seen stopped at a median 0.406 s.
- **First kills:** the first kill was still the slowest of its block in 4 of 16 blocks, all
  four on the change arm.

**Against the expected figures:**
- The change's median (1.93 s) is inside the expected 1.9 to 2.2 s, and base's (2.62 s)
  inside 2.2 to 2.9 s.
- The change's first kills reached 4.14 s, above the expected 3.1 s. Base's reached 3.56 s,
  above the expected 3.0 s.
- The first kills' median was 0.45 s above the later kills', above the expected 0.0 to 0.3 s.

So a 30 s warm-up removed most of the first-kill penalty, not all of it. The two slowest
change first kills (3.095 and 4.143 s) were both on the EPYC 9V74 runner. In the cold run,
the slowest later kills of both arms (4.267 and 4.099 s) were on EPYC 9V74 runners too.

**The roadmap row, as the README states it:** every pod kill recovered in under 5 s after a
30 s node warm-up, 480 of 480 on 4 runners of four CPU models (change at most 4.14 s, base
4.28 s). Beside it, the cold first kills on a node that had just come up, from run
50772755866: 3.53 to 7.33 s, 11 of 16 at 5 s or more.
