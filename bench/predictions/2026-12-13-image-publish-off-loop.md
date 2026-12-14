# Prediction: the image's file work off the Raft loop, and images staggered (2026-12-13)

Written before this change exists and before any run of it. It follows the miss
recorded in `bench/predictions/2026-12-13-image-off-loop.md` and reruns that
prediction's seven claims, with the same scorer (`scripts/snapoff_score.py`) and the
same bounds.

## Why

The image thread (94dffd8) took serialization off the Raft loop. The A/B then missed:

- the loop still spent 14.4 to 504.9 ms on one image (claim S3: at most 15 ms);
- binary RTT p99 at 25,000 orders/s was 4.7 to 7.9 ms on a Xeon 6975P-C, 22.0 to
  46.1 ms on an EPYC 7763, and 100.7 to 838.9 ms on an EPYC 9V74, where it was worse
  than the old path.

The diagnostic in that outcome split the loop's time into three steps:

| Step on the loop, per image             | Measured (change arm, 3 runners) |
| --------------------------------------- | -------------------------------- |
| Rename of the staged image over the old | 3.5 to 153.2 ms                  |
| Log rewrite                             | 3.0 to 49.7 ms                   |
| Compaction (erasing ~100,000 entries)   | 3.5 to 10.8 ms                   |

Two more facts from those runs:

- All three replicas reach an image at the same index. Their image threads serialize
  at the same moment (55 to 121 ms each, on a 4-vCPU runner that is already 3.4 to 3.7
  cores busy), and all three loops stop for the publication together.
- A follower's stop alone does not delay a commit: the leader and the other follower
  are a quorum.

## The change

1. **The image thread publishes the image file.** It writes the image to a staged
   file, syncs it (whatever `--raft-fsync` says), and renames it over `raft.snap`.
   Only then does it post the image to the loop.
   - The store refuses to publish an image older than the one on disk, so an image
     installed from the leader in the meantime is never replaced by an older one.
   - On a restart the store already accepts a `raft.snap` ahead of the log's base and
     drops the entries it covers, so a stop between the rename and the log rewrite
     loses nothing.
   - The loop's share is then the compaction and the log rewrite, against a disk that
     has finished writing the image.
2. **Images staggered.** Replica `i` of `n` takes its images at the indexes congruent
   to `i * snapshot_every / n` modulo `snapshot_every`, in place of every
   `snapshot_every` entries after its last one. With 3 replicas and the default
   100,000 that is one image somewhere in the group every 33,333 entries. One replica
   serializes at a time, and a commit waits only on the leader's own image.
   `--image-phase N` sets the phase by hand (`--image-phase 0` on every replica is the
   unstaggered schedule).
3. **Erased entries are freed off the loop.** The compaction hands the erased part of
   the log to the image thread, which frees it.

The old path (`--image-on-loop`) is unchanged and stays unstaggered. It is this A/B's
base arm, as before.

**Costs, stated before the run:**

- Every image is synced to disk even with fsync off: 12.6 MB every 100,000 entries per
  replica, on the image thread.
- Replicas hold different image indexes. A follower that needs an install gets the
  leader's own image, as before.

## Run

- **Commit:** the first commit after this file that adds the change and passes the
  offload CI-equivalent. The outcome names it. This file's text does not change.
- **Runners:** three offload dispatches on GitHub Actions `ubuntu-24.04`, each reported
  with its CPU model. No further dispatch, except that a runner that fails before its
  first run for infrastructure reasons is replaced once, and the replacement is
  disclosed.
- **Flow:** `gen-flow -n 600000 -k 8 -s 1`.
- **Main A/B, scored:** the invocation of the first prediction, unchanged:

  ```
  scripts/e2e_profile.py --replicas 3
    --cells sleep-engine-25000,sleep-engine-50000 --repeat 6 --perf ''
    --base-args '--binary-port {BPORT} --raft-tick-ms 50 --image-on-loop'
    --change-args '--binary-port {BPORT} --raft-tick-ms 50'
    --base-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
    --change-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
  ```

- **Stagger A/B, data only,** after it on the same runner: the same invocation with
  `--cells sleep-engine-25000`, base `--image-phase 0` and change the default. Both
  arms use the image thread, so it shows what the stagger alone adds.
- **Scoring:** `scripts/snapoff_score.py build`, at 25,000/s, on the main A/B only.
  - A ratio is change over base, on medians.
  - It holds on a runner only if it holds in both first-arm groups.
  - Each claim must hold on every runner.
  - The scorer gains one thing in this commit, before any run: it stores the stagger
    A/B beside the main one, with its summary and ratios, and `check` recomputes both.

**Limit:** three replicas and the client share 4 vCPUs over loopback, as before.

## Claims (25,000/s, `tick50`, on every runner)

The seven claims of the first prediction, with their bounds unchanged:

|     | Claim                                                                           | First A/B (image thread only)       |
| --- | ------------------------------------------------------------------------------- | ----------------------------------- |
| S1  | Binary RTT p99: change at most 0.2x base, in each first-arm group               | 0.051 to 2.571                      |
| S2  | Change RTT p99 under 25 ms in every run (6 of 6)                                | 8 of 18 runs                        |
| S3  | Change `image_loop_max_us` (max over the 3 replicas) at most 15 ms in every run | 1 of 18 runs                        |
| S4  | The leader took at least 5 images in every change run                           | 5 in every run                      |
| S5  | Every run is sound (12 of 12)                                                   | held                                |
| S6  | Binary RTT p50: change at most 1.10x base, in each first-arm group              | 1.000 to 1.071                      |
| S7  | Replicas' CPU per order: change at most 1.25x base, in each first-arm group     | 1.008 to 1.023                      |

"Sound" is as defined there.

**Data, not claims:**

- the loop's longest single steps per arm (`image_compact_max_us`,
  `snapshot_save_max_us`, `log_rewrite_max_us`, `log_append_max_us`);
- `snapshot_max_us`, `image_lag_max`, images taken and installed per replica;
- peak resident memory per replica;
- the stagger A/B: RTT p99 and p50 per arm, and the ratios by first arm;
- the 50,000/s cell.

**Confidence:**

- High on S4, S5, S6 and S7.
- High on S3 for the rename: it leaves the loop. Moderate overall: the log rewrite
  stays on the loop. It measured 3.0 to 9.2 ms on the two fast-disk runners and up to
  49.7 ms right behind the unsynced rename on the slow one. Alone on an idle runner it
  took under 1 ms, with one 44.4 ms outlier in 144 tries.
- Moderate on S1 and S2. The EPYC 7763 is the risk: it ran at 3.65 busy cores, and its
  change p99 was 16.8 to 52.4 ms across three runners even where the loop's stop was
  under 30 ms. The stagger is the part aimed at it.

**What a miss means:**

- S3 missing with `log_rewrite_max_us` as the largest step: the rewrite has to leave
  the loop too (a new log file per image, with the old one removed off the loop).
- S2 missing on the EPYC 7763 while S3 holds: the tail there is CPU contention from
  the second apply and the serialization, not the loop's stop.
- The stagger A/B showing no gain: one replica at a time was not the constraint, and
  the off-loop file work carries the result.

## What was run before this file (disclosed)

- The first prediction's A/B at 94dffd8 on three runners, and its smoke.
- The step diagnostic at 299cf82 on three runners (offload 49137612837, 49137628972,
  49137644438): 3 pairs each at 25,000/s, the first prediction's arms.
- The file-operation probe on three runners (offload 49138919976, 49138933392,
  49138947526), which runs no server.

Nothing has been run with any part of this change.

## Outcome (2026-12-13): 20 of 21 held. 7 of 7, 6 of 7 and 7 of 7

Measured at b83ffd6, the first commit after this file that adds the change and passes
the offload CI-equivalent (offload 49144989638). Three runners, none replaced. Result:
`bench/results/snapoff2-ab-gha-49147481590-20261213.json`
(`scripts/snapoff_score.py check` recomputes the verdicts and the stagger summary).

All rows are 25,000 orders/s. Ratios are change over base, by first arm (base first,
then change first).

| Runner (offload run)              | Held   | Base RTT p99      | Change RTT p99  | p99 ratio    | Change loop time on one image |
| --------------------------------- | ------ | ----------------- | --------------- | ------------ | ----------------------------- |
| Xeon 6975P-C (49147481590)        | 7 of 7 | 62.9 to 142.6 ms  | 1.25 to 1.44 ms | 0.010, 0.014 | 3.5 to 6.9 ms                 |
| Xeon 6975P-C (49147495571)        | 6 of 7 | 75.5 to 142.6 ms  | 1.31 to 1.51 ms | 0.011, 0.014 | 4.2 to 7.2 ms                 |
| Xeon Platinum 8370C (49147509890) | 7 of 7 | 109.1 to 209.7 ms | 2.03 to 2.36 ms | 0.012, 0.010 | 4.0 to 8.6 ms                 |

- **S1 held:** the p99 ratio was 0.010 to 0.014.
- **S2 held:** 18 of 18 change runs under 25 ms. The highest was 2.36 ms.
- **S3 held:** the loop spent 3.5 to 8.6 ms on one image, against 84.2 to 123.9 ms on
  the old path in the same runs.
- **S4 held:** the leader took 5 or 6 images in every change run.
- **S5 held:** 12 of 12 runs sound on each runner.
- **S6 missed on one runner.** On the second Xeon 6975P-C the change-first group's p50
  ratio was 1.103 against a bound of 1.10 (base-first: 1.069). The other two runners
  held at 1.033 to 1.080. Change p50 was 0.49 to 0.52 ms on the Xeon 6975P-C runners
  (base 0.48 to 0.49) and 0.85 to 0.88 ms on the Xeon Platinum 8370C (base 0.82 to
  0.85). The latency histogram's buckets are 3.4% apart here, so the ratio moves in
  steps of that size.
- **S7 held:** the replicas' CPU per order ratio was 1.013 to 1.027.

### The stagger A/B (data)

Both arms run the image thread and the new file path. Base takes images at the same
index on every replica (`--image-phase 0`); change is the default.

| Runner              | Unstaggered RTT p99 | Staggered RTT p99 | p99 ratio    | p50 ratio    |
| ------------------- | ------------------- | ----------------- | ------------ | ------------ |
| Xeon 6975P-C        | 4.06 to 6.03 ms     | 1.25 to 1.51 ms   | 0.292, 0.263 | 1.033, 1.000 |
| Xeon 6975P-C        | 3.93 to 7.60 ms     | 1.25 to 1.44 ms   | 0.263, 0.239 | 1.000, 0.969 |
| Xeon Platinum 8370C | 9.96 to 29.36 ms    | 2.10 to 6.55 ms   | 0.112, 0.133 | 1.038, 1.000 |

- The file work off the loop alone brought the loop's time on one image to 5.1 to
  10.0 ms (unstaggered arm) and the p99 to 3.9 to 29.4 ms.
- The stagger took the p99 down by another 3.4 to 8.9 times. It did not change the
  loop's own time (4.2 to 8.1 ms): what it removed is all three replicas stopping and
  serializing together.
- One staggered run on the Xeon Platinum 8370C had a 45.1 ms log append on one
  follower and a p99 of 6.55 ms. The other 17 staggered runs were at or under 2.23 ms.
- The p50 ratio between these two arms was 0.969 to 1.038, so the p50 cost in S6
  belongs to the image thread, not to the stagger.

### Data

- **The loop's steps in change runs** (longest per run, over the replicas): log
  rewrite 3.2 to 7.5 ms, log append 1.1 to 3.5 ms, compaction 0.8 to 2.0 ms, and 0 for
  the snapshot save. The log rewrite is now the largest. On the old path the
  snapshot save was 36.7 to 46.8 ms and the compaction 2.9 to 7.5 ms.
- **Serialization** on the image thread took 53.3 to 66.3 ms per image, one replica
  at a time. On the old path it took 42.4 to 74.7 ms on the loop.
- **`image_lag_max`** was 2,375 to 2,815 entries.
- **Installs.** Base: 22 images installed, in 13 of 18 runs. Change: none in 18 runs.
- **Peak resident memory per replica** (median): base 150.6, 135.2 and 161.9 MB on the
  three runners; change 188.2, 188.0 and 189.4 MB.
- **Busy cores** in change runs (median): 3.41, 3.38 and 3.56 of 4.
- **RTT p99.9** in change runs: 5.5 to 9.4 ms (base 117.4 to 285.2 ms).
- **The 50,000/s cell** had an election in 30 of 36 runs, so no latency is read from it.

### After the outcome: three more runners (not scored against this prediction)

All three scored runners were Xeons, and the first A/B's misses were on other
machines. So the same command ran on three more runners at the same commit after the
verdict above was fixed. All three are reported. Result:
`bench/results/snapoff2-extra-gha-49154418003-20261213.json`.

| Runner (offload run)              | Held   | Base RTT p99       | Change RTT p99  | p99 ratio    | Change loop time on one image |
| --------------------------------- | ------ | ------------------ | --------------- | ------------ | ----------------------------- |
| Xeon Platinum 8573C (49154418003) | 4 of 7 | 1.8 to 1,073.7 ms  | 2.2 to 37.7 ms  | 0.008, 0.009 | 5.7 to 55.0 ms                |
| Xeon 6975P-C (49154431028)        | 7 of 7 | 71.3 to 134.2 ms   | 1.25 to 1.38 ms | 0.012, 0.016 | 4.60 to 6.50 ms               |
| Xeon 6975P-C (49154444169)        | 7 of 7 | 58.7 to 104.9 ms   | 1.31 to 1.44 ms | 0.014, 0.015 | 4.05 to 6.46 ms               |

The Xeon Platinum 8573C is the slow-disk model of the first outcome's diagnostic.
There:

- **S2 would miss:** 5 of 6 change runs under 25 ms; one at 37.7 ms.
- **S3 would miss:** 3 of 6 change runs at or under 15 ms. The other three were 18.8,
  26.7 and 55.0 ms, each of them one log rewrite (18.7, 26.6 and 54.9 ms).
- **S5 would miss, in the base arm:** one base run had an election (its p99 of 1.8 ms
  is that run) and one reached 97.9% of the offered rate. The 4 sound base runs had a
  p99 of 318.8 to 536.9 ms. All 6 change runs were sound.
- **Log appends stalled too:** up to 40.7 ms, on all three replicas at the same moment
  (40.7, 40.6 and 40.6 ms in one run). The three replicas share the runner's disk.
- **Its stagger A/B gives no conclusion.** Both arms use the new file path. Log
  rewrites took up to 118.8 ms and appends up to 93.5 ms. RTT p99 was 27.3 to 285.2 ms
  unstaggered and 3.1 to 369.1 ms staggered, and the ratio was 0.034 in one first-arm
  group and 2.000 in the other.
- **Likely cause, not tested:** the image file's sync commits the filesystem's
  journal, and the loop's own writes to its log (the rewrite and the appends) wait
  behind it. The file-operation probe measured that sync at 2.7 to 11.0 ms on two
  runners and at 41.4 to 310.2 ms on a slow disk.

No EPYC runner was assigned in these six dispatches. The EPYC 7763, the CPU-starved
runner of the first A/B, was not retested.

### Disclosed

- A functional smoke ran before the measured runs (offload 49145002464, b83ffd6, Xeon
  6975P-C): 30,000 orders, `--snapshot-every 5000`, one pair per A/B, to check that
  both invocations and the new fields work. It ran after this file was pushed.
- The snapshot tests ran 12 times in a row on a Linux runner at b83ffd6 (offload
  49145028818, EPYC 9V74): 120 of 120 passed. They were run because 4 of 40 runs of
  them failed on the development Mac during a load spike (no replica accepted an order
  for 5 s, once on the old path). 48 alternating runs each of this change and of its
  parent on the Mac then passed.

### What follows

- **Merged on this result.** No measured runner is worse than the old path, and five
  of six have a p99 of 1.25 to 2.36 ms.
- **The README** states the fast-disk result with its runners and the slow-disk
  runner's numbers beside it.
- **Next: the loop's own log writes.** On a slow disk the log rewrite after an image
  and the appends still stop the loop for up to 118.8 ms. That needs the rewrite
  off the loop (a new log file per image, the old one removed elsewhere) and appends
  that do not wait on the image's sync. It gets its own prediction.

## Addendum (2026-12-13, after review): a fix, and reruns at the merged commit

Review of b83ffd6 (the verifier session, before the merge) found a crash window, so
the merged commit is not the measured one. Nothing above this heading was changed.

### The fix

- **What was wrong.** A restart from an image keeps the prefix of the server's
  `input.bin` and `events.bin` that the image covers, and starts a new segment if the
  files are shorter. At b83ffd6 the image thread stored `raft.snap` first, and the
  loop flushed those files afterwards. A replica killed in between restarted with
  its history before the image gone. The reviewer reproduced it in 8 of 8 kills at
  that point. Replicated state was not affected.
- **What changed (61e41c2).** The image thread has the server flush its logs before
  it stores the image. The flush took at most 0.26 ms in the scored change runs,
  where it was on the loop.
- **Test.** `test_a_stop_right_after_an_image_is_stored_keeps_the_logs_it_covers`
  stops a replica with `_Exit` right after its first image is stored and checks the
  restart. Four hand mutants (no flush, flush after the store, a server hook that
  flushes nothing, schedule not reset after a restore) failed it in 3 of 3 runs each.

### Reruns at 61e41c2 (not scored against this prediction)

The same command ran on three runners at 61e41c2. The commit message of 61e41c2
states the expectation before the runs: the claims that held at b83ffd6 hold again on
the Xeon 6975P-C and the Xeon Platinum 8370C. One runner was shut down mid-run, and a
fourth was dispatched in its place. All four are reported. Result:
`bench/results/snapoff3-rerun-gha-49160625233-20261213.json`. "New path" below is the
change arm of the main A/B plus the staggered arm of the stagger A/B, twelve runs of
one configuration.

| Runner (offload run)       | Held   | Old path RTT p99  | New path RTT p99, main A/B | New path, all twelve runs | Loop time on one image, main A/B |
| -------------------------- | ------ | ----------------- | -------------------------- | ------------------------- | -------------------------------- |
| Xeon 6975P-C (49160625233) | 7 of 7 | 71.3 to 134.2 ms  | 1.31 to 1.44 ms            | 1.31 to 1.57 ms           | 3.73 to 7.37 ms                  |
| EPYC 9V74 (49160638807)    | 5 of 7 | 209.7 to 486.5 ms | 2.49 to 4.19 ms            | 2.36 to 48.2 ms           | 5.65 to 108.42 ms                |
| EPYC 7763 (49163937700)    | 7 of 7 | 104.9 to 268.4 ms | 3.41 to 4.19 ms            | 3.41 to 4.19 ms           | 6.09 to 12.18 ms                 |

- **The expectation held where it could be checked:** the Xeon 6975P-C gave 7 of 7
  again. No Xeon Platinum 8370C was assigned.
- **The two EPYC models are the ones the first A/B missed on.** The EPYC 7763 held 7
  of 7. On the EPYC 9V74 the first change was worse than the old path; here the p99
  ratio was 0.013 and 0.012.
- **EPYC 9V74, S3 would miss:** three change runs spent 18.1, 34.2 and 108.4 ms of
  loop time on one image, each of them one log rewrite. Their p99 was 4.19, 2.62 and
  2.88 ms. In the staggered arm of the stagger A/B, four of six runs had a rewrite of
  76.0 to 110.9 ms, and one of those had a p99 of 48.2 ms.
- **EPYC 9V74, S5 would miss, in the base arm:** one base run had an election and
  reached 98.2% of the offered rate (its p99 was 436.2 ms).
- **The image thread's flush** took 0.02 to 0.16 ms in the change runs.

**The runner that was shut down (offload 49160651918, EPYC 9V45).** Its step ended
with exit code 143, a SIGTERM from outside the command, 4 min 44 s into the
measurement. `e2e_profile.py` writes its result at the end, so there is no result
JSON, no loop time and no soundness check. Its job log had printed these runs, kept
in `bench/results/snapoff3-killed-gha-49160651918-20261213.json`:

| Pair | Old path RTT p99 | New path RTT p99 |
| ---- | ---------------- | ---------------- |
| 1    | 302.0 ms         | 2.1 ms           |
| 2    | 453.0 ms         | 100.7 ms         |
| 3    | 184.5 ms         | 92.3 ms          |
| 4    | 130.0 ms         | 58.7 ms          |

The new path was lower in each pair, but three of four runs had a p99 of 58.7 to
100.7 ms. Without the loop's step times the cause is not known. The replicas waited
for a CPU more than they ran (3.63 to 3.74 cores of wait against 2.92 to 3.04 of
CPU).

### Corrections to the outcome above

- "Merged on this result" was written before the merge and before the review. The
  merged commit is 61e41c2 plus this addendum.
- "No EPYC runner was assigned in these six dispatches" stands for those six. Three
  EPYC runners were assigned in the reruns above.
- The README gave the slow-disk Xeon Platinum 8573C as 2.2 to 37.7 ms, which is the
  main A/B's change arm only. Over its twelve runs of the new path it is 2.2 to
  369.1 ms. The README now says so.

### What the reruns add

- On five of the six CPU models seen, every finished run of the new path has a lower
  p99 than every old-path run on the same runner. The exception is the Xeon Platinum
  8573C: the new path reached 369.1 ms in its stagger A/B, and the old path's sound
  runs were 318.8 to 536.9 ms.
- A tail of tens of milliseconds remains on some machines: the slow-disk Xeon
  Platinum 8573C, one EPYC 9V74 run, and the EPYC 9V45 that was shut down. Where the
  step times exist, the stop is the loop's log rewrite or its appends. That is the
  next change, with its own prediction.

## Corrections (2026-12-14)

Two slips in the addendum above, found in review after it was pushed. The text above
is unchanged.

- "76.0 to 110.9 ms" should read 75.9 to 110.9 ms.
- The EPYC 9V45 runner "that was shut down": its command ended with exit status 143
  after four pairs and uploaded nothing. That its host shut it down is an inference,
  not something the logs show.
