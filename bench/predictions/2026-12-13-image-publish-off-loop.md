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
