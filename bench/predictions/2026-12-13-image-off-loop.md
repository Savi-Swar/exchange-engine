# Prediction: the state image off the Raft loop (2026-12-13)

Written before the change exists and before any run of it. Scorer:
`scripts/snapoff_score.py` (tests in `tools/tests/test_snapoff_score.py`), pushed with
this file.

## Why

Replicated binary order entry missed its latency claims on 2026-12-13
(`bench/predictions/2026-12-12-binary-replicated.md`, Part A `tick50`, 25,000 orders/s,
3 replicas on one 4-vCPU runner). Binary RTT p99 was 71 to 419 ms on the EPYC 7763 and
92 to 336 ms on the EPYC 9V45, while the median was 0.56 to 1.38 ms.

A diagnostic at 48fb66e (offload 49073531203, EPYC 7763, `tick50`, 25,000/s) compared
the snapshot setting:

|                                   | binary RTT p99 | image pause (12.6 MB) | images installed per run | append delay max |
| --------------------------------- | -------------- | --------------------- | ------------------------ | ---------------- |
| default `--snapshot-every` (100k) | 109 to 151 ms  | 37 to 65 ms           | 1 or 2                   | 55 to 132 ms     |
| `--snapshot-every 0`              | 3.4 to 4.2 ms  | none                  | 0                        | 16 to 18 ms      |

## Mechanism

Every 100,000 applied entries each replica's Raft loop:

1. serializes its whole state machine under the engine mutex (the "image pause" above);
2. compacts the in-memory log up to that entry;
3. on its next pass, writes the 12.6 MB image file and rewrites the log after it.

The loop handles no Raft message during that work. All three replicas reach the same
index within a few milliseconds of each other, so the leader and both followers stop
together. Nothing commits until they are done, and then the backlog drains. At 25,000/s
an image comes every 4 s, so a pause of 40 to 65 ms plus its backlog covers about 1% of
the orders: the p99.

## The change

- **A second copy of the state machine on its own thread.** Each replica gets an
  image thread (`raft-image`). The loop hands it every committed entry after applying
  it: one locked queue push per pass. It also hands over any state image the replica
  restores or installs. The thread applies the entries to its own copy (engine, risk,
  market-data builder and counters, without logs, feeds or drop copy).
- **The thread builds the image.** When its copy has applied `--snapshot-every`
  entries past its last image, it serializes the copy at exactly that index. It writes
  the file aside (`raft.snap.<index>.staged`, synced under `--raft-fsync`) and posts
  the image.
- **The loop's share.** On its next pass the loop compacts the log to that index, then
  persists: a rename of the staged file, and the log rewrite.
- **The old path stays** behind `--image-on-loop`, for this A/B's base arm.
- **Costs, stated before the run:**
  - every replica applies each entry twice (more CPU) and holds its state twice (more
    memory);
  - the image's index trails the applied index by the queue plus the serialization
    (about 50 ms, so about 1,250 entries at 25,000/s), so compaction keeps that many
    more entries.
- **New counters (Info):**
  - `image_loop_max_us`: the longest loop time on one image this replica took. On the
    old path that is serialization, compaction, file write and log rewrite; on the new
    one, compaction, rename and log rewrite.
  - `image_lag_max`: the most entries between an image's index and the applied index
    when the loop compacted to it.
  - `image_on_loop`: which path ran.
  - `snapshot_max_us` stays the longest serialization of one image, on whichever thread.
- **New in the e2e row:** each replica's peak resident memory (`VmHWM`), to measure the
  second copy's cost.

## Run

- **Commit:** the first commit after this file that adds the change and passes the
  offload CI-equivalent. The outcome names it. This file's text does not change.
- **Runners:** three offload dispatches on GitHub Actions `ubuntu-24.04`. Their CPUs
  are whatever GitHub assigns, and each runner is reported with its CPU model. No
  further dispatch, except that a runner that fails before its first run for
  infrastructure reasons (apt, checkout, build) is replaced once, and the replacement
  is disclosed.
- **Flow:** `gen-flow -n 600000 -k 8 -s 1`.
- **One e2e_profile invocation per runner:**

  ```
  scripts/e2e_profile.py --replicas 3
    --cells sleep-engine-25000,sleep-engine-50000 --repeat 6 --perf ''
    --base-args '--binary-port {BPORT} --raft-tick-ms 50 --image-on-loop'
    --change-args '--binary-port {BPORT} --raft-tick-ms 50'
    --base-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
    --change-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
  ```

- **Arms:** the same server binary, 3 replicas on loopback, fsync off (the server
  default), the default `--snapshot-every` (100,000), loadgen's shared binary client at
  the leader.
  - **base:** `--image-on-loop`, the old path;
  - **change:** the image thread.
- **Pairs:** 6 per rate, half with base first (seeded): 12 runs per cell, 24 per runner.
- **Scoring:** `scripts/snapoff_score.py build`, at 25,000/s only.
  - A ratio is change over base, on medians.
  - It holds on a runner only if it holds in both first-arm groups.
  - Each claim must hold on every runner.

**Limit:** as in Part A, three replicas and the client share 4 vCPUs over loopback.
This is not an in-cluster measurement. The README states each result with its runner's
CPU model, tick and busy cores.

## Claims (25,000/s, `tick50`, on every runner)

|     | Claim                                                                                          | Part A / diagnostic                  |
| --- | ---------------------------------------------------------------------------------------------- | ------------------------------------ |
| S1  | Binary RTT p99: change at most 0.2x base, in each first-arm group                              | 71 to 419 ms with images on the loop |
| S2  | Change RTT p99 under 25 ms in every run (6 of 6)                                               | 3.4 to 4.2 ms with no images         |
| S3  | Change `image_loop_max_us` (max over the 3 replicas) at most 15 ms in every run                | 37 to 65 ms serialization alone      |
| S4  | The leader took at least 5 images in every change run (images are still taken)                 | 6 per run expected                   |
| S5  | Every run is sound (12 of 12)                                                                  |                                      |
| S6  | Binary RTT p50: change at most 1.10x base, in each first-arm group                             |                                      |
| S7  | Replicas' CPU per order (all three summed): change at most 1.25x base, in each first-arm group |                                      |

**S5, sound**, means all of these:

- 3 replicas at a 50 ms tick;
- loadgen in binary mode with the shared client, at 99% or more of the offered rate;
- 0 errors, 0 status frames and 0 failed streams;
- the same leader before and after the run, and no term change;
- converged, and the stitched log check passes (`log_reproduced`);
- the arm ran the path it names (`image_on_loop` true on every replica in base runs,
  false in change runs).

**Data, not claims:**

- base's `image_loop_max_us` (the mechanism, measured);
- images taken and installed per replica, and `image_lag_max`;
- append gaps and delays;
- `snapshot_max_us` per arm;
- peak resident memory per replica, change over base;
- busy cores, run-queue waits and CPU per replica;
- the 50,000/s cell, both arms.

**Confidence:**

- High on S4 and S5.
- High on S1 and S3: the loop no longer serializes or writes the image.
- Moderate on S2. The EPYC 7763 ran at 3.62 busy cores of 4 in Part A, and the image
  thread adds a serialization and a second apply on top. Installs are not addressed
  here: a follower that installs an image still restores it on its loop.
- Moderate on S6 and S7: the second apply costs CPU on a starved runner.

**What a miss means:**

- S2 missing while S3 holds: the tail is not only the loop's pause. The candidates are
  installs (a follower restoring an image on its loop) and CPU contention from the
  image thread.
- S3 missing: the compaction itself, erasing about 100,000 log entries, is expensive.

## What was run before this file (disclosed)

Nothing for this change. The numbers above are from runs recorded in the 2026-12-12
prediction's outcome.

## Outcome (2026-12-13): missed. 6 of 7, 4 of 7 and 4 of 7

Measured at 94dffd8, the first commit after this file that adds the change and passes
the offload CI-equivalent (offload 49133019914). Three runners, none replaced. Result:
`bench/results/snapoff-ab-gha-49136040826-20261213.json`
(`scripts/snapoff_score.py check` recomputes the verdicts).

All rows are 25,000 orders/s. Ratios are change over base, by first arm (base first,
then change first).

| Runner (offload run)       | Held   | Base RTT p99      | Change RTT p99    | p99 ratio    | Change loop time on one image |
| -------------------------- | ------ | ----------------- | ----------------- | ------------ | ----------------------------- |
| Xeon 6975P-C (49136040826) | 6 of 7 | 88.1 to 125.8 ms  | 4.7 to 7.9 ms     | 0.051, 0.058 | 14.4 to 20.1 ms               |
| EPYC 7763 (49136055600)    | 4 of 7 | 117.4 to 402.7 ms | 22.0 to 46.1 ms   | 0.095, 0.306 | 20.0 to 29.4 ms               |
| EPYC 9V74 (49136069534)    | 4 of 7 | 75.5 to 419.4 ms  | 100.7 to 838.9 ms | 2.571, 1.931 | 122.8 to 504.9 ms             |

- **S1 missed on two runners.** It held on the Xeon. On the EPYC 7763 the change-first
  group was 0.306. On the EPYC 9V74 the change was worse than base in both groups.
- **S2 missed on two runners.** Change runs under 25 ms: 6 of 6 on the Xeon, 2 of 6 on
  the EPYC 7763, 0 of 6 on the EPYC 9V74.
- **S3 missed on every runner.** The loop still spent 14.4 to 504.9 ms on one image.
  One change run of 18 was at or under 15 ms.
- **S4 held:** the leader took 5 images in every change run.
- **S5 held:** 12 of 12 runs sound on each runner.
- **S6 held:** the p50 ratio was 1.000 to 1.071.
- **S7 held:** the replicas' CPU per order ratio was 1.008 to 1.023.

### Why S3 missed

The loop no longer serializes the image. It still publishes it: the rename of the
staged file over `raft.snap`, then the log rewrite, then the next pass. A diagnostic at
299cf82 added the loop's longest single steps to Info and ran 3 pairs per runner on 3
more runners (`bench/results/snapoff-steps-gha-49137612837-20261213.json`, not a
scored run). Change arm, per replica, longest step:

| Runner (offload run)              | RTT p99           | Rename of the image | Log rewrite     | Compaction     |
| --------------------------------- | ----------------- | ------------------- | --------------- | -------------- |
| Xeon Platinum 8573C (49137612837) | 243.3 to 302.0 ms | 38.3 to 153.2 ms    | 13.7 to 49.7 ms | 3.5 to 9.5 ms  |
| EPYC 7763 (49137628972)           | 16.8 to 27.3 ms   | 3.5 to 5.1 ms       | 3.2 to 7.7 ms   | 6.4 to 10.8 ms |
| EPYC 7763 (49137644438)           | 30.4 to 52.4 ms   | 4.1 to 12.3 ms      | 3.0 to 9.2 ms   | 6.7 to 10.0 ms |

- **The rename.** The image thread writes the staged file without syncing it (fsync is
  off in these runs). On ext4 a rename over an existing file starts the write-out of
  the new file inside the rename call. All three replicas do that at the same index,
  about 38 MB at once, and on a slow disk the call waits. A file-operation probe
  (`scripts/disk_ops_probe.py`; offload 49138919976, 49138933392 and 49138947526)
  timed the same rename alone on an idle runner: 1.1 to 5.6 ms. The same image synced
  first took 2.7 to 11.0 ms to sync on two runners and 41.4 to 310.2 ms on the EPYC
  9V74's disk, and its rename then took under 1.4 ms.
- **The log rewrite** follows the rename at once, against the same busy disk. Alone on
  an idle runner it took 0.4 to 0.8 ms, with one 44.4 ms outlier on the EPYC 9V74.
- **The compaction** erases about 100,000 log entries, each with its own heap block.
  This is the cause the prediction named for an S3 miss, and it is the smallest of the
  three.

### Data

- **Serialization moved to the image thread.** `snapshot_max_us` was 68.2 to 114.4 ms
  there in change runs and 36.9 to 85.0 ms on the loop in base runs.
- **`image_lag_max`** was 1,961 to 3,529 entries. The prediction said about 1,250.
- **Installs.** Base: 26 images installed, in 12 of 18 runs. Change: none in 18 runs.
  The change's log keeps the entries after its image's index, which trails the applied
  index, so a follower a little behind still finds its next entry.
- **Peak resident memory per replica** (median): base 134.9, 154.3 and 173.6 MB on the
  three runners; change 199.1, 199.1 and 201.4 MB.
- **Busy cores** in change runs (median): 3.39, 3.65 and 3.57 of 4.
- **The 50,000/s cell** had an election in 34 of 36 runs, so no latency is read from it.

### Disclosed

A functional smoke ran before the measured runs (offload 49133105079, 94dffd8, EPYC
9V45): 30,000 orders, `--snapshot-every 5000`, one pair, to check that the new fields
reach the row. `e2e_profile.py` reads `/proc` and cannot run on the development Mac.
It ran after this file was pushed and changed nothing in it. Its two runs: base p99
369.1 ms, change 5.8 ms.

### What follows

The change is not merged on this result. The fix and its prediction are in
`bench/predictions/2026-12-13-image-publish-off-loop.md`: the image thread syncs and
publishes the image file itself, replicas take their images at different indexes, and
the erased entries are freed off the loop. It reruns these seven claims.
