# Prediction: no file is synced or renamed over another on the image path (2026-12-14)

Written before this change exists and before any run of it. It follows the addendum of
`bench/predictions/2026-12-13-image-publish-off-loop.md`: with the image off the Raft
loop, a tail of tens of milliseconds remained on some runners, and where step times
existed the stop was the loop's own log rewrite or its appends.

## Why

At main 2689482 a replica does three things to files for one image, with fsync off:

| Step                              | Thread       | How                                                         |
| --------------------------------- | ------------ | ----------------------------------------------------------- |
| Store the 12.6 MB image           | image thread | write a staged file, fsync it, rename over `raft.snap`      |
| Rewrite the log to start after it | Raft loop    | write `raft.log.tmp`, rename over `raft.log` (about 6.5 MB) |
| Append new entries                | Raft loop    | `write()` to `raft.log`                                     |

Measured on that path at 25,000 orders/s, 3 replicas on one 4-vCPU runner. Each runner
of the last A/B and its reruns ran this path twelve times: the change arm of the main
A/B and the change arm of the stagger A/B, six runs each.

| Runner                   | Loop's longest log rewrite | Loop's longest append | RTT p99, twelve runs |
| ------------------------ | -------------------------- | --------------------- | -------------------- |
| Xeon 6975P-C (5 runners) | 2.65 to 7.24 ms            | 1.12 to 4.61 ms       | 1.25 to 1.57 ms      |
| Xeon Platinum 8370C      | 3.17 to 7.51 ms            | 1.51 to 45.09 ms      | 2.03 to 6.55 ms      |
| EPYC 7763                | 5.47 to 13.22 ms           | 1.18 to 3.62 ms       | 3.41 to 4.19 ms      |
| EPYC 9V74                | 4.63 to 110.92 ms          | 2.06 to 33.95 ms      | 2.36 to 48.2 ms      |
| Xeon Platinum 8573C      | 5.24 to 93.17 ms           | 3.56 to 93.52 ms      | 2.2 to 369.1 ms      |

On the Xeon Platinum 8573C the appends stalled on all three replicas at the same
moment (40.7, 40.6 and 40.6 ms in one run). Three replicas share the runner's disk, so
a commit, which needs two of them, waited.

### The probe

`scripts/disk_stall_probe.py` ran on six runners before this file was written
(`bench/results/disk-stall-gha-49193824789-20261214.json`). No server: three processes
append to their own files 5,000 times a second and time each `write()`, while a fourth
stores a 12.6 MB image every 1.3 s in one of four ways and rewrites a 200 KB file
behind it. Two 15 s slots per way, the second set in reverse order.

Three of the six runners had a slow disk (an EPYC 9V45 and two Xeon Platinum 8573C):

| How the image is stored                          | Storing it took               | Slots with an append over 10 ms | Longest append |
| ------------------------------------------------ | ----------------------------- | ------------------------------- | -------------- |
| No image                                         |                               | 0 of 6                          | 0.49 ms        |
| fsync, then rename over the old one (main)       | fsync 62.3 to 248.1 ms        | 3 of 6                          | 136.62 ms      |
| Rename over the old one, no fsync                | rename 7.3 to 69.0 ms         | 0 of 6                          | 0.69 ms        |
| Old one renamed away, new one into the free name | both renames at most 0.064 ms | 0 of 6                          | 0.80 ms        |

On the three fast-disk runners (an EPYC 7763 and two Xeon 6975P-C) no way stalled an
append (longest 2.15 ms). The fsync took 5.1 to 6.2 ms and the rename over the old
image 4.1 to 5.4 ms.

What it shows:

- **The image's fsync stalls other files' appends** on a slow disk, for every process
  on the filesystem.
- **A rename over an existing file is slow for its caller** (ext4 starts the new
  file's write-out inside the call, and the old file is freed there). That is the
  loop's log rewrite: `raft.log.tmp` over a 6.5 MB `raft.log`.
- **A rename into a free name costs nothing,** and the old file can be unlinked
  afterwards by any thread (0.42 to 2.16 ms for the image).

The probe's fifth way, "write only", reopens its staged file with `O_TRUNC` each time.
ext4 treats that as a replacement too, so it is not a clean case; one of its slots had
a 13.55 ms stall on all three appenders. It is in the result file and not used here.

## The change

With fsync off (the default, and the condition of every replicated number in the
README), nothing on the image path is synced and nothing is renamed over an existing
file:

1. **The image.** The image thread writes the staged file and does not sync it. It
   renames `raft.snap` to `raft.snap.old`, renames the staged file to `raft.snap`, and
   unlinks `raft.snap.old`.
2. **The log rewrite.** The loop writes `raft.log.tmp`, renames `raft.log` aside (to
   an `.old` name of its own), and renames the new file to `raft.log`. The image
   thread unlinks the old file.
3. **Restart.** `load()` handles a stop between the two renames: a missing `raft.snap`
   or `raft.log` with an old file beside it means the old file is the current one. An
   old file beside a present one is removed.

`--raft-rename-over` keeps the path of 2689482 (the image synced, both files renamed
over the old one). It is this A/B's base arm. `Info` reports which path a replica
runs. With `--raft-fsync` nothing changes: files are synced and renamed over as
before.

Appends stay on the loop. If the stalls are gone, moving them to a writer thread buys
nothing at this rate and costs an extra wake-up per batch on every replica; that
change is the next one and gets its own prediction.

**Costs, stated before the run:**

- With fsync off the image is no longer synced, so after a machine crash `raft.snap`
  may be a file the kernel had not finished writing. It then fails its checksum and
  the replica refuses to start, where at 2689482 it started from a whole image and a
  log that could be missing its newest entries. Neither is safe: fsync off promises
  nothing across a machine crash, and such a replica has to be restored from a peer.
  A killed process loses nothing, as before.
- Old files in the log directory for a moment, and one more case in `load()`.

## Run

- **Commit:** the first commit after this file that adds the change and passes the
  offload CI-equivalent. The outcome names it. This file's text does not change.
- **Runners:** offload dispatches on GitHub Actions `ubuntu-24.04`, each reported with
  its CPU model. Three first. The runner cannot be chosen, and the case this change
  must improve is the slow disk, so: if none of the three is a slow-disk runner (rule
  below), three more are dispatched, and three more after that, nine at most. Every
  runner is scored the same way and reported. A runner that ends before its result is
  written is reported as lost and replaced once.
- **Flow:** `gen-flow -n 600000 -k 8 -s 1`.
- **A/B:**

  ```
  scripts/e2e_profile.py --replicas 3
    --cells sleep-engine-25000,sleep-engine-50000 --repeat 6 --perf ''
    --base-args '--binary-port {BPORT} --raft-tick-ms 50 --raft-rename-over'
    --change-args '--binary-port {BPORT} --raft-tick-ms 50'
    --base-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
    --change-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
  ```

- **Scoring:** `scripts/noreplace_score.py build`, at 25,000/s.
  - A ratio is change over base, on medians. It holds on a runner only if it holds in
    both first-arm groups.
  - A step time is the longest over the three replicas in one run.
  - **Slow-disk runner:** in at least 2 of its 6 base runs, the loop's longest log
    rewrite or longest append is 15 ms or more. The rule reads the base arm only.
    Applied to the six runs of this path in the last main A/B (its change arm), the
    EPYC 9V74 and the Xeon Platinum 8573C are slow-disk runners (4 and 3 of 6 runs)
    and the other seven runners are not (0 of 6).
  - Each claim must hold on every runner it applies to.

**Limit:** three replicas and the client share 4 vCPUs and one disk over loopback, as
before.

## Claims (25,000/s, `tick50`)

|     | Claim                                                                       | Applies to        | On the path of 2689482          |
| --- | --------------------------------------------------------------------------- | ----------------- | ------------------------------- |
| W1  | Change: the loop's longest log rewrite is at most 5 ms in every run         | every runner      | 2.65 to 110.92 ms               |
| W2  | Change: the loop's longest append is at most 10 ms in every run             | every runner      | 1.12 to 93.52 ms                |
| W3  | Change: `image_loop_max_us` is at most 8 ms in every run                    | every runner      | 3.5 to 108.4 ms (main A/B arms) |
| W4  | Binary RTT p99: change at most 1.20x base, in each first-arm group          | every runner      |                                 |
| W5  | Change RTT p99 under 10 ms in every run                                     | slow-disk runners | 2.2 to 369.1 ms                 |
| W6  | Binary RTT p50: change at most 1.11x base, in each first-arm group          | every runner      |                                 |
| W7  | Replicas' CPU per order: change at most 1.05x base, in each first-arm group | every runner      |                                 |
| W8  | Every change run is sound, and its leader took at least 5 images            | every runner      | held in 54 of 54 change runs    |

- **Sound** is as in `bench/predictions/2026-12-13-image-off-loop.md`, with one
  difference: no replica runs `--image-on-loop` in either arm, and every replica of a
  base run reports the rename-over path and every replica of a change run does not.
- **The bounds of W4, W6 and W7 come from a noise floor.** In the last A/B and its
  reruns, the three base-first runs and the three change-first runs of one arm are the
  same configuration. The ratio of their medians, larger over smaller, over the 27
  arms on the image thread (9 runners, 3 arms each):
  - RTT p99, for the 14 arms on the default image schedule on the seven runners that
    are not slow-disk: at most 1.15 (three steps of the latency histogram at 1.31 ms).
    The 7 arms on the unstaggered schedule, which this A/B does not run, reached 1.47.
  - RTT p50, all 27 arms: at most 1.067 (two steps at 491.5 µs).
  - CPU per order, all 27 arms: at most 1.037.

  Each bound is one histogram step above that (four steps and three steps), and 1.05
  for CPU.
- **W8 covers the change arm only.** The base arm is the path of 2689482, which was
  sound in all 108 of its runs at 25,000/s in the last A/B and its reruns. A base run
  that is not sound is reported and still used for its ratios.

**Expected, not scored:**

- Fast-disk runners: the loop's longest log rewrite under 1.5 ms (2.65 to 13.22 ms
  now), and RTT p99.9 lower than base (5.5 to 9.4 ms on the three scored runners of
  the last A/B). RTT p99 about the same: at one image every 4 s, a stop of a few
  milliseconds reaches about 1 order in 1,000.
- Slow-disk runners: RTT p99 of 2 to 5 ms.

**Data, not claims:** the loop's steps per arm, RTT p99.9, the base arm's soundness,
installs and elections, peak resident memory, and the 50,000/s cell.

**Confidence:**

- High on W6, W7 and W8: the change removes work and adds none.
- High on W1 and W3 for fast-disk runners. Moderate for slow-disk ones: the rewrite
  still writes a new file of the log's tail, and the probe's small rewrite behind a
  renamed-in image took up to 6.0 ms on a slow disk (it renamed over a file; the
  change does not).
- Moderate on W2 and W5. The probe had no append stall without the fsync, but the
  server also flushes `input.bin` and `events.bin` every 200 ms, and the kernel
  writes the unsynced images out on its own schedule.
- Moderate on W4: the p99 of three runs moves by up to three histogram steps with
  nothing changed.

**What a miss means:**

- W1 or W3 missing with the rewrite as the largest step: writing the tail itself
  stalls, and the rewrite has to leave the loop (a writer thread that owns the file).
- W2 or W5 missing on a slow-disk runner: something other than the image's fsync
  stalls the appends there. The appends then go to a writer thread, so that a commit
  waits on any two replicas' writes and never on the leader's loop.
- No slow-disk runner in nine dispatches: W5 is not tested, and the outcome says so.

## Outcome (2026-12-14): 21 of 23 held. 7 of 7, 8 of 8 and 6 of 8

Measured at 57442a1, the first commit after this file that adds the change and passes
the offload CI-equivalent (offload 49200368882). Result:
`bench/results/noreplace-ab-gha-49200383330-20261214.json`
(`scripts/noreplace_score.py check` recomputes the verdicts).

**Runners.** Three were dispatched. One (offload 49200411916) ended after 21 s, before
building: `apt-get update` got a 403 from packages.microsoft.com. It has no result and
was replaced once, by 49201447621. Two of the three are slow-disk runners by the rule
(6 of 6 base runs each), one of them the Xeon Platinum 8573C, so no more were
dispatched.

All rows are 25,000 orders/s. Ratios are change over base, by first arm (base first,
then change first).

| Runner (offload run)              | Disk | Held   | Base RTT p99      | Change RTT p99  | p99 ratio    |
| --------------------------------- | ---- | ------ | ----------------- | --------------- | ------------ |
| Xeon 6975P-C (49200383330)        | fast | 7 of 7 | 1.25 to 1.51 ms   | 1.18 to 1.44 ms | 1.050, 0.905 |
| EPYC 9V45 (49200397776)           | slow | 8 of 8 | 2.23 to 536.87 ms | 1.70 to 2.49 ms | 0.008, 0.690 |
| Xeon Platinum 8573C (49201447621) | slow | 6 of 8 | 2.23 to 167.77 ms | 2.23 to 3.67 ms | 0.588, 0.265 |

The loop's longest steps, base then change:

| Runner              | Log rewrite                         | Append                             | Loop time on one image              |
| ------------------- | ----------------------------------- | ---------------------------------- | ----------------------------------- |
| Xeon 6975P-C        | 2.78 to 6.36 → 1.10 to 4.00 ms      | 1.20 to 3.85 → 2.20 to 3.12 ms     | 4.10 to 7.68 → 1.40 to 4.36 ms      |
| EPYC 9V45           | 4.84 to 418.67 → 1.16 to 3.65 ms    | 8.80 to 217.11 → 0.84 to 3.93 ms   | 5.59 to 418.68 → 1.97 to 4.47 ms    |
| Xeon Platinum 8573C | 6.89 to 64.88 → 1.41 to 7.56 ms     | 8.33 to 59.23 → 1.76 to 2.96 ms    | 7.52 to 64.94 → 2.08 to 8.14 ms     |

- **W1 missed on the Xeon Platinum 8573C.** One of its six change runs had a log
  rewrite of 7.56 ms against a bound of 5 ms. It was on a follower; the leader's
  longest rewrite in that run was 1.45 ms, and the run's p99 was 2.62 ms. Its other
  five runs were 1.41 to 4.47 ms. The other two runners held (1.10 to 4.00 ms).
- **W2 held:** the longest append in the 18 change runs was 3.93 ms.
- **W3 missed on the Xeon Platinum 8573C,** in the same run: 8.14 ms against a bound
  of 8 ms. Every other change run was 1.40 to 5.78 ms.
- **W4 held:** the p99 ratio was 0.008 to 1.050.
- **W5 held on both slow-disk runners:** 12 of 12 change runs under 10 ms, the highest
  3.67 ms. In the base arm 4 of 6 runs were under 10 ms on each.
- **W6 held:** the p50 ratio was 0.880 to 1.083.
- **W7 held:** the replicas' CPU per order ratio was 0.984 to 1.030.
- **W8 held:** 18 of 18 change runs sound, with 5 or 6 images on the leader. The base
  arm was sound in 18 of 18 too.

**Expected, not scored:**

- Fast-disk runner, log rewrite under 1.5 ms: not met. It was 1.10 to 4.00 ms, under
  1.5 ms in 2 of 6 runs.
- Fast-disk runner, RTT p99.9 lower than base: met. 3.93 to 4.72 ms against 6.29 to
  7.34 ms (ratios 0.607 and 0.667). RTT p99 was about the same, as expected.
- Slow-disk runners, RTT p99 of 2 to 5 ms: 1.70 to 3.67 ms. The EPYC 9V45 was under
  2 ms in 4 of its 6 runs.

**Data:**

- RTT p99.9 on the slow-disk runners: 6.29 to 671.09 ms → 2.88 to 4.98 ms on the EPYC
  9V45, and 12.06 to 226.49 ms → 8.13 to 9.44 ms on the Xeon Platinum 8573C.
- The largest replica's peak resident memory was 204 to 209 MB in every change run.
  In the EPYC 9V45's base arm it reached 333 MB.
- No replica installed an image and no election happened at 25,000/s, in either arm.
- 50,000/s:
  - EPYC 9V45: all six change runs were sound, with a p99 of 4.06 to 24.12 ms. The
    base arm had 5 of 6 sound and a p99 of 5.77 to 5,368.71 ms.
  - The two Intel runners are out of CPU at this rate in both arms (elections in 9 of
    12 runs on each, and no run sound). The change's log rewrite there took 8.98 to
    12.45 ms on the Xeon 6975P-C and 16.05 to 45.88 ms on the Xeon Platinum 8573C
    (base: 12.17 to 15.96 ms and 45.05 to 177.17 ms).

**What the misses mean.** The prediction named this case: the rewrite is the largest
step that is left. It no longer waits on a rename over a file, but the loop still
closes the log, writes every entry after the image to a new file (1,543 to 3,159
entries in these change runs) and renames twice. Which of those took 7.56 ms in the
one run is not measured, and neither is how much of it was the thread waiting for a
CPU: the runner was 3.4 cores busy of 4. Taking the step off the loop needs a writer
thread that owns the log file. That is the next change, pipelined appends, with its
own prediction.

## Addendum (2026-12-14, after the merge as 3778f74)

From the verifier's read of PR 112. The text above is unchanged.

- **The cost covers `raft.log` too.** The costs above name `raft.snap` only. The
  rewritten `raft.log` is also written with no sync and renamed into a free name, so
  after a machine crash with fsync off it can be short or empty. `load()` does not
  refuse that: an empty log beside a whole image reads as no entries after the image,
  and the replica starts without entries it acknowledged. This is read from the code;
  no test crashes a machine. README and DESIGN.md 17.4 now say it.
- **Where "1,543 to 3,159 entries" comes from.** It is each change run's largest
  `image_lag_max` over the three replicas at 25,000 orders/s
  (`scored.cells["sleep-engine-25000"].change.image_lag_max` per runner in the
  result file): how many entries an image trailed the applied index by when the
  loop took it over, which is about how many entries the rewrite after it writes.
  It is not a count of entries written, and no field records one.
- **The `scored` blocks are now checked.** `tools/tests/test_noreplace_score.py`
  runs `noreplace_score.py check` on the committed result, so the numbers the
  README reads from `scored` are tied to the raw rows by a test. Another test
  covers a runner whose first-arm groups are unequal: its ratios are None and the
  ratio claims do not hold (the scorer already did this; no test said so).
