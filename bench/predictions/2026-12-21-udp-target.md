# Prediction: UDP market-data fan-out to 1,000 subscribers on 8 runners (2026-12-21)

Written and pushed before any scored run. The text is frozen once pushed; corrections go in
a dated addendum below it.

## Why

The roadmap row is "Feed fan-out to 1,000 subscribers at p99 under 2 ms".

- **Over UDP multicast:** the scored run of 2026-12-10 (`bench/predictions/2026-12-10-udp-fanout.md`)
  met it on two of three CPU models and missed on an AMD EPYC 9V45 (2.49 to 2.75 ms).
- **Over gRPC and websocket:** it is missed. The best websocket p99 was 2.75 ms.

Today's unscored probes (below) found that the UDP miss depends on the runner, not the CPU
model. Two EPYC 9V45 runners differed: one stayed under 2 ms, one missed. This run measures
the default UDP feed on 8 runners, to say how often a runner meets the row.

## What runs

- **Code:** the merge commit of the PR that carries this file. Nothing in the shard or the
  feed changes. The PR adds exact percentiles to `md_fanout`, the `target` configuration
  of `scripts/udp_cost_profile.sh`, and `scripts/udp_target_score.py`.
- **Dispatch:** 8 offload jobs on GitHub-hosted `ubuntu-24.04` runners (4 vCPUs), all
  started within a few minutes of each other, at that commit, whatever CPU each draws.
  Each runs:

  `CONFIGS=target scripts/udp_cost_profile.sh build OUT/udptarget.json 20 3`

  That is one unreplicated shard with its default UDP feed (`--md-udp`, inline publisher),
  and 1,000 subscribers in one `md_fanout --client udp` process with 3 reader threads on
  epoll. Orders arrive at 100 per second for 20 s, and the cell runs 3 times.

- **Recorded per runner:** CPU model, host name, kernel, runner name and commit.
- **Every dispatched runner counts and none is selected.** A job that ends without a result
  file counts as a runner that missed. Nothing is re-dispatched.
- **Scoring:** `scripts/udp_target_score.py build`, then `check`, over the 8 result files.
  The committed result keeps every runner's raw file.

## Definitions

- **Delivery latency:** from the order's intended send time to a subscriber's receipt of
  the update, for every subscriber and every order. This is `md_fanout`'s metric in every
  fan-out result.
- **p99:** the exact nearest-rank 99th percentile over a run's deliveries, about 2,000,000
  per run (`latency_exact_us.p99`, new in this PR).
  - The histogram's p99 is the lower edge of a bucket 65.5 µs wide, and one bucket spans
    1.966 to 2.032 ms. So a histogram p99 of 1.97 ms cannot be judged against 2 ms.
  - The histogram figure is kept in the result but never judged.
- **A runner's p99:** the largest of its 3 runs' p99s.
- **Under the target:** a runner is under the target only if all of these hold:
  - it returned 3 complete runs at 1,000 subscribers on the scored commit;
  - none of them had a gap or a dropped subscriber;
  - its p99 is under 2,000 µs.

## The pass rule

The row counts as **met** only if all 8 runners are under the target (claim 2).

Otherwise the README states:

- the share, "under 2 ms on k of 8 runners";
- the slowest runner's p99 and its CPU model;
- the loopback caveat: all 1,000 copies are made by the shard's `sendto` on one host, where
  a real network's switch would make them.

It never states a bare "met" unless claim 2 holds.

## Claims

**Today's miss rate.** Across today's 12 unscored runner probes with the default readers,
2 missed 2 ms by the histogram: 1 runner in 6. One more (an EPYC 7763, in 2 of its 3
repeats) read 1.97 ms, the bucket that straddles 2 ms. If it counts as a miss, the rate is 1
runner in 4. At 1 in 6, P(at least 6 of 8 under) is 0.865 and P(all 8) is 0.233; at 1 in 4
they are 0.679 and 0.100. The probabilities below are set between those.

| #   | Claim                                                                                 | Probability |
| --- | ------------------------------------------------------------------------------------- | ----------- |
| 1   | At least 6 of the 8 runners are under the target.                                     | 0.75        |
| 2   | All 8 runners are under the target: the row is met under this rule.                   | 0.15        |
| 3   | The slowest runner's p99 is under 3 ms, and all 8 returned complete.                  | 0.75        |
| 4   | Every runner returns 3 complete runs (no gaps, no dropped subscriber, on the commit). | 0.90        |

**Expected figures, not scored:** the median runner p99 is 1.0 to 1.6 ms, and the slowest
runner is 2.0 to 2.5 ms.

## Exploration before this text (unscored)

All runs were at 1,000 subscribers and 100 orders/s, and all used histogram p99s.

**Probe 1:** the committed study unchanged (`udp_cost_profile.sh` at main `83052b1`, 20 s,
2 repeats). Offloads 50805679888, 50805700123, 50805721903, 50805742765.

| Runner    | Delivery p99         | sendto median   |
| --------- | -------------------- | --------------- |
| EPYC 9V74 | 0.92 ms              |                 |
| EPYC 9V74 | 0.95 to 1.02 ms      |                 |
| EPYC 9V45 | 1.11 to 1.25 ms      | 0.46 ms         |
| EPYC 9V45 | **2.03 ms (missed)** | 1.20 to 1.67 ms |

**Probes 2 and 3:** `md_fanout --udp-wait sweep`, reader threads that spin instead of sleeping
in epoll, against the default (branch `claude/udp-poll-readers`).

- Probe 2 was offloads 50807471656, 50807494861, 50807519208, 50807541821.
- Probe 3 was offloads 50809776944, 50809800263, 50809824401, 50809847667.
- The beb3a22 attempt in between (offloads 50808614638 to 50808684187) failed to build and
  measured nothing.

The default arm of each:

| Probe | Runner              | Delivery p99                                      |
| ----- | ------------------- | ------------------------------------------------- |
| 2     | EPYC 7763           | 1.77 to 1.97 ms                                   |
| 2     | EPYC 7763           | **2.23 to 2.36 ms (missed; offload 50807494861)** |
| 2     | Xeon 6975P-C        | 1.05 to 1.11 ms                                   |
| 2     | EPYC 9V74           | 1.18 to 1.51 ms                                   |
| 3     | Xeon 6973P-C        | 1.05 to 1.18 ms                                   |
| 3     | EPYC 9V74           | 1.38 to 1.57 ms                                   |
| 3     | Xeon Platinum 8573C | 0.92 to 0.95 ms                                   |
| 3     | EPYC 9V74           | 0.98 to 1.05 ms                                   |

**Spinning readers were a negative result.** They cut the shard's `sendto` median, but the
readers took the time back, and delivery p99 did not improve on every runner. They are not
part of this run.

**Smoke runs of this PR:** one runner each, 10 s, one repeat, to check the new fields.

- Offload 50811673127 failed to build (`-Wshadow`).
- The rerun on `5843e05` (offload 50812541626, an EPYC 9V74, host runnervmdxvd2) wrote every new field: exact p99 1.3716 ms against a histogram p99 of 1.31072 ms, in the same bucket.

## Limits

- **Loopback, not a network.** The shard's `sendto` makes every subscriber's copy inside
  the kernel. On a real network the switch or NIC replicates multicast, and each host gets
  one copy. These figures are an upper bound for the shard's side.
- **One process of subscribers.** The 1,000 sockets share one process and 3 reader threads
  on the shard's 4-vCPU runner.
- **8 runners are a sample.** The share is a rate for the runners drawn on one day, not a
  guarantee for any one host.
- **No recovery.** A gap drops the subscriber, as before.

## Outcome (2026-12-21, written after the run)

**The row is met under the rule above: all 8 runners were under 2 ms.** Every claim held.
This is one day's draw of 8 runners on loopback, not a guarantee for every host. Before
the run, 2 of 12 unscored runner probes missed (the 9V45 at 2.03 ms, the 7763 at 2.23 to
2.36 ms).

**Run.** Code: merge commit `0745e66c6590b3da05b129c1cfbf1b38f3fc2249` (PR 149). Dispatched
16:12:48 to 16:13:51Z, offloads 50843135066, 50843160393, 50843188055, 50843214039,
50843241606, 50843266398, 50843293898, 50843321214. All 8 returned rc=0 with a result
file, and nothing was re-dispatched. Scored by `scripts/udp_target_score.py build`, then
`check`, into `bench/results/udp-target-score-20261221.json`, which keeps every runner's
raw file.

| Runner (offload) | CPU | Exact p99 per repeat (µs) | Runner p99 |
|---|---|---|---|
| 50843135066 | AMD EPYC 9V45 | 790.694, 720.226, 854.094 | 0.854 ms |
| 50843160393 | AMD EPYC 9V74 | 1412.64, 1149.17, 1305.68 | 1.413 ms |
| 50843188055 | AMD EPYC 9V74 | 1651.03, 1634.77, 1636.08 | **1.651 ms (slowest)** |
| 50843214039 | Intel Xeon 6975P-C | 998.888, 1194.35, 1078.42 | 1.194 ms |
| 50843241606 | Intel Xeon 6975P-C | 1036.41, 1072.84, 1063.54 | 1.073 ms |
| 50843266398 | AMD EPYC 9V45 | 1064.76, 1254.19, 923.658 | 1.254 ms |
| 50843293898 | AMD EPYC 9V45 | 672.295, 665.365, 695.274 | 0.695 ms |
| 50843321214 | AMD EPYC 7763 | 1217.16, 1155.33, 1158.66 | 1.217 ms |

| # | Claim | P | Result |
|---|---|---|---|
| 1 | At least 6 of 8 under the target | 0.75 | **held**, 8 of 8 |
| 2 | All 8 under: the row is met under this rule | 0.15 | **held** |
| 3 | Slowest runner under 3 ms, all complete | 0.75 | **held**, 1.651 ms |
| 4 | Every runner returns 3 complete runs | 0.90 | **held** |

**Expected figures (not scored).**
- The median runner p99 was 1.206 ms, inside the expected 1.0 to 1.6 ms.
- The slowest runner was 1.651 ms, below the expected 2.0 to 2.5 ms. The prediction was too
  pessimistic, as claim 2's 0.15 was.

**What else the runs show.**
- **Every run was complete and paced.** Each subscriber received the expected 3,000
  updates (0 dropped, 0 unmatched, no gaps). Each run sent its 2,000 orders in 19.99 s, the
  full offered 100/s, so no run is sender-saturated.
- **The tail past p99 is not under 2 ms everywhere.** Exact p99.9 ranged from 1.093 ms to
  3.175 ms, the latter on the slowest runner (50843188055). The row is p99 only.
- **The histogram's p99 was below the exact p99 in every run,** by less than one bucket, as
  its lower edge must be.

**Corrections to the text above.**
- **Deliveries:** a run had 3,000,000 deliveries, not "about 2,000,000". The estimate
  assumed 1 feed update per order. `md_fanout` cycles four orders: two rest (1 level update
  each) and two trade (a level change and a trade tick each). That makes 6 updates per 4
  orders, 1.5 per order, so 2,000 orders gave each of the 1,000 subscribers 3,000 updates.
  The exact percentile is integer nearest rank at any count, so the rule is unchanged.
- **Host:** the `host` field does not identify a machine on Azure runners. All 6 Azure
  runners (every EPYC here) report `runnervmdxvd2`, the runner image's name, as did the
  smoke. The 2 Xeon runners report their own AWS names. `runner_name`
  (GitHub Actions 1000017305 to 1000017312) and the offload run tell the 8 apart. Whether
  any two EPYC jobs shared a physical host is not known.

**Disclosed exploration, one line.** Spinning readers (`md_fanout --udp-wait sweep`,
branch `claude/udp-poll-readers`, not merged) were a negative result: they cut the
shard's `sendto` median, but the readers took the time back, and delivery p99 did not
improve on every runner.

**Limits, unchanged.**
- Loopback: the shard's `sendto` makes all 1,000 copies, so these figures are an upper
  bound for the shard's side of a real multicast network.
- One process of subscribers on the shard's 4-vCPU runner.
- 8 runners on one day are a sample: 2 of 12 probes earlier the same day missed.
- No recovery: a gap drops the subscriber.
