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
