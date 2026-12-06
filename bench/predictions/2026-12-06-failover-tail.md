# Prediction: where the failover tail comes from (written before the fix runs)

Written 2026-12-06, before any run of the change it predicts. The results go
next to it in `bench/results/` and are compared against the numbers here,
whichever way they come out.

## Data

Three 1,000-kill runs on Actions (`soaks` run 47665221722, commit `0e0aaa3`, 3 replicas, tick 5 ms, election timeout 50 to
100 ms, heartbeat 15 ms, fsync off), rebuilt from the job logs:

| run | failover p50 / p90 / p99 / max (ms) | under 100 ms | election p50 / p90 / max (ms) | extra elections |
|---|---|---|---|---|
| 0 | 97.1 / 118.6 / 165.1 / 219.7 | 702 | 66.8 / 88.6 / 171.8 | 15 |
| 1 | 97.7 / 120.0 / 193.2 / 474.9 | 678 | 67.8 / 92.6 / 410.5 | 26 |
| 2 | 96.6 / 118.5 / 164.1 / 221.1 | 695 | 66.7 / 89.7 / 175.2 | 12 |

## What drives the tail

1. **The client's retry schedule (about 30 ms at the median).** The 3,000
   failovers fall on a ladder: 62, 79, 97, 118, 140, 165, 191, 219, 250,
   282 ms. The SDK sleeps 2 ms x attempt between retries, so retry k starts
   after k(k+1) ms of sleep: 56, 72, 90, 110, 132, 156, 182, 210, 240,
   272 ms. Each level is that plus 6 to 10 ms of call time. The election ends
   at a median of 67 ms, and the client only sees it at its next rung,
   often the one after: until the survivors hear from the new leader they
   still name the dead one as leader, the client follows that hint back to
   the dead replica, and the attempt is wasted.
2. **The election itself.** Two survivors each draw a timeout in 50 to 100 ms
   from their last heartbeat (sent up to 15 ms before the kill), so a clean
   election ends near min(T1, T2) minus that offset, plus a pre-vote and a
   vote round trip: median about 67 ms, and above 100 ms only when a round
   fails.
3. **Split votes.** Both survivors time out within a round trip of each
   other, both pass pre-vote, both vote for themselves, and the next round
   waits a full 50 to 100 ms timeout again. 12 to 26 kills in 1,000 had one:
   these are the 140 ms and longer failovers, and the max.

gRPC reconnect backoff is not in the failover path: the client's channels to
the survivors stay connected, and the dead replica's channel fails fast.
Heartbeat interval and leader lease enter only through item 2 (the offset,
and pre-vote's "heard from a leader within 50 ms" rule).

## Stage 1: the SDK retry (this change)

Retries start 1 ms apart and grow 5% per attempt (capped at 50 ms), and a
hint naming a replica that just failed without answering is not followed for
250 ms. Prediction, per 1,000-kill run on Actions:

- The ladder disappears: failover tracks the election within a few ms.
- p50 66 to 72 ms (from about 97), p90 88 to 96 ms (from about 119).
- Under 100 ms: 960 to 990 of 1,000 (from about 690).
- p99 and max barely move (p99 above 100 ms, max above 150 ms): split votes
  are untouched, so **every failover under 100 ms is not met by stage 1**.

## Stage 2: the election tail

Written separately, after a simulator study and before its Actions run.
