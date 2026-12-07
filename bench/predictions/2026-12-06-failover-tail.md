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

## Stage 2: the election tail (written before its Actions run)

Two changes on top of stage 1 (DESIGN.md, "Failover tail"): `pre_vote_yield`,
so two survivors campaigning at once cannot both stand, and the election
timeout's maximum lowered from 100 to 85 ms (minimum unchanged at 50 ms).

Simulator first (`bench/results/raft-election-study-20261206.json`, 5 seeds x
1,000 crashes, 5 ms node ticks at their own phases). At 0.1 to 0.2 ms one-way
delay it shows no split votes at all, so it does not reproduce the Actions
runs; at 0.5 to 2 ms it does (333 extra elections, max 322 ms, close to the
real runs' shape), and there:

| change | extra elections | p50 / p90 / p99 / max (ms) | under 100 ms |
|---|---|---|---|
| neither (stage 1 alone) | 333 | 65.6 / 92.2 / 167.8 / 322.4 | 4,607 of 4,948 |
| 85 ms maximum only | 454 | 61.2 / 83.0 / 155.1 / 262.9 | 4,548 of 4,954 |
| yield only | 0 | 65.1 / 87.0 / 100.9 / 108.4 | 4,885 of 4,948 |
| both | 0 | 60.6 / 77.0 / 87.4 / 94.9 | 4,954 of 4,954 |

So the maximum alone does not help (split votes dominate), and yield alone
leaves single elections up to the 100 ms timeout. A first version of yield
made the tail worse (4,501 of 4,958 under 100 ms at 80 ms): a node whose own
pre-vote had failed earlier still counted as campaigning and refused a peer.
It now refuses only a peer behind it and then asks again, at most once per
tick.

Prediction for 3 x 1,000 kills on Actions with stages 1 and 2:

- Extra elections: 0 to 2 per 1,000 (from 11 to 26).
- p50 60 to 68 ms, p90 78 to 88 ms, p99 88 to 100 ms. The client adds a few
  ms over the simulator (its next retry, a real round trip).
- Max: 95 to 130 ms. Under 100 ms: 990 to 1,000 of 1,000. Whether every one
  of 1,000 is under 100 ms is not settled by the simulator: a runner that
  stalls a replica's loop stretches its timeout (the adaptive timeout), and
  the simulator has no stalls. Any failover over 100 ms will be traced to its
  cause in the result.

## Stage 1 result (Actions run 47704141903, commit fe81f94, fsync off)

Results: `bench/results/soaks-kills1000-47704141903.json` and its three run
files, rebuilt from the job logs.

| run | failover p50 / p90 / p99 / max (ms) | under 100 ms | extra elections |
|---|---|---|---|
| 0 | 71.3 / 93.9 / 143.3 / 271.7 | 942 | 23 |
| 1 | 70.4 / 94.0 / 110.5 / 194.0 | 953 | 8 |
| 2 | 72.1 / 95.6 / 125.6 / 200.9 | 944 | 10 (+2 between kills) |

0 acknowledged orders lost and 0 accepted twice in all three runs.

Against the prediction: p50 (66 to 72) met in two of three runs, run 2 at 72.1;
p90 (88 to 96) met; p99 over 100 and max over 150 met, as predicted. Under
100 ms was **missed**: 942 to 953, not 960 to 990. The retry ladder is gone
(no clusters at 62, 79, 97, 118 ms), but 113 of the 161 remaining misses sit at
100 to 110 ms, single elections that drew a timeout near the 100 ms
maximum. The prediction counted on the SDK alone to move those under 100;
it cannot, since the leader does not exist yet. That is what the 85 ms
maximum in stage 2 is for.

## Stage 2 result (Actions run 47741018582, commit 45c320a, fsync off)

45c320a is PR 7's branch merged with this branch at b86b392: `src/raft` and
the SDK retry loop are byte-identical to this branch's. Results:
`bench/results/soaks-kills1000-47741018582.json` and its three run files,
rebuilt from the job logs.

| run | failover p50 / p90 / p99 / max (ms) | under 100 ms | election max (ms) | extra elections |
|---|---|---|---|---|
| 0 | 66.5 / 84.0 / 90.8 / 145.9 | 998 | 144.2 | 0 (+1 between kills) |
| 1 | 67.0 / 81.0 / 90.8 / 95.2 | 1,000 | 87.7 | 0 |
| 2 | 65.8 / 80.6 / 90.9 / 95.7 | 1,000 | 86.3 | 0 |

0 acknowledged orders lost and 0 accepted twice in all three runs.

Against the prediction: extra elections (0 to 2) met, 0 in every run; p50
(60 to 68), p90 (78 to 88) and p99 (88 to 100) met in all three runs; under
100 ms (990 to 1,000) met, 2,998 of 3,000. Max (95 to 130) **missed in run
0**: two failovers took 122.9 and 145.9 ms, and that run's longest election
took 144.2 ms with no extra term, longer than the 85 ms maximum allows for a
single election. So every failover under 100 ms is still not met, by 2 of
3,000.

The result cannot say why. It records per kill only the failover, and the
job keeps no replica logs. Two mechanisms fit an election with no extra term
that outlasts the maximum: a pre-vote round that failed because the other
survivor still counted the old leader alive (pre-vote does not change the
term, so the count misses it), and a stall in a replica's loop that made the
adaptive rule stretch the timeout. Commit 172d473 records, per kill and per
survivor, the pre-vote rounds, the refusals, the ticks fed late and the
timeout in force at the kill and when the timer fired. Actions run
47753044131 repeats the 3 x 1,000 kills with that tracing on this branch's
code.

## Traced run (Actions run 47753044131, commit 48ec449, fsync off)

48ec449 is PR 7's branch merged with this branch at 172d473: the stage 2 code
plus the election counters, which change no behaviour. Results:
`bench/results/soaks-kills1000-47753044131.json` and its three run files,
rebuilt from the job logs.

| run | failover p50 / p90 / p99 / max (ms) | under 100 ms | extra elections |
|---|---|---|---|
| 0 | 65.9 / 80.7 / 93.9 / 322.6 | 997 | 2 |
| 1 | 65.8 / 82.9 / 92.1 / 101.7 | 999 | 0 |
| 2 | 65.5 / 81.4 / 91.8 / 111.7 | 998 | 1 |

0 lost and 0 accepted twice. The body of the distribution matches stage 2;
this run had more slow failovers (6 of 3,000 against 2), so the tail varies
from run to run more than the body does.

What the traces say, grouping kills by the larger number of ticks either
survivor's loop fed late during the failover (`by_late_ticks` in the
summary):

| late ticks | kills | median (ms) | max (ms) | over 100 ms |
|---|---|---|---|---|
| 0 | 2,986 | 65.7 | 96.6 | 0 |
| 1 to 5 | 9 | 82.5 | 100.2 | 1 |
| 6 or more | 5 | 111.7 | 322.6 | 5 |

Every failover in which neither survivor's loop ran late was under 100 ms.
Every one with a stall of 6 ticks (30 ms) or more was over. The slowest,
322.6 ms, had a survivor whose loop fed 39 ticks (195 ms) late during the
failover; its stretched timeout fired at 26 ticks, and the two survivors
started 3 and 4 pre-vote rounds. The one slow failover without such a stall (100.2 ms) had
a pre-vote refused because the other survivor still counted the old leader
alive, and then a second round. 320 kills had such a refusal; their median
was 71.8 ms, so the refusal usually costs a few ms, not a timeout.

So the remaining tail on these runners is loop stalls, most likely from
contention: three replicas, the client and the checker share 4 cores. The adaptive timeout stretches after a
stall by design (a descheduled follower must not depose a live leader), so
the code cannot remove this tail without bringing back false elections.
Every failover under 100 ms is met whenever no replica stalls, and is not
met on a shared 4-core runner, where 6 in 3,000 kills hit a stall.
