# Prediction: one redirect per batch of leader-unknown answers (2026-12-13)

Written before any measured run of the fix. Scorer: `scripts/failover_tail_score.py`
(tests in `tools/tests/test_failover_tail_score.py`).

## Why

The binary-replicated campaign of 2026-12-13 (offload 49056414081, 49056424002,
49056435668 and 49056446408; 4 runners, seeds 1 to 20, 50 failures each,
`bench/results/binrepl-campaign-gha-49056414081-20261213.json`) lost nothing and held
7 of 7. Its failovers were bimodal:

|                                      | n     | median  | p90      | p99      | max      | over 300 ms |
| ------------------------------------ | ----- | ------- | -------- | -------- | -------- | ----------- |
| all failovers                        | 1,000 | 90.1 ms | 553.8 ms | 610.7 ms | 657.7 ms | 300         |
| failover minus election under 200 ms | 687   | 73.3 ms | 154.1 ms | 254.9 ms | 282.0 ms | 0           |

The slow ones recovered 232 to 536 ms after the election (median about 473 ms). The
slow share did not depend on the fault, the server's commit timeout (100 or 2000 ms) or
the killed replica's restart delay. Snapshot pauses in the campaign were at most 4.3 ms.

## Mechanism (diagnosed, not yet fixed in any measured run)

Two diagnostic runs at 82bc945 recorded the binary client's own timeline per failure
(offload 49079118908, seed 7, EPYC 9V45: 15 of 50 over 300 ms; 49079129686, seed 1,
Xeon 8573C: 19 of 50). In 32 of the 34 slow failures, a surviving follower answered
NotLeader(-1) (no leader known yet), and the client's next event came 368 to 532 ms
later. The other 2 timelines were cut at 40 events before the election.

`BinarySubmitter._answer` handled NotLeader(-1) per answer: move the target one
replica on and sleep 2 ms. With a window of 256 requests in flight, one connection's
answers took up to 256 x 2 ms = 512 ms before the client left it. A follower answers -1
between forgetting the old leader and hearing from the new one, so this hit about 3
failures in 10.

## The change

Per batch of answers read from the connection: if any NotLeader names a leader, go
there; otherwise, if any answer was NotLeader(-1), move once to the replica after the
one that answered, and sleep 2 ms once. Nothing else changes: the server, the window,
the rate, resends, the abandon limit and every timeout are as before. Test:
`test_a_window_of_leader_unknown_answers_redirects_once_and_at_once` (256 answers took
0.77 s before the change and pass under 50 ms after).

## Run

The campaign again, at the commit that adds this file, on the same four offload
commands (`scripts/chaos_campaign.py --seeds 1-5 / 6-10 / 11-15 / 16-20 --kills 50 --
--client binary --faults mixed --binary-rate 5000 --binary-window 256
--seconds-between 1.0 --restart-after 0.5`), built into one file with
`binrepl_score.py campaign-build`. The runners' CPUs are whatever GitHub assigns; the
baseline's were also mixed.

## Claims

|     | Claim                                                                                            | Baseline         |
| --- | ------------------------------------------------------------------------------------------------ | ---------------- |
| R1  | Campaign safety holds 7 of 7 (`binrepl_score.score_campaign`)                                    | 7 of 7           |
| R2  | At most 10 of 1,000 failovers over 300 ms                                                        | 300              |
| R3  | Failover p90 at most 200 ms and p99 at most 350 ms                                               | 553.8 / 610.7 ms |
| R4  | Failover max at most 450 ms                                                                      | 657.7 ms         |
| R5  | Failover median at most 85 ms                                                                    | 90.1 ms          |
| R6  | Every failure has a client timeline, and none has a gap over 100 ms after a NotLeader(-1) answer | no timelines     |

R2 to R4 allow for the fast mode's own tail (p99 254.9 ms, max 282.0 ms) on other
runners. A miss on R2 or R6 means the 2 ms sleep was not the whole mechanism.

## What was run before this file (disclosed)

- The two diagnostic runs above, without the fix.
- Local on the Mac, functional only, through guarded: the SDK tests (168 pass) and one
  10-failure `chaos --client binary --faults mixed` with seed 3 and the fix (0 lost, 0
  duplicate accepts, logs identical and replayed, failovers 52.9 to 89.0 ms). Not a
  measurement and not part of the outcome.

## Outcome (2026-12-13, written after the run)

Held 6 of 6. The campaign ran at d9b895e on offload 49082075045 and 49082085710 (EPYC
7763), 49082099537 (Xeon 6975P-C) and 49082113612 (EPYC 9V45):
`bench/results/redirect-campaign-gha-49082075045-20261213.json`, scored by
`scripts/failover_tail_score.py` (`binrepl_score.py check` matches).

| | Claim | Result | Baseline | Held |
|---|---|---|---|---|
| R1 | campaign safety 7 of 7 | 7 of 7: 5,157,090 acknowledged, 0 lost, 0 duplicate accepts | 7 of 7 | yes |
| R2 | at most 10 of 1,000 over 300 ms | 0 | 300 | yes |
| R3 | p90 at most 200 ms, p99 at most 350 ms | 92.6 / 115.7 ms | 553.8 / 610.7 ms | yes |
| R4 | max at most 450 ms | 165.2 ms | 657.7 ms | yes |
| R5 | median at most 85 ms | 72.5 ms | 90.1 ms | yes |
| R6 | timelines for all, no stall after NotLeader(-1) | 1,000 timelines, 0 stalls | none | yes |

- **Failover is now the election plus a few ms:** failover minus election had a
  median of 5.8 ms, p99 15.6 ms and max 51.2 ms. The election alone had a median of
  66.3 ms and p99 106.0 ms. 36 of 1,000 failovers were over 100 ms, and 1 was over 150 ms.
- **By fault:**
  - kill: 492 failovers, median 71.5 ms, p90 87.2 ms, max 123.4 ms;
  - isolate-kill: 508 failovers, median 73.85 ms, p90 96.9 ms, max 165.2 ms.
- **By runner:** medians 67.85 to 74.6 ms, p99 95.0 to 119.7 ms.
- **The fast mode's own tail is gone too:** before the fix, the failovers that recovered
  within 200 ms of the election still reached a p99 of 254.9 ms. That fits the same
  per-answer sleep over smaller batches of answers, but no run showed it separately.
- **Runners:** the baseline's CPUs differ from this run's (GitHub assigns them). Every
  runner here was under the claims on its own.
- **Scope:** this is binary failover as the harness's binary client (`chaos_binary`)
  sees it. The SDK ships no binary client that follows a leader: loadgen's binary
  client targets one replica, and `ExchangeClient` is gRPC.
- **Timeline cuts and R6:** 228 of the 1,000 client timelines had more than 40
  events and were cut to their first and last 20. Each elided span (from the event
  before the cut to the event after it) was at most 56.7 ms, with a median of 8.1 ms.
  So no gap over 100 ms after a NotLeader(-1) can hide in a cut, and R6 holds as
  stated. The largest visible such gap was 38.4 ms.
