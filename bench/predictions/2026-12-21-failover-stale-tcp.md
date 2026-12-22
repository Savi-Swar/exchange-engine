# Failover row again, with the Raft TCP sender fixed, 3 x 1,000 kills, fsync on (prediction)

Written 2026-12-21, before the run. Frozen once pushed: corrections go in a dated
addendum or in the outcome. The earlier prediction and its result
(`bench/predictions/2026-12-21-failover.md`, run 50874261080, not met) stay as written;
this run is scored against this file only.

## What changed and why

Run 50874261080 put 2,526 of 3,000 failovers under 100 ms. 1,380 of its 3,000 kills
needed a second pre-vote round, against 215 of 3,000 in the 12-08 fsync-on runs
(`bench/results/failover-prevote-50874261080.json`).

The cause, from the code: `raft_tcp::Sender` keeps one outgoing connection per peer,
never reads from it, and never sends a frame twice. When a peer is killed and restarted,
its kernel has closed that connection. The sender's next `send()` still succeeds (the
bytes go into its own buffer), the restarted peer answers with a reset, and the batch is
lost; the send after it fails, and only then does the sender connect again. Followers
write to each other only in an election, so a survivor's connection to the other
survivor is often older than that peer's last restart: its first pre-vote vanishes and
the election waits out a second randomised timeout (50 to 85 ms). Raft tolerates lost
messages, so this costs latency, not safety: every run so far lost no acknowledged order.

The fix (this PR, `src/server/raft_tcp.h`):

1. Before a send on a connection already open, `recv(MSG_PEEK | MSG_DONTWAIT)`; if the
   peer closed it, close it and connect again (`Sender::stale()` counts these).
2. If a send on a connection opened before that call fails, send the batch once more on
   a new connection (`Sender::resent()`). Not after `abort()` (the loop's watchdog), and
   not on a connection opened in that call, so a peer that is down costs one connect.

The check narrows the window and does not close it: a peer that dies between the check
and the write still loses that batch, and step 2 saves the one after it. Tests in
`tests/raft_tcp_test.cpp`: the first message after a peer restart arrives (fails with the
check removed); the resend alone, with the check off; a failed connect is not retried;
an abort on an old connection is final. Each fails under a hand mutant of its line.

## What has been seen (exploration; none of it is scored)

Same-runner A/B, `4b9235a` (main) against `b8e47a0` (the fix), 4 offload jobs, each
4 blocks of 100 kills with `--fsync`, in ABBA or BAAB order: 16 files
`bench/results/failover-tcp-ab-<job>-<block>-<arm>.json` (A = main, B = fix), summarised
by `scripts/failover_prevote_report.py` in `bench/results/failover-tcp-ab-20261221.json`.

| job         | CPU                       | order | second round, main / fix (of 200) | under 100 ms, main / fix (of 200) |
| ----------- | ------------------------- | ----- | --------------------------------- | --------------------------------- |
| 50919827433 | Intel Xeon Platinum 8573C | BAAB  | 95 / 7                            | 170 / 199                         |
| 50919914481 | AMD EPYC 9V45             | ABBA  | 93 / 9                            | 165 / 199                         |
| 50920678393 | AMD EPYC 7763             | ABBA  | 93 / 16                           | 173 / 200                         |
| 50922319575 | Intel Xeon Platinum 8370C | BAAB  | 86 / 17                           | 164 / 200                         |

The gain holds in every block, in both orders and on all four CPU models. With the fix,
the second-round rate (6.1% pooled) is back to the 12-08 runs' 7%, and the failover
median is 66.9 ms (79.3 ms on main). 0 acknowledged orders lost in all 16 blocks.

Of main's 128 kills over 100 ms, 126 took a second pre-vote round. The fix's two kills
over 100 ms (201.6 and 306.2 ms) are a different tail: in each a surviving replica's
loop fell behind (17 and 41 dropped ticks; in the second, the other survivor took four
pre-vote rounds while it waited), and with `--raft-fsync` the fsync runs on that loop. Survivor stalls were as common with main as with the fix in these blocks, so
the fix does not cause them.

An earlier A/B of the check alone (`046d1a4`, 3 jobs, not committed) drew two AMD EPYC
9V74 runners. There the second-round rate also fell (to 7 to 21 per 100), but 70 to 88
of each 100 fix kills were under 100 ms, the slow ones mostly with a survivor stall and
an election of 112 to 152 ms (median): that CPU shows the stall tail far more often.
7 of the 19 ubuntu-latest jobs with a recorded CPU on 2026-12-21 (this exploration and
run 50874261080) drew a 9V74, so three jobs avoid one about a quarter of the time.

## The run

As in `2026-12-21-failover.md`, with this file named as the prediction:

- **Workflow:** `soaks.yml`, `workflow_dispatch` on main at the merge commit of this
  PR, created after the merge. **One dispatch, counted whatever runners it draws:** no
  job is cancelled, rerun or replaced to avoid a CPU model.
- **Inputs:** `suites=kills1000`, `kills_runs=3`, `kills_fsync=true`.
- **Configuration:** 3 replicas on one runner, 5 ms tick, `--raft-fsync` (fsync on the
  Raft loop), Raft over TCP, the gRPC client with one call in flight, plain leader
  kills. The same configuration as run 50874261080.
- **Scoring:** `scripts/failover_row_score.py build OUT --run RUN --commit SHA
--prediction bench/predictions/2026-12-21-failover-stale-tcp.md` over the three
  artifacts, committed as `bench/results/soaks-kills1000-<run>-N.json`; `check`
  recomputes it. Each job's CPU model goes in the outcome. `failover_prevote_report.py`
  splits each run's kills by pre-vote rounds and survivor stalls.

## Claims for the row (met only if all five hold in all three runs)

| #   | Claim                                                                                                                             | P    |
| --- | --------------------------------------------------------------------------------------------------------------------------------- | ---- |
| 1   | Three runs, each of 1,000 kills with a failover timed for every kill, at the merge commit, fsync on                               | 0.9  |
| 2   | Every one of the 3,000 failovers under 100 ms (strictly)                                                                          | 0.05 |
| 3   | No acknowledged order lost, none accepted twice, in any run                                                                       | 0.95 |
| 4   | No acknowledged order reordered (`reordered_acknowledged` = 0, not None) in any run                                               | 0.95 |
| 5   | Every run's input and event logs identical across replicas, no history gap, and the stitched input replays to the stitched events | 0.92 |

**P(row met) is about 0.04.** Claim 2 is the doubt, and it no longer rests on elections.
The fix's blocks had 2 stall kills over 100 ms in 800 on CPUs other than the 9V74; at
that rate 3,000 kills expect about 7, and P(none) is about 2% allowing for the rate's
uncertainty (more if this tail depends on the runner and the draw is kind, less if it
draws a 9V74). The 12-08 fsync-on runs had none in 3,000, so the tail may be newer than
e40da1f; that is not yet known.

## Claims on the mechanism (scored here, not part of the row)

| #   | Claim                                                                                                                | P    |
| --- | -------------------------------------------------------------------------------------------------------------------- | ---- |
| M1  | In each run, at most 12% of kills take a second pre-vote round (the scored run before the fix: 46%)                  | 0.85 |
| M2  | Pooled over the three runs, at most 9% of kills take a second pre-vote round                                         | 0.8  |
| M3  | Every kill over 100 ms in the three runs has a surviving replica with dropped ticks, or the run has none over 100 ms | 0.6  |
| M4  | Pooled failover median under 72 ms (the scored run before the fix: 79.7 to 82.5 ms per run)                          | 0.8  |

M1 and M2 are what the fix is for: if they miss, the fix did not do its job at scale.
M3 says what is left is the loop-stall tail; a slow kill with no stall would be a third
mechanism.

## Expected figures (not scored)

- **Failover median:** 63 to 70 ms per run.
- **Under 100 ms:** 2,940 to 2,999 of 3,000 with no 9V74 job; each 9V74 job could fall
  to 700 to 900 of its 1,000.
- **Survivor stall kills:** 0.5% to 3% of kills per run, more on a 9V74.
- **Acknowledged orders:** 0.7 to 1.8 million per run (0.74 to 1.72 million in run
  50874261080).
- **Job time:** each job 30 to 45 minutes (34.0 to 34.9 in run 50874261080).

## If it misses

The outcome gives each claim and, for every kill over 100 ms, the survivors' dropped
ticks, pre-vote rounds and refusals, by job and CPU model. If claim 2 misses on stall
kills, the outcome says the loop-stall tail is the mechanism and names the runners. The
README keeps "not met" for the row; no rerun is scored against this prediction.

## Limits (stated before the run)

- **The gRPC transport.** With `--raft-transport grpc`, each peer has one `Raft.Pipe`
  stream, which also loses what was written to a stream that died. Its exploratory
  second-round counts (13 and 25 of 100) suggest a milder version of the same loss. This
  fix does not touch it, and this run does not use it.
- **Fsync off the loop** (`--raft-fsync-async`) might remove the stall tail. That is a
  separate experiment with its own prediction and its own README row, never a swap for
  this one.
- **What a "met" covers** is the configuration above, as in the earlier prediction's
  Addendum 2.

## Addendum 1 (2026-12-22, before the run; Verifier 2 on PR 155)

1. **A test for a closed connection to a peer still down.** `reused` is taken after the
   check, so a connection the check replaced counts as new and a failed connect is not
   tried twice. `RaftTcp.AClosedConnectionToAPeerStillDownCostsOneConnect` pins it (send,
   stop the peer, start none, send: false, `stale()` 1, `resent()` 0); with `reused` taken
   before the check it fails.
2. **Sources of the figures above that are not committed.** All are offload runs in
   `Savi-Swar/offload` (job logs and artifacts public), 100 kills per block, `--fsync`:
   - **The check-only A/B (`046d1a4` against `4b9235a`):** runs 50903806242 (Intel Xeon
     6975P-C, ABBA), 50903832521 (AMD EPYC 9V74, BAAB), 50903857846 (AMD EPYC 9V74, ABBA).
   - **The bisect** (one commit per run, created 2026-12-21 20:53 to 21:01Z):
     50896689511 `e40da1f` (CPU not recorded), 50896715517 `3778f74` (7763),
     50896741159 `5af7d97` (7763), 50896791864 `e396317` (9V45), 50896816137 `bfb5d50`
     (9V74), 50898105940 `f981ff8` (9V74), 50898133092 `e70a7be` (7763), 50898158175
     `bfb5d50` with `--raft-transport grpc` (9V74), 50898183224 `e396317` with
     `--raft-transport grpc` (9V74), 50898207978 `bfb5d50` (9V74). Run 50896766358
     (`e70a7be`) was cancelled before it ran, to stay within the offload slot limit.
   - **"7 of 19":** the jobs with a recorded CPU among those: 9 bisect runs (5 on a
     9V74), the 3 check-only A/B runs (2), the 4 runs of the committed A/B (0) and the
     3 jobs of run 50874261080 (0).
   - **The gRPC-transport counts "13 and 25 of 100"** are runs 50898158175 and
     50898183224, one block each on a 9V74, against 35 and 40 over TCP at the same
     commits (50898207978, 50896791864; the latter on a 9V45). One block per commit on
     a runner type this file calls noisy: the "milder version of the same loss" in the
     limits is a suggestion from two blocks, not a measurement. The bfb5d50 gRPC block
     also had all 100 kills under 100 ms on a 9V74.

## Outcome (2026-12-22, run 50984031518 at `3d87352`)

**The row is not met; the fix did its job.** Claim 2 missed: 2,986 of the 3,000
failovers were under 100 ms. The other four row claims held, and three of the four
mechanism claims. Run: `soaks.yml` dispatched once on main at the merge commit of this
prediction's PR (`3d87352b40a3788c6455d8c0552b9ccc8bda1ce6`), created 05:46:43Z,
suites=kills1000, kills_runs=3, kills_fsync=true; all three jobs finished, no partial
file, nothing cancelled or rerun. Score: `bench/results/failover-row-score-50984031518.json`
(`scripts/failover_row_score.py check` recomputes it from the three
`soaks-kills1000-50984031518-N.json` files); pre-vote split:
`bench/results/failover-prevote-50984031518.json`.

| run | CPU | under 100 ms | median | p99 | max | second round | kills over 100 ms with a stalled survivor |
|---|---|---|---|---|---|---|---|
| 0 | Intel Xeon Platinum 8370C | 998 | 68.3 ms | 96.0 ms | 105.2 ms | 72 | 0 of 2 |
| 1 | AMD EPYC 9V45 | 991 | 65.8 ms | 99.8 ms | 1,065.6 ms | 71 | 9 of 9 |
| 2 | AMD EPYC 9V45 | 997 | 67.9 ms | 93.4 ms | 282.3 ms | 70 | 3 of 3 |

**No job drew an AMD EPYC 9V74.** In the exploration, loop stalls were far more common
on that model (70 to 88 of each 100 fix kills under 100 ms on two 9V74 jobs), and 7 of
the 19 earlier jobs with a recorded CPU drew one (Addendum 1). So 2,986 of 3,000 may be
the better side of the runner draw: a run with a 9V74 job would likely have done worse
on the same code.

| claim | held |
|---|---|
| 1. Three complete runs of 1,000 kills, fsync on, at the merge commit | yes |
| 2. Every failover under 100 ms | **no**: 2,986 of 3,000 |
| 3. None lost or accepted twice (3,503,372 acknowledged) | yes |
| 4. None reordered (`reordered_acknowledged` 0 in each run) | yes |
| 5. Logs identical and replayed | yes |
| M1. At most 12% second-round kills in each run | yes: 7.2%, 7.1%, 7.0% |
| M2. At most 9% pooled | yes: 213 of 3,000, 7.1% (46% in run 50874261080) |
| M3. Every kill over 100 ms has a survivor with dropped ticks | **no**: 12 of 14 |
| M4. Pooled failover median under 72 ms | yes: 67.3 ms (79.7 to 82.5 per run before) |

**Expected figures against the result.** Medians 65.8 to 68.3 ms, inside 63 to 70.
2,986 under 100 ms with no 9V74 job, inside 2,940 to 2,999. Acknowledged 1.00, 1.31 and
1.19 million, inside 0.7 to 1.8. Job times 34.8, 33.5 and 33.9 minutes, inside 30 to 45
(GitHub's job start and completion times, `bench/results/failover-rerun-jobs-50984031518.json`;
the harness's own `wall_s` is 33.5, 32.8 and 33.1 minutes).
Survivor stall kills 12, 31 and 11 of each 1,000 (1.2%, 3.1%, 1.1%): run 1 is above the
expected 0.5% to 3%.

**The 14 kills over 100 ms.** 12 had a surviving replica's loop fall behind (dropped
ticks), the tail this prediction named. The worst, run 1's kill 12 (1,065.6 ms, election
932.3 ms), had both survivors far behind (51 and 108 dropped ticks) and starting 10 and 5
pre-vote rounds. The 2 that miss M3 are run 0's kills 252 (104.5 ms) and 980 (105.2 ms):
no dropped ticks, at most one pre-vote round, no refusal. Their elections took 94.7 and
84.1 ms. The survivors' drawn timeouts were 16 and 17 ticks in kill 252 and 17 in kill
980 (the other survivor there never fired), near the top of the 10 to 17 tick range,
and the client's next success came 9.8 and 21.1 ms after the new leader. That is a third
tail, not named before the run: with a 5 ms tick and timeouts up to 85 ms, an election
whose timeout lands near the top leaves 15 ms for the handshake and the client, with no
fault at all.

**What this says.** The election regression is gone at 3,000 kills: second rounds 7.1%,
the 12-08 fsync-on runs' rate, and the median back to 67.3 ms. The row, every failover
under 100 ms with fsync on the Raft loop, is not met for two reasons the run separates:
survivor loop stalls (12 kills) and the timeout range's top (2 kills). The README keeps
the row not met; no rerun is scored against this prediction.

**Correction (2026-12-22) to PR 155's merge commit message (`3d87352`).** Its Checks say
the CI-equivalent run (offload 50938025764) passed "ctest 400 of 400". That is the
ASan+UBSan build's count. The Release build in the same run passed 428 of 428 (its
offload.log: "100% tests passed out of 428", then "out of 400" for the sanitizer build).
