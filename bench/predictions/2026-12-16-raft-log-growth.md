# Prediction: a Raft log that does not regrow by copying (2026-12-16)

Written before either change exists and before any run of them. It follows the
EPYC 9V45 tail study (DESIGN.md 17.8,
`bench/results/tail-9v45-summary-20261216.json`).

## What the study found

`raft::Node` keeps its log in a `std::vector<Entry>`. `propose` on the leader and
AppendEntries on a follower append to it, inside the loop's Step stage. When the
vector is full it doubles: it allocates twice the space and moves every entry, all
in one loop pass. An `Entry` is 48 bytes (term, index and the payload string), so
the move past 2^16 entries writes 6 MiB of fresh pages, and the move past 2^17
writes 12 MiB.

- **Images off:** nothing trims the log. Every replica had 2 or 3 Step passes of
  4 ms or more per run, and at most 1 with images on. The fixed stall about 2.5 s
  into the window was the 16,384th order of a symbol, about log entry 2^17. It was
  the slowest order of its interval in 14 of the 16 images-off rows (5.8 to
  8.1 ms), and in no images-on row.
- **Images on (the default):** compaction (17.3) moves only the entries after the
  image into a new vector, sized to them. The vector then regrows through 2^14,
  2^15 and 2^16 before the next image, 100,000 entries later. Step passes of 1 ms
  or more came to 6.48 to 7.42 per replica per run, about one per image cycle.
  Nothing timestamps them, so the doublings as their cause is a hypothesis this
  run tests.

## The two changes (each an arm against today's vector)

- **R, reserve** (`--raft-log-reserve N`, off by default here): the node reserves
  room for N entries when it starts and again after every compaction or image
  install. Then a log that stays under N never copies. N = 200,000 (twice
  `--snapshot-every`) costs 9.6 MB of address space per replica, against today's
  6.3 MB peak at 2^17. It does nothing with images off, where the log grows
  without bound.
- **D, chunked** (`-DEXCHANGE_RAFT_LOG_DEQUE=ON`, a build option): the log is a
  `std::deque<Entry>`. It grows by adding fixed blocks and never moves an entry,
  so it has no doublings with images on or off. Reading an entry costs one more
  indirection.

Whichever holds its claims with less change becomes the default in the PR that
follows, and the other is removed. R wins a tie: it is one call in two places.

## Run

The run uses `scripts/e2e_profile.py --replicas 3 --cells sleep-engine-25000` with
the 17.7 group:

- server: `--binary-port {BPORT} --raft-tick-ms 50 --raft-tcp {RTCP}`;
- loadgen: `--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared --trace {TRACE}`,
  in both arms (the trace feeds the stall timeline).

Pairs alternate their run order. A 9V45 runner runs 6 pairs; any other runner
runs 2. There are two kinds of job:

- **Job R:** one build. Base gets today's flags; change adds
  `--raft-log-reserve 200000`.
- **Job D:** two builds. Base is the default build's server (`--base-server`);
  change is the deque build's. The A/B runs with images on, then again with
  `--snapshot-every 0` in both arms (2 pairs on every runner).

Runners are dispatched until each job kind has a 9V45 runner or 12 runners, and
every runner is reported. Scoring goes per runner and per run order: a ratio
claim takes, for each first arm separately, the median over that order's pairs
of change / base, and must hold in both orders. "Step passes" means the Step
histogram's passes at or above a bound, summed over the 3 replicas, between the
Info reads around the run.

## Claims

| #   | Claim                                                                                                                                                                                                                                                | Arms | On                |
| --- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---- | ----------------- |
| 1   | Step passes of 1 ms or more fall: change / base at most 0.50 in each run order (images on).                                                                                                                                                          | R, D | every runner      |
| 2   | Stall intervals in the window (slowest order 1 ms or more) fall: change / base at most 0.85 in each run order (images on).                                                                                                                           | R, D | every 9V45 runner |
| 3   | The 9V45 p99 bound: loadgen RTT p99 change / base at most 1.00 in each run order, and every change run's p99 at most 500 µs (images on).                                                                                                             | R, D | every 9V45 runner |
| 4   | No harm: the replicas' CPU per order change / base at most 1.03, and loadgen RTT p99 change / base at most 1.10, in each run order (images on).                                                                                                      | R, D | every runner      |
| 5   | Images off, the doublings vanish. Every change-arm replica has at most 1 Step pass of 4 ms or more per run, against at least 2 for every base-arm replica. No change row has a stall interval whose slowest order is the 16,384th order of a symbol. | D    | every runner      |
| 6   | Every run has errors 0, status frames 0 and no election during the run, and every replica's log replays to the same events.                                                                                                                          | R, D | every run         |

Claim 1 is the mechanism: it holds if the 1 ms Step passes are the doublings.
Claims 2 and 3 are what the change is for. Claim 5 checks that the deque removes
what images-off showed.

## What would mean what

- **Claim 1 fails for both arms:** the 1 ms Step passes are not the doublings,
  and 17.8's hypothesis for the default path is wrong. Neither change is kept,
  whatever claims 2 and 3 do.
- **Claim 1 holds but claims 2 and 3 do not:** the doublings were real, but too
  rare to matter for the 9V45's tail, which stays unexplained. The change may
  still be kept for claim 5 and the Step time, if claim 4 holds.
- **Claim 3's 500 µs bound is the hardest part.** In the study's untraced
  images-on 9V45 runs, 2 of 36 base runs were at 500 µs or more (213 to 524 µs).
  The README's 17.7 runner reached 1.049 ms. One runner like that, with a stall
  this change does not touch, fails claim 3 on its own.

## Outcome (2026-12-16)

The run is 15 runners at 065831e, all rc 0. Result:
`bench/results/loggrow-ab-gha-49815716716-20261216.json`. Scores:
`...-summary.json` beside it, from `scripts/loggrow_score.py build|check`.

- **Reserve (R):** 12 runners: 8 Xeon 6975P-C, 1 Xeon 6973P-C, 1 Xeon Platinum 8370C,
  2 EPYC 7763. None drew a 9V45, and the prediction's limit of 12 runners was reached.
- **Deque (D):** 3 runners: 1 EPYC 9V45, 1 Xeon 6975P-C, 1 Xeon Platinum 8573C.

| #   | Claim                                   | R                                | D                         |
| --- | --------------------------------------- | -------------------------------- | ------------------------- |
| 1   | Step passes ≥ 1 ms: at most 0.50        | **fails**: holds on 11 of 12     | **fails**: holds on 1 of 3 |
| 2   | 9V45 stall intervals: at most 0.85      | not tested (no 9V45)             | **fails**: 0.857, 0.857   |
| 3   | 9V45 p99: ratio ≤ 1.00, every run ≤ 500 | not tested (no 9V45)             | holds                     |
| 4   | No harm: CPU ≤ 1.03, p99 ≤ 1.10         | **fails**: holds on 11 of 12     | **fails**: holds on 2 of 3 |
| 5   | Images off: the doublings vanish        | (not run)                        | holds on 3 of 3           |
| 6   | Sound runs                              | holds on 12 of 12                | holds on 3 of 3           |

**Reserve.**
- Claim 1: the Step passes of 1 ms or more fell from 17 to 26 per run to 2 to 10. The
  per-order ratios ran 0.083 to 0.526. The one miss is 0.526, on a 6975P-C
  (49822831560), in the change-first order: its single pair went 19 to 10.
- Claim 4: the one miss is CPU per order at 1.047, on the 6973P-C (49822930581), also
  change-first with a single pair. Across all 12 runners, CPU ran 0.938 to 1.047 and
  p99 0.762 to 1.095. Stall intervals ran 0.0 to 1.25, at or under 0.85 in 21 of the 24
  run orders.

So the mechanism holds where it was tested: most of the 1 ms Step passes with images
on were the log doubling, and reserving room removes them. Whether that moves the
9V45's p99 is still open, because no 9V45 was drawn.

**Deque.**
- Images off (claim 5): every base replica had 2 or 3 Step passes of 4 ms or more, and
  every change replica 0 or 1. The 2^17 stall was in all 6 base rows and in no change row.
- Images on: the deque removed fewer 1 ms Step passes than reserve (per-order ratios
  0.478 to 0.8; 5 to 16 passes left per run, against reserve's 2 to 10). What the
  remaining passes are was not measured.
- The 9V45 (6 pairs): change p99 254.0 to 294.9 µs against base 254.0 to 376.8 µs,
  which held claim 3. Stall intervals went from 8 to 16 to 8 to 14, at 0.857 in both
  run orders, missing claim 2's 0.85.
- The 8573C missed claim 4 in its base-first order, with a single pair, on both
  bounds: p99 at 1.226 and CPU per order at 1.046.

**What follows.** Claim 1 is an every-runner claim, and it failed for both arms:
reserve missed on 1 of 12 runners and the deque on 2 of 3. The rule above says
"neither change is kept, whatever claims 2 and 3 do", so neither becomes the
default. The rule's alternative to becoming the default is "the other is removed", so
both arms are removed from the tree: `--raft-log-reserve N`, the
`EXCHANGE_RAFT_LOG_DEQUE` build option, the `raft::EntryLog` alias and Info fields
55 and 56. They stay at commit 065831e, where this run built them. A squash merge
leaves that commit off main: it stays reachable from PR 121's head
(`refs/pull/121/head`) and the branch `claude/raft-log-growth-precheck`.

The rule's reason does not fit reserve's miss. The miss was one order's single pair
at 0.526, while the 1 ms Step passes fell to 2 to 10 per run against 17 to 26 on
every runner. So the doublings were most of the images-on 1 ms passes, and 17.8's
hypothesis holds for them. What is untested is the part the change is for: the
9V45's stalls and p99 (claims 2 and 3). Making reserve the default needs a new
prediction that draws a 9V45, not a reading of this one, starting from 065831e.

Corrections to the text above, which stays as pushed:
- The images-on vector does not regrow through powers of two. Compaction sizes the
  kept tail to itself, so its capacity doubles from that size, 7 to 8 times per
  image cycle (DESIGN.md 17.8).
- Claims 1 and 4 are written as per-runner bounds, but all 14 runners other than the
  9V45 ran 1 pair per order, so one pair decides a runner's order there. Claim 2
  applies only to 9V45 runners (3 pairs per order).
