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
