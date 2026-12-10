# Prediction: one shard over gRPC at the quarter-1 rate, on a runner (2026-12-10)

Written before any run of this ladder.

## Why

The quarter-1 target is per shard: end-to-end p99 under 1 ms at 50,000
orders/s. Only the Mac has measured it so far.

- **The runs:** three shards and the load generator on one M4, at 150,000
  orders/s in total (`bench/results/e2e-2026-12-04T025610+0000.json`).
- **Stream client:** p99 125.8 ms at 146,529 orders/s achieved.
- **Unary client:** it achieved only 52,157 orders/s.
- **Built from `aa1c7e3`,** before the risk fix and before the fold (PR 94).

One shard alone at 50,000 orders/s has never been measured, on any machine.

## Run

`scripts/e2e_ladder.py` on one Actions runner (offload), main at the commit of
this file, gRPC build. One shard with 8 symbols, the per-shard share of the
24-symbol, 3-shard layout. Input: `gen-flow -n 600000 -k 8 -s 1`.

**Cells:**

- client modes `stream` and `unary` × offered rates 10,000, 25,000, 50,000 and 75,000 orders/s;
- each cell is one `uv run e2e --shards 1 --repeat 3`, warmup 30,000;
- cells run in a seeded random order (seed 20261210), recorded in the result;
- stream at 50,000 also runs the echo server (the gRPC floor).

**What each cell reports:**

- the median over its 3 repeats of RTT p50 and p99, measured from the intended send time;
- achieved rate;
- errors;
- whether the shard log replays byte for byte.

**A cell meets the target only if:**

- achieved is at least 98% of offered;
- the median p99 is under 1 ms;
- there are 0 errors;
- every log reproduces.

## Predictions

1. **Stream at 50,000.**
   - Achieved at least 98% of offered.
   - p99 between 0.5 and 4 ms.
   - I expect the target to be missed, but by less than 4x. Not confident: the
     Mac's 125.8 ms was three shards and the client sharing ten cores at three
     times this rate.
2. **Stream at 25,000.** p99 under 1 ms.
3. **Stream at 75,000.** p99 at least 1.5 times the 50,000 cell's, or achieved
   under 98%.
4. **Unary is concurrency-bound:** one request in flight per symbol thread, so
   8 in flight.
   - At 50,000 offered it achieves under 60% of offered.
   - At 10,000 its p50 is 100 to 400 µs.
5. **Echo at stream 50,000.** p99 within 30% of the engine's at the same cell:
   gRPC and the client dominate, not matching.
6. **Every cell:** 0 errors, and every shard log reproduces.

## What follows

- **If stream at 50,000 meets the target:** the README says the per-shard
  target is met on a runner, over loopback with the client on the same 4-vCPU
  machine. That is not the 3-shard cluster the roadmap names.
- **If it misses:** the next step is a profile of that cell, perf on the server
  and on loadgen, to place the tail before any change is tried. The miss goes in
  the README as measured.

## Addendum, before any result was read (control's review, 2026-12-10)

The ladder was already running on the runner when this was added. No output from
it had been read.

**Scoring rule:**

- Any rung whose achieved rate is under 95% of offered is labelled
  sender-saturated.
- It counts neither for nor against the 1 ms target: its latency includes the
  sender's backlog.

**The loadgen-or-shard question.** This run records no per-process CPU, so a
saturated rung cannot say whether loadgen or the shard was the limit.

**If stream at 50,000 is sender-saturated:**

- The outcome says 50,000 was not reached from one 4-vCPU runner.
- The target is called neither met nor missed.
- The next step is an open-loop sender on core-pinned CPUs, with per-process
  CPU recorded.
