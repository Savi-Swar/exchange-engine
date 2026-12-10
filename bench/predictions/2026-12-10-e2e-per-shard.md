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

## Outcome

**Provenance.**

- This file and the ladder were committed in `8615324` and pushed to
  `claude/e2e-per-shard` at 17:37:38Z.
- Offload run `48606489503` was created at 17:37:46Z.
- The addendum was pushed at 17:38:31Z. The ladder's first line printed at
  17:38:47Z. No output was read before the run ended.

**Run.**

- Machine: Intel Xeon Platinum 8573C, 4 vCPU, uptime 1 min, load 1.58 before the first cell.
- Input: sha256 `31e15940…`.
- Cell order: stream 10k, stream 50k, unary 25k, unary 75k, stream 25k,
  unary 50k, stream 75k, unary 10k.
- Result: `bench/results/e2eladder-gha-48606489503-20261210.json`.

**A correction to the prediction's method.** It says RTT is measured from the
intended send time. That is wrong: loadgen's `rtt` runs from the actual send to
the response (`got - sent_at`, `src/server/loadgen_main.cpp`). The time from the
intended send is its response time. The predictions' numbers were all RTT, so
they are scored on RTT, as written; response time is given beside it and changes
no verdict on the stream rungs.

Medians over 3 repeats; RTT runs from the actual send, response time from the
intended send:

| mode | offered | achieved | RTT p50 | RTT p99 | response p99 | most behind schedule | label |
|---|---|---|---|---|---|---|---|
| stream | 10,000 | 99.2% | 246 µs | 426 µs | 475 µs | 5.3 to 7.7 ms | |
| stream | 25,000 | 99.2% | 221 µs | 590 µs | 655 µs | 3.3 to 3.7 ms | |
| stream | 50,000 | 99.2% | 2,359 µs | 9,961 µs | 11.5 ms | 12.9 to 14.6 ms | target missed |
| stream | 75,000 | 99.2% | 6,816 µs | 23,069 µs | 25.2 ms | 21.9 to 23.5 ms | |
| unary | 10,000 | 99.2% | 311 µs | 557 µs | 92.3 ms | 100 to 114 ms | |
| unary | 25,000 | 84.9% | 311 µs | 655 µs | 4.0 s | 4.1 to 4.4 s | sender-saturated |
| unary | 50,000 | 42.1% | 311 µs | 655 µs | 16.1 s | 16.3 to 16.7 s | sender-saturated |
| unary | 75,000 | 28.5% | 311 µs | 655 µs | 19.3 s | 20.0 to 20.3 s | sender-saturated |

Echo at stream 50,000: achieved 99.2%, RTT p99 9,437 µs (runs 8.9 to 10.5 ms),
response p99 11.0 ms.

Unary at 10,000 keeps the rate over the run, but its response p99 is 92.3 ms:
the sender fell behind by up to 114 ms at some point and caught up.

Achieved is 99.2% in every unsaturated cell, as loadgen counts it: messages
over the run's whole wall time. In every unsaturated run, wall time is 0.78%
longer than messages ÷ offered (1.0078 to 1.0079 at every rate, in runs of 8 to
60 s). So the gap scales with the run; it is not a fixed tail after the last
send. Its cause was not checked. One possibility, unchecked: the generated
flow's timestamps span 0.78% more than messages ÷ rate, which would put achieved
at about 100% of the schedule. It changes no verdict here.

1. **Missed.** Stream at 50,000 achieved 99.2%, but its p99 was 9.96 ms. That is
   outside the predicted 0.5 to 4 ms, and the target is missed by about 10x.
   - The rung is not sender-saturated by the addendum's rule (99.2% ≥ 95%), so it counts.
   - The sender did fall up to 14.6 ms behind its schedule inside the run. That
     lateness is not in RTT, which starts at the actual send; it is in response
     time, whose p99 was 11.5 ms. This run cannot say whether the sender's own
     thread or backpressure from the server caused it.
2. **Held.** Stream at 25,000: p99 590 µs, under 1 ms.
3. **Held.** Stream at 75,000: p99 23.1 ms, 2.3 times the 50,000 cell's.
4. **Held.**
   - Unary at 50,000 achieved 42.1%, under 60%.
   - Its p50 at 10,000 was 311 µs, inside 100 to 400.
   - From 25,000 up, unary is sender-saturated (84.9%, 42.1% and 28.5%), so those
     rungs count neither way. Its RTT p99 there (655 µs) is per request actually
     sent; the response time from the schedule is 4 to 19 s.
5. **Held.** Echo p99 9.44 ms against the engine's 9.96 ms at the same cell,
   within 6%. At 50,000 the tail is in what the echo run shares with the engine
   run: gRPC's stream path, the client, and 4 vCPUs shared between client and
   server, so scheduling contention may be part of it. It is not in matching, risk
   or the log append. That is by elimination, not measured.
6. **Held.** 0 errors in every cell, and the shard log reproduced in every engine
   run (24 of 24).

**Not predicted.**

- Even at 10,000, the stream sender fell 5 to 8 ms behind its schedule at some
  point. The median RTT p99.9 was 2.0 ms (runs 1.4, 2.0 and 33.6 ms). The knee is between 25,000 and 50,000.
- p50 rose tenfold from 25,000 to 50,000 (221 µs to 2.4 ms). That is queueing,
  not a tail.

**Decision.**

- The quarter-1 per-shard target (p99 under 1 ms at 50,000) is missed on this
  rig: one 4-vCPU runner, loopback, the client on the same machine.
- One shard meets it at 25,000.
- Matching is not the cause: the echo server's tail is the same.
- Next, before any change: a profile of the stream-50,000 cell. That means
  per-process CPU and perf on the server and on loadgen, and loadgen's sender
  threads core-pinned apart from the server, to place the tail on one side.
