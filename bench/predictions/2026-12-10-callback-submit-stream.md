# Prediction: SubmitStream on the gRPC callback API (2026-12-10)

Written before any run of this change.

## Why

PR 96's profile found that the server's sync `SubmitStream` handler threads
(`grpcpp_sync_ser`) were mostly kernel time at 50,000 orders/s:

- Each order wakes the stream's handler thread out of a blocking `Read`.
- The thread runs `handle()`.
- It blocks in `Write`, then goes back to `Read`.

PR 98 found the per-shard target missed on the EPYC 7763: 3.9 of 4 cores busy,
37.2 to 37.7 µs of server CPU per order.

`--submit-stream callback` serves the same loop as a `ServerBidiReactor`.
`OnReadDone` runs `handle()` and starts the write; `OnWriteDone` starts the next
read. One message is in flight per stream, as before. No thread is parked per
stream. The question is whether that saves CPU per order. On the Linux runners'
gRPC (Ubuntu 24.04's packages), callbacks run on gRPC's own callback threads, so
the order still crosses a thread. It may save only the blocking `Write`.

## Run

- **Commit:** this branch, both arms from the same binary. Base is
  `--submit-stream sync` (the default, what main runs). Change is
  `--submit-stream callback`.
- **Command:** `scripts/e2e_profile.py --base-args '--submit-stream sync'
--change-args '--submit-stream callback' --cells
sleep-engine-50000-pinned,sleep-engine-25000-pinned --repeat 6 --perf ''`.
  That is 6 base/change pairs per cell. The first arm is balanced (3 base-first,
  3 change-first per cell), and the order is seeded and recorded.
- **Setup:** the server is pinned to cpu 0 and its sibling, and the sleeping
  stream client to the other vCPUs. One shard, 8 symbols, no market-data
  subscriber.
- **Runners:** two offload runs, each a full A/B on its own runner. Each runner
  is reported on its own, with its CPU model.

**Primary figure:** server CPU per order = total server CPU over the window ÷
achieved rate. Base median − change median, per cell. Reported per first arm and
pooled.

## Predictions

At 50,000 orders/s, on each runner:

1. **CPU per order:** falls by at least 2 µs, in base-first pairs, change-first
   pairs and pooled.
2. **Context switches:** the server's voluntary switches per order (all threads)
   fall by at least 0.5 in the pooled medians.
3. **RTT p99:** the change's median is at most the base's median, pooled.

At 25,000 orders/s, on each runner:

4. **CPU per order:** falls by at least 2 µs, pooled.

Every run:

5. **Correctness:** 0 errors, every log reproduces, achieved at least 98%.

Tests, on Linux:

6. **Handler threads:** `test_callback_streams_take_no_handler_thread_each`
   passes on this change. It fails if the flag does nothing, that is, with the
   `MarkMethodCallback` call removed.

Confidence is low on 1 and 2. If the callback threads cost what the handler
threads did, the fall may be under 1 µs.

## What follows

- **If 1 holds on every runner:** `--submit-stream callback` becomes the default
  for unreplicated shards in this PR. That is one more commit, with its own CI
  run. It is refused with `--replicas`, where Submit blocks until commit.
- **If 1 misses on any runner:** the default stays `sync` and the result is
  recorded as measured.
  - If the change is neither cheaper nor faster on any runner, the callback path
    is removed again and only the A/B tooling and the result stay.
  - Otherwise the flag stays, documented as an option with the numbers.
