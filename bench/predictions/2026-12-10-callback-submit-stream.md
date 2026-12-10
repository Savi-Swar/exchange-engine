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

## Outcome

**Provenance.**

- This file and the change were committed in `cb4240e` at 20:56:18Z and pushed
  to `claude/callback-submit-stream-precheck` at 20:57:25Z.
- The A/B offload runs `48645930698` and `48645976859` were created at 20:57:58Z
  and 20:58:13Z on that commit. The mutant check `48646022223` was created at
  20:58:28Z. No output was read before they ended.
- Input: sha256 `31e15940…`.
- Result: `bench/results/cbstream-ab-gha-48645930698-20261210.json`. Each runner
  entry holds `e2e_profile.py`'s output as printed by its log, plus a summary
  computed from it.

**Runners.** Both A/B runners were Intels: a Xeon 6975P-C (server on cpus `0,2`)
and a Xeon Platinum 8573C (server on `0-1`). Neither was an EPYC 7763, the model
that misses the per-shard target. The 7763 came up only for the mutant check.

**Results.** Medians of 6 runs per arm. "Fall" is base median − change median,
in server CPU per order.

| runner | cell | base CPU / order | change CPU / order | fall: base-first / change-first / pooled | voluntary switches / order | RTT p99 base → change |
|---|---|---|---|---|---|---|
| Xeon 6975P-C | 50,000 | 28.04 µs | 25.29 µs | 2.73 / 2.95 / 2.75 µs | 3.40 → 1.40 | 197 → 176 µs (6 of 6 pairs lower or equal) |
| Xeon 6975P-C | 25,000 | 29.33 µs | 24.78 µs | 4.69 / 4.41 / 4.55 µs | 3.40 → 1.37 | 127 → 115 µs |
| Xeon 8573C | 50,000 | 30.85 µs | 28.48 µs | 2.61 / 2.65 / 2.38 µs | 2.38 → 0.84 | 639 → 500 µs (5 of 6) |
| Xeon 8573C | 25,000 | 46.99 µs | 36.68 µs | 10.09 / 10.28 / 10.31 µs | 3.36 → 1.31 | 217 → 188 µs |

- Per pair, every 50,000 fall was positive: 2.62 to 3.01 µs on the 6975P-C and
  1.92 to 2.86 µs on the 8573C.
- The 25,000 falls were 3.66 to 4.85 µs and 9.64 to 10.66 µs.

**Where the time went** (one 50,000 run per arm per runner, the server's thread
groups):

- **Base:** 9 `grpcpp_sync_ser` handler threads used 1.1 to 1.2 CPUs. gRPC's 2
  `nexting_thread`s, its callback-queue threads, used 0.29 to 0.35.
- **Change:** no handler thread ran. The `nexting_thread`s carried the work, at
  1.25 to 1.40 CPUs.
- Over all 6 runs per arm at 50,000, the median run-queue wait of the server's
  threads went from 0.95 and 1.38 CPUs down to 0.02 and 0.03.

**Predictions.**

1. **Held on both runners.** The 50,000 fall was at least 2 µs in each order and
   pooled: 2.73, 2.95 and 2.75 µs; 2.61, 2.65 and 2.38 µs.
2. **Held.** Voluntary switches per order fell by 2.00 and 1.53, pooled.
3. **Held.** RTT p99 at 50,000: 197 → 176 µs and 639 → 500 µs.
4. **Held.** At 25,000 the fall was 4.55 and 10.31 µs, pooled.
5. **Held.** 0 errors in 48 runs, all 48 logs reproduced, achieved at least 99.22%.
6. **Held.** On the change, `test_submit_stream.py` gave 9 passed on all three
   runners. With the `MarkMethodCallback` call disabled (`if (false && ...)`, the
   mutant run on an EPYC 7763), `test_callback_streams_take_no_handler_thread_each`
   failed: 13 handler threads for 12 open streams.

6 of 6 held.

**Not predicted.** The base arm on the Xeon 8573C is main's sync path, pinned,
with the sleeping client. Its median RTT p99 at 50,000 was 639 µs. PR 98 had no
8573C runner. This is one runner, measured as the A/B's base, not as that
confirmation.

**Decision.**

- As written above, prediction 1 held on every runner. So `SubmitStream` now runs
  on the callback path by default on an unreplicated shard (commit `e443a47`, with
  a comment fix in `f84e701`). `--submit-stream sync` brings the handler threads
  back. A replicated shard stays sync.
- Not shown: the EPYC 7763. Whether this closes its per-shard miss (2.5 to 4.1 ms
  in PR 98, 3.9 of 4 cores busy) needs its own predicted run on that model.
