# Prediction: binary order entry against gRPC SubmitStream (2026-12-12)

Written before any measured run of `exchange_server --binary-port`.

## Why

- **The quarter-1 target:** one shard, end to end, p99 under 1 ms at 50,000 orders/s.
  - It is met on the AMD EPYC 9V74 and the Intel Xeon 6975P-C.
  - It is missed on the AMD EPYC 7763: median RTT p99 of 2,490 to 4,063 µs on three
    runners, with 3.9 of 4 cores busy (`bench/predictions/2026-12-10-confirm-50k.md`).
- **On the 7763 the cost is the transport, not the engine.** perf split the server's
  CPU per order as 18.5 µs kernel, 13.7 µs gRPC and protobuf, and 2.1 µs ours
  (`bench/predictions/2026-12-10-server-cpu-7763.md`).
- **The fix tried here:** a length-prefixed binary protocol over plain TCP beside gRPC,
  as venues run one beside FIX.

## Design (DESIGN.md section 17)

- **Wire:** 64-byte requests (the engine's `Message`). Responses carry 48-byte Events,
  the event log's own bytes. Requests may be pipelined; each gets one response, in order.
- **Server:** an acceptor plus K poll() workers. Each worker does one recv per
  connection per pass and applies the whole batch under one hold of the engine
  mutex, through the same `apply_locked` as gRPC (log, feed, drop copy). It stops
  reading a connection while more than 1 MiB of responses is unsent. A malformed
  frame closes the connection.
- **Client:** `loadgen --mode binary`, one connection per symbol worker, with a sender
  thread and a reader thread, as in stream mode.
- **Tests:**
  - **C++ codec:** layouts, round trips, every prefix needs more, and refused frames.
  - **Python, against a real shard:**
    - the same events as SubmitStream for a script of every message kind and outcome;
    - the response bytes equal `events.bin`;
    - one byte per send;
    - a malformed frame closes only its connection;
    - a client pipelining 200,000 requests without reading does not block another;
    - echo mode;
    - refused flags;
    - loadgen binary mode with 1 and 3 worker threads.
- **Hand mutants (local), 3 of 3 killed:** no backpressure; malformed frames
  ignored; one frame handled per read (7 tests failed).

## Run

- **Commit:** this file's.
- **Build:** Release, gRPC on, on a GitHub Actions `ubuntu-24.04` runner via offload.
- **Flow:** `gen-flow -n 600000 -k 8 -s 1`, so one shard has 8 symbols.
- **Command:**

  ```
  scripts/e2e_profile.py --cells sleep-engine-50000-pinned,sleep-engine-25000-pinned
    --repeat 6 --perf ''
    --base-args '--binary-port {BPORT}' --change-args '--binary-port {BPORT}'
    --change-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT}'
  ```

- **Arms:** both run the same server binary with both listeners open.
  - **base:** loadgen in stream mode (gRPC SubmitStream on the callback API, what the
    50k results used).
  - **change:** loadgen in binary mode.
- **Pairs:** 6 base/change pairs per cell. The first arm is balanced (3 base-first and
  3 change-first per cell), and the order is seeded and recorded.
- **Pinning:** the server is on cpu 0 and its sibling; the sleeping loadgen is on the
  other vCPUs. There is no market-data subscriber.
- **Runners:** three dispatches, fixed now, whatever CPU model each draws. Each runner
  is reported on its own, with its model.
  - No further dispatch, with one exception: a runner that fails before its first run
    for infrastructure reasons (apt, checkout or build) is replaced once, and the
    replacement is disclosed.
- **Scoring:** `scripts/binentry_score.py`, pushed with this file.
  - A ratio is change over base, taken on the medians.
  - It holds on a runner only if it holds in both first-arm groups.

## Predictions

On every runner:

1. **Server CPU per order at 50,000/s is at most 0.5× gRPC's.** That is the server's
   total thread CPU over the window divided by the achieved rate. The gRPC and
   protobuf share (13.7 of 34.6 µs on the 7763) goes, and the kernel share shrinks to
   one recv and one send per order.
2. **The same at 25,000/s:** at most 0.5×.
3. **RTT p99 at 50,000/s is at most 0.5× gRPC's.**
4. **Binary meets the target:** RTT p99 under 1 ms in every 50,000/s binary run
   (6 of 6), on every runner, the 7763 included if it is drawn.
5. **The client's CPU per order at 50,000/s is at most 0.5× gRPC's.**
6. **Every run is sound:**
   - 0 errors;
   - at least 99% of the offered rate;
   - the shard log replays to the same events.

Confidence:

- High on 1, 2 and 6.
- Moderate on 3, 4 and 5. At 6,250 orders/s per connection there is little natural
  batching, so the tail is bounded by poll() wake-ups and the scheduler. If the drawn
  runners are fast, the gRPC base may already be near binary's p99.

Recorded, not scored:

- RTT p50 and response-time p99;
- machine busy cores;
- the server's per-thread CPU (`bin-work-0` against gRPC's callback threads).

## What follows

- **If 4 holds:** the README states the target as met on every runner over binary
  order entry, per model, with gRPC beside it.
- **If 1 holds and 4 misses:** the server's CPU was not the whole tail on that model.
  The next suspect is the client and its wake-ups on the same runner.
- **Next on the roadmap either way:** a replicated binary path (a commit wait off the
  worker thread, a deadline and a leader redirect).
