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

## Outcome (2026-12-12)

**Runs.** Three dispatches at d2c6b43, made after this file was pushed:
49010323364 and 49010339980 (Intel Xeon 6975P-C) and 49010355490 (AMD EPYC 7763).
- Each finished in full: rc 0, 24 rows, and all 12 binary-entry tests passed on
  the runner.
- None was replaced.
- **Disclosure:** one smoke run, 49008071109, was made before them at the same
  commit. It used `--cells sleep-echo-50000 --repeat 2 --window 1`, an echo cell
  this file does not score, on an Intel Xeon Platinum 8573C. Its purpose was to
  check that the new per-arm loadgen flags reach loadgen, because e2e_profile.py
  reads Linux `/proc` and cannot run on the Mac. It confirmed binary mode and
  port in the change arm, stream mode in the base arm, and 0 errors. Its
  timings were not used.
- **Result:** `bench/results/binentry-gha-49010323364-20261212.json`, built by
  `scripts/binentry_score.py build` from the three logs. `check` reports
  "scored blocks match".

**Scores.** Xeon 49010323364: 5 of 6. Xeon 49010339980: 5 of 6. EPYC 7763
49010355490: 4 of 6.

| | Xeon 6975P-C (2 runners) | EPYC 7763 |
|---|---|---|
| 1. server CPU/order, 50k, ≤ 0.5× | **held**: 0.268 to 0.276 | **held**: 0.356 / 0.373 |
| 2. same at 25k | **held**: 0.300 to 0.313 | **held**: 0.237 / 0.259 |
| 3. RTT p99, 50k, ≤ 0.5× | **missed**: 1.478 to 1.619 | **held**: 0.169 / 0.074 |
| 4. binary p99 < 1 ms every 50k run | **held**: 229 to 328 µs | **missed**: 5 of 6 (1,114 µs in one) |
| 5. loadgen CPU/order, 50k, ≤ 0.5× | **held**: 0.384 to 0.392 | **missed**: 0.588 / 0.610 |
| 6. every run sound | **held** | **held** |

Ratios are change over base, given per first-arm group. Microseconds are per
run.

**What the numbers say.**
- **Server CPU per order at 50,000/s:**
  - Xeons: gRPC 25.1 to 25.7 µs, binary 6.6 to 7.2 µs.
  - 7763: gRPC 35.9 to 36.2 µs, binary 12.6 to 13.7 µs.
  - 1 and 2 held by a wide margin.
- **On the 7763, binary moved the tail by an order of magnitude:**
  - RTT p99 at 50,000/s was 139, 148, 156, 377, 524 and 1,114 µs, against
    1,966 to 2,228 µs over gRPC.
  - Machine busy cores were 1.8 to 1.9, against 3.8 to 3.9.
  - The 1,114 µs run (pair 3, base first) had a p99.9 of 3,539 µs, and so did
    the 377 µs run.
  - So 4 missed by one run of six.
- **On the Xeons, prediction 3 missed in the other direction:** binary's p99 was
  229 to 328 µs, against 148 to 205 µs over gRPC.
  - Binary's p50 was half gRPC's: 33 to 37 µs, against 70 to 74 µs.
  - Binary's p99.9 was 344 to 475 µs, against 885 to 2,490 µs.
  - So binary moved the whole distribution down except for a band near p99.
  - Not measured, so a hypothesis: the binary server thread sleeps in poll()
    between batches, at 0.33 of a core, and pays a wake-up on most requests.
    gRPC's two callback threads run at 1.25 cores and are seldom asleep.
- **Prediction 5 missed on the 7763:** the client's CPU per order fell only to
  0.59 to 0.61×.
  - The loadgen threads spent 2.0 to 2.3 cores waiting in the run queue during
    binary runs (6.5 over gRPC). Its 8 senders and 8 readers share the 2 vCPUs
    the pinning leaves to it.
  - This is the "next suspect" this file named for a miss on 4: the client
    shares the runner and waits for a core.

**What follows.**
- **README:** the 7763 target stays **missed**, now by one run in six over
  binary order entry, with gRPC's figures beside it. The Xeons' higher binary
  p99 is stated as measured.
- **Next measurement:** client wake-ups on the 4-vCPU runner. Fewer loadgen
  threads in binary mode (one thread per connection, or one poll() reader for
  all connections) would show whether the 7763's last run is the client's.
  It gets its own prediction.
- **Then:** the replicated binary path, as planned.

## Note (2026-12-12, after the binary client A/B)

The binary arm here ran `loadgen --mode binary` with the per-symbol client, a
sender and a reader thread per symbol, which was then the only binary client.
From 2026-12-12 loadgen's default binary client is `shared`
(`bench/predictions/2026-12-12-binary-client.md`). To reproduce these runs, add
`--binary-client per-symbol` to the change arm's loadgen args.
