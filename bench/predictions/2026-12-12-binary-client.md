# Prediction: how much of the binary tail is the client (2026-12-12)

Written before any run of `loadgen --binary-client shared`.

## Why

- **The binary order-entry A/B** (`bench/predictions/2026-12-12-binary-entry.md`):
  - On the AMD EPYC 7763, binary RTT p99 at 50,000/s was under 1 ms in five runs
    of six, and 1,114 µs in the sixth.
  - The client's threads spent 2.0 to 2.3 cores waiting in the run queue. That is
    8 senders and 8 readers on the 2 vCPUs pinning leaves to the client.
- **The suspect:** the client and its wake-ups on the same runner. It was named
  there before the run, and the websocket fan-out results point the same way.
- **Pinning is not the variable:** server and client were already on disjoint
  physical cores. The per-model splits are in DESIGN.md section 17.1.

## Design (DESIGN.md section 17.1)

- **`loadgen --binary-client shared`:** the same connections, the same intended
  send times, and the same timestamp points as the default `per-symbol` client,
  driven by one sender and one poll() reader instead of 16 threads.
- **Tests:**
  - binary loadgen end to end with both clients and 1 and 3 server workers;
  - each symbol's events are identical under both clients;
  - `shared` is refused outside binary mode;
  - the scorer's guards.

## Run

- **Commit:** this file's.
- **Build:** Release, gRPC on, on a GitHub Actions `ubuntu-24.04` runner via offload.
- **Flow:** `gen-flow -n 600000 -k 8 -s 1`.
- **Command:**

  ```
  scripts/e2e_profile.py
    --cells sleep-engine-50000-pinned,sleep-engine-50000,sleep-echo-50000-pinned
    --repeat 6 --perf ''
    --base-args '--binary-port {BPORT}' --change-args '--binary-port {BPORT}'
    --base-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT}'
    --change-loadgen-args '--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared'
  ```

- **Arms:** both use binary order entry against the same server binary.
  - **base:** `per-symbol`, 16 client threads.
  - **change:** `shared`, 2 client threads.
- **Cells:**
  - **P:** pinned engine, the cell that missed.
  - **U:** the same cell unpinned.
  - **E:** pinned echo, the client-alone baseline.
- **Pairs:** 6 per cell, half base first, seeded order. That is 36 runs per runner.
- **Runners:** three dispatches, fixed now. Each is reported with its CPU model.
  - No further dispatch, with one exception: a runner that fails before its first
    run for infrastructure reasons (apt, checkout or build) is replaced once,
    and the replacement is disclosed.
- **Scoring:** `scripts/binclient_score.py`, pushed with this file.
  - A ratio is change over base, taken on medians.
  - It holds on a runner only if it holds in both first-arm groups.
- **Guards, on every row:**
  - achieved over offered rate;
  - client run-queue wait;
  - response time from the intended send;
  - `max_behind_schedule_ns`;
  - the loadgen mode and client actually used.
    A row whose client sent under 99% of the offered rate, or that ran the wrong
    client, is unsound, and prediction 7 fails.

## Predictions

On every runner:

1. **The client's run-queue wait in P is at most 0.25× under `shared`.** Two
   threads on two vCPUs should rarely queue.
2. **Response time p99 in P is at most 1.0× under `shared`.** A single sender
   does not buy a lower RTT tail by falling behind its schedule.
3. **`shared` meets the target:** RTT p99 under 1 ms in every P run (6 of 6), the
   EPYC 7763 included if it is drawn.
4. **RTT p99 in P falls on a contended runner.**
   - Contended means the `per-symbol` client's median run-queue wait in P is at
     least 1.5 cores. On a contended runner the bound is at most 0.8× under
     `shared`.
   - On other runners the bound is at most 1.0×.
5. **The client-alone baseline is under target:** RTT p99 under 1 ms in every E
   run with both clients (12 of 12).
6. **Pinning does not hurt:** `shared`'s median RTT p99 in U is at least its median
   in P.
7. **Every run is sound** (36 of 36):
   - 0 errors;
   - at least 99% of the offered rate;
   - the engine cells' logs replay;
   - the right mode and client.

Confidence:

- High on 1 and 7.
- Moderate on 2, 3, 4 and 5.
  - The binary-entry run's Xeon tail, with binary p99 above gRPC's while p50
    halved, was not explained, and fewer client threads will not fix a
    server-side wake-up.
  - On a 6975P-C the `per-symbol` client queued about 1 core, so that runner
    is held only to 1.0×.
- Low on 6. An unpinned client can spread over all four vCPUs.

## What follows

- **If 3 holds on the 7763:** the miss was harness contention.
  - The binary-entry README paragraph gets a line saying so, with this result.
  - The websocket README gets a line only where its client has the same pattern,
    many threads on the client's share of the runner. That is checked against
    md_fanout's thread layout before it is claimed.
- **If 1 holds and 3 misses:** the client's queueing is ruled out as the cause of
  the last run over 1 ms. The next suspect is the server's poll() wake-up, which
  is already unexplained on the Xeons.
