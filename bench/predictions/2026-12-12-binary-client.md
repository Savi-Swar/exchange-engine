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

## Outcome (2026-12-12)

**Runs.** Three dispatches at 298fd61, made after this file was pushed:
- 49017094821: Intel Xeon 6973P-C, split `0-1` / `2,3`.
- 49017108176: AMD EPYC 7763, split `0-1` / `2,3`.
- 49017121986: AMD EPYC 9V45, split `0-1` / `2,3`.

Each finished in full: rc 0, 36 rows, and the 16 binary tests passed on the
runner. None was replaced, and no other measured run was made. The result is
`bench/results/binclient-gha-49017094821-20261212.json`, and `check` reports
"scored blocks match".

**Scores.** 7 of 7 on every runner.

| | Xeon 6973P-C | EPYC 7763 | EPYC 9V45 |
|---|---|---|---|
| 1. client run-queue wait in P, ≤ 0.25× | 0.003 / 0.002 | 0.002 / 0.002 | 0.002 / 0.003 |
| 2. response p99 in P, ≤ 1.0× | 1.000 / 1.000 | 0.719 / 0.719 | 0.386 / 0.947 |
| 3. `shared` p99 < 1 ms in every P run | 70 µs, all 6 | 70 to 82 µs | 45 to 66 µs |
| 4. RTT p99 in P, ≤ bound | 0.850 / 0.850 (≤ 1.0) | 0.529 / 0.559 (contended, ≤ 0.8) | 0.207 / 0.781 (≤ 1.0) |
| 5. echo p99 < 1 ms, every run, both clients | 61 to 74 µs | 59 to 119 µs | 39 to 246 µs |
| 6. `shared` unpinned median ≥ pinned | 74 ≥ 70 µs | 131 ≥ 74 µs | 61 ≥ 49 µs |
| 7. every run sound | 36 of 36 | 36 of 36 | 36 of 36 |

Ratios are `shared` over `per-symbol`, given per first-arm group (base first /
change first).

**Guards.**
- Achieved over offered rate was 0.99226 to 0.9923 in every row of both arms.
- The response-time ratio stayed at 1.0× or below, so the lower RTT tail did not
  come from a sender falling behind.

**What the numbers say.**
- **`shared` removes the client's queueing and lowers the tail.**
  - The client's run-queue wait fell from 1.1 to 2.1 cores (per-symbol, P) to at
    most 0.009.
  - Its CPU per order fell from 13.7–23.6 µs to 9.0–15.5 µs.
  - On the 7763, RTT p99 in P fell from 131 to 147 µs to 70 to 82 µs.
- **On this EPYC 7763 runner the default per-symbol client also met the target in
  every P run** (131 to 147 µs). Its run-queue wait was inside the range of the
  binary-entry 7763 runner (49010355490):
  - binary-entry runner: 2.04 to 2.32 cores; runs at 139, 147, 156, 377, 524 and
    1,114 µs.
  - this runner: 2.04 to 2.10 cores, all runs at most 147 µs.
  - Server CPU per order was the same on both: 12.6 to 13.7 µs against 12.5 to
    12.9 µs.
  So the client's queueing roughly doubles the 7763's p99, but it does not
  explain the binary-entry run over 1 ms: the same client and the same queueing
  gave no slow run on another runner.
- **This file's "What follows" said a held 3 on the 7763 would mean the miss was
  harness contention.** That inference assumed the per-symbol client would
  reproduce the miss here, and it did not. 3 held, but the conclusion does not
  follow. Neither README claims harness contention, and the md_fanout thread
  check it would have needed does not apply.

**What follows.**
- **README:** a paragraph reporting the shared client's effect per model.
  - It states that on a second EPYC 7763 runner both clients met p99 under 1 ms
    in every 50,000/s run.
  - The binary-entry miss stays as recorded: one run in six on one runner.
- **The 7763's status at 50,000/s over binary order entry is mixed.**
  - Across two runners the per-symbol client was under 1 ms in 11 runs of 12.
    The shared client was under 1 ms in 6 of 6 on one runner.
  - Calling the target met on that model needs more runners. The next confirmation
    batch should draw several 7763s with the shared client, prediction first.
- **The Xeon 6975P-C tail is still unexplained.** There, binary p99 sat above
  gRPC's while p50 halved. No 6975P-C was drawn here: the 6973P-C had binary p99
  of 70 to 82 µs. It stays open.

## Note (2026-12-12, after the outcome)

The base arm's loadgen args above, `--mode binary` with no `--binary-client`,
selected `per-symbol` when these runs were made. `shared` is now the default, so
to reproduce the base arm, add `--binary-client per-symbol` to it. Every row of
the result records the client it ran (`loadgen.binary_client`), and the scorer's
soundness check requires the right one per arm.
