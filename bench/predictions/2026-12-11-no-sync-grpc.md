# Prediction: every exchange_server method on the gRPC callback API (2026-12-11)

Written before any run of this change (branch `claude/no-sync-grpc`). The
diagnosis runs below were done first, on throwaway builds, and are evidence for
the change, not its test.

## Why

The UDP fan-out runs (`2026-12-10-udp-fanout.md`) showed p99 ≈ 88 ms in every
UDP cell. The cause was not UDP: about once every 1.1 s, one Submit took 90 to
99 ms. Every runner job below used offload on GitHub Actions `ubuntu-24.04`, the
Python SDK at 100 orders/s for 10 s, with no market-data subscriber.

| Offload run | CPU          | What it showed                                                                                                                                                                              |
| ----------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 48675340801 | Xeon 8370C   | 10 stalls with 1 or 100 UDP sockets, idle or busy machine; 0 when the client had a gRPC md stream open                                                                                      |
| 48676883445 | EPYC 9V74    | The C++ client's callback API stalls like its sync API: 10 per run                                                                                                                          |
| 48677148657 | EPYC 7763    | The Python SDK stalls (9 per run), with or without an `executions()` stream open; client-side GRPC_POLL_STRATEGY=poll and backup-poll 0 change nothing                                      |
| 48679541451 | Xeon 6975P-C | Head stalls 9 per run, with or without `--md-udp`, with `--submit-stream sync`, and at 500/s (still about once per 1.1 s); main 8113f1b (before 2026-12-09) gives 0                         |
| 48679701711 | EPYC 9V45    | PR 97's parent b816493 and its merge 6044836 both give 9 per run, 3 runs each                                                                                                               |
| 48680783548 | Xeon 8370C   | **PR 90's parent 44cc668: 0, 0. PR 90 (0c9a6a3, SubscribeMarketData on the callback API): 9, 9.** PR 88's parent 7c8dcc1 and PR 88: 9, 9. Server-side poll=poll and backup-poll 10 ms: 9, 9 |
| 48682253436 | Xeon 6975P-C | Head with Submit on the callback API: 0, 0, 0. Sync-server CQ_TIMEOUT_MSEC=10, MIN_POLLERS=4, NUM_CQS=1: 9 each run                                                                         |
| 48683593834 | EPYC 7763    | 3 replicas: 16, 14, 17 Submits over 20 ms (p99 36–40 ms). Submit on callback (blocking a callback thread): 0, 18, 0                                                                         |
| 48684798540 | Xeon 8573C   | 3 replicas, 4 reps: base 14–18; callback Submit 0, 0, 0, 16; callback Raft Step 0 ×4; both 0 ×4                                                                                             |

**The trigger:** since PR 90 the server has mixed sync methods with a callback
method.

**Hypothesis, not confirmed inside gRPC:** gRPC 1.51 runs the callback API on
"nexting" threads that call `Next` with a 1,000 ms deadline. With no callback
call active, the hand-off of the poller between those threads and the sync
server's threads leaves a sync reply waiting about 90 to 100 ms, about once per
deadline. The period fits; the mechanism is inferred.

## The change

- **Exchange service:** every method is on the callback API.
  - The base is `ExchangeCallbackBase`, with `SubscribeMarketData` still raw.
  - `SubmitStream` loses its sync handler and the `--submit-stream` flag.
  - A replicated shard's `Submit`/`SubmitStream` finishes from the Raft loop
    when the entry commits. `RaftHost::submit` takes a completion. The deadline
    is checked every loop pass (5 ms ticks).
  - `SubscribeExecutions` is a write reactor. Heartbeats come from one thread
    every 50 ms, to streams idle for 200 ms.
- **Raft:** `Step` is on the callback API.
- **Reflection:** the reflection plugin, a sync service, is gone. Nothing here
  used it.
- **Guard:** `serve()` refuses to start if any registered service has a sync
  method.
- **Tests:** `tools/tests/test_no_sync_methods.py`. On both kinds of shard, no
  SDK Submit at 100/s for 5 s with no subscriber may take over 20 ms. On Linux,
  no `grpcpp_sync_ser` thread may exist after every method has run.

## Run

- **Commit:** this file's, pushed before any run.
- **Base:** main `50f2a8c`. **Change:** this branch. Both are Release builds,
  gRPC on, built on the same runner.
- **Two offload runs**, each a full A/B on its own runner, reported per runner
  with its CPU model.
- **Stall and drop copy:** `scripts/submit_stall_probe.py --repeat 4 --seconds
10`.
  - Covers unreplicated and replicated shards, in `submit` mode (no subscriber)
    and `dropcopy` mode (one `executions()` stream; latency from Submit start
    to its Accepted on the drop copy).
  - Base and change alternate, and the first arm alternates by repeat.
- **CPU:** `scripts/e2e_profile.py --base-server <base> --cells
sleep-engine-50000-pinned,sleep-engine-25000-pinned --repeat 6 --perf ''`.
  - That is stream-mode loadgen, the path PR 99 measured.
  - The first arm is balanced.
  - **Server CPU per order:** total server CPU over the window ÷ the achieved
    rate. Reported per first arm and pooled.

## Predictions

On each runner:

1. **The stall is gone.**
   - Change: 0 Submits over 20 ms in every `submit` run, unreplicated and
     replicated.
   - Base: at least 5 over 20 ms in every unreplicated `submit` run and every
     replicated `submit` run.
2. **Drop copy.** Change: 0 Accepted deliveries over 20 ms in every `dropcopy`
   run, unreplicated and replicated, with 0 missing. Base: at least 1 over 20 ms
   in at least half of its `dropcopy` runs. Low confidence on the base: the drop
   copy was a sync stream, but whether an open sync stream changes the trigger
   was never measured.
3. **No CPU cost at 50,000 orders/s (pinned).** The change's server CPU per order
   is within 1.0 µs of the base's (change − base ≤ +1.0 µs) in base-first pairs,
   change-first pairs and pooled. The heartbeat thread's 20 wake-ups a second and
   one `std::function` per order are below that. PR 99's gain was 1.5 to 3 µs, so
   +1.0 µs would keep most of it.
4. **The same at 25,000 orders/s (pinned):** change − base ≤ +1.0 µs, pooled.
5. **RTT:** at 50,000/s the change's RTT p99 median is at most 1.10 × the
   base's, pooled.
6. **Correctness:** every e2e run has 0 errors, every log reproduces, and
   achieved is at least 98%.

Confidence: high on 1 (the throwaway builds gave 0 in every callback run), moderate
on 3 to 5, low on the base half of 2.

## What follows

- **If 1 and 3 hold on both runners:** the PR merges. Then the UDP fan-out gets
  an addendum: its first three runs are on record as flawed by this stall, and
  it reruns on the fixed main.
- **If 3 misses:** the cost is reported, and the heartbeat and completion paths
  are profiled before merging.
- **The binary order-entry path stays the planned next step** after the fan-out.

## Outcome (2026-12-11)

Runs at `19cec20`, base main `50f2a8c`, both built on each runner. Result:
`bench/results/nosync-ab-gha-48687228662-20261211.json` (each runner's probe and
profile output, plus per-runner summaries). Correction to the text above, which
is left as written before the runs: it calls the stall's first commit `0c9a6a3`
PR 90; it is PR 84 (#90 is a readme-check change). The commit and the bisect
verdicts are unchanged.

| Offload run | CPU                     |
| ----------- | ----------------------- |
| 48687228662 | AMD EPYC 9V45           |
| 48687279050 | Intel Xeon 6975P-C      |

**6 of 6 held on both runners.**

1. **Held.** Change: 0 Submits over 20 ms in all 16 change runs on each runner
   (4 repeats × 2 shard kinds × 2 modes; 32 in all).
   **Worst case:** one Submit of 11.0 ms, on the Xeon (replicated shard,
   `dropcopy` mode, repeat 2), under the 20 ms bar. That run's p99 was 1.3 ms.
   Every other change run's slowest Submit was under 4 ms (3.9 ms at most on
   both runners). Base: 9 in every unreplicated run on
   both runners; 12 to 17 in every replicated run. Base p99 on replicated shards
   31 to 43 ms; change 0.8 to 1.4 ms.
2. **Held**, base half included. Change: 0 drop-copy deliveries over 20 ms and 0
   missing in every `dropcopy` run. Base: every `dropcopy` run had 9 (one shard)
   or 13 to 15 (replicated) deliveries over 20 ms, the same count as its Submits:
   an open sync drop-copy stream does not stop the stall, and each stalled Submit
   delays its drop copy by the same amount. Change drop-copy p99: 0.4 to 1.0 ms
   (EPYC), 1.0 to 1.3 ms (Xeon).
3. **Held.** Change − base server CPU per order at 50,000/s (pooled median of 6
   pairs): EPYC −0.06 µs (base first −0.12, change first −0.00), Xeon −0.01 µs
   (base first +0.27, change first −0.01). Per pair −0.44 to +0.33 µs. PR 99's
   1.5 to 3 µs gain is untouched: both arms carry it.
4. **Held.** At 25,000/s pooled: EPYC −0.20 µs, Xeon −0.06 µs.
5. **Held.** RTT p99 median at 50,000/s: EPYC 606 → 623 µs (1.027×), Xeon
   164 → 156 µs (0.95×).
6. **Held.** 0 errors, 24 of 24 logs reproduced per runner, achieved ≥ 99.22%.

**Bisect, each step's verdict** (Python SDK, 100/s, no subscriber; Submits over
20 ms per run):

| Step                                   | Commit    | Verdict    |
| -------------------------------------- | --------- | ---------- |
| main before 2026-12-09                 | `8113f1b` | good: 0    |
| PR 84's parent                         | `44cc668` | good: 0, 0 |
| PR 84 (md on the callback API)         | `0c9a6a3` | bad: 9, 9  |
| PR 88's parent (PR 87)                 | `7c8dcc1` | bad: 9, 9  |
| PR 88 (own accept loop)                | `cc0bbbd` | bad: 9, 9  |
| PR 97's parent (PR 96)                 | `b816493` | bad: 9 ×3  |
| PR 97 (md reader idles)                | `6044836` | bad: 9 ×3  |
| head with sync-server knobs (CQ_TIMEOUT_MSEC=10, MIN_POLLERS=4, NUM_CQS=1; server poll=poll, backup-poll 10 ms) | head | bad: 9 each |

PR 84's parent and PR 84 differ in the stall, so the plain git bisect control
asked for as a fallback was not needed. PR 84 is the first commit that registers
a callback method beside sync ones.

**Mechanism:** still the hypothesis stated above (poller hand-off between gRPC's
callback "nexting" threads, 1,000 ms `Next` deadline, and the sync server's
threads). Not confirmed inside gRPC: open question. What is confirmed is the
trigger (mixed sync and callback methods) and the cure (no sync method).

**Not measured:**
- A market-data subscriber together with orders on the change (order handling
  now shares gRPC's callback threads with the md streams).
- CPU and latency at 50,000/s with a drop-copy stream open: `pump()` now starts
  the stream's write on the order path, under the engine lock, and the probe's
  drop-copy runs were at 100/s only.
- gRPC versions other than Ubuntu 24.04's 1.51.

**Tests added after the verifier's mutants** (87ceb8d): two hand mutants
survived the suite, so `tools/tests/test_replication.py` gained
`test_a_minority_leader_times_out_a_submit_and_still_stops` (the Raft loop's
deadline completion: a minority leader answers DEADLINE_EXCEEDED "not committed
before deadline" after the 5 s budget, and a Submit pending at SIGTERM is
answered and the leader exits) and
`test_an_installed_image_ends_drop_copy_streams_with_the_dropped_flag` (the last
drop-copy batch after an image install has flags=1, then the stream ends).
The verifier also found that the stall test alone caught one mutant (Info made
sync) weakly: 1 Submit at 40 ms unreplicated, none replicated; the Linux thread
test and the startup guard are the real guards against a sync method.
