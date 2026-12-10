# Prediction: is the 50,000 orders/s tail the load generator's spin wait? (2026-12-10)

Written before any run of `scripts/e2e_profile.py`.

## Why

On a runner, one shard missed the quarter-1 target at 50,000 orders/s (stream
client, RTT p99 9.96 ms) and met it at 25,000 (590 µs). Echo had the same tail
(9.44 ms), so matching is not the cause (offload run `48606489503`,
`bench/predictions/2026-12-10-e2e-per-shard.md`, PR 95).

**The suspect is the client.** loadgen's `wait_until` sleeps until 100 µs
before each intended send, then spins. It sleeps only if more than 150 µs
remain.

- **At 50,000 orders/s:** each of the 8 symbol threads sends every 160 µs.
  After a send, less than 150 µs remains, so each thread never sleeps: it spins
  all the time. That is 8 spinning threads on a 4-vCPU runner. They compete
  with the 8 reader threads, gRPC's threads in both processes, and the server's
  handlers.
- **At 25,000:** the interval is 320 µs, and a thread spins only for the last
  part of it.

That would put the knee between 25,000 and 50,000, where it is, and would hit
echo just as hard.

## Change under test

`loadgen --wait spin|sleep`.

- `spin` is the default and is unchanged.
- `sleep` waits with `sleep_until` only: no CPU while waiting, at the cost of
  the kernel's wake-up delay.
- That delay shows in response time and `max_behind_schedule_ns`, not in RTT,
  which runs from the actual send.
- loadgen's threads are now named `lg-send-<i>` and `lg-read-<i>`.

## Run

`scripts/e2e_profile.py` on one Actions runner (offload), at the commit of this
file. One shard with 8 symbols, the input `gen-flow -n 600000 -k 8 -s 1`, stream
client, warmup 30,000.

**Cells:**

| wait        | server | rate (orders/s) | placement |
| ----------- | ------ | --------------- | --------- |
| spin, sleep | engine | 50,000          | unpinned  |
| spin, sleep | echo   | 50,000          | unpinned  |
| spin, sleep | engine | 25,000          | unpinned  |
| spin, sleep | engine | 50,000          | pinned    |

- Pinned means the server on cpu 0 and its hyperthread siblings, loadgen on the rest.
- 3 repeats per cell, 24 runs, in a seeded random order (seed 20261211). The order is recorded.

**Per run:**

- loadgen's JSON.
- Over a 6 s window starting 3 s in, for every thread of both processes, from
  `/proc/<pid>/task/*/schedstat`:
  - CPU used;
  - time runnable but waiting for a CPU (run-queue wait), in CPUs;
  - context switches.
- The machine's busy cores over the same window (`/proc/stat`).
- Whether the shard log replays byte for byte (engine cells).

**Then one `perf record -g` run** each of spin-engine-50,000 and
sleep-engine-50,000. Those are not scored.

"p99" is RTT p99. Medians are over the 3 repeats.

## Predictions

1. **spin-engine-50,000 starves the machine.**
   - The `lg-send` threads together use at least 2.0 CPUs.
   - The machine is at least 3.6 of 4 cores busy.
   - The server's run-queue wait is at least 30% of its CPU time.
2. **sleep-engine-50,000 frees it.**
   - The `lg-send` threads use at most 0.6 CPUs.
   - Every sleep repeat's p99 is below every spin repeat's p99 (all 9 pairs,
     so the order of runs cannot decide it).
   - The median p99 is at most a third of spin's.
3. **sleep-engine-50,000 meets the target:** achieved at least 98% of offered,
   and median p99 under 1 ms. Low confidence, about even.
4. **Echo still tracks the engine under sleep.** sleep-echo-50,000's median p99
   is within 30% of sleep-engine-50,000's.
5. **At 25,000:** the sleep median p99 is at or below the spin median p99.
6. **Pinning:**
   - spin-engine-50,000-pinned has a median p99 at least 2 times
     sleep-engine-50,000's (unpinned).
   - sleep-engine-50,000-pinned is within 0.5 to 2 times sleep-engine-50,000's.
7. **Every run:** 0 errors, and every engine run's log reproduces.

## What follows

- **If 2 and 3 hold:** PR 95's miss at 50,000 was the load generator's own wait,
  not the shard.
  - Next: `e2e --wait sleep`, then the ladder again.
  - The README says the per-shard target is met on a runner with the sleeping
    client: one machine, loopback.
- **If 2 holds and 3 does not:** the spin was part of it. The perf report of
  sleep-engine-50,000 places the rest: the sync gRPC stream path in the server
  (one blocking Read and Write per message per stream) or the client.
- **If 2 fails:** the spin is not the cause, and perf decides the next look.

## Outcome

**Provenance.**

- This file, loadgen's `--wait` and the profile script were committed in
  `e0bc918` and pushed to `claude/e2e-profile-precheck` at 18:22:49Z.
- Offload run `48615520425` was created at 18:22:58Z on that commit. No output
  was read before it ended.

**Run.**

- Machine: AMD EPYC 7763, 4 vCPU, uptime 3 min, load 1.52 before the first run.
  That is not the runner type of PR 95 (Xeon Platinum 8573C), so no number here
  is compared with PR 95's.
- Pinned split: server on cpus 0-1 (one core's two hyperthreads), loadgen on 2-3.
- Input: sha256 `31e15940…`, the same as PR 95's.
- Result: `bench/results/e2eprof-gha-48615520425-20261210.json`.

RTT p99, median of 3 (runs); CPU and run-queue wait in CPUs over the window:

| cell | RTT p99 | runs | machine busy | loadgen CPU | lg-send CPU | server CPU |
|---|---|---|---|---|---|---|
| spin-engine-50,000 | 31.5 ms | 29.4, 31.5, 33.6 | 3.99 | 2.63 | 2.12 to 2.18 | 1.34 |
| sleep-engine-50,000 | 6.55 ms | 5.51, 6.55, 7.60 | 3.95 | 2.06 | 1.22 to 1.23 | 1.84 |
| spin-echo-50,000 | 19.9 ms | 19.9, 19.9, 21.0 | 3.99 | 3.02 | | 0.94 |
| sleep-echo-50,000 | 2.36 ms | 2.23, 2.36, 3.41 | 3.84 | 2.33 | | 1.44 |
| spin-engine-25,000 | 1.64 ms | 1.64, 1.64, 1.84 | 3.69 | 2.09 | | 1.52 |
| sleep-engine-25,000 | 1.31 ms | 1.31, 1.31, 1.38 | 3.61 | 1.89 | | 1.62 |
| spin-engine-50,000-pinned | 15.7 ms | 15.7, 15.7, 16.3 | 3.96 | 2.00 | | 1.92 |
| sleep-engine-50,000-pinned | 4.19 ms | 3.93, 4.19, 8.91 | 3.97 | 1.98 | | 1.96 |

- Every run achieved 99.2% of offered.
- 0 errors in 24 runs, and the shard log reproduced in all 18 engine runs.

1. **Held.** spin-engine-50,000:
   - `lg-send` used 2.12 to 2.18 CPUs;
   - the machine was 3.99 of 4 cores busy;
   - the server's run-queue wait was 3.5 to 3.7 times its CPU time.
2. **Missed in part.**
   - The latency held: every sleep repeat (5.5 to 7.6 ms) is below every spin
     repeat (29.4 to 33.6 ms), all 9 pairs. The median is 0.21 of spin's.
   - The CPU did not: the sleeping senders still used 1.22 to 1.23 CPUs against
     the predicted 0.6 or less. The send itself is expensive: gRPC's sync
     `Write`, mostly in the kernel (perf below).
3. **Missed.** sleep-engine-50,000 p99 is 6.55 ms, not under 1 ms.
4. **Missed.** sleep-echo-50,000 is 2.36 ms, 0.36 of the engine's. Once the
   client stops spinning, the engine path costs more than gRPC alone does.
   - At sleep 50,000 the server used 1.84 CPUs with the engine and 1.44 with
     echo: about 37 µs and 29 µs of server CPU per order.
   - The machine was saturated in both, so 0.4 of a CPU more becomes run-queue
     wait for everyone.
   - Part of it is the market-data senders. With no subscriber at all, `md-send`
     threads woke about 14,000 to 15,000 times a second unpinned (86,000 to
     92,000 voluntary switches per 6 s window in the sleep engine cells) and
     about 19,000 pinned (114,525 to 116,253); 240 under echo. They used 0.140
     to 0.143 CPUs in the sleep-engine-50,000 runs, about 2.8 µs per order, of
     the 0.39 CPU more the engine server used than echo.
5. **Held.** At 25,000, sleep's 1.31 ms is below spin's 1.64 ms.
6. **Held.**
   - spin-engine-50,000-pinned's 15.7 ms is at least twice sleep-engine-50,000's
     6.55 ms.
   - sleep-engine-50,000-pinned is 0.64 of it, inside 0.5 to 2.
7. **Held.** 0 errors; 18 of 18 logs reproduced.

4 held, 1 in part, 2 missed.

**perf** (one run each, not scored; perf slowed them, p99 22 to 55 ms).

- The server's handler threads (`grpcpp_sync_ser`) spend most of their samples in
  the kernel: 22.7% of all samples at sleep 50,000, against 7.6% in libgrpc and
  3.2% in `exchange_server` itself. The top kernel symbols are
  `_raw_spin_unlock_irqrestore` and `finish_task_switch`: thread wake-ups and
  context switches.
- Under spin, each `lg-send` thread's largest symbol is in the vDSO, unresolved
  (`0x99a`); most likely the spin loop's clock read, which is inference.
- The spin perf run's CPU window is not usable: perf took longer to finish than
  loadgen did, so the second sample found loadgen gone (its CPU reads 0).

**Not predicted.** Spin at 25,000 misses the 1 ms target here (1.64 ms). On PR
95's runner type, with the ladder harness, it met it (590 µs). The CPU and the
harness both differ, so this does not say which caused it; the per-shard result
is not portable across runner types without measuring each.

**Decision.**

- The spin wait was a large part of the 50,000 tail on this runner: sleeping cut
  p99 to a fifth (31.5 to 6.55 ms).
- It is not the whole story. With the client sleeping, the 4 vCPUs are still
  saturated (3.95 of 4 busy). At 50,000 orders/s the sync gRPC path costs about
  37 µs of server CPU and 42 µs of client CPU per order (41.4 to 41.9 per run), about 3.9 CPUs together.
- The target cannot be shown with the client on the same 4-vCPU runner until
  that cost comes down.
- What comes next is the server's CPU per order, measured as CPU, not latency:
  - `SubmitStream` on the callback API instead of one sync thread per stream,
    the change that cut the fan-out's per-delivery CPU;
  - no `md-send` wake-ups when nothing subscribes.
- loadgen's default stays `spin` (the default is unchanged in this commit).
  `e2e` gets `--wait` next, so latency runs at these rates can use `sleep`.
