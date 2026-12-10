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
