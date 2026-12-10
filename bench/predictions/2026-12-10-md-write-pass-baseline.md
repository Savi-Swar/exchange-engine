# Prediction: is the write pass waiting for cores, or working? (2026-12-10)

Written before any run that records write-pass CPU time.

## Question

The client × rate trace (PR 91, offload `48548253102`, Xeon 6975P-C, 4 vCPU) found
the write pass the largest stage at 100 orders/s with the cq client: 1.66 to 2.10 ms
of a 3.40 to 3.50 ms last receipt. The cheaper client shortened that pass by 41 to
47% against the callback client at both rates. So much of the pass was the server
waiting for cores the client used, not server work.

Control asked to separate the two before any write-pass change, in one job:

- pin the server and the client to disjoint CPUs (server 0-1, client 2-3);
- record the server's CPU per write pass, not only wall time.

If the pinned pass drops toward its CPU time, the remaining gap is the rig, and a
server change should be judged on CPU per write. If it doesn't, the pass has a
server target.

## What is measured

- `src/server/md_publisher.h` now records, when tracing, each sender thread's CPU
  time over its write pass (`CLOCK_THREAD_CPUTIME_ID`; column `cpu_pass_ns`).
- `scripts/md_trace_report.py` reports, per order:
  - `pass_wall`: the own pass of the sender whose pass ended last;
  - `pass_cpu`: that sender's CPU over the pass;
  - `pass_cpu_all`: every sender's pass CPU, summed.
- `pass_wall - pass_cpu` is the time that sender's thread was runnable or blocked
  without running.
- **Not seen by `pass_cpu`:** work gRPC does for those writes on its own threads,
  such as the event engine or the completion thread. `md_trace_profile.sh` also
  records the server process's total CPU over each md_fanout run (`server_cpu_s`,
  /proc utime plus stime, subscription setup included) as context.
- **Run:** `CONFIGS=pinned scripts/md_trace_profile.sh`.
  - 1,000 subscribers, 100 orders/s, 20 s, 3 repeats, one runner.
  - Four configurations: cq100, cq100p, cb100, cb100p. "p" means the server is
    on cpus 0-1 and md_fanout on 2-3; cq is `--client cq --cq-threads 1`.
  - The order is reversed on even repeats.
- Values are per-order medians (the report's p50), taken across repeats unless a
  prediction says otherwise.

## Reasoning

- **Server CPU per delivery.** The PR 89 A/B measured 4.3 to 4.4 µs at 100/s beside
  the cq client, for the whole process. The sender threads' StartWrite calls are
  part of it; the order path, gRPC's threads and heartbeats are the rest. With 500
  streams per sender and perhaps 1 to 2 µs of sender-thread CPU per StartWrite, a
  pass costs that thread about 0.5 to 1.0 ms of CPU.
- **Waiting in the shared configuration.** The pass wall at cq100 is about 2 ms, so
  about half of it is waiting. The callback client takes more of the cores, so
  cb100's pass waits longer, but its CPU should be about the same.
- **Pinning.** It gives the server 2 cores for 2 sender threads plus gRPC's threads
  and the order path. PR 85 pinned the callback client at 10/s, and the write pass
  got longer (5.4 to 5.9 ms against 4.7 to 4.9 ms unpinned). The server's own
  threads may compete as much as the client did.

## Predictions

1. **Pass CPU is the server's cost, about the same in every configuration.** cq100
   `pass_cpu` is between 0.4 and 1.2 ms. cb100, cq100p and cb100p are each within
   25% of cq100's, comparing medians over repeats.
2. **Unpinned, the pass mostly waits.** cq100 `pass_wall / pass_cpu` is at least 1.5
   in every repeat, and cb100's is larger than cq100's in at least 2 of 3 repeats.
3. **Pinning does not bring the pass down to its CPU.** cq100p
   `pass_wall / pass_cpu` stays at least 1.3 in at least 2 of 3 repeats: the
   server's own threads compete on 2 cores.
4. **Pinning helps the callback client more than the cq client.** cb100p
   `pass_wall` is at least 20% below cb100's, comparing medians. cq100p's is within
   25% of cq100's.
5. **The last receipt does not improve with pinning for the cq client.** cq100p
   `last` is within 20% of cq100's, comparing medians.

## What decides the next step

This is control's rule, with the thresholds fixed now.

- **If cq100p `pass_wall` is at most 1.3 × its `pass_cpu`** (the median of the
  per-repeat ratios), pinning removed the waiting and the rest is the rig. The
  next write-pass change is judged on CPU per write (`pass_cpu / writes_started`),
  measured pinned, not on wall time on a shared runner.
- **Otherwise** the pass waits on something besides the benchmark client: gRPC's
  threads on the server's cores, or locks. That waiting is the server target, and
  the change's prediction names which.

Prediction 3 says I expect the second.

## Outcome

(filled in after the run)
