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

The run was offload `48551364404` at `8f59c8c`, on an Intel Xeon 6975P-C with 4 vCPU. The prediction was committed at 12:58:29Z and pushed (to `claude/md-pass-cpu-precheck`) at 12:59:21Z; the run was created at 12:59:30Z. All 12 runs were complete, with 0 unmatched and 500 writes started per pass. The result is in `bench/results/mdtrace-pinned-gha-48551364404-20261210.json`.

Per-order medians, in ms, for repeats 1, 2 and 3:

| | pass_wall | pass_cpu | wall/cpu | CPU per write (µs) | client | last | server CPU (s) |
|---|---|---|---|---|---|---|---|
| cq100 | 2.08, 2.26, 1.90 | 1.46, 1.58, 1.27 | 1.42, 1.43, 1.50 | 2.9, 3.2, 2.5 | 0.72, 0.60, 0.69 | 3.60, 3.54, 3.55 | 13.0, 13.2, 12.5 |
| cq100p | 2.62, 2.32, 1.82 | 1.57, 1.30, 0.96 | 1.66, 1.78, 1.90 | 3.1, 2.6, 1.9 | 0.46, 0.55, 0.67 | 4.03, 3.84, 3.76 | 12.3, 11.5, 10.9 |
| cb100 | 3.65, 3.38, 3.21 | 2.81, 2.56, 2.41 | 1.30, 1.32, 1.33 | 5.6, 5.1, 4.8 | 0.55, 0.59, 0.61 | 4.73, 4.55, 4.41 | 17.2, 16.4, 15.5 |
| cb100p | 4.19, 4.32, 3.67 | 3.02, 3.03, 2.39 | 1.39, 1.43, 1.54 | 6.0, 6.1, 4.8 | 0.10, 0.12, 0.24 | 4.81, 4.92, 4.47 | 19.0, 18.6, 16.7 |

2 of 5 held.

1. **Missed.**
   - cq100's pass CPU was 1.27 to 1.58 ms (median 1.46), above the predicted 0.4 to 1.2.
   - It was also not the same across configurations. cb100's was 75% higher (median 2.56 ms) and cb100p's 106% higher, with the same 500 writes per pass.
   - The sender thread's own CPU per stream written was 2.5 to 3.2 µs beside the cq client and 4.8 to 5.6 µs beside the callback client. That is everything the pass does for a stream (the ring take under `ring_mu_`, the ByteBuffer, StartWrite and any transport work done inline), not the StartWrite call alone.
2. **Missed.**
   - cq100's wall/cpu was 1.42, 1.43 and 1.50: at least 1.5 in only 1 of 3.
   - cb100's was lower than cq100's in all 3, not higher.
   - Unpinned, about 70% of the pass is the sender thread on a CPU.
3. **Held.** cq100p's wall/cpu was 1.66, 1.78 and 1.90.
4. **Missed.**
   - Pinning made the callback client's pass longer, 4.19 against 3.38 ms (medians), not 20% shorter.
   - cq100p was within 25% of cq100 (2.32 against 2.08 ms).
5. **Held.** cq100p's last receipt was 3.84 against 3.55 ms, 8% higher.

**What this says.**

- The write pass is mostly the server's own work, not waiting for the client. Unpinned, the sender thread is on a CPU for about 70% of it, and that CPU is 2.5 to 3.2 µs per stream written with the cq client. This corrects the reading in this file's Question, and in PR 91's first draft, that the pass was mostly waiting for the client.
- The client still matters, through the server's CPU time, not through waiting. The same sender loop with the same 500 writes costs about 75% more thread CPU beside the callback client.
  - One explanation is hyperthreading: a 4-vCPU runner is 2 physical cores, and a thread's CPU clock runs on while it shares a core with a busy sibling.
  - The other is that the callback client makes each StartWrite do more work, for example more of them reaching the socket at once.
  - This run cannot tell them apart. It did not record which logical CPUs are siblings, so "server 0-1, client 2-3" may have left each server thread sharing a physical core with the client.
- **Decision, by the rule above.** cq100p's wall/cpu has a median of 1.78, above 1.3, so pinning did not remove the waiting, and the pass has a server target.
  - The pinned waiting is the server's own threads, 2 senders plus gRPC's, on 2 logical CPUs.
  - The larger target is the CPU itself, about 3 µs per write.
  - Because of the unknown sibling layout, the addendum below pins by physical core before any change.

## Addendum: pinned by physical core (written before its run)

The arm above pinned logical CPUs 0-1 and 2-3 without knowing which are hyperthread siblings. This arm reads `/sys/devices/system/cpu/cpu0/topology/thread_siblings_list`. It puts the server on cpu 0's physical core (both of its threads) and md_fanout on the other logical CPUs.

- **Run:** `CONFIGS=corepinned scripts/md_trace_profile.sh`, at 1,000 subscribers, 100 orders/s, 20 s, 3 repeats, with the order reversed on even repeats.
  - Four configurations: cq100, cq100c, cb100, cb100c, where "c" means pinned by core.
  - Every run records each logical CPU's sibling list.
- **A1. The client-dependence of the server's CPU is mostly the shared core.** cb100c's `pass_cpu` is within 30% of cq100c's (medians over repeats), against 75% apart unshared.
- **A2. Off the client's core, a write costs the server less CPU.** cq100c's `pass_cpu / writes_started` is at least 15% below cq100's (medians).
- **A3. The server's own threads still wait for each other on one core.** cq100c's wall/cpu is at least 1.3 in at least 2 of 3 repeats.
- **Decision.**
  - If A1 holds, per-write CPU is measured core-pinned from now on, and the change targets it.
  - If A1 fails, the callback client really does make each write cost more. That becomes a question about the transport, not the rig, and the change's prediction says which.
  - In both cases the next change is a write-pass change, judged on CPU per write measured core-pinned.

### Addendum outcome

The run was offload `48553597656` at `fb844b0`, on the same CPU model. The addendum was committed at 13:11:05Z and pushed to `claude/md-pass-cpu-precheck` at 13:11:47Z; the run was created at 13:11:55Z. All 12 runs were complete, with 0 unmatched and 500 writes per pass. The result is in `bench/results/mdtrace-corepinned-gha-48553597656-20261210.json`.

The sibling lists are cpus 0 and 2 on one physical core, and 1 and 3 on the other. So the first arm's "server 0-1, client 2-3" very likely put each server thread on a core it shared with a client thread, if that runner had the same layout. It was not recorded there.

Per-order medians, in ms, for repeats 1, 2 and 3:

| | pass_wall | pass_cpu | wall/cpu | CPU per write (µs) | last | server CPU (s) |
|---|---|---|---|---|---|---|
| cq100 | 1.70, 1.75, 2.04 | 1.25, 1.21, 1.41 | 1.36, 1.44, 1.45 | 2.5, 2.4, 2.8 | 3.75, 3.65, 3.58 | 12.6, 12.4, 12.7 |
| cq100c | 1.62, 1.50, 2.66 | 1.06, 0.91, 1.71 | 1.52, 1.65, 1.56 | 2.1, 1.8, 3.4 | 3.56, 3.60, 4.00 | 9.9, 9.4, 11.3 |
| cb100 | 3.43, 3.38, 3.70 | 2.60, 2.50, 2.85 | 1.32, 1.35, 1.30 | 5.2, 5.0, 5.7 | 4.63, 4.70, 5.09 | 16.2, 16.1, 17.2 |
| cb100c | 1.95, 2.84, 2.86 | 1.33, 2.35, 1.99 | 1.46, 1.21, 1.43 | 2.7, 4.7, 4.0 | 3.40, 3.67, 3.96 | 10.1, 13.0, 12.2 |

- **A1 missed.**
  - Pinned by core, cb100c's pass CPU was 1.88 times cq100c's (medians 1.99 against 1.06 ms), against 2.08 times unpinned in this run.
  - The per-repeat ratios were 1.26, 2.59 and 1.17, two of them inside the predicted 30%, against 2.02 to 2.08 unpinned in the same run. So three repeats do not settle whether sharing a core explains the difference. The 5-repeat arm of the next change re-tests it.
- **A2 held on the median, not robust (repeat 3 reversed).**
  - cq100c's CPU per write was 2.1 µs against cq100's 2.5 µs (medians), 15.3% lower.
  - Repeat 3 went the other way: 3.4 against 2.8 µs.
  - Three repeats are too few to judge a change of about 15% in CPU per write: the repeat-to-repeat spread here is as large as the effect. The change's arm runs at least 5 repeats per configuration.
- **A3 held.** cq100c's wall/cpu was 1.52, 1.65 and 1.56. With the server's two senders and gRPC's threads on one physical core, about a third of the pass is still waiting.
- Not predicted: pinning by core shortened the callback client's last receipt, 3.67 against 4.70 ms (medians). For the cq client it was 3.60 against 3.65 ms.

**Decision.** A1 failed on the medians, so by the rule above the callback client makes each write cost the server more, and that is a transport question, not the rig. Given the per-repeat split above, that reading is not robust. Either way, the next change is to the write pass, judged on CPU per write measured core-pinned.

Each stream written in a pass costs about 2 µs of sender-thread CPU with the cq client and 4 to 5 µs with the callback client. Which part of that is the call itself and which is socket work done inline is not measured here. The change's prediction starts with a profile of the sender thread that separates them.
