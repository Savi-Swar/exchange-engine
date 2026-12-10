# Expectation: where a StartWrite's sender-thread CPU goes (2026-12-10)

Written before the profile runs. This is a diagnostic: no server change follows
from it directly. It decides what the write-pass change targets, and that change
gets its own prediction.

## Question

At 1,000 subscribers and 100 orders/s, pinned by physical core (offload
`48553597656`), a StartWrite costs the sender thread about 2 µs of CPU beside
the cq client and 4 to 5 µs beside the callback client. Which part of that is:

- the call's own work in user space (gRPC's callback path, our code, allocation);
- socket work done inline on the sender thread (sendmsg and the kernel's TCP
  path, counted as the thread's system time);
- locks and wakeups (futex)?

Why does that cost depend on the client?

## Run

`scripts/md_write_profile.sh BUILD OUT.json 30 3`:

- the server on cpu 0's physical core, md_fanout on the other;
- `--client cq --cq-threads 1` and `--client callback`, alternating;
- 3 repeats.

Per run, the sender threads are named `md-send-<i>`. The run takes:

- 8 s of `perf record` (self time by library and symbol);
- then 8 s of `perf trace -s` (syscalls by name);
- both on those threads only;
- per window, the threads' CPU and context switches from /proc and the writes
  started (from the server trace CSV).

If perf is not usable on the runner, `strace -c` on the same threads counts
syscalls by name, with these limits:

- It cannot attribute user-space CPU at all. gRPC framing, allocation and our
  code are invisible to it.
- Its timings are inflated by ptrace stops, so only the counts per write are
  usable, not where the time went.
- It slows the threads it traces, so the writes counted in its window are fewer
  than without it. Per-write ratios still hold.
- A syscall count tells whether writes reach the socket inline (one sendmsg or
  writev per StartWrite) or are batched. It cannot say what a call costs.

## Expectations

1. The kernel (sendmsg/writev and TCP) is at least 40% of the sender threads'
   self time beside the callback client, and less beside the cq client.
2. Beside the callback client, sendmsg-family calls per write are at least 0.8:
   nearly every StartWrite flushes inline, because the client keeps every
   stream's window open and the transport idle. Beside the cq client there are
   fewer: its single reader leaves streams with data queued, and a write joins
   a pending flush.
3. futex calls per write are under 0.1 for both. Locks are not the per-write cost.

If 2 holds, the client dependence is inline flushing. The change to try first
is then the one that makes fewer flushes per update: coalescing several streams'
writes or several updates per write, or handing writes to gRPC's own threads. It
does not shave the call itself.

## The change's arm

The change itself is not designed yet. Its arm will be measured as follows:

- core-pinned, in one job;
- at least 5 repeats per configuration, base and change alternating;
- judged on sender-thread CPU per write.

A repeat-to-repeat spread of 1.8 to 3.4 µs within one configuration (the
core-pinned cq arm) is the noise the threshold has to beat. A win will need
both:

- a median at least 20% lower;
- the change's runs below the base's in at least 23 of the 25 (change, base)
  repeat pairs: one-sided Mann-Whitney U ≤ 2 at 5 against 5, p ≈ 0.016.

## Outcome

(filled in after the run)
