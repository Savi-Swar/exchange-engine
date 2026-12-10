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

The run was offload `48556839080` at `e8ec7d6`.

- **Timing.** The expectations were committed at 13:28:21Z and pushed to `claude/md-write-profile-precheck` at 13:29:25Z. The run was created at 13:29:28Z.
- **Runner.** It ran on an AMD EPYC 9V74 with 4 vCPU, not the Xeon of the earlier traces. Its hyperthread siblings are cpus 0-1 and 2-3, so the server ran on cpus 0-1 and md_fanout on 2-3.
- **Comparisons.** Per-write CPU here is not comparable with the Xeon runs. Only the two clients within this run are compared.
- **Completeness.** perf worked. All 6 runs were complete. In the record window they wrote 97,000 to 99,500 writes/s with the cq client and 83,000 to 98,000 with the callback client, against the 100,000 expected (1,000 streams × 100/s).
- **Result file:** `bench/results/mdprofile-gha-48556839080-20261210.json`.

Record window: sender-thread CPU per write from /proc, and perf's self-time shares. Syscall window: perf trace -s.

| | CPU per write (µs) | kernel share | kernel µs/write | user µs/write | sendmsg/write | futex/write |
|---|---|---|---|---|---|---|
| cq100c | 4.10, 3.75, 4.68 | 37% | 1.4 to 1.7 | 2.4 to 3.0 | 0.20, 0.23, 0.23 | 0.12, 0.10, 0.12 |
| cb100c | 8.23, 15.56, 13.96 | 52 to 61% | 4.3 to 9.5 | 4.0 to 6.1 | 0.57, 0.82, 0.74 | 0.22, 0.22, 0.23 |

1. **Held.**
   - The kernel was 52 to 61% of the sender threads' self time beside the callback client, against 37% beside the cq client.
   - The kernel symbols are the send path: `tcp_sendmsg_locked`, `__tcp_transmit_skb`, `__dev_queue_xmit`, netfilter (`nf_hook_slow`, `nft_do_chain`, conntrack).
   - Over loopback they also include the receive path (`tcp_v4_rcv`, `net_rx_action`, `tcp_rcv_established`), which the kernel runs in the sending thread's syscall. Part of the kernel cost is the receiver's, billed to the server because client and server share a host.
2. **Missed as stated, held in direction.**
   - Beside the callback client, sendmsg calls per write were 0.57, 0.82 and 0.74: at least 0.8 in only one repeat.
   - Beside the cq client they were 0.20 to 0.23, 3 to 4 times fewer.
   - Each sendmsg costs about the same with either client, 6 to 12 µs of kernel time. That is a cross-window estimate: the record window's kernel µs per write over the slowed syscall window's sendmsg per write. So the callback client's extra kernel CPU is the extra sendmsg calls.
   - These counts were taken under perf trace, which slowed the senders (the callback runs wrote about 44,000 to 53,000 writes/s in that window, not about 90,000). A slower sender coalesces more, so the callback counts are probably low.
3. **Missed.**
   - futex was 0.10 to 0.12 per write beside the cq client and 0.22 to 0.23 beside the callback client.
   - Locks and wakeups are not the main cost, but at 0.2 per write they are not negligible.

The user-space part also grew beside the callback client, from 2.4 to 3.0 to 4.0 to 6.1 µs per write. Its leading symbols with both clients are our `Stream::pump`, gRPC's `ServerCallbackWriterImpl::Write`, byte-buffer create and destroy, `grpc_chttp2_stream_ref`, `pthread_mutex_lock` and `malloc`. The receive-side and flush-side gRPC work (`grpc_chttp2_begin_write`, the combiner) shows up more beside the callback client.

**What the change targets.** Most of the difference between the clients is writes reaching the socket one at a time: 0.2 to 0.8 sendmsg per StartWrite.

1,000 streams share 10 connections, so an update needs at least 10 sendmsg calls, 0.01 per write. It now makes 200 to 800.

**gRPC 1.51 does not offer that batching** through its public API. This was checked after the run, in the chttp2 source at `v1.51.1`, the version on the runners: `chttp2_transport.cc` `perform_stream_op_locked` and `grpc_chttp2_initiate_write`.

- **Write buffer hint.** A send_message with `GRPC_WRITE_BUFFER_HINT` neither marks its stream writable nor initiates a write unless the stream's buffer passes `write_buffer_size`. Another stream's write on the same connection therefore does not flush it: it waits for the same stream's next unbuffered write, up to one update later. Its completion can also fire before its bytes are sent (`notify_offset` is lowered by `write_buffer_size`). A per-connection buffer hint would delay updates, so it is ruled out.
- **Cross-stream batching.** The transport gathers every writable stream into one write only for operations that run in the same pass of the connection's combiner (`write_action_begin_locked` runs on the combiner's finally queue). Each `grpc_call_start_batch` has its own ExecCtx and flushes it on return, so StartWrites issued one by one from one thread each find the transport idle and send alone. The cq client's lower count (0.2 per write) is what happens when the transport is busy.

So sendmsg per write is not something the sender loop can change without leaving gRPC streams for this fan-out.

What the sender loop does control is the user-space work per write, 2.4 to 3.0 µs beside the cq client.

- For every stream, every pass, `Stream::pump` takes the stream's mutex and then `ring_mu_`, which both senders and the reader share.
- It then builds a new ByteBuffer.
- `Stream::pump` itself is the largest single symbol (4 to 6%).
- `pthread_mutex_lock`, absl's Mutex and `GraphCycles::GetId` together are 3 to 5%. `GraphCycles::GetId` is absl's deadlock detection, which is on in this build.
- futex runs at 0.1 to 0.2 per write.

That is the next change's target, and the expected gain is modest. Its prediction is measured by the rule above: 5 repeats a configuration, core-pinned, CPU per write, and the 20% and 23-of-25 thresholds.

**Limits.**

- One runner type (AMD EPYC 9V74), with perf sampling at 2,999 Hz on the threads it measures.
- Loopback bills receive-side TCP to the sender.
- The syscall window ran slower than the record window.

**Follow-up.** The user-space change came next: a per-sender ring copy, its
prediction committed before its run. It was not a win. CPU per stream written
was 13.9% and 9.8% lower at the median, against a 20% bar, but all of it in the
two repeats with the run order reversed. In the other three the new build was not
lower, so that A/B cannot separate the change from run order. See
`bench/predictions/2026-12-10-md-ring-copy.md`.
