# Prediction: AppendEntries sent without waiting for the last one's answer (2026-12-14)

Written before this change exists and before any run of it. It follows the outcome of
`bench/predictions/2026-12-14-files-without-replace.md`, which named the loop's log
rewrite as the largest step left and "pipelined appends" (a writer thread that owns the
log file) as the next change. The measurement below says that change would buy about
1% of an order's commit time, so this prediction is for a different one under the same
name: pipelining the AppendEntries themselves.

## Why

`Info.raft_stages` (commits 18d940d and 4076c26, `src/raft/stage_stats.h`) times each
step of the Raft loop and of the peer senders. Six runners ran main's server with those
timings: 3 replicas and the client on one 4-vCPU runner, binary order entry, 25,000
orders/s, `--raft-tick-ms 50`, 12 runs each (both arms the same flags).
Result: `bench/results/raft-stages-gha-49303583637-20261214.json`.

Each range is one runner's 12 runs; means are per run.

| Runner (run)               | RTT p50, ms    | RTT p99, ms    | Commit, mean µs    | Leader's own append, mean µs | Leader loop, µs per order |
| -------------------------- | -------------- | -------------- | ------------------ | ---------------------------- | ------------------------- |
| Xeon 6975P-C (49303583637) | 0.492 to 0.524 | 1.245 to 1.442 | 389.6 to 424.6     | 5.40 to 5.75                 | 11.47 to 12.25            |
| Xeon 6975P-C (49290101002) | 0.492 to 0.524 | 1.114 to 1.442 | 385.4 to 416.6     | 5.32 to 5.70                 | 11.30 to 11.81            |
| Xeon 6975P-C (49300690405) | 0.508 to 0.524 | 1.180 to 1.573 | 392.5 to 438.1     | 5.42 to 6.03                 | 11.60 to 12.41            |
| EPYC 9V45 (49303610586)    | 0.655 to 0.819 | 1.835 to 2.621 | 553.8 to 712.8     | 4.62 to 5.36                 | 10.71 to 11.71            |
| EPYC 7763 (49303640199)    | 1.376 to 1.442 | 3.146 to 4.194 | 1,098.8 to 1,179.5 | 11.63 to 12.63               | 18.04 to 18.82            |
| EPYC 7763 (49290078292)    | 1.376 to 1.442 | 3.277 to 4.719 | 1,115.1 to 1,273.5 | 11.84 to 12.91               | 18.00 to 18.77            |

"Commit" is per order on the leader: from the loop pass that proposed it to the pass
that applied it. The leader's own append, per call, is 0.72% to 1.41% of it. A log rewrite happens
5 or 6 times a run on the leader, and at most 2 of them take 1.024 ms or longer.
Moving the log writes to another thread cannot move an order's latency by more than
that.

The commit time is replication. The three runners that built 4076c26 also timed the
peer senders (each sender makes one blocking unary `Step` call at a time):

| Runner       | Leader: wait for the sender | Leader: one call | Follower: wait for the sender | Follower: one call | Entries copied per order | Entries sent per order |
| ------------ | --------------------------- | ---------------- | ----------------------------- | ------------------ | ------------------------ | ---------------------- |
| Xeon 6975P-C | 73.4 to 77.5 µs             | 165.7 to 174.0   | 140.5 to 191.6                | 167.3 to 178.3     | 27.2 to 29.8             | 4.58 to 4.94           |
| EPYC 9V45    | 66.6 to 82.5 µs             | 172.9 to 218.1   | 433.1 to 591.5                | 181.5 to 228.8     | 44.6 to 54.7             | 7.09 to 7.90           |
| EPYC 7763    | 161.9 to 172.3 µs           | 431.1 to 448.0   | 457.8 to 532.9                | 443.7 to 465.7     | 66.5 to 71.1             | 5.03 to 5.16           |

Read with the code (`src/raft/raft.cpp`, `src/server/replica.h`):

1. **The node copies its whole unacknowledged window for every proposal.**
   `propose()` calls `send_append()` for each peer, and `next_index` moves only when an
   answer arrives, so each call copies every entry from `next_index` on (up to 64).
   The sender then drops all but the newest AppendEntries it finds queued. The leader
   copies 27.2 to 71.1 entries per order where 2 would do, and sends each entry 2.3 to
   4.0 times over. The loop's step (messages and proposals through the node) costs the
   leader 3.12 to 8.50 µs per order.
2. **A message waits for the call before it.** The sender blocks in one unary call per
   peer. An order proposed while a call is in flight waits for that call to return.
   The follower's answer is a second unary call in the other direction, behind the
   follower's own in-flight call: it waits 140.5 to 591.5 µs on average for its turn,
   which is about as long as the call itself on the Xeon 6975P-C and longer on the
   two EPYCs.
3. **The runner is nearly out of CPU at this rate.** 3.28 to 3.67 of 4 cores are
   busy, and the replicas use 116.7 to 130.6 µs of CPU per order. By thread group, in
   the first run of each 4076c26 runner, the gRPC callback threads take 15.9 to 22.8
   µs per order on each replica, and the server's unnamed threads, which include the Raft loop
   and its two senders, 29.2 to 36.1 µs on the leader. So the call times above include waiting for a CPU.

At 50,000 orders/s (data in the same file) no run was sound on the Xeon 6975P-C or the
EPYC 7763: in the runs that kept their leader (1 to 6 of a runner's 12) the leader's loop was
88.6% to 93.2% busy, its step cost 16.2 to 17.3 µs per order as a runner's median (on
one runner the median of four runs was 221 µs), and it copied 130 to 132 entries per
order. The EPYC 9V45 was sound in 12 of 12.

## The change

Two parts, behind one switch. `--raft-stop-and-wait` keeps today's path and is the
A/B's base arm; `Info.raft_pipeline` reports which path a replica runs.

1. **In the node (`raft::Config::pipeline`).** A proposal no longer builds a message.
   Once per loop pass the host asks the node to replicate, and the node builds one
   AppendEntries per peer that carries only the entries from `next_index` on, then
   moves `next_index` past them without waiting for the answer. A peer that rejects,
   and every peer of a new leader, goes back to one window at a time until its next
   successful answer, as today. No more than 4,096 entries may be outstanding to one
   peer. A heartbeat still names the entry before `next_index`, so a follower that
   missed a message says so at the next message or heartbeat and the leader resends
   from the follower's hint.
   `pipeline` is off in `raft::Config` and on in the server: the simulator study's
   committed numbers stay reproducible, and the simulator tests run both ways.
2. **In the transport.** A client-streaming RPC `Raft.Pipe` per peer carries
   AppendEntries, their answers and votes in order. A write does not wait for an
   answer. What the sender finds queued it merges: AppendEntries whose entries follow
   one another become one message, and of several successful answers only the newest
   is sent. InstallSnapshot stays a unary `Step` call. A write that has not returned
   after 100 ms is cancelled and the stream reopened, which is the job the unary
   call's deadline does today. A peer whose build has no `Pipe` gets unary calls.

**Costs, stated before the run:**

- More messages on the wire per order. Today the blocking call batches by accident:
  0.16 to 0.42 AppendEntries per order reach the wire. With a stream each loop pass
  can send one to each peer and get one answer back. Each message is cheaper than a
  unary call, but the replicas' CPU per order can go either way. Claim A8 bounds it.
- A message lost with a broken stream is noticed only when the follower sees the next
  message or heartbeat, and everything sent after it is rejected until the leader has
  resent from the hint.
- More code in the consensus path: a second mode per peer in the node and a stream
  per peer in the host.

## Run

The harness of the last A/B: `scripts/e2e_profile.py --replicas 3`, binary order entry
with the shared client, `--raft-tick-ms 50`, cells `sleep-engine-25000` (scored) and
`sleep-engine-50000` (data), 6 pairs per cell, each pair in alternating order. Base arm
`--raft-stop-and-wait`, change arm the default. One dispatch is one 4-vCPU
`ubuntu-24.04` runner; three are dispatched, and a runner that returns no result is
replaced once. Scored by `scripts/pipeline_score.py`, written before any run and
committed with this file.

**Limit:** three replicas and the client share 4 vCPUs over loopback. The network
costs nothing here and CPU is short, so this measures the path's CPU and its thread
hand-offs, not a network round trip.

## Claims (25,000/s, each runner)

A ratio is change over base on the medians of a first-arm group, and holds on a runner
only if it holds in both groups. The noise column is the largest ratio, in either
direction, between the two arms of the six same-flags runs above (three of them for A1, A2 and
A4, which need the 4076c26 build).

| Claim | Statement                                                                | Bound        | Same-flags noise  |
| ----- | ------------------------------------------------------------------------ | ------------ | ----------------- |
| A1    | Entries the leader copies into AppendEntries per order, every change run | at most 2.2  | base 27.2 to 71.1 |
| A2    | Entries the leader's senders send per order, every change run            | at most 2.2  | base 4.58 to 7.90 |
| A3    | Leader loop's step time per order, ratio                                 | at most 0.75 | 1.066             |
| A4    | Followers' mean wait for the sender, ratio                               | at most 0.50 | 1.136             |
| A5    | Leader's mean commit time per order, ratio                               | at most 0.75 | 1.094             |
| A6    | RTT p50, ratio                                                           | at most 0.85 | 1.095             |
| A7    | RTT p99, ratio                                                           | at most 0.90 | 1.111             |
| A8    | Replicas' CPU per order, ratio                                           | at most 1.05 | 1.021             |
| A9    | Every change run sound, on the pipelined path, with no failed send       | 6 of 6       |                   |

Sound, as before: 3 replicas, binary shared client, at least 99% of the offered rate,
no error, status frame or failed stream, the same leader at both ends, no election,
logs converged and reproduced. A9 adds: `raft_pipeline` true on every replica, and
`step_failures` unchanged over the run on every replica. A base run is on its path
when `raft_pipeline` is false on every replica.

**Expected, not scored:**

- A5 near 0.5 to 0.6: the two waits for a sender go, and a one-way write replaces
  half of each unary round trip.
- A6 near 0.6 to 0.7 on the Xeon 6975P-C, where RTT p50 is the commit time plus about
  0.1 ms.
- A8 between 0.90 and 1.00.
- RTT p99.9 no worse than base.

**Data, not claims:** every step per arm, messages per order, RTT p99.9, and the whole
50,000/s cell. There the leader's step should stop growing with the backlog (base 16
to 17 µs per order), but the runner was already short of CPU at 25,000/s, so whether
the Xeon 6975P-C or the EPYC 7763 becomes sound at 50,000/s is not predicted.

**Confidence:**

- A1, A2: high. They follow from the design unless followers reject often.
- A3, A4: high. A3 is mostly the copies; A4 is the blocking call going away.
- A5, A6: medium to high on direction, medium on the size. The transit times are
  inferred from halving a unary call's time, and a stream write may cost more or less
  than that on a runner with 3.3 to 3.7 cores busy.
- A7: medium. The followers' wait for the sender reaches 1 to 4 ms at its 99th
  percentile, which fits today's p99, but a tail can have a second cause this change
  does not touch.
- A8: medium. See the first cost.

**What a miss means:**

- A1 or A2: followers reject more than expected (a bug in the probe rule, or
  reordering I did not foresee). Look at rejects per run before anything else.
- A5 or A6 with A4 held: the wait was not the cost; the gRPC hop itself is. The next
  step is then a transport without gRPC for the peers, as binary order entry was for
  clients (server CPU per order 0.27 to 0.37 times gRPC's in that A/B).
- A8: the message count rose more than the per-message cost fell. Same next step.
- A9: stop and find out why before reading any latency number.

## Addendum (2026-12-14, before the change exists): the Xeon Platinum 8573C

Written after 240cde1 was pushed and before any code of the change. The text above
names no runner the change has to improve. This names one.

The Xeon Platinum 8573C is the runner where the last change missed two claims
(`bench/predictions/2026-12-14-files-without-replace.md`): a follower's log rewrite
took 7.56 ms, and on main's path its six runs had an RTT p99 of 2.23 to 3.67 ms and a
p99.9 of 8.13 to 9.44 ms. None of the six timing runners above was one, so its steps
are not measured.

- **The case the change must improve:** on a Xeon Platinum 8573C runner, A5, A6 and A7
  hold. A result without them on that runner is a miss of this prediction, whatever
  the other runners show.
- **Runners:** if none of the three scored runners is a Xeon Platinum 8573C, up to
  three more are dispatched, one after another, until one is. Every runner that
  returns a result is scored and reported; none is dropped. If none of the six is one,
  the outcome says the named case was not drawn and it stays open.
- **What this change does not touch:** the rewrite itself. A loop that stops for 7.56
  ms still stops. What should change is the time after it. At 25,000 orders/s about
  190 orders arrive during such a stop; today the leader sends them 64 at a time and
  waits for each answer, and a follower that was stopped is caught up the same way.
  With the change they go out in the pass after the stop. So RTT p99.9 on that runner
  is expected lower than base (not scored).
- **Gate:** the test that stops a replica right after it stored an image (61e41c2)
  stays in the replicated suite and runs on both paths, as do the snapshot, chaos and
  log-reproduction tests.
