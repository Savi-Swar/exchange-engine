# Prediction: one binary wake per Raft pass (2026-12-16)

Written before any A/B run of the change. The text below the line is frozen once pushed;
corrections go in a dated outcome.

---

## Why

After Raft over TCP (DESIGN.md 17.7), the EPYC 7763 is the one model still CPU-bound at
25,000 orders/s with three replicas and the client on a 4-vCPU runner. 17.7 measured
2.815 to 2.861 cores busy there, and RTT p99 of 688 to 852 µs against the 500 µs target.

Two measurement rounds at main (65b4bf8, then d9d68f2 with `e2e_profile.py --syscalls`)
show where the CPU goes.

**perf, two EPYC 7763 runners (49827863580, 49828073649):**

- The machine spends 117.1 µs of CPU per order. Of that, 33 to 34 µs is loopback
  `sendto` and 12 µs is `recvfrom`.
- The leader's binary worker (`bin-work`) uses 18.7 to 19.7 µs per order, 9.8 to 10.4
  µs of it in `sendto`.

**System calls per order, six runners (five models), 4 rows each:**

- The leader's `bin-work` calls `sendto` 0.94 to 1.01 times per order. The client's
  reader (`lg-read`) calls `recvfrom` 0.93 to 1.01 times per order.
- The leader's Raft loop calls `write` 1.23 to 1.46 times per order, and `bin-work`
  calls `poll` 0.43 to 0.93 times.
- Yet the followers answer only about 0.4 times per order between them, so commits come
  in batches of several entries.

The cause is in `RaftHost::loop`. It applies a commit's entries one at a time and calls
each entry's completion. `BinaryServer::finish` writes the worker's wake pipe whenever
the worker has taken the previous answers. The worker sits in `poll` on another core,
wakes, and sends what it has before the loop applies the next entry. So nearly every
answer costs a pipe write, a poll, a drain read, a `sendto` and a client `recvfrom`.

## The change

`--binary-wake pass`:

- On the Raft loop, `finish` no longer writes the wake pipe. It records the connection
  (`BinaryServer::defer_wakes`).
- After the pass's last completion, `flush_wakes` wakes each connection's worker once.
- Answers are still released in request order and at the same moment. Only the wake
  waits, for the rest of the pass's applies.
- `--binary-wake each` is today's path. The A/B names both arms explicitly, so the
  default chosen afterwards does not change what was measured.

## Run

`scripts/e2e_profile.py --replicas 3 --cells sleep-engine-25000` at the change's commit,
one build, both arms on the same binary:

- base: `--binary-port {BPORT} --raft-tick-ms 50 --raft-tcp {RTCP} --binary-wake each`;
- change: the same with `--binary-wake pass`;
- loadgen: `--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared`.

Each runner runs two passes:

1. `--repeat 4`: 2 pairs per run order, untraced. Claims 3 to 6 are scored on these.
2. `--repeat 2 --syscalls`: 1 pair per run order. Claims 1 and 2 are scored on these.

The first 8 jobs run on whatever model they draw. Later jobs run only on an EPYC 7763
and exit at once on any other model. Jobs are dispatched until 2 EPYC 7763 runners have
run, or 30 jobs. Every runner that ran is reported.

A ratio claim takes, for each first arm separately, the median over that order's pairs
of change / base, and must hold in both orders. Calls per order are the window's count
divided by the loadgen's achieved rate times the window.

## Claims

| #   | Claim                                                                                                                                                             | On                     |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- |
| 1   | The leader's `bin-work` makes at most 0.60 `sendto` calls per order with `pass` (median over the order's rows, each run order), against 0.94 or more with `each`. | every runner           |
| 2   | The leader's Raft loop `write` calls per order, change / base, at most 0.80.                                                                                      | every runner           |
| 3   | The replicas' CPU per order (`replicas_total.cpu` / achieved rate), change / base, at most 0.97.                                                                  | every runner           |
| 4   | Loadgen RTT p99, change / base, at most 0.95.                                                                                                                     | every EPYC 7763 runner |
| 5   | No harm: loadgen RTT p50 change / base at most 1.05, and RTT p99 change / base at most 1.10.                                                                      | every runner           |
| 6   | Every run has errors 0, status frames 0 and no election during the run, and every replica's log replays to the same events.                                       | every run              |

Not claimed: the 500 µs p99 target on the EPYC 7763. Claim 3's 3% or more does not
bring a box at 3.0 to 3.1 cores busy under it. I expect every 7763 change run above
500 µs.

## What would mean what

- **Claim 1 fails:** the worker does not batch even with one wake per pass, or most
  passes complete only one entry. The mechanism above is wrong, whatever the CPU did.
- **Claims 1 and 2 hold but 3 does not:** fewer calls but no CPU saved. The per-call
  cost is not what perf charged to them (a larger `sendto` costs about as much), and
  the change is not kept.
- **Claims 1 to 3 hold but 4 does not:** less CPU, but the 7763's tail is not that
  CPU's queueing. The change is kept for claim 3 if claim 5 holds.
- **Claim 5 fails:** deferring the wake to the end of the pass costs the first answers
  of a batch more than the saved CPU returns. The change is not kept.

If claims 1, 3, 5 and 6 hold, `pass` becomes the default in this PR and `each` stays as
the earlier path for A/Bs.
