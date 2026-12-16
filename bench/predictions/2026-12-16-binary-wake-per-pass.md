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

## Outcome (2026-12-16)

The run is 8 runners at 4f8b998, all rc 0: 5 Xeon 6975P-C, 2 EPYC 7763 and 1 EPYC 9V45.
The first 8 jobs drew both EPYC 7763 runners, so no 7763-only jobs followed. Result:
`bench/results/binwake-ab-gha-49837980341-20261216.json`. Scores: `...-summary.json`
beside it, from `scripts/binwake_score.py build|check`.

| #   | Claim                                       | Runners | Held on |
| --- | ------------------------------------------- | ------- | ------- |
| 1   | `bin-work` `sendto` per order ≤ 0.60 (pass) | 8       | 0       |
| 2   | Raft loop `write` ratio ≤ 0.80              | 8       | 0       |
| 3   | Replicas' CPU per order ratio ≤ 0.97        | 8       | 1       |
| 4   | EPYC 7763 RTT p99 ratio ≤ 0.95              | 2       | 0       |
| 5   | No harm: p50 ≤ 1.05, p99 ≤ 1.10             | 8       | 1       |
| 6   | Sound runs                                  | 8       | 8       |

**Claim 1 failed on every runner, so the mechanism was wrong.**
- The leader's `bin-work` made 0.87 to 1.01 `sendto` calls per order with `pass`, and
  0.92 to 1.01 with `each` (every row of the `--syscalls` pass).
- What did change was the wake pipe. The worker's `read` calls, which drain it, fell
  from 0.44 to 0.53 per order to 0.31 to 0.36.
- What did not change is why the worker runs. The worker's `recvfrom` stayed at 0.96 to
  1.01 per order in both arms, because the paced client sends every order on its own
  (`lg-send` `sendto` at 1.01 per order).
- Each request the worker reads is a pass of its loop, and a pass sends whatever answers
  are ready. So the answers ride on the client's requests, one send per order, whatever
  the Raft loop does with the pipe.
- The Raft loop's `write` calls were 1.21 to 1.43 per order with `each` and 1.17 to 1.44
  with `pass`. Ratios ran 0.957 to 1.020.

**CPU and latency.**
- On the 6975P-C and the 9V45, replica CPU per order did not move: ratios 0.984 to
  1.012.
- On both EPYC 7763 runners it fell 2.5 to 4.1%: 0.959 and 0.967 on 49838293010, which
  held claim 3, and 0.975 and 0.971 on 49843097803, which missed 0.97 in its base-first
  order. That is less than 4 µs of about 89 µs per order.
- The 7763's p99 did not fall. It was 1.000 in both orders on 49838293010, and 1.167
  then 0.978 on 49843097803 (688 to 803 µs, then 737 to 721 µs).
- RTT p50 rose with `pass` on every model: ratios 1.018 to 1.070, and above 1.05 in at
  least one order on 7 of 8 runners. Waiting for the end of the pass delays the first
  answers of a batch, as "What would mean what" put it.
- The 9V45's p99 ratios were 0.906 and 0.708. That runner still missed claim 5 on p50
  (1.062 in both orders).

**What follows.**
- Claims 1, 3 and 5 failed, so `pass` does not become the default.
- "What would mean what" gives two readings that apply here. Claim 1 failing means "the
  mechanism above is wrong", and claim 5 failing means "the change is not kept".
- So `--binary-wake` and the deferred wake are removed, as the log-growth arms were
  (bench/predictions/2026-12-16-raft-log-growth.md). They stay at 4f8b998.
- `e2e_profile.py --syscalls` stays: it is what showed the mechanism wrong.
- The 7763's remaining per-order costs are the client's own paced sends and each
  answer's `sendto` on the leader. A change that sends fewer answers has to batch on
  the request side (the client) or delay answers on purpose. Either one changes what
  the benchmark measures, so it needs its own prediction.
