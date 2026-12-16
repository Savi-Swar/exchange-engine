# Prediction: Raft messages between replicas over plain TCP instead of gRPC (2026-12-16)

Written before this change exists and before any run of it. Target (roadmap, restated by
control on 2026-12-15): replicated order RTT p99 under 500 µs at 25,000 orders/s. On the
Xeon 6975P-C runners it is met already (254 to 328 µs); on the other runner models it is
not: 0.655 to 2.228 ms on an EPYC 9V45 and 0.754 to 1.016 ms on a Xeon Platinum 8370C in
the pipelined-replication result the README cites
(`bench/results/pipeline-ab-gha-49334040036-20261214.json`), and 0.885 to 1.376 ms on
EPYC 9V74 and EPYC 7763 runners in the profiles below.

## Where the time goes

Two profiles, both on the setup every replicated latency result uses: three replicas and
the client on one 4-vCPU Actions runner, binary order entry (shared client, 8 symbols),
25,000 orders/s, `--raft-tick-ms 50`, pipelined replication over one gRPC `Raft.Pipe`
stream per peer (the default).

**1. Per-order hop times** (`bench/results/ordertrace-gha-49702672507-20261216.json`,
built 2cadfdc; `exchange_server --order-trace`, `loadgen --trace`,
`scripts/order_trace_report.py`): 14 hops that sum to each order's RTT exactly, 570,000
of 570,000 orders attributed in each of 24 traced runs. Medians of 6 traced runs per
runner, µs:

| Hop               | EPYC 9V74 mean | EPYC 9V74 tail mean | EPYC 7763 mean | EPYC 7763 tail mean | 6975P-C (49702707602) mean | its tail mean |
| ----------------- | -------------- | ------------------- | -------------- | ------------------- | ------------ | ----------------- |
| to_leader         | 82.5           | 216.5               | 95.4           | 247.7               | 9.9          | 46.3              |
| queue             | 26.7           | 183.9               | 28.7           | 150.1               | 7.4          | 121.4             |
| leader_hold       | 46.4           | 175.3               | 51.8           | 177.3               | 17.4         | 79.3              |
| leader_write      | 49.6           | 72.8                | 59.0           | 70.5                | 13.8         | 27.0              |
| to_follower       | 20.9           | 36.3                | 22.2           | 59.8                | 18.7         | 27.8              |
| follower_wake     | 34.7           | 86.6                | 39.8           | 84.0                | 12.2         | 30.0              |
| follower_hold     | 46.3           | 117.6               | 50.8           | 137.4               | 17.5         | 48.5              |
| follower_write    | 32.4           | 40.2                | 38.9           | 48.1                | 12.1         | 16.7              |
| to_leader_ack     | 56.4           | 151.0               | 65.0           | 191.2               | 21.0         | 73.8              |
| leader_wake       | 30.9           | 101.7               | 34.0           | 104.5               | 10.6         | 37.5              |
| apply             | 35.5           | 159.4               | 35.4           | 137.7               | 15.0         | 52.1              |
| to_worker         | 85.2           | 179.4               | 106.9          | 207.1               | 19.1         | 41.8              |
| send              | 12.3           | 15.0                | 14.2           | 17.9                | 4.2          | 5.3               |
| to_client         | 14.0           | 134.1               | 9.5            | 134.8               | 7.4          | 35.4              |
| **trace RTT p50** | 540 to 552     |                     | 622 to 631     |                     | 179 to 182   |                   |
| **trace RTT p99** | 1,070 to 1,175 |                     | 1,230 to 1,293 |                     | 263 to 287   |                   |

("tail" = orders at or above the run's RTT p99.) On the two EPYCs the median order
already takes 540 to 631 µs, so the target needs the whole path cheaper, not one tail
fixed: every hop that hands an order from one thread to another costs 3 to 10 times what
it costs on the 6975P-C, and the tail is spread over all of them (no hop above 0.15 of
the tail's RTT). The EPYC runners had 3.42 to 3.56 of 4 cores busy and the replicas'
threads 3.50 to 3.84 threads' worth of run-queue wait; the two 6975P-C runners had 2.03
to 2.14 busy.
Tracing raised loadgen's p99 by 1.03 to 1.06 times (median of 6 runs per arm).

**2. CPU per order by thread and kernel path**
(`bench/results/perfsplit-gha-49708441460-20261216.json`, built b9c12cb; one
`perf record -a -g` run per runner, classified by `scripts/perf_kernel_split.py`), µs of
machine CPU per order:

| Runner       | RTT p99, µs | Busy cores | All   | Leader | Both followers | Client | Raft transport |
| ------------ | ----------- | ---------- | ----- | ------ | -------------- | ------ | -------------- |
| Xeon 6975P-C | 311         | 2.24       | 90.5  | 41.6   | 40.8           | 7.6    | 48.7           |
| EPYC 9V74    | 885         | 3.29       | 132.6 | 61.9   | 55.8           | 13.8   | 72.2           |
| EPYC 7763    | 1,376       | 3.62       | 146.1 | 68.3   | 59.3           | 17.5   | 78.6           |
| EPYC 7763    | 1,245       | 3.61       | 145.4 | 68.2   | 58.4           | 17.4   | 77.0           |

"Raft transport" is the replicas' gRPC callback threads (`nexting_thread`, which on a
replica serve only `Raft.Pipe` and `Info`) plus the peer sender threads (`raft-send`).
It is 53% to 55% of all the machine's CPU per order. Its largest parts on the 7763s are
gRPC's own code (21.2 to 22.2 µs), `sendmsg` (17.2 to 17.9), `futex` (13.7 to 14.0: gRPC
handing work between its poller and callback threads, and waking ours), libc (6.5) and
syscall entry (3.6 to 3.8). The Raft code itself on those threads (`self`) is 3.4 to 3.5
and protobuf 1.1 to 1.2. The leader sends 0.40 to 0.42 AppendEntries per order (both
peers together, in the traced runs) and gets somewhat fewer answers (followers merge
some), so the transport costs on the order of 100 µs of CPU per Raft message on the 7763.

## The change

`exchange_server --raft-tcp ADDR,ADDR,...` (one per replica, in `--replicas` order):
each replica listens on its own address, and the pipelined path sends every message
except state images over one plain TCP connection per peer instead of the `Raft.Pipe`
stream. A frame is a 4-byte little-endian length and the same `RaftMessage` protobuf;
the sender writes everything it took from its queue (after `raft/outbox.h` merges it)
in one `send`. One reader thread per accepted connection parses frames and hands each
message to the loop exactly as the gRPC handler does. A write that has not returned
after `pipe_stuck_ms` is ended by the loop (`shutdown` of the socket), and the sender
connects again with its next message, as the gRPC stream is cancelled and reopened
today. State images stay on the unary `Step` call. Without `--raft-tcp` nothing
changes; it is the base arm.

## Run

Like the order-trace profile: `scripts/e2e_profile.py --replicas 3 --cells
sleep-engine-25000 --repeat 6`, 6 pairs in alternating order (base first in pairs 1, 3,
5), on as many runners as it takes to have at least two runners of models other than
the Xeon 6975P-C, and every runner reported. Base arm `--binary-port {BPORT}
--raft-tick-ms 50`; change arm the same plus `--raft-tcp {RTCP}`; loadgen
`--mode binary --targets 127.0.0.1:{BPORT} --binary-client shared` in both. Scored per
runner and per run order: a claim about a ratio uses, for each first arm separately,
the median over that order's pairs of change / base, and must hold in both.

## Claims

| #   | Claim                                                                                                                                           | On                       |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| 1   | The replicas' CPU per order (schedstat, all threads of the 3 replicas) falls: change / base at most 0.80 in each run order.                     | every runner             |
| 2   | Loadgen's RTT p99 falls: change / base at most 0.80 in each run order.                                                                          | every non-6975P-C runner |
| 3   | Loadgen's RTT p50 falls: change / base at most 0.85 in each run order.                                                                          | every non-6975P-C runner |
| 4   | No harm where the target is met: RTT p99 change / base at most 1.00 in each run order, and every change run's p99 under 500 µs.                 | every 6975P-C runner     |
| 5   | The change arm still has errors 0, status frames 0, no election during a run, and every replica's log replays to the same events.               | every run                |
| 6   | The target itself (change-arm p99 under 500 µs in every run) is NOT met by this change alone; expected 0.6 to 0.9 ms on the EPYC 7763 and 9V74. | every non-6975P-C runner |

Claims 1 to 5 are what the change has to show to be kept. Claim 6 is an expectation: a
saving of 40 to 55 µs of the 7763's 146 µs per order would leave it about as busy as
the EPYC 9V45 was at 2.42 to 2.51 cores (49707008501: p99 492 and 1,245 µs in its two
runs without perf), not as idle as the 6975P-C. If 6 turns out wrong in the good direction the
target is met on that model; if claims 2 and 3 fail while 1 holds, the latency is not
CPU-bound the way this prediction assumes.

## Outcome (2026-12-16)

Run as written on twelve runners, every one reported, all built 0d36ef8:
`bench/results/rafttcp-ab-gha-49711686121-20261216.json` (`scripts/raft_tcp_score.py
build|check`). Six Xeon 6975P-C, two Xeon Platinum 8573C, two EPYC 9V74, one EPYC 7763,
one EPYC 9V45. The first four runners drew no EPYC 7763 or 9V45, so eight more were
dispatched until both had come up; no runner was left out.

RTT p99 per runner model, every run of the model (loadgen's histogram), µs:

| Runner model             | Runners | Base (gRPC stream) | Change (TCP)   |
| ------------------------ | ------- | ------------------ | -------------- |
| Xeon 6975P-C             | 6       | 254.0 to 311.3     | 172.0 to 196.6 |
| Xeon Platinum 8573C      | 2       | 376.8 to 1,015.8   | 229.4 to 278.5 |
| EPYC 9V74                | 2       | 655.4 to 852.0     | 262.1 to 311.3 |
| EPYC 7763                | 1       | 1,310.7 to 1,572.9 | 688.1 to 852.0 |
| EPYC 9V45                | 1       | 720.9 to 1,114.1   | 327.7 to 1,048.6 |

Claims, each ratio per runner and per first arm:

1. **Held on 12 of 12.** Replicas' CPU per order 0.558 to 0.736 times base.
2. **Held on 5 of 6** non-6975P-C runners (p99 0.348 to 0.604 times base). **Missed on
   the EPYC 9V45**: 0.554 in its base-first pairs, 1.00 in its change-first pairs.
3. **Held on 6 of 6** (p50 0.474 to 0.704 times base).
4. **Held on 6 of 6** Xeon 6975P-C runners (p99 0.611 to 0.706 times base; every change
   run under 500 µs).
5. **Held on 12 of 12**: errors 0, status frames 0, no election, the same leader
   throughout, logs replayed to the same events, every replica on its arm's transport
   (TCP connections and no stream in the change arm, the reverse in the base arm).
6. **Wrong in the good direction on 4 of 6, right on 2.** The target is met in every
   run on both Xeon Platinum 8573C and both EPYC 9V74 runners (change p99 at most
   311.3 µs). It is not met on the EPYC 7763 (688.1 to 852.0 µs, inside the expected
   0.6 to 0.9 ms) or the EPYC 9V45.

The EPYC 9V45 is the case this prediction said it would not explain: claim 1 held
there (0.672 and 0.728) and claim 2 did not. Its change runs had only 1.665 to 1.937
cores busy, below the 6975P-C's base arm, yet a p99 of up to 1,048.6 µs and p99.9 of
1.8 to 6.3 ms, and both arms' slowest orders took 3.5 to 51.6 ms. That tail is not
CPU queueing. What it is was not measured here; hypervisor steal time is one
candidate, and the harness does not record it separately (it counts as busy).

The EPYC 7763 is still CPU-bound: 2.815 to 2.861 cores busy in the change arm against
3.531 to 3.581 in the base arm.

Correction (2026-12-16): the Run section says base ran first "in pairs 1, 3, 5". The
harness (`e2e_profile.py`) puts base first in half of the pairs, 3 of 6, but shuffles
which; the scoring by first arm is as written.
