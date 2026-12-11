# Prediction: market-data fan-out to 1,000 subscribers over the UDP multicast feed (2026-12-10)

Written before any run of the UDP client.

## Why

- **The target:** "Feed fan-out to 1,000 subscribers at p99 under 2 ms". The
  roadmap's build column specifies the feed as "multicast-style UDP in-cluster and
  websocket externally".
- **Every fan-out number so far is gRPC streams.** That misses by far. With the
  cheaper `cq` client, p99 is 4.1 to 4.2 ms at 1,000 subscribers and 100
  orders/s. The largest stage is gRPC's per-stream send path plus loopback TCP
  on the sender threads.
- **The shard already publishes the UDP feed** (`--md-udp`, `MDv1` packets with
  a packet sequence). It has never been measured at 1,000 subscribers.

## Design

- **Subscribers:** `md_fanout --client udp --udp GROUP:PORT --udp-threads T`.
  - N sockets, each bound to the group and port and joined to the group, so the
    kernel hands each socket its own copy of every packet.
  - Sockets are non-blocking, socket i on reader thread i mod T. Each thread
    waits in `epoll_wait` and drains every ready socket with `recv` until
    EAGAIN.
- **Measurement:** latency and completeness are computed exactly as for the gRPC
  clients:
  - Latency runs from each order's intended send time to the socket's receipt
    of every level or trade update that order caused, matched by engine
    sequence.
  - The expected count per subscriber comes from the Submit responses.
- **Loss:** UDP has no snapshot and no retransmission. A gap, reorder or
  malformed packet on a socket marks that subscriber dropped, so the run is
  INCOMPLETE.
- **The shard:** `mdfanout` starts it with `--md-udp` set to the variant's
  group. The shard sends each order's updates with one `sendto` per packet,
  under the engine mutex, as it does today.
- **What one machine changes:**
  - On loopback the kernel makes the N copies itself, in the sender's softirq,
    on the shard's handler thread. So this charges the shard for the
    replication, and the order path pays for it.
  - In a cluster the network replicates, and each host receives one copy per
    group. The single-runner number is therefore an upper bound on the shard's
    cost and has no network hop. The README will say so.

## Run

- **Commit:** this file's.
- **Build:** Release, gRPC on, on a GitHub Actions `ubuntu-24.04` runner via
  offload.
- **Command** (`tools/`): `uv run mdfanout --build ../build --subscribers
100,1000 --rate 100,1000 --seconds 20 --repeat 3`, with three client variants:
  - `cq1`: `--client cq --cq-threads 1`
  - `udp1`: `--client udp --udp 239.255.0.1:30200 --udp-threads 1`
  - `udp3`: `--client udp --udp 239.255.0.1:30200 --udp-threads 3`
- **Order:** the variants alternate within each cell, with the first variant
  rotating by repeat (`variant_order`). That is 36 runs per runner.
- **Dispatch:** three runners, fixed now, whatever CPU model each draws. Each is
  reported per runner with its model. No further dispatch for this prediction.

**The target, per variant and cell on a runner:** p99 under 2 ms in each of the
3 repeats, complete, 0 dropped, and the sender not saturated (at least 95% of
the offered rate).

## Predictions

On every runner:

1. **The target at 1,000 subscribers and 100 orders/s:** `udp3` meets it.
2. **Against gRPC there:** `udp3`'s p99 is lower than `cq1`'s in each of the 3
   repeats. `cq1` misses the target, as before.
3. **Completeness at 100 orders/s:** every `udp1` and `udp3` run is complete,
   with 0 packet gaps, at 100 and 1,000 subscribers.
4. **The order path pays for the copies.** At 1,000 subscribers and 100
   orders/s, `udp3`'s median order RTT p50 is higher than `cq1`'s. The kernel
   makes 1,000 copies inside the shard's `sendto`, under the engine mutex.
5. **1,000 subscribers at 1,000 orders/s is too much for one reader thread.**
   `udp1` there either loses packets (INCOMPLETE) or has p99 over 2 ms in at
   least one repeat. That is a million deliveries a second on one thread.

Confidence: moderate on 1 and 3, low on 4 and 5. For 1, one reader thread's
recv per delivery is about 1 to 2 µs, so 1,000 sockets take about 1 to 2 ms per
update on one thread; three threads should be well under 2 ms, unless the
kernel's copy pass or the wakeups take most of it.

## What follows

- **If 1 holds on every runner:** the README says the fan-out target is met over
  the roadmap's in-cluster transport.
  - It is labelled with the conditions: UDP multicast on one runner's loopback,
    T reader threads, the offered rate, and the per-model numbers.
  - The gRPC result stays "not met over gRPC".
  - The single-host caveat above goes with it.
- **If 1 misses anywhere:** the README reports it per model, and the reader cost
  comes next (`recvmmsg`, or fewer wakeups).
- **The websocket leg** is measured separately, with its own prediction.

## Addendum (2026-12-11, before the rerun): the first dispatch is flawed

The text above stands as written. This addendum changes which runs are scored.

**The first dispatch** (commit `be96d0b`, offload 48667722230 and 48667763108 on
Xeon 6975P-C, 48667803474 on EPYC 7763; 36 runs each) is on record as flawed
and is not scored. Every `udp1` and `udp3` cell had p99 84 to 97 ms on every
runner, at every subscriber count and rate (on the 7763, `udp1` at 1,000
subscribers and 1,000 orders/s was INCOMPLETE as well, p99 1.2 to 1.3 s).
`cq1` did not show it. Kept as
`bench/results/udpfanout-first-flawed-gha-48667722230-20261210.json`.

**The cause was the server, not UDP.** From PR 84 to PR 101 the shard mixed
sync gRPC methods with a callback one, and with no callback call active (the
UDP variants open no gRPC market-data stream) about one sync Submit per 1.1 s
took about 90 ms (`bench/predictions/2026-12-11-no-sync-grpc.md`; offload
48675340801: 10 stalls per run with 1 or 100 UDP sockets, 0 with a gRPC md
stream open). md_fanout sends orders one at a time, so each stalled Submit also
delayed the next ~9 orders' send. Latency runs from the intended send time, so
roughly 9% of updates were late (inferred: ~18 stalls x ~9 orders of 2,000;
the order RTT p99, which starts at the actual send, stayed 0.5 to 1.8 ms
in the UDP runs at 100 orders/s) and
p99 landed on the stall. `cq1` keeps gRPC
streams open, so its shard never stalled.

**The rerun:**
- **Commit:** this addendum's, on a branch that has main `e503eac` (PR 101: no
  sync gRPC method) merged and `md_fanout --order-api` reverted (it did not
  avoid the stall).
- **Same build, command, variants and order** as in "Run" above.
- **Dispatch:** three new runners, fixed now, whatever CPU model each draws,
  each reported per runner with its model. No further dispatch.
- **Predictions 1 to 5 above are unchanged** and are scored on the rerun only.

## Outcome (2026-12-11, the rerun)

Commit `4478d48`, three runners, 36 runs each. Result:
`bench/results/udpfanout-gha-48723746380-20261211.json` (each runner's mdfanout
output and a `scored` block computed from it).

| Offload run | CPU                     | Held |
| ----------- | ----------------------- | ---- |
| 48723746380 | Intel Xeon Platinum 8573C | 5 of 5 |
| 48723787041 | AMD EPYC 9V45           | 4 of 5 (1 missed) |
| 48723828367 | AMD EPYC 9V74           | 5 of 5 |

**Prediction 1 missed** (it was "on every runner"); 2 to 5 held on every runner.

1. **Missed on the EPYC 9V45.** `udp3` at 1,000 subscribers and 100 orders/s,
   p99 per repeat: Xeon 8573C 1.44, 1.51, 1.64 ms; EPYC 9V74 1.64, 1.44,
   1.57 ms (both meet the target: complete, 0 gaps, 0 dropped, sender not
   saturated); EPYC 9V45 2.49, 2.75, 2.62 ms (complete, but over 2 ms).
2. **Held.** `udp3` below `cq1` in every repeat on every runner; `cq1` there was
   6.55 to 8.13 ms and missed everywhere.
3. **Held.** Every `udp1` and `udp3` run at 100 orders/s, at 100 and 1,000
   subscribers, was complete with 0 gaps.
4. **Held.** At 1,000 subscribers and 100 orders/s `udp3`'s median order RTT p50
   was 1.11, 2.23 and 1.25 ms against `cq1`'s 0.28, 0.28 and 0.29 ms.
5. **Held.** `udp1` at 1,000 subscribers and 1,000 orders/s: p99 4.98 ms in
   every repeat on the Xeon, 11.0 to 121.6 ms on the 9V45, and INCOMPLETE on the
   9V74 (every subscriber dropped for gaps, p99 1.3 to 1.4 s).

**Also seen, not predicted:** `udp3` at 1,000 subscribers and 1,000 orders/s met
the target on the Xeon (1.64, 1.11, 1.18 ms) and missed on both EPYCs (9V45
2.36, 4.72, 0.79 ms; 9V74 3.80, 1.70, 1.97 ms). `cq1` there was INCOMPLETE in
1 of 3 repeats on the 9V45 and 3 of 3 on the 9V74.

**What follows, as written above:** the README reports the UDP result per model,
labelled with its conditions and the single-host caveat, and says the target is
met over UDP on two of the three CPU models and missed on the third. The reader
cost (`recvmmsg`, fewer wakeups) comes next. Why the 9V45 runner was slower was
not measured; its order RTT p50 for `udp3` was also about twice the others',
which points at the shard's `sendto` (the kernel's copies) as much as the
readers. That is an inference.

**Correction to the addendum (2026-12-11, after review):** its "roughly 9% of
updates were late" is about 8%: ~18 stalls x ~9 orders over 2,000 orders is 0.081.
At 1,000 orders/s it is ~90 orders per stall over 20,000, the same share. The
addendum's text stays as pushed.
