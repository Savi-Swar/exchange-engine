# Prediction: UDP publish off the order path, on its own thread (2026-12-11)

Written before any run of this study (branch `claude/udp-publisher`, on main
c5b463f).

## Why

The UDP cost study (`2026-12-11-udp-cost.md`, its outcome) found that with 1,000
multicast subscribers on one host, the shard's `sendto` takes 0.43 to 1.07 ms per
order, 67% to 84% of the order RTT, nearly all of it CPU on the shard's thread.
On loopback the kernel copies the packet to every joined socket inside that
call, and the shard made it on the order path, under the engine lock, before
Submit returned.

## The change

- `AsyncUdpPublisher` (`src/exchange/md_udp_async.h`): the order path copies
  each publish's updates into an SPSC ring (1,024 slots of up to 40 updates) and
  returns. One thread, `md-udp-pub`, encodes them and makes the `sendto` calls.
  Packets and their sequence are unchanged.
- That thread spins briefly when the ring is empty, then sleeps on a condition
  variable. A producer wakes it only if it is asleep, including before waiting
  on a full ring.
- It is the server's default. `--md-udp-publisher inline` keeps the old path,
  which is the A/B baseline here.
- The trace gains `t_enq_ns`, the hand-over time, and the report a `queue` stage:
  hand-over to first `sendto`.

On a real network, multicast is replicated by the switch or NIC, and `sendto`
makes one copy. The 1,000-copy `sendto` measured here is a loopback artifact of
running every subscriber on the shard's host. This study moves that cost; it
does not remove it.

## Method

- **Runs:** `CONFIGS=pub scripts/udp_cost_profile.sh BUILD OUT 20 3`.
  - Release build, gRPC on, one binary, one shard, 4 symbols, 1,000
    subscribers, 100 orders/s for 20 s, 3 reader threads.
  - `EXCHANGE_MD_UDP_TRACE_FILE` and md_fanout `--trace --udp-passes`, as in the
    cost study.
  - Configurations `inline` and `thread`, alternating, the order reversed on
    even repeats, 3 repeats per runner.
- **Dispatch:** four GitHub Actions `ubuntu-24.04` runners via offload, fixed
  now, whatever CPU model each draws, each reported per runner with its model.
  One round only, with no second round for a particular model.
- **Metrics, per run:**
  - Order RTT is the report's `rtt` stage (Submit call to return, per order):
    its p50 and p99 over the run's ~2,000 orders.
  - Fan-out p99 is md_fanout's `latency_us.p99` over every delivery (the target
    study's metric; histogram buckets 1/16 of a power of two wide, about 6% near
    1 ms).
  - Also the report's `sendto`, `queue` and `last` stages.

## Predictions

On every runner, unless the prediction says otherwise. "Pair" means the
`inline` and `thread` runs of one repeat on one runner.

1. **Order RTT p50 halves at least:** in every pair, `thread`'s `rtt` p50 is at
   most 0.5× `inline`'s.
2. **Order RTT p50 comes down to what is left:** `thread`'s `rtt` p50 is under
   0.40 ms in every run. RTT minus `sendto` was 0.18 to 0.31 ms in the cost study.
3. **The tail falls too:** in every pair, `thread`'s `rtt` p99 is at most 0.7×
   `inline`'s.
4. **The fan-out does not shorten (recorded, predicted unchanged):** the median
   over repeats of `thread`'s `latency_us.p99` is between 0.8× and 1.25× the
   same runner's `inline` median. One thread still makes every copy. The
   hand-over adds a wake, since at 100 orders/s the thread is asleep between
   orders.
5. **The hand-over is short:** `thread`'s median `queue` stage is at most 100 µs
   in every run. That covers a futex wake of a sleeping thread.
6. **The copies cost the same off the lock:** the median over repeats of
   `thread`'s `sendto` p50 is between 0.75× and 1.33× the same runner's `inline`
   median.

Confidence:

- High on 1 and 5.
- Moderate on 2, 4 and 6. On 2 and 6, the publisher thread competes for 4 cores
  with gRPC, the readers and the order sender. On 4, the wake could move p99
  either way by more than the band.
- Low to moderate on 3. The p99 of order RTT can come from gRPC and scheduling,
  which this change does not touch.

## What follows

- **If 1 holds on every runner:** the publisher thread stays the default, and the
  README's UDP paragraph gives order RTT with it. The paragraph also says plainly
  that the 1,000-copy cost is a loopback artifact and an upper bound.
- **Fan-out p99 is not this change's job.** If it still matters on a model that
  misses 2 ms (the EPYC 9V45 in `2026-12-10-udp-fanout.md`), the next lever is to
  shard subscribers across K multicast groups with K publisher threads, so the
  copies run in parallel. That is noted, not next: the websocket leg comes first
  on the roadmap.
- **If 1 misses anywhere:** the outcome reports what took the time (`queue`,
  `sendto`, or the rest of `rtt`), per runner, before any change of default.
