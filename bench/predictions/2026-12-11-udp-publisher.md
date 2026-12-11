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

## Outcome (2026-12-11)

**Runs.**
- Scored round: four runners at 1518e87, the commit that pushed this file. Every
  dispatch came after that push. Offload runs:
  - 48824014187, 48824038975, 48824089690: AMD EPYC 7763.
  - 48824064256: Intel Xeon 6975P-C.
- Every run was complete, with no gap, drop or order unmatched to a publish.
- Result: `bench/results/udppub-gha-48824014187-20261211.json` (both rounds, raw
  JSON per runner, scored cells, summary).

**Scored, four runners:**

1. **Held on 4 of 4.** Order RTT p50 went from 0.81–1.62 ms inline to
   0.20–0.38 ms with the thread, 0.18× to 0.43× per pair.
2. **Held on 4 of 4.** The thread's highest run median was 0.38 ms.
3. **Held on 2 of 4.** RTT p99 ratios were 0.34× to 0.80×. Two runners had a pair
   above 0.7×.
4. **Held on 4 of 4, at the edge, and in the bad direction.** The thread's fan-out
   p99 was 1.10× to 1.25× inline's, the median of repeats per runner. One runner
   sat exactly on 1.25× (histogram buckets 1.31 against 1.64 ms). On EPYC 7763
   48824089690 inline stayed under 2 ms (1.90–1.97 ms) and the thread went over
   (2.03–2.10 ms).
5. **Held on 4 of 4.** The thread's median `queue` (hand-over to first `sendto`)
   was 20–30 µs, against about 2 µs inline (encoding only).
6. **Held on 4 of 4.**

**A fix after the scored round, and a confirmation round.** The CI-equivalent at
1518e87 failed its ThreadSanitizer build. GCC's `-Wtsan` rejects
`atomic_thread_fence` under `-fsanitize=thread`, and `-Werror` is on. f088492
replaces the fence handshake with a mutex-and-notify wake: after its pushes, the
producer takes the condition variable's mutex for an empty critical section and
notifies. The async tests now also run in CI's TSan job.

Four more runners at f088492, same command and rules, not scored:
- 48834021984: EPYC 7763.
- 48833972239, 48833998358, 48834048253: Xeon 6975P-C.
- 2, 5 and 6 held on 4 of 4.
- 1 and 4 held on 2 of 4:
  - RTT p50 ratios were 0.20× to 0.55×. The two Xeons that missed had a fast
    inline `sendto` (0.41–0.46 ms), so there was less to take off.
  - Fan-out p99 ratios were 1.11× to 1.31×.
  - The EPYC 7763 went over 2 ms with the thread (median of repeats 2.03 ms,
    range 1.97–2.10 ms) and not inline (1.51–1.84 ms).
- 3 held on 2 of 4.

**What the numbers say.**
- The thread takes the copies out of the order RTT, but not all the way down. On
  the Xeons its RTT p50 was 0.28–0.38 ms, against 0.20–0.27 ms for inline RTT
  minus inline `sendto` in the same pairs.
- The fan-out gets slower on every runner, by more than the 20–34 µs hand-over.
  The order stage before the hand-over (intended send to hand-over) was 3 to
  154 µs longer with the thread, per pair over both rounds. This data does not
  say why; contention for the 4 vCPUs between the copying thread, gRPC and the
  client is a guess, not measured.

**What follows, and a departure from the plan above.** The plan said:

> If 1 holds on every runner: the publisher thread stays the default, and the
> README's UDP paragraph gives order RTT with it.

1 held on every scored runner, and **the plan is not followed: inline stays the
server's default**, and `--md-udp-publisher thread` is the option. Decided with
the control session after the scored round. The reasons:
- **Fan-out p99 is the roadmap metric** (1,000 subscribers at p99 < 2 ms). The
  thread made it worse on every runner and pushed two runners, one per round,
  from under 2 ms to over.
- **On a real network the gain mostly disappears.** The switch or NIC replicates
  multicast, and `sendto` makes one copy. Taking a few µs off the order path does
  not pay for a thread wake on every feed update. The 1,000-copy `sendto` is a
  loopback artifact and an upper bound.
- **Keeping existing behaviour** is the conservative direction.

The code stays, tested and in CI. Noted levers, not next:
- **The 20–34 µs hand-over.** Spinning briefly before parking would cut it, at
  the cost of a busy core.
- **The fan-out on a slow model.** K multicast groups with K publisher threads
  would make the copies in parallel.

The websocket leg is next on the roadmap.

**Notes added after review (2026-12-11).** The text above stays as pushed.
- **"3 to 154 µs" longer before the hand-over:** per pair, the thread run's
  (`order` p50 − `queue` p50) minus the inline run's, over both rounds. That is a
  difference of medians, not a median of per-order differences.
- **What the plan's rule would have done:** made the publisher thread the default.
  Fan-out p99 would then be 1.10× to 1.25× inline in the scored round (1.11× to
  1.31× in the confirmation round), with order RTT p50 at 0.18× to 0.43× (0.20×
  to 0.55×).
- **Reproducing the scored cells:** `python3 scripts/udp_publisher_score.py
  bench/results/udppub-gha-48824014187-20261211.json` recomputes them from the raw
  runner blocks in the result file and checks them against the committed ones.
