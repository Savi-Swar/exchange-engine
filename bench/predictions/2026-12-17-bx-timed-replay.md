# Prediction: the Nasdaq BX day, timed (2026-12-17)

Written and pushed before any timed run. The outcome goes below, never above.

## What is measured

The 4,811,565 records converted from Nasdaq BX's full day of 2019-12-30 (PR 130,
`exchange_tools.itch --top 24`; the file stays in gitignored `data/itch/`, sha256
`f74995de5b482874e4fa225c8a27e75fad17f7df2dfe66a7f342aa216cf5eb9b`), against
synthetic flow of the same size and symbol count (`gen-flow -n 4811565 -k 24 -s 1`,
`bench/flow_4811565_24sym.bin`, sha256
`8b0aa5ab18174328f469164999bc53438a2b4745183b81928900c79ed1976795`).

Two measurements, both on the Apple M4 under the HARD bench lock, on AC power,
cool-down gated, with load, busy cores, memory and Spotlight recorded per run:

- **A. The server's per-message path in process:** `replay FILE --symbols 24 --md`
  (risk, the engine and the market-data builder, as the shard runs them; fast
  book). Throughput: 11 processes per input, alternating which goes first, each
  `--repeat 3`, the process's median run. Per-message latency: 3 processes per
  input with `--latency --repeat 3` (steady_clock around each message; the clock
  ticks every 41 ns here).
- **B. End to end:** 3 shards, binary order entry, the shared binary client, at
  150,000 messages/s in total (`scripts/m4_3shard.py --mode binary`), with
  `loadgen --pace file`: message n of the file goes out at start + n / rate, so
  the BX day keeps its own interleaving of symbols and one total rate. (The
  default paces every symbol at rate / 24, so BX's symbols, 94,172 to 614,578
  records each, would end one by one and the offered rate would fall.) Both
  inputs are client variants of one run: each with an engine and an echo arm,
  3 rotated blocks. Every engine run's shard logs are replayed.

Shards take symbol s mod 3. BX gives them 39.3%, 31.1% and 29.6% of its records
(shard 0 about 59,000/s at 150,000/s); the synthetic flow gives each a third.

## What I already saw (untimed)

One functional run of each file, on battery and through `guarded`, so not a
measurement: BX 10.3M messages/s, p50 80 ns, p99 208 ns, p99.9 248 ns, 8 orders
resting at the end; synthetic 4.8M/s, p50 160 ns, p99 496 ns, p99.9 864 ns, with
1,544,278 resting at the end. The real day keeps a small book (peak 1,277 live
orders over its 24 stocks, from the converter's stats); the synthetic flow's
book only grows. So A compares book sizes as much as order mixes, and the
claims below are written knowing that run.

## Claims

A. In process (replay, `--md`, fast book)

1. BX's throughput, median of its 11 processes, is at least 1.5x synthetic's,
   and the two ranges of 11 do not overlap.
2. BX's per-message p99 and p99.9 are below synthetic's in every latency run.
3. BX's per-message p99.9 is under 1 µs in every latency run.
4. Every BX run gives 4,923,747 events and 112,129 trades (PR 130's figures).

B. End to end (3 shards, binary, 150,000/s, `--pace file`) 5. Sound: every run, both inputs and both arms, has 0 errors and achieves at
least 99% of the offered rate, and every engine run's shard logs replay to
the same events. 6. BX's engine RTT p99 is under 1 ms in every run. 7. BX's engine RTT p99 is within 0.67x to 1.5x of synthetic's in each block. 8. The echo arms (no matching) are within 0.67x to 1.5x of each other in each
block. 9. Matching is a small part of the RTT: BX's in-process p99 (median of its
latency runs) is under 1% of BX's engine RTT p99 (median of its runs).

## Noise floor and how a difference is read

- A: each input's 11 throughput figures are its own noise floor; a difference is
  stated only when the two ranges do not overlap.
- B: the synthetic engine arm's 3 runs give its run-to-run spread (max / min of
  RTT p99). A BX-to-synthetic difference is stated only when all three per-block
  ratios fall on the same side of 1 and outside that spread; otherwise the two
  are reported as not distinguishable at this size.
- A claim fails if any run breaks it. Ranges in the outcome cover every run.

## Limits, known before

- The converter drops ITCH's timestamps (DESIGN.md 5.6), so B replays the day's
  order sequence at a constant rate, not its real timing or bursts.
- 24 stocks of one venue on one day; BX is a small venue.
- One machine, shared by every process (client and shards); macOS, not the Linux
  the service would run on.
- B has no server-side trace for an unreplicated shard; A is the server-side
  number, B the end-to-end one.

## Outcome (2026-12-17, written after the runs)

Run 15:07 to 15:37Z on the M4, on AC power, under the HARD lock, at commit
`deeb216` (C++ as pushed at `a153aca`). All 40 runs started with the cool-down
gate met (at most 1.5 busy cores); the 1-minute load before them was 2.52 to
4.66. Results: `bench/results/bx-inproc-20261217.json`,
`bench/results/m4-3shard-bx-20261217.json`; scored by
`scripts/bx_replay_score.py` into `bench/results/bx-replay-score-20261217.json`.

**5 of 9 claims held.**

| Claim | Held | Measured |
|---|---|---|
| 1 BX throughput at least 1.5x synthetic's, ranges apart | yes | median 11,635,592 vs 6,281,431 messages/s (1.85x); 10,546,807 to 12,323,378 vs 5,641,083 to 6,513,878 |
| 2 BX p99 and p99.9 below synthetic's in every latency run | no | medians 208 vs 416 ns (p99) and 448 vs 704 ns (p99.9), but one BX run had p99 576 ns and p99.9 4,864 ns, over synthetic's lowest (368 and 640 ns) |
| 3 BX p99.9 under 1 µs in every latency run | no | 368 to 576 ns in 8 of 9 runs; the ninth stalled once for 10.6 ms (its max) and had 4,864 ns |
| 4 every BX run gives 4,923,747 events and 112,129 trades | yes | all 42 runs (33 throughput, 9 latency) |
| 5 sound | yes | 12 of 12 rows: 0 errors, at least 149,999 messages/s achieved; 6 of 6 engine rows' shard logs replay identically |
| 6 BX engine RTT p99 under 1 ms in every run | yes | 63.5 to 360.4 µs |
| 7 BX / synthetic engine RTT p99 within 0.67 to 1.5 in each block | no | 1.52, 0.149, 0.85 |
| 8 the echo rows' ratio within 0.67 to 1.5 in each block | no | 0.72, 0.45, 0.82 |
| 9 BX in-process p99 under 1% of BX's engine RTT p99 | yes | 208 ns is 0.30% of 69.6 µs |

**The noise floor decides 7 and 8.** The synthetic engine rows' p99 spread
5.2 times across its 3 runs (81.9 to 426.0 µs), so by the rule above no
BX-to-synthetic difference end to end is stated, in either arm. Claims 7 and 8
failed on run-to-run noise, not on a difference between the inputs.

**What the spread follows (not predicted; read after the runs).** Split by the
busy cores the cool-down last saw before each run: the 5 rows that started at
0.5 to 0.8 had RTT p99 57.3 to 81.9 µs, and the 7 that started at 1.4 to 1.5
had 155.6 to 426.0 µs. Both inputs and both arms are in each group. In the
first group the client's sender was at most 10.5 to 10.7 ms behind its
schedule; in the second, 13.9 to 97.2 ms. So the end-to-end tail on this
machine is set by what else is running, and the gate (at most 1.5 busy cores)
is too loose for a 3-shard tail; a later run should gate near 0.5.

**Numbers to quote.** The real day through 3 shards at 150,000 orders/s in
total, binary order entry, the client on the same machine: RTT p50 20.5 to
22.5 µs, p99 63.5 to 360.4 µs, p99.9 0.28 to 2.75 ms over 3 runs, every shard
log replayed. In process, the server's per-message path runs the day at 11.6
million messages/s, p99 208 ns. The in-process gap to synthetic is mostly book
size: the day keeps at most 1,277 live orders over its 24 stocks, while the
synthetic book only grows (1,544,278 resting at the end).

### Addendum (2026-12-17, after Verifier 2's review)

**What was on GitHub before the runs.** Only this prediction (`31388f6`, pushed
07:11Z) and `loadgen --pace file` (`a153aca`, on the PR branch at 10:25Z). The
driver and scorer (`ff62ff6`) and the run's commit (`deeb216`, docs) were
committed locally before the runs but first pushed after them, with the results.
`de8482a` then changed the scorer after the runs: it added the summary keys
`rtt_range_ns` and `post_hoc_by_start_busy`, and the review added
`machine.cool_down_cpubusy`, `machine.cpubusy_before_launch` and
`busy_before_launch`. Scored with `ff62ff6`'s scorer, the same two result files
give the same nine claims, and every key both versions have holds the same value.

**Busy cores at the start, two readings.** The gate's last reading (the cool-down)
was 0.5 to 1.5 busy cores for all 40 runs. The reading taken just after it, right
before launch, was 0.5 to 4.6, and above 1.5 in 26 of the 40. The post-hoc split
above uses the cool-down's reading. By the pre-launch reading the two groups are
0.5 to 1.1 and 1.4 to 4.6, so the split stands either way.
