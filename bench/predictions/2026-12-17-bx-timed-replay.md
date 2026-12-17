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
