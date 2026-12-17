# Prediction: the BX day through 3 shards on a quiet M4 (2026-12-17)

Written and pushed before any timed run, together with the gate (`--gate`) and the
scorer. The outcome goes below, never above.

## Why

The timed BX day (PR 133, `bench/predictions/2026-12-17-bx-timed-replay.md`) ran
its 3-shard cell with the cool-down gate at 1.5 busy cores. Its 12 rows split by the
cool-down's last reading. The 5 that started at 0.5 to 0.8 busy cores had RTT p99
57.3 to 81.9 µs. The 7 that started at 1.4 to 1.5 had 155.6 to 426.0 µs. Both inputs
and both arms were in each group, and the synthetic engine rows spread 5.2x, so the
inputs could not be told apart. That split was read after the runs. This run tests it.

## What is measured

The same cell, the same inputs and the same build as PR 133's 3-shard part (C++
unchanged since `a153aca`):

- **Inputs:**
  - BX: `data/itch/bx_20191230_top24.bin`, sha256
    `f74995de5b482874e4fa225c8a27e75fad17f7df2dfe66a7f342aa216cf5eb9b`.
  - Synthetic: `bench/flow_4811565_24sym.bin`, sha256
    `8b0aa5ab18174328f469164999bc53438a2b4745183b81928900c79ed1976795`.
- **The cell:** `scripts/m4_3shard.py --repeat 3`, 3 shards, binary entry, 150,000
  orders/s in total, `loadgen --pace file`. Clients `bx` and `synthetic`, each with
  an engine and an echo arm, in 3 rotated blocks: 12 rows.
- **Only change: the gate.** `--gate 0.5 --gate-cap-s 600`: before each run, wait
  until at most 0.5 cores are busy, for up to 10 minutes, then run anyway. Each
  row records the wait, the cool-down's last reading, and the reading just before
  launch (`machine_before.cpubusy`).
- **Where and when:** on the Apple M4, on AC power, under the HARD bench lock. It
  starts once the machine has stayed at or under 0.5 busy cores for 3 minutes in a
  row, overnight if need be.

## Claims

1. **Sound:** every row has 0 errors and achieves at least 99% of the offered rate,
   and every engine row's shard logs replay to the same events.
2. **Gate met:** every row's cool-down reading is at most 0.5 busy cores (no row
   runs at the 10-minute cap).
3. **The quiet band:** every row's RTT p99, both inputs and both arms, is between
   50 and 100 µs.
4. **Its centre:** for each input and arm, the median RTT p99 of its 3 rows is
   within 57 to 82 µs, the range of PR 133's 5 quiet rows.
5. **Run to run:** the synthetic engine rows' spread (max / min RTT p99) is at most
   1.5, against PR 133's 5.2.
6. **Real vs synthetic, engine:** in each block, BX's engine RTT p99 over
   synthetic's is within 0.67 to 1.5.
7. **Real vs synthetic, echo:** the same holds for the echo rows.
8. **BX engine p99.9:** under 1 ms in every run.

## Noise floor and how a difference is read

The rule is PR 133's. The synthetic engine rows' spread (max / min RTT p99) is the
floor. A BX-to-synthetic difference is stated only when all three per-block
ratios fall on the same side of 1 and beyond that spread, for the engine and the
echo arms separately. Otherwise the two are reported as not distinguishable.

## Scoring

`scripts/bx_quiet_score.py build|check RESULT.json`, pushed with this file. It
reuses `scripts/bx_replay_score.py`'s end-to-end summary and adds the claims
above. A claim that needs a figure a row did not record is false.

## Limits, known before

- **Selection:** the run starts only when the machine is quiet, so it measures the
  cell on a quiet machine. It does not measure the machine Savi uses during the day.
- **Single host:** one host and one macOS, with the client and the shards on it.
  The converter drops ITCH's timestamps, so this is a constant rate, not the day's
  bursts.
