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

## Outcome (2026-12-17, written after the run)

The watcher found the machine quiet at once and ran 17:23 to 17:32Z on the M4, on
AC power, under the HARD lock, at commit `74dd238`, the commit that pushed this
prediction (source clean). Result: `bench/results/m4-3shard-bx-quiet-20261217.json`,
scored in place by `scripts/bx_quiet_score.py`.
The binaries were the build PR 133's timed runs used; `git diff 6ec605d 74dd238 -- src
CMakeLists.txt cmake proto` is empty, so they are this commit's C++. The result's
`commit` names the checkout the scripts ran from.

**6 of 8 claims held.**

| Claim | Held | Measured |
|---|---|---|
| 1 sound | yes | 12 of 12 rows: 0 errors, at least 149,999 messages/s achieved; 6 of 6 engine rows' shard logs replay identically |
| 2 gate met | yes | cool-down readings 0.2 to 0.5 busy cores, waits 1.7 to 15.2 s; the reading just before launch was 0.2 to 0.8 |
| 3 every row's p99 within 50 to 100 µs | no | BX 65.5 to 73.7 µs in all 6 rows; synthetic 81.9 to 102.4, and one synthetic engine row was 102.4 |
| 4 each cell's median p99 within 57 to 82 µs | no | BX engine 73.7, BX echo 65.5; synthetic engine 98.3, synthetic echo 86.0 |
| 5 synthetic engine spread at most 1.5 | yes | 1.09 (94.2 to 102.4 µs), against 5.2 in PR 133 |
| 6 BX / synthetic engine p99 within 0.67 to 1.5 per block | yes | 0.71, 0.72, 0.78 |
| 7 the same for echo | yes | 0.80, 0.81, 0.76 |
| 8 BX engine p99.9 under 1 ms | yes | 155.6 to 229.4 µs |

**The gate did what PR 133's post-hoc split suggested.** With every run starting at
or under 0.5 busy cores, the synthetic engine rows spread 1.09x, against 5.2x.

**By the noise rule, BX is lower than synthetic, in both arms.** Every block's ratio
is below 1 / 1.09: engine 0.71 to 0.78, echo 0.76 to 0.81. The echo rows show the
same gap without matching, so the cause is outside the engine: the transport, the
client, or how each input spreads over connections and shards. This run does not say
which. Claims 3 and 4 failed only on the synthetic side: the band and centre came from
PR 133's quiet rows, 4 of whose 5 were BX or echo.

**Numbers to quote.** The real day through 3 shards at 150,000 orders/s in total,
binary order entry, the client on the same M4, the machine quiet (at most 0.5 busy
cores before each run): RTT p50 21.5 to 22.5 µs, p99 69.6 to 73.7 µs and p99.9 155.6
to 229.4 µs over 3 runs. Every shard log replayed identically.

**Limits.** This measures the cell on a quiet machine, chosen by the gate. It does
not cover the machine in daytime use: PR 133's runs at 1.4 to 1.5 busy cores had p99
up to 426.0 µs.

## Addendum (after Verifier 2's review)

- **What the gate recorded.** Every run started after a cool-down reading of at most
  0.5 busy cores. The reading taken just before launch was 0.2 to 0.8. It was above
  0.5 in 2 of 12 rows: synthetic engine in block 1 (0.8) and synthetic echo in block
  1 (0.6). The BX rows read 0.2 to 0.3 there. So "every run starting at or under 0.5
  busy cores" above means the cool-down reading. The numbers to quote are BX's, and
  every BX run was at or under 0.5 both times.
- **The start.** The watcher did not find the machine quiet at once. Its log, kept
  locally and not committed, has 14 readings, one a minute, from 17:09:49 to
  17:23:12Z: 0.2 to 3.0 busy cores. The run started after three readings in a row
  at 0.2 (17:21:08 to 17:23:12Z).
- **Inside or outside the engine.** In blocks 0 and 1 the engine ratio (0.71, 0.72)
  is below the echo ratio (0.80, 0.81). So most of the gap, not all of it, is there
  without matching: "mostly outside the engine".
- **Added after the run, claims unchanged:**
  - `bx_quiet_score.py`'s summary gained `gate_span` (the wait and both readings,
    overall and per input), which pins the numbers above.
  - `bx_replay_score.py`'s machine spans skip rows with no reading, as its post-hoc
    groups already did.
  - Tests now cover the `--gate` wiring and the no-reading rows.
- **Inputs.** The result file does not record the two inputs' sha256 values. The
  in-process file from PR 133 does, for the same files.
