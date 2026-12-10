# Prediction: folding `own_` and `live_` into the book (2026-12-10)

Written before the runner A/B. Design: DESIGN.md section 16 and the reviewed
design note (`exchange-own-live-fold-design-2026-12-10.md`, shared notes).

## Change

- **Base:** `baa3a0f` (`0e7820f` and a proto comment), main plus the measurement tools: `replay --md --loops`,
  `Info.resting_orders` and `scripts/mem_per_order.py`. Matching, routing and
  the feed are unchanged from `5bafb78`.
- **New:** the fold on top of the base.
  - The server's `own_` map is gone; executions route from the book's per-event owners.
  - The market-data builder's `live_` map is gone; it reads the side, price and remaining of the order each event touches from the same owners.
  - State images become `EEXIMAG3`; v2 images are migrated with checks.

## What was seen before this file (Mac, diagnostics only)

- `mem_per_order.py` smoke on the base: `fixtures/flow_20k.bin` x 15 passes,
  96,675 resting orders, 202.7 B per resting order (r² 0.989). The new build was
  not measured.
- `fold_ab.py` smoke, in-process only, at the small size: `--loops 5`, about
  32k resting, 2 runs each. Base 13.3M msgs/s, new 21.8M (+64%).
- That size is not the measure. The measure is ten times the book on another
  CPU, so the number above only sets the expectation below.
- At `--loops 20` both builds gave the same events (475,643) and the same
  market-data update count (499,078) at 128,900 resting orders.

## Run

`scripts/fold_ab.py` on one Actions runner (offload), both builds built there
with gRPC:

- **Settings:** 6 repeats, seed 20261210. Per measure, 3 repeats run base first
  and 3 new first, in a seeded random sequence, recorded in each row. Every row
  records its CPU model.
- **memory:** `mem_per_order.py`, one shard, 24 symbols, `bench/flow_600k_24sym.bin`
  (`gen-flow -n 600000 -k 24 -s 1`) x 5 passes by `loadgen --loops`. The value is
  the slope of RSS over resting orders.
- **inproc:** `replay fixtures/flow_20k.bin --md --loops 50 --warmup 1 --repeat 5`
  (about 320k resting at the end). This is risk, engine and market-data builder
  on one thread. The value is the median msgs/s of the invocation.
- **e2e:** `uv run e2e`, 3 shards, 24 symbols, the 600k flow at 150,000 msgs/s,
  repeat 1. It is a guard on RTT, not a target.

Scoring: base and new medians, pooled and per first arm, with the change and the
number of repeats where new did better.

## Predictions

1. **Memory per resting order falls by more than half.**
   - Base 185 to 225 B.
   - New 55 to 95 B.
   - Change −55% to −75%, pooled and in each order.
   - New lower in 6 of 6 repeats.
2. **The in-process path gets faster at about 320k resting.**
   - New over base +30% to +150%, pooled and in each order.
   - New faster in 6 of 6 repeats.
   - Both arms report identical `events` and `md_updates` in every row.
3. **e2e does not move.**
   - New median RTT p99 within 0.8 to 1.25 times the base's.
   - p50 within 10%.
   - Both arms: 0 errors, every shard log reproduced, achieved rate within 2% of each other.

## Decision rule (fixed now)

**The change merges only if all three hold:**

- **memory:** new at least 30% below base, pooled and in each order, and lower in at least 5 of 6 repeats;
- **inproc:** new not below 0.97 times base, pooled or in either order. A slowdown blocks the change.
- **e2e:**
  - new p99 at most 1.25 times base pooled;
  - 0 errors;
  - every log reproduced.

**Correctness gates, independent of the numbers:**

- the C++ and Python suites, including the v2 migration and refusal tests and the cross-account routing tests;
- the live mixed-version replica test in both directions;
- the chaos smoke (leader kills) on the new build;
- the CI equivalent.

If memory misses the bar but nothing else fails, the result is reported as it
is, and the change does not merge on memory grounds.
