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

## Outcome

**Provenance.**

- This file and the change were committed in `8029deb` at 15:57:26Z and pushed
  to `claude/own-live-fold-precheck` at 15:58:21Z.
- Offload run `48586851049` was created at 15:58:38Z.
- Base `baa3a0f` was pushed at 15:55:40Z.
- The Mac diagnostics listed above came before this file. Nothing else ran
  before the runner.

**Run.** AMD EPYC 9V45, 4 vCPU, kernel 7.0.0-1020-azure, uptime 2 min at the
start of the A/B. Both builds were built on the runner. The 600k flow's sha256
is `aa88e5c7…`. Result: `bench/results/fold-ab-gha-48586851049-20261210.json`
(`summary` holds the scoring; `rows` holds each repeat with its order).

| measure | base median | new median | change pooled | base first | new first | new better |
|---|---|---|---|---|---|---|
| memory (B per resting order) | 208.9 | 75.9 | −63.7% | −63.6% | −63.4% | 6 of 6 |
| inproc (msgs/s, 322,142 resting) | 4.60M | 8.15M | +77.3% | +64.6% | +71.3% | 6 of 6 |
| e2e RTT p99 (µs) | 1,114 | 1,049 | −5.9% | −5.9% | −5.9% | 4 of 6 |

1. **Held.**
   - Base 208.9 B, inside 185 to 225.
   - New 75.9 B, inside 55 to 95.
   - −63.7% pooled, and −63.6% and −63.4% by order, all inside −55% to −75%.
   - New lower in 6 of 6.
   - The memory runs grew to 953,088 resting orders; the fits had r² 0.985 to 0.995.
2. **Held.**
   - +77.3% pooled, and +64.6% and +71.3% by order, all inside +30% to +150%.
   - New faster in 6 of 6.
   - Every row's two arms had identical events (1,189,243) and market-data updates (1,247,851).
3. **Held, with a caveat on the rate.**
   - New p99 0.94 times the base's.
   - p50 median 754 µs (new) against 770 µs (base): 2% apart, inside 10%.
   - 0 errors, and every shard log reproduced (3 of 3 in each of the 12 runs).
   - Median achieved rate 27,402 (base) against 27,640 msgs/s (new), 0.9% apart.
     - By first arm: 27,211 against 27,248 when base ran first, and 27,593 against 27,655 when new ran first.
     - Scored per repeat instead, 2 of 6 repeats were more than 2% apart: 2.2% (repeat 3) and 4.8% (repeat 4). The prediction did not say which; this scores it on medians.

**Not predicted.**

- The e2e runs reached about 27,600 msgs/s of the 150,000 offered, and were
  saturated: the median response time against the schedule was 8.6 to 9.1 s in
  both arms. The rows do not say whether loadgen or the shards were the limit.
  That loadgen on a 4-vCPU runner with three shards beside it could not send
  faster is an inference, not measured. So the guard says RTT does not move at
  that load. It says nothing at the README's
  rate.
- Its percentiles are histogram buckets (754 and 786 µs; 1,016 to 1,245 µs at
  p99), so a one-bucket step is about 6%.

**Correctness gates.**

- In the same job, with both builds: `test_mixed_versions.py`, the cross-account routing tests and the replay tests, 11 passed.
- Chaos smoke on the new build with `--snapshot-every 500` (EPYC runner):
  - 10 leader kills, 51 images taken, 3 installed;
  - 0 acknowledged orders lost, 0 accepted twice;
  - inputs and events identical across replicas, every log replaying identically;
  - failover median 70.8 ms, max 147.0 ms.
  - Result: `bench/results/fold-chaos-smoke-gha-48586851049-20261210.json`.
- CI equivalent at `8029deb`: offload run `48586860282`, rc=0.

**Decision, by the rule above: merge.**

- Memory is 63.7% lower overall and in each order, and lower in 6 of 6.
- inproc is faster.
- e2e p99 is 0.94 times the base's, with 0 errors and every log reproduced.
- Every correctness gate passed.
