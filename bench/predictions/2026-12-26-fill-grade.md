# Prediction: backtest fill estimators against the BX day's true queue (written before any BX dispatch)

Written 2026-12-26, before any dispatch of Project B on the BX day. The scorer is
`scripts/fillgrade_score.py`; its constants are this file's numbers. The job is
`scripts/fillgrade_job.sh --bx`, the tool `itch_fillgrade` (`src/itch/fillgrade.h`), the
reduction `scripts/fillgrade_summarize.py`. The result goes in
`bench/results/fill-grade-bx-<date>.json` (the scorer's `build` output) and under
`## Results` below, whichever way it comes out. Nothing above `## Results` is edited after
this file is pushed; corrections go in a dated addendum.

## What is measured

DECISIONS.md D23 to D29, unchanged: for 50 BX stocks and 1,000 seeded placement times
each, a buy and a sell at each time, a regular order (back of the best level) and a front
order, truth from the handler's per-order FIFO (D24), and seven estimators fed only their
own data (D25): `on_touch`, `on_through`, `queue_none`, `queue_prorata`, `queue_all`,
`queue_power2`, `l3_fifo`. Each order's value is the execution price against the BX mid
60 s after its fill, in ticks of $0.01, 0 if it does not fill (D28). QV, the value of
queue position, is the front orders' mean value minus the regular orders'. An estimator's
P&L error is its mean value minus truth's, per placement.

## What has been seen before writing this

- **The day, by Project A** (D23): the past-display class (2,686 C executions one cent
  past the display price, `bench/results/itch-truth-bx-20261224.json`) and the day's
  shape. That class is the main way `l3_fifo` differs from truth, so **claim 4 about
  `l3_fifo` is informed by those counts, not blind**.
- **No Project B figure on the BX day**: no estimator's fills, queue error, value or QV
  has been computed on it, on the Mac or a runner.
- **The synthetic dry run** (below): figures from a generated day, which say nothing
  about BX and set no band here. They show the pipeline runs end to end on a runner and
  how long it takes.

## Choices D24 to D26 leave open, fixed here

These are what the code does; they add to D24 to D26 and change none of them.

1. **Trading state:** a stock with no H message yet counts as trading (`T`). An H to any
   state other than `T` withdraws its live orders, and placements while not in `T` are
   skipped and counted.
2. **`queue_power2` floor:** after a cancel, Q̂ is floored at 0 (hftbacktest's estimate can
   go below 0 when front > back; there a negative front fills at the next trade). Here the
   next print at p of any size then fills (v > Q̂ = 0): the same outcome.
3. **A replace at the same price** is one net size change at p: a drop counts as a cancel
   of the difference to the queue models, a rise is behind the order. A replace to another
   price is a cancel at the old price and an add at the new one (truth: the order loses
   its place, D24).
4. **An emptied level** sets every queue model's Q̂ to 0, so a print at p in the same
   nanosecond fills it (that model's own fill event, D24); otherwise every arm still live
   is withdrawn at the emptying's timestamp once the nanosecond ends.
5. **Clock order:** everything stamped t is decided on the book after every message
   stamped before t and before the first message stamped t or later: placements, then
   queue samples, then the 15:59:00 cutoff. A markout at fill + h reads the book after
   every message stamped at or before fill + h; if one side is empty then, the last
   two-sided mid before (counted: `markouts_one_sided`).
6. **Queue samples** at 1, 5, 10, 30, 60 s are taken while truth is live and its level has
   not emptied, for each queue model that is still live.
7. **Candidates:** an E or C in 09:30 to 10:00 counts toward a stock's rank only when its
   reference is on the book. The large-tick share is over all 1,800 one-second samples. A
   stock with no bid at any sample is left out with the under-$1 stocks.
8. **A skipped placement time** (one side empty, a locked or crossed book, or not in `T`)
   skips both sides and is counted once.
9. **Seeds:** placement times use splitmix64 with **seed 1**, uniform in
   [10:00:00, 15:30:00) by the high 64 bits of a 128-bit product, sorted; the bootstrap
   resamples stocks **10,000** times with Python's `random.Random(1)`.
10. **The front order** fills on E or C executions at p, printable or not, and on P (rule
    c); `on_touch` sees prints only (E, printable C, P), on either side. They differ by
    non-printable executions and by prints on the other side of a locked book.

## Claims

Each reads the "all" group (the 50 stocks) at the 60 s markout. "Held" needs every part.

1. **Primary: a fill-on-touch backtest overstates P&L by at least half the value of queue
   position.** QV's 95% bootstrap interval lies above 0, and the lower end of `on_touch`'s
   P&L error as a multiple of QV (the ratio computed in each resample, D28) is at least
   **0.5**. If QV's interval does not lie above 0, the claim is **undefined** and counts as
   not held. A note on its risk: `on_touch`'s rule is close to the front order's (choice
   10), so when QV is well above 0 its multiple sits near 1 by construction. The claim's
   risk is mostly that one BX day gives a QV whose interval reaches 0 (Moallemi and Yuan
   pooled 30 days of 2013 Nasdaq; BX's queues are thinner).
2. **`on_through` is pessimistic by design.** It fills only on a print past p, which a
   regular order at the best sees only when a sweep goes through its level, so it misses
   most true fills. Held when the upper end of its fill rate minus truth's 95% interval is
   below 0 and its fill rate is at most **0.5** of truth's regular fill rate. Its P&L
   error's sign is reported, not claimed: the fills it misses can be worth less than
   nothing.
3. **`queue_all` is the most optimistic queue model.** Its P&L error's 95% interval lies
   above 0, and its absolute P&L error (point value) is the largest of the four queue
   models. Reason: it treats every cancel at p as ahead of the order, while orders that
   join behind and cancel soon after are common.
4. **`l3_fifo` is close to truth (informed: D23).** Its precision and recall against truth
   are both at least **0.9**, and the point value of its P&L error as a multiple of QV is
   within ±**0.25**. Undefined, counted as not held, if QV's interval does not lie above 0.
5. **Rule (c) never fires first while displayed orders are at p.** The count of regular
   orders whose truth fill came first from a P at or past p while their level still held a
   displayed order is 0, as BX's price/display/time priority implies (D24). If it is not 0,
   the headline metrics are also reported with (c) off (the summary's `c_off`), as D24
   set before the run.

## Reported, not scored

Everything else the summary holds, for both groups: fill rates, the confusion counts,
precision and recall, fill-time error, queue-position error by age, bias direction, the
P&L error split (false fills, missed fills, timing), multiples of QV and of the mean
half-spread, the 1 s and 10 s markouts, the counts of stocks with under 10 and with no
truth fills. QV in the large-tick group is set beside Moallemi and Yuan's Table 3 range
(gap 0.05 to 0.17 ticks, nine large-tick Nasdaq stocks, 2013) as a comparison, not a
claim.

## Run, voids and stopping rule

- **Job:** `offload -L -t 30 -n Savi-Swar/exchange-engine <pinned 40-character SHA> bash
  scripts/fillgrade_job.sh --bx`, one dispatch in flight. The runner downloads
  `20191230.BX_ITCH_50.gz` (D17): HEAD content-length **390,561,039**, the same size on
  disk, and sha256 `b7a56dafeaa8300308e24828b21f5595909b0fff3b5182b5c2f160917f76302f`, or
  it stops. The file and the per-order rows sit in their own directory outside the upload
  folder and are deleted when the job ends; the upload holds the tool's aggregate counts,
  the summary and the host record only (D11, D29). Nothing is timed; the CPU model is
  recorded, not gated.
- **Void** (the scorer's `void_reasons`): a mode other than `bx`; the sha256 not recorded
  as matching; another input name or size; any tool setting other than these (placement
  seed 1, 50 stocks, 1,000 times per stock, $1.00, the 09:30 to 10:00 window, placements
  10:00 to 15:30, cutoff 15:59, no prefix cut); a bootstrap other than 10,000 resamples,
  seed 1, over stocks; fewer than 50 stocks chosen; any placement after the input's end;
  any markout with no mid at all; the summary's input, settings, handler or counts not
  the tool's; the summary's order or stock count not the tool's.
- **Attempts:** the scored result is the first dispatch that completes (`--- rc=0` and the
  job's `fillgrade_job ok` line) with no void reason. A dispatch with no result may be
  repeated twice, three dispatches at most; an offload exit 75 is not a dispatch. No
  dispatch after a result. Three dispatches without a result: "not measured".
- **What is committed:** the scorer's output, which embeds the three uploaded files
  (aggregates only), plus a README section that leads with claim 1's verdict and reports
  every missed or undefined claim as such.

## Synthetic dry run

The claims and bands above were drafted before any dry run finished; nothing below
changed them. Four synthetic dispatches of `scripts/fillgrade_job.sh --synthetic 5000000`
(a generated day from `src/itch/fillgrade_synth.h`, 60 stocks, one under $1, one halted
for 10 minutes; no Nasdaq data):

- offload 51916655573 (c8e1303): the GCC build failed with its output hidden. Fixed in
  51f7e65 (`__int128` marked `__extension__` for `-Wpedantic`; the job prints a failed
  build's log).
- offload 51918121893 (51f7e65): ran, but the synthetic day ended before 10:00 (the
  event clock overflowed 64 bits past about 790,000 events), so 45,139 placement times
  came after the input's end. The scorer's `skipped_after_end` void is the rule that
  catches this on a real day. Fixed in 8474e93, with a test.
- offload 51918985259: a quoting mistake in the offload command; nothing ran.
- offload 51919680328 (51f7e65 plus 8474e93's two-file patch, carried in the command):
  `--- rc=0`, `fillgrade_job ok`, nothing left running. 5,605,285 messages, 0 handler
  anomalies, 50 stocks chosen (1 left out under $1), 24 large-tick, 93,264 placements,
  0 after the end, 0 markouts with no mid. The tool's pass took 1.6 s (peak RSS 342 MB),
  the reduction 16 s with 10,000 resamples and the (c)-off view (the synthetic day has
  P trades before the display on purpose, 50 such fills). Python 3.14.4, AMD EPYC 9V45.
  The scorer, run on these synthetic aggregates as a smoke, voids them (mode synthetic,
  no sha256, another input); its synthetic verdicts say nothing about BX.

The BX day has 29,156,757 messages (`bench/results/itch-facts-bx-20261224.json`), about
5 times the synthetic day's, so the job (setup, a 390 MB download, the pass and the
reduction) should end well inside the 30-minute limit and near D29's 10 minutes.

## Results

(empty until the scored dispatch)

## Addendum, 2026-12-26 (before the pin; written after Verifier 2's review of PR 219, before any BX dispatch)

Nothing above changes, and no claim, band, void rule or scorer line changes. This
addendum records four things.

1. **The input record (a code fix, not a change of rule).** The text above names the file
   `20191230.BX_ITCH_50.gz` and requires 390,561,039 bytes "on disk". The job saved the
   download as `day.gz`, and the tool recorded that name with the decompressed size, so
   every BX dispatch would have been void under the scorer's "another input name or size"
   rule. The fix is in the tool and the job, not the scorer. The job now keeps the file
   under its real name. The tool records `input.bytes` as the file's size on disk; the
   decompressed stream is still counted as `handler.bytes_fed`. A test runs a gzip file
   through the built tool, named and passed as the job passes it, and puts the tool's
   input and settings into `void_reasons`. Only the size differs, because the test file
   is not the day. With that size, `void_reasons` returns nothing.
2. **What claim 1 tests.** `on_touch`'s rule is close to the front order's (choice 10), so
   whenever QV's interval lies above 0, `on_touch`'s multiple of QV sits near 1 by
   construction. Claim 1 is therefore, in substance, a test of whether QV's 95% interval
   lies above 0 on this day. It is not an independent finding about fill-on-touch
   backtests. Any README verdict on claim 1 will say both of these things.
3. **The README's order (presentation only).** The section above says the README "leads
   with claim 1's verdict". This addendum replaces that order and nothing else. Claim 1
   stays the primary claim of the frozen text, and the scorer's `primary` field still
   reads it. This is not a re-designation after the fact: the order is fixed here, before
   the pin and before any BX output exists. The README will lead with the results that
   could go either way, in this order:
   - (a) **Which L2 queue model comes closest to the true L3 queue position.** The summary's
     queue-position error for `queue_none`, `queue_prorata`, `queue_all` and `queue_power2`
     at the 1, 5, 10, 30 and 60 s ages, in shares and as a fraction of the level. This is
     reported, not scored, and no band is set for it.
   - (b) **How big each estimator's P&L error is in units of QV,** with the bootstrap
     interval. Where QV's interval reaches 0, the multiple is undefined (D28), and the
     error is given in ticks and in half-spreads only.
   - (c) Claim 1, below those, worded as in item 2. Then claims 2 to 5, each missed or
     undefined claim reported as such.
4. **A limit of truth (a).** Truth (a) reads join order only. Take an order displayed
   below p that joined before the hypothetical order and executes at p, past its display
   price. That is not a fill of the hypothetical order, even though display priority
   would rank the displayed order at p first. Project A's committed counts for the day
   (`bench/results/itch-truth-bx-20261224.json`) show no such execution: all 581,525
   executions were on orders at the best level (`front_not_best` 0, `not_front` detail
   `level_not_best` 0). An order displayed below the best price was never executed.

## Outcome, 2026-12-26 (after the scored dispatch; written by script from the scorer's output)

The scored result is offload run 51936966759 at the pinned commit
fd363d663ab3a794241dc4a1fa77895e1f1dcc50 (tag `fill-grade-pin`). It was the first dispatch, with `--- rc=0` and no void
reason, so under the stopping rule above no other dispatch is made. Record:
`bench/results/fill-grade-bx-20261226.json`, built and checked by `scripts/fillgrade_score.py`.

- **Claim 1 (primary): NOT HELD (undefined).** QV's 60 s 95% interval is
  [−0.0058, 0.219] ticks (point value 0.088). It reaches 0, and the text
  above counts undefined as not held. As the addendum before the pin said, `on_touch`'s
  multiple sits near 1 by construction whenever QV > 0; here no multiple is defined.
- **Claim 2: held.** `on_through`'s fill rate minus truth's is −0.085, 95% interval
  [−0.117, −0.056], and its fill rate is 0.0009 of truth's regular fill rate.
- **Claim 3: missed.** `queue_all`'s P&L error interval is [−0.023, 0.024] ticks,
  which does not lie above 0, and the largest absolute P&L error of the four queue models is
  `queue_none`'s (−0.026 ticks), not `queue_all`'s (0.006).
- **Claim 4: not held (undefined),** because QV's interval reaches 0. Observed: `l3_fifo`'s
  precision against truth is 0.993 and its recall 0.988.
- **Claim 5: held.** The count is 0. The `c_off` figures are therefore not reported.

Every other figure is reported, not scored, in the README section "Backtest fill
estimators against the BX day's true queue", in the order the addendum before the pin fixed.
