# Prediction: on Nasdaq's large-tick stocks, net of the add credit, does fill-on-touch overstate a resting order's P&L by at least half of QV? Five held-out days (written before any of them is fetched)

Written 2026-12-30, before any byte of the five day files below is requested (DECISIONS.md
D32). **The claim tested here was chosen after two seen days.** The project's first two
studies scored a gross claim on the 50 most active stocks of one BX day and one Nasdaq
day, and it was not held on either. Their large-tick subgroups were reported, not scored:
3 stocks on BX with QV 0.1587 ticks, 95% interval [0.0912, 0.2042], and 23 stocks on
Nasdaq with QV −0.0072, [−0.0290, 0.0165]. Both left out the exchange's rebate. On the
seen Nasdaq group the front order filled on 0.4683 of placements and the regular order on
0.2842, so with a credit of c ticks on every fill QV becomes −0.0072 + c × 0.1841: +0.020
at c = 0.15 and +0.030 at c = 0.20. The subgroup (large-tick stocks) and the measure (net
of the add credit) below were both picked with those numbers in view. That is why the test
is on days no project has read, why every outcome prints the gross figure beside the net
one, and why a third null is printed as one.

The scorer is `scripts/fillgrade_heldout_score.py`; its constants are this file's numbers.
The job is `scripts/fillgrade_heldout_job.sh --scored`, the tool `itch_fillgrade
--large-tick-only` (`src/itch/fillgrade.h`), the reductions
`scripts/fillgrade_heldout_reduce.py` (`day` and `pool`). The result goes in
`bench/results/fill-grade-heldout-<date>.json` (the scorer's `build` output) and under
`## Results` below, whichever way it comes out. Nothing above `## Results` is edited after
this file is pushed; corrections go in a dated addendum.

## The claim

On the pooled placements of five Nasdaq days, in each day's 50 most active large-tick
stocks, with every fill of every arm credited the stock's base add credit ("net"):

> a backtest that fills a resting order whenever a trade prints at its price
> (`on_touch`) overstates the order's P&L per placement by at least half of QV, the value
> of being at the front of the queue instead of the back, and QV is above 0.

**HELD needs all four:**

1. the pooled 95% interval of QV net lies above 0 (its lower end is greater than 0);
2. QV net is greater than 0 on each of the five days (5 of 5);
3. the pooled 95% interval of (`on_touch`'s net P&L error − 0.5 × QV net) lies above 0;
4. all five days give a result, each with exactly 50 large-tick stocks.

Without 4 the outcome is **UNDEFINED**, which counts as not held. With 4 and without any
of 1, 2 or 3 it is **NOT HELD**. Condition 3 is the linear form of "at least half of
QV": it needs no division by a QV that may be near 0. `on_touch`'s rule is close to the
front order's by construction (on the seen Nasdaq day it filled 0.4688 of large-tick
placements against the front order's 0.4683, and its error was 0.996 of QV over all 50
stocks), so once QV is above 0, condition 3 adds almost nothing; the claim stands or
falls on conditions 1 and 2, and every outcome says so.

With a per-fill credit, a rule that fills more often is credited more. That is the
economic content of the net claim, not a side effect: QV net = QV gross + the credit
term, where the credit term is the credit-weighted difference between the front order's
and the regular order's fill rates. Every outcome prints the three numbers, each with its
interval, in that form.

## The days

Nasdaq's main exchange, five files from `https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/`, all
five scored, none used for tuning, run in this order:

| day | file | date | bytes | ETag | Last-Modified |
|---|---|---|---|---|---|
| 1 | `01302020.NASDAQ_ITCH50.gz` | Thu 2020-01-30 | 5,597,158,940 | `"a80f0e8f5d7d51:0"` | Fri, 31 Jan 2020 05:18:45 GMT |
| 2 | `10302019.NASDAQ_ITCH50.gz` | Wed 2019-10-30 | 3,872,931,242 | `"9c7645c1a18fd51:0"` | Thu, 31 Oct 2019 04:14:57 GMT |
| 3 | `08302019.NASDAQ_ITCH50.gz` | Fri 2019-08-30 | 4,075,649,457 | `"5c572729b45fd51:0"` | Sat, 31 Aug 2019 04:25:46 GMT |
| 4 | `07302019.NASDAQ_ITCH50.gz` | Tue 2019-07-30 | 3,662,140,094 | `"4a372f9d5647d51:0"` | Wed, 31 Jul 2019 04:15:40 GMT |
| 5 | `03272019.NASDAQ_ITCH50.gz` | Wed 2019-03-27 | 5,510,131,732 | `"77ed56d293e5d41:0"` | Thu, 28 Mar 2019 18:26:55 GMT |

22,718,011,465 bytes in all. Sizes, ETags and dates are the directory listing's and the
HEAD responses' of 2026-12-30 15:04 UTC. Control holds this list and these sizes
(acknowledged 2026-12-30).

- **The rule that picked them reads no content:** the files in that folder named
  `MMDDYYYY.NASDAQ_ITCH50.gz` (the naming family of the seen Nasdaq day), less the seen
  day `12302019`, and of those the five nearest to 2019-12-30 by calendar distance: 31,
  61, 122, 153 and 278 days. Size is not used. The sixth nearest is not fetched.
- **The calendar, from the calendar alone.** None is a holiday-shortened session.
  2019-10-30 is a Federal Reserve statement day (the statement at 14:00 New York time is
  inside the placement window); 2019-07-30 is the first day of a two-day meeting;
  2020-01-30 is the day after a statement (meeting dates from the Federal Reserve
  Board's historical-materials pages for 2019 and 2020, read 2026-12-30: July 30-31 and
  October 29-30, 2019; January 28-29, 2020; the 14:00 release time is the Board's usual
  one, not checked per date). 2019-08-30 is the last trading
  day of August and the Friday before a holiday weekend. All five are days Nasdaq chose
  to publish, at or near a month's end: not a random draw of days.
- **Held out.** No commit in the repository reads any of the five: the only files named
  as inputs before this work are the BX day (D17) and the seen Nasdaq day (D30). The
  job's scored mode sends no request at all unless the commit it runs is the commit the
  annotated tag `fill-grade-heldout-pin` names on the remote; before the pin the only
  requests naming the five were HEADs. All five are run whatever the first ones show.
- **Integrity.** Nasdaq publishes no checksum for them (the listed `.md5sum` beside each
  answers 404). Per file: the HEAD's size, ETag and Last-Modified equal the table's, all
  five checked before any body is requested; the size on disk; every gzip member's CRC-32
  and length (the tool reads the stream to its end); the sha256, logged, and the same in
  every dispatch that passes the first three. "Verified" means undamaged and the file
  listed here, not authenticated against a hash Nasdaq published. ITCH messages carry no
  date: each day's date rests on its file name.
- **Spare day: none.** A sixth file is outside what was approved. A listed day that fails
  an integrity check in every dispatch makes the claim undefined.

## The sample and the measure

Unchanged from D24 to D28 and the BX prediction's ten choices: truth and the seven fill
rules (`src/itch/fillgrade.h`), a regular order at the back of the best level and a front
order at its front, 1,000 seeded placement times per stock from 10:00 to 15:30 with a buy
and a sell at each, seed 1, the 15:59 cutoff, the value of an order in ticks of $0.01
against the venue's mid 60 s after its fill (0 if it does not fill), 1 s and 10 s reported.

What differs, each named:

1. **The stocks: each day's 50 most active large-tick stocks.** D26's ranking (E and C
   executions on known references from 09:30 to 10:00; a best bid of $1.00 or more at
   every sample; state `T`) and D26's large-tick rule (the venue's own spread exactly
   $0.01 at half or more of the 1,800 one-second samples of that window), both
   unchanged. The eligible stocks are ranked, the large-tick ones kept, the first 50
   taken (`--large-tick-only`). The earlier studies took the first 50 and then flagged
   the large-tick ones.
2. **The credit.** Every filled order of every arm, truth included, gains c ticks. c is
   the "Credit to other members" line of Nasdaq's Equity 7, Section 118(a): the credit
   for displayed liquidity that a member receives when it meets no volume tier.

   | listing market | Market Category (ITCH 5.0 Stock Directory, offset 19) | credit per share | ticks |
   |---|---|---|---|
   | Nasdaq | Q, G, S | $0.0015 | 0.15 |
   | NYSE | N | $0.0020 | 0.20 |
   | other exchanges | A, P, Z, V | $0.0020 | 0.20 |
   | any other code | | $0.0015 | 0.15 |

   The last row is a fallback, and the number of stock-days that took it is printed.
3. **The unit of the interval.** A bootstrap over stocks across days: 10,000 resamples,
   `random.Random(1)`, each drawing as many symbols as the pooled sample holds, with
   replacement, from the symbols in sorted order; a drawn symbol brings its placements
   from every day it appears on; percentile 2.5 and 97.5 with linear interpolation. This
   is D27's bootstrap with the stock, not the stock-day, as the unit, so a stock's
   persistent effect is not counted five times. A stock is its Stock Directory symbol; a
   stock renamed between two days counts as two.
4. **The pooled statistics.** Over every placement of the five days: QV net is the front
   orders' mean net value minus the regular orders'; `on_touch`'s net error is its mean
   net value minus the regular orders'. A day's QV net is the same over that day's
   placements.

**Where the credit comes from.** Three exhibits print the three lines in full, with the
same amounts and none bracketed as changed: SR-NASDAQ-2018-001 (Release 34-82493),
SR-NASDAQ-2019-036 (34-85861, filed 2019-05-01) and SR-NASDAQ-2020-041 (34-89343). Filings
read (Exhibit 5 on sec.gov, 2026-12-30), none of which prints or brackets that line:
SR-NASDAQ-2019-015, -023, -029, -045, -062, -071, -080, -084, -094 and -101. Two gaps:
SR-NASDAQ-2019-069's exhibit is not served (its title is a change to volume calculations
for a systems issue on 2019-08-12), and SR-NASDAQ-2019-064 is about on-close cutoff times
and was not read past its title. **The list of filings comes from a Federal Register
full-text search** ("Nasdaq Stock Market" and "Section 118", published 2019-01-01 to
2020-03-31; 26 documents), **not from an index of every filing**: a filing the search
missed could have changed the line on one of the five dates. $0.00305 is the highest
credit in the 2018, May 2019 and December 2019 exhibits' tier table for displayed quotes
and orders other than Supplemental Orders or Designated Retail Orders, before the add-on
credits for securities listed on other exchanges.

## Reported beside the primary, each with its own held or not-held line

The same four conditions are scored for three other credits, and each line is printed
whatever the primary says. Only the listing-market credit above is the primary.

- **gross**: no credit, the measure of the two scored studies;
- **flat 0.15**: $0.0015 on every fill, the lowest of the three base lines;
- **flat 0.305**: $0.00305 on every fill, the highest tier of that table, with no add-on.

Also reported, not scored: QV net = QV gross + the credit term, each with its interval;
the fill rates; a Student's t interval (4 degrees of freedom) over the five daily values
of QV net, beside the 5-of-5 rule; all seven estimators' net errors; the 1 s and 10 s
horizons; per day, the day's own table as the earlier studies printed it; the number of
stock-days per listing market and the number that took the fallback credit; how many
symbols appear on one, two, three, four and five days; how many large-tick stocks were
eligible on each day. No figure is printed per listing market or per stock.

**Why 5 of 5.** The stock bootstrap does not cover an effect common to every stock on a
day. With five days the choice is a sign rule or a t interval with 4 degrees of freedom.
The sign rule assumes no distribution for five values, one of which is a known
announcement day; a better day can never turn held into not held, where one very good day
widens a t interval; and it can be checked from five printed numbers. Its level alone is
1/32, slightly looser than a t interval's 2.5%, but held needs it together with condition
1. Both treat the five daily values as independent given the stocks, an approximation
when the stocks largely repeat. Fixed before the calibration run.

## What has been seen before writing this

- **The two scored studies' committed results**, every figure of them
  (`bench/results/fill-grade-bx-20261226.json`,
  `bench/results/fill-grade-nasdaq-20261226.json`): the numbers in the first paragraph,
  and on the seen Nasdaq large-tick group a fill worth less than nothing before any
  rebate (regular orders: a half-spread of 0.5056 ticks less an adverse move of 0.8633
  per fill; front orders 0.5072 less 0.7396).
- **Moallemi and Yuan's paper**, whose values include a rebate: the liquidity premium is
  the half-spread plus a 0.3-tick rebate, 0.8 ticks. In their Table 3 the model's order
  value equals fill probability times (0.8 less adverse selection) to the printed
  rounding in all 9 rows, and the simulated one in 6 of the 9 (not in three: 0.173
  against 0.15, 0.146 against 0.09, 0.101 against 0.08). With a premium of 0.5 every
  product would be 0.16 to 0.20 ticks lower and negative, where 8 of the 9 printed order
  values are positive.
- **Of the five days: their names, sizes, ETags and Last-Modified dates, and the calendar.**
  No byte of any of them.
- **Runs made before this file was written**, none of which read a held-out day:
  unit tests and synthetic days on the development machine (made-up stocks, no market
  data). The synthetic dry run on a runner, the preflight (five HEADs, no body) and one
  calibration run on the seen Nasdaq day `12302019.NASDAQ_ITCH50.gz` are made after this
  file is pushed and before the pin tag. What they show goes in a dated addendum below,
  written before the pin: the number of eligible large-tick stocks on the seen day, the
  seen day's value of the statistic defined above, and the fetch method. The addendum may
  revise the probabilities below, giving both sets; it changes no rule, band or
  condition.

## Probabilities, written before the scored job

- **HELD (primary, net of the listing-market credit): about 35%.** The seen Nasdaq group
  puts QV net near +0.02 to +0.03 ticks, about two of its own gross standard errors above
  0, which alone would suggest better than even. Against that: the estimate comes from
  the day that suggested the measure; the sample here reaches further down the activity
  ranking than the 23 seen stocks; five days must each be above 0, one of them a
  statement day; and Nasdaq-listed stocks take the lower credit (0.15, not 0.20), which is
  why this is 35% and not the 40% written before the credit was read by listing market.
- **gross: about 10%.** The seen group's gross QV is −0.0072 with an interval spanning 0.
- **flat 0.15: about 30%; flat 0.305: about 60%.**
- **If not held, the likeliest reason** is condition 2 (a day at or below 0), then
  condition 1 (a pooled interval reaching 0); condition 3 failing alone is unlikely
  (under 5%), and condition 4 failing means a day with fewer than 50 large-tick stocks
  (a guess, under 5%: the seen day had 23 large-tick stocks among its 50 most active,
  and how many are eligible in all is not known until the calibration run).
- **Expected sizes (not scored):** pooled QV net between −0.01 and +0.06 ticks; the credit
  term between 0.020 and 0.045; gross QV between −0.03 and +0.02; the front order's fill
  rate above the regular order's by 0.12 to 0.25 of placements.

## Run, voids, findings and the stopping rule

- **One job for the five days**: `offload -L -t 300 Savi-Swar/exchange-engine <pin>
  'bash scripts/fillgrade_heldout_job.sh --scored'`, the days in the table's order on one
  runner, so a stock's sums can be pooled across days without leaving it. The scored mode
  takes no option. Per day the tool's counts, the day's net reduction and the day's
  earlier-style table go to the upload folder, and one line of the day's aggregates goes
  to the log, so a runner lost after day 3 still leaves three days' figures.
- **What leaves the runner:** aggregates only. The ITCH files, the per-order rows, each
  stock's symbol and listing market, and the per-symbol sums stay in a work directory
  outside the upload folder and are deleted on every exit path. Both reductions refuse to
  write a per-stock key, a list long enough to be rows, or any stock's name.
- **Fetch method:** one connection per file, as the seen Nasdaq day was fetched, unless
  the calibration addendum sets the 4-range fetch. The rule for that choice, fixed now:
  ranged if, on the seen file, the joined file's sha256 equalled the one the seen day's
  three dispatches logged, no range was refused, and the whole file arrived at 1.5 times
  the rate of a one-connection probe on the same runner or better; otherwise one
  connection. Under the ranged method any answer but 206 on any range, or a failed
  transfer, sends that file and every later file to one connection, logged, with no
  parallel retry. The method changes how the bytes arrive, not which bytes: size, CRC
  and sha256 are checked the same way.
- **Attempts.** At most 3 dispatches, all at the pinned commit. An offload exit 75 is not
  a dispatch. Inside a job a file that fails its size or CRC check is fetched once more.
  The first dispatch that completes with no void reason and no finding is the result, and
  nothing follows it. A dispatch with a finding (below) is the one case in which a
  dispatch that has no void reason is followed by another: exactly one more, which counts
  toward the three. The outcome is a fixed function of the pinned commit and the five
  files, so a repeat after a failure lets no choice in.
- **Run time.** About 107 minutes expected and 146 at worst, from the one download rate
  seen (the seen Nasdaq day's, about 4 MB/s); the calibration run measures it again. The
  limit of 300 is under offload's command cap of 340 and its job timeout of 350.
- **A void is for the rig.** Void, or no result, and open to another dispatch: the runner
  or its time limit, a failed download, a HEAD that differs from the table (the job stops
  before any body), a file that fails its size or CRC check on both fetches.
- **A finding is not a void.** On a file that passed every integrity check: a handler
  anomaly, a placement after the input's end, a markout with no mid, no message read, a
  failure of the tool or of a reduction, or an artifact that contradicts the log or this
  file. How the two are told apart:
  - **a damaged file** fails its size, its gzip CRC, or (between two dispatches that both
    passed those) logs a different sha256;
  - **a defect of ours on valid data** passes all three and, in one more dispatch, gives
    the same finding on the same sha256: the same counts by anomaly class, or the same
    failed step.
  A step of ours that fails before the tool reaches the stream's end has not read the
  CRC, so its finding names the file's sha256 and repeats only on the same bytes.
  A finding repeated that way is printed, that day is not measured, the claim is
  **UNDEFINED**, nothing is dispatched after it, and it is not a reason to fetch another
  day. If two dispatches that passed size and CRC log different sha256s for a day, or the
  same sha256 and different figures, the run is not a fixed function of the file: the
  scorer refuses to score, and nothing is dispatched after the dispatch that showed it.
  Once the cause is found the scorer writes one of two outcomes, with the cause's words
  recorded. The cause is in the pinned code: **NOT MEASURED**, with no re-pin on these
  five days (their per-day aggregates are public by then); the cause is fixed and
  reported in its own PR. The cause is not in the pinned code (the server gave two
  different sound files under one name): no dispatch can say which file is the day, and
  the claim is **UNDEFINED**.
- **Departures from the two earlier predictions, each named.** A placement after the
  input's end, a markout with no mid, and a tool setting or summary that differs from
  this file were void reasons in both; any handler anomaly and no messages read were
  void reasons in the Nasdaq one. Here all five are findings, because a void is for the
  rig and each of these is our tool's doing on sound data. Fewer than 50 stocks chosen
  was a void reason there; here it makes the claim undefined, because how many large-tick
  stocks a day has is the same in every dispatch. D29 set jobs of about 10 minutes or a
  run split by stock; this is one long job, because the pooled interval needs each
  stock's sums from all five days on one runner and nothing per stock may leave it. Each
  day's aggregates are uploaded, and a line of them logged, as soon as the day is reduced.
- **Three dispatches without a result or a repeated finding:** UNDEFINED if some day
  failed an integrity check in every one of them, else **NOT MEASURED**.
- **The five days can be scored once.** After the scored job they are seen; no second
  claim on them can be called held out.

## What the scorer prints, and the words for each outcome

- **HELD:** "On five held-out Nasdaq days, in each day's 50 most active large-tick stocks
  and net of Nasdaq's add rebate, queue position was worth X ticks per placement (95%
  interval [a, b], above 0 on each of the five days), and a fill-on-touch backtest
  overstated a resting order's P&L by Y ticks." Any sentence about a held result, in the
  README or anywhere else, says "net of Nasdaq's add rebate" and gives the gross figure
  and its own line beside it.
- **NOT HELD:** "Not held: on five held-out Nasdaq days, net of Nasdaq's add rebate, ..."
  with the condition or conditions that failed and the same figures. A third null closes
  the question on this data.
- **UNDEFINED** and **NOT MEASURED** are printed as such, with the reason; both count as
  not held.
- Figures are rounded against the claim: a lower interval end is rounded down, and a
  rounded figure never shows a condition as met that the unrounded one does not meet.

## Limits (these go in the README with any result)

- Five days Nasdaq chose to publish as samples, at or near month ends, from March 2019
  to January 2020: not a random sample of days, and seven years old.
- One of the five is a Federal Reserve statement day, one the day before a statement,
  one the day after.
- Nasdaq's own book and mid, not the NBBO: a fill here says nothing about a better price
  elsewhere, and "large-tick" is by this venue's spread alone.
- One flat base credit per listing market: no volume tier, no other fee, no access fee
  on the other side. The base line is what every member gets; a firm on a tier gets more.
  The credit lines were read in three filings and not found changed in ten more; the
  list of filings is from a full-text search.
- A hypothetical order has no size and no market impact; hidden liquidity is seen only
  as trades; the markout is 60 s.
- The subgroup and the net measure were chosen after two seen days (first paragraph).
- Stocks are never named; nothing per stock is published.

## Results

(Empty until the scored job has run. The outcome is appended here by script from the
scorer's output.)

## Addendum, 2026-12-31 (before the pin; what the three runs before it showed; no byte of a held-out file's body requested)

Written 2026-12-31. The three runs the body announces were made, each as one offload dispatch
at commit `3416b4fb54d2c3eb9f3b8d59bc869590bb8136c7`,
the commit of this file's first push. Nothing above this line is changed.

1. **Synthetic dry run** (offload run 52928796813, `--- rc=0`, 210 s): five synthetic days,
   each with 50 large-tick stocks and no handler anomaly. The upload folder held the 15
   day files, the pooled file and the host file, none with a stock's name in text or hex.
   Its figures say nothing about the claim.
2. **Preflight** (run 52930020953, `--- rc=0`, 17 s): the pin gate refused, there being no
   tag; the five HEADs equal the table above in size, ETag and Last-Modified;
   89,491,084 KB of disk free; no body requested.
3. **Calibration on the seen day** (run 52930440751, `--- rc=0`, 1,529 s):
   `12302019.NASDAQ_ITCH50.gz` only. Its aggregates are committed as
   `bench/results/fill-grade-heldout-calibration-20261231.json`.
   - The file's sha256 is `ef03df46a27e6bda4dead017f84c2e3979df7211f02c7868b51d53fceb99c689`,
     the one the seen day's three dispatches logged; size and gzip CRC checked;
     268,744,780 messages, 0 handler anomalies.
   - 5,304 stocks were eligible and 808 of them large-tick; the first 50 were
     taken, with 100,000 placements. By listing market: 18 Nasdaq, 14 NYSE, 18 other,
     0 on the fallback credit.
   - The statistic as frozen above, on this one day, with the interval over that day's
     stocks. QV net 0.0240 [0.0047, 0.0470], which is QV gross
     −0.0092 [−0.0293, 0.0149] plus the credit term
     0.0331 [0.0310, 0.0353]. `on_touch`'s net error
     0.0246 [0.0055, 0.0476]; that error less 0.5 × QV net
     0.0126 [0.0030, 0.0241]. Fill rates: regular 0.2896,
     front 0.4714, `on_touch` 0.4721. Figures are rounded down.
   - The reported credits on this day: flat 0.15, QV 0.0181 [−0.0017, 0.0418];
     flat 0.305, QV 0.0463 [0.0267, 0.0697].
   - **This is the day that suggested the measure, and it is one day.** It is not a
     result of the claim, and no condition is scored on it. It is not the 23 stocks of
     the first paragraph either: those were the large-tick stocks among the day's 50 most
     active; these are the day's 50 most active large-tick stocks, the frozen sample.
4. **Fetch method: one connection per file,** by the rule fixed above. The probe read
   67,108,864 bytes on one connection in 8.26 s (8.12 MB/s). The 4-range fetch
   was not refused on any range and gave the recorded sha256, but the whole file took
   1,415 s (2.49 MB/s): 0.31 of the probe's rate, where the rule needs 1.5.
   `SCORED_FETCH=single` in the job is unchanged. The probe times a file's first 64 MiB
   only: one connection's rate over a whole file was not measured on this runner.
5. **Run time, revised.** The body's 107 minutes rested on one rate, about 4 MB/s. At the
   2.49 MB/s this run saw over a whole file, the five files take about 152 minutes to
   arrive, the tool about 7 (64 s for this file, scaled by size) and the reductions
   about 2: about 165 minutes with the checks, above the body's "146 at worst" and under
   the limit of 300. Below about 1.3 MB/s the job would pass the limit; that is a
   dispatch with no result, the rig's, and open to another.
6. **Probabilities.** HELD stays at about 35%. The seen day's QV net on the frozen
   sample is inside the range the body assumed for it (+0.02 to +0.03), so it moves
   nothing. One figure is revised: condition 4 failing was put under 5% and is now under
   1%, since 808 large-tick stocks were eligible on the seen day and 50 are needed. No rule,
   band or condition changes.

## Results, 2027-01-01 (after the scored job; written by script from the scorer's output)

**Not held:** on five held-out Nasdaq days, net of Nasdaq's add rebate, three of the four
conditions failed. QV, the value of queue position, was 0.0069 ticks per placement in each
day's 50 most active large-tick stocks (95% interval [−0.0026, 0.0163], above 0 on four of
the five days). The interval resamples stocks: 115 distinct ones over 250 stock-days, 59 of
them on one day only. QV's pooled interval does not lie above 0; QV is not above 0 on every
day; the pooled interval of on_touch's P&L error less half of QV does not lie above 0. This
is Project B's third null, after one BX day and one Nasdaq day, and by D32 it closes the
question on this data.

| credit on every fill | verdict | QV, ticks [95% interval] | days with QV above 0 | on_touch's P&L error [95% interval] | error less 0.5 × QV [95% interval] |
|---|---|---|---|---|---|
| **primary: base credit by listing market** ($0.0015 or $0.0020 a share) | **not held** | 0.0069 [−0.0026, 0.0163] | 4 of 5 | 0.0072 [−0.0024, 0.0166] | 0.0038 [−0.0010, 0.0085] |
| gross, no credit | **not held** | −0.0263 [−0.0367, −0.0160] | 0 of 5 | −0.0260 [−0.0365, −0.0157] | −0.0129 [−0.0182, −0.0077] |
| $0.0015 on every fill | **not held** | 0.0012 [−0.0088, 0.0111] | 4 of 5 | 0.0015 [−0.0085, 0.0114] | 0.0009 [−0.0042, 0.0058] |
| $0.00305 on every fill: a reported line, the highest tier credit in the exhibits, which a member must earn by volume; the claim used the base credit | **held** | 0.0296 [0.0199, 0.0392] | 5 of 5 | 0.0300 [0.0203, 0.0396] | 0.0152 [0.0102, 0.0200] |

**Before any credit, QV is negative.** Gross QV is below 0 on all five days, and its whole
interval is below 0: −0.0263 [−0.0367, −0.0160] ticks. The credit term, 0.0331 ticks, is
larger than that loss of 0.0263, which is why the net estimate is positive. That is
arithmetic from the record, not a cause.

The $0.00305 line held, but it is a reported line and not the claim: it is the highest tier
credit in the exhibits, which a member must earn by volume, and the claim used the base
credit, on which it is not held.

**The stock group and the net measure were chosen after two seen days.** The project's first
two studies (one BX day, one Nasdaq day) tested a gross claim on the most active stocks, and
neither held. Large-tick stocks (spread one cent in at least half of the samples of the
first half-hour) and the add credit were picked with those figures in view, so these five
days, which no project had read, were the test. They can be scored once.

One pre-registered job (offload run 53160811928, dispatch one of at most three, at the
commit tagged `fill-grade-heldout-pin`) on a GitHub-hosted VM (AMD EPYC 7763 64-Core
Processor, 4 vCPUs). It placed 500,000 hypothetical orders, with the placement protocol,
fill rules and 60 s markout of the two studies above. Every fill of every arm is credited
what Nasdaq pays a member on no volume tier for adding displayed liquidity (D32). The
interval is a bootstrap over stocks across days, 10,000 resamples. QV, on_touch's error, the
credit term and their interval ends are rounded down, so a loss is never shown smaller than
it is; the back order's fill rate is rounded up.

| day | QV net, ticks | QV gross | fill rate, back / front of the queue | messages |
|---|---|---|---|---|
| 2020-01-30 | 0.0082 | −0.0259 | 0.2752 / 0.4641 | 423,285,709 |
| 2019-10-30 | 0.0137 | −0.0191 | 0.2734 / 0.4528 | 293,989,079 |
| 2019-08-30 | 0.0081 | −0.0257 | 0.2468 / 0.4330 | 310,317,357 |
| 2019-07-30 | 0.0208 | −0.0129 | 0.2810 / 0.4647 | 282,229,684 |
| 2019-03-27 | −0.0162 | −0.0478 | 0.2300 / 0.4074 | 422,264,305 |

QV net is below 0 on 2019-03-27. This study does not explain it.

QV net is QV gross plus the credit term: 0.0069 [−0.0026, 0.0163] = −0.0263 [−0.0367,
−0.0160] + 0.0331 [0.0316, 0.0347] ticks. The credit term is the credit times the difference
in fill rates: the front order filled on 0.4444 of placements, the back order on 0.2613 and
on_touch on 0.4449. on_touch's rule is close to the front order's by construction, so once
QV is above 0 the third condition adds almost nothing.

Reported, not scored:

- A Student's t interval over the five daily values of QV net: [−0.0104, 0.0242].
- QV net at 1 s: 0.0282 [0.0179, 0.0391]; at 10 s: 0.0145 [0.0057, 0.0239].
- Stock-days by listing market: 93 Nasdaq, 73 NYSE, 84 other exchanges, 0 on the fallback
  credit.
- Stocks present on one, two, three, four and five days: 59, 17, 14, 10, 15.
- Eligible large-tick stocks a day: 630 to 754; the most active fifty were taken. Handler
  anomalies: 0 on every day.

All seven estimators' net P&L errors at 60 s, ticks per placement. on_touch's is rounded
down, as above; every other estimator's is rounded away from zero and its interval outward:

| estimator | net P&L error [95% interval] | fill rate |
|---|---|---|
| on_touch | 0.0072 [−0.0024, 0.0166] | 0.4449 |
| on_through | 0.0599 [0.0480, 0.0709] | 0.0127 |
| queue_none | 0.0150 [0.0119, 0.0180] | 0.1864 |
| queue_power2 | −0.0157 [−0.0202, −0.0110] | 0.3595 |
| queue_prorata | −0.0056 [−0.0113, 0.0005] | 0.3690 |
| queue_all | 0.0053 [−0.0019, 0.0125] | 0.3771 |
| l3_fifo | 0.0289 [0.0249, 0.0335] | 0.2695 |

Record: `bench/results/fill-grade-heldout-20270101.json`, built and checked by
`scripts/fillgrade_heldout_score.py` at the pinned commit
`d164a5d25b0a0b41a5244b8de463c48cc8c3f53d` (tag `fill-grade-heldout-pin`).

- Dispatch 1, offload run 53160811928: result, rc 0.

The primary's four conditions, in the order of the claim: **not met**, **not met**, **not
met**, met.

The files, as read (size and gzip CRC checked on each):

| day | file | sha256 |
|---|---|---|
| 1 | `01302020.NASDAQ_ITCH50.gz` | `8f5399155242f8d84338c36fdd78a47c0b0aa3df5707829b20c5158c258364c6` |
| 2 | `10302019.NASDAQ_ITCH50.gz` | `0ad86b61a0eb7f1bce2cffca0e08c8658026451c68657ea6b06f61ff3710b999` |
| 3 | `08302019.NASDAQ_ITCH50.gz` | `2f6639a37487f377851883ed54171f5565f164556c1855a28abc8475ce408b47` |
| 4 | `07302019.NASDAQ_ITCH50.gz` | `c65784c48c28735901ae442dc00e215834218a359bc12a139ab4eec209bc2d4a` |
| 5 | `03272019.NASDAQ_ITCH50.gz` | `7997025b9e09dd6c2ecb0bfa48a856197e6e800711ab67367ee0f2ab724b9ba8` |

These five days are now seen: no second claim on them can be called held out. Nothing above
this section changes.

## Addendum, 2027-01-01 (after the results were pushed; wording only)

Everything above stays as pushed. No figure, interval or verdict changes. Four wordings are
corrected here, and the README carries the corrected ones.

1. **The top credit.** Results calls it the highest tier credit in the exhibits, which is
   wrong. $0.00305 is a reported line, the highest credit in the tier table for displayed
   orders other than Supplemental or Designated Retail Orders, before add-on credits, which
   a member must earn by volume; the claim used the base credit.
2. **Rounding.** Results gives the direction of one fill rate, the back order's (up). The
   front order's and on_touch's are rounded down, and so is every fill rate in the table of
   the seven estimators.
3. **The sum.** Results prints 0.0069 = −0.0263 + 0.0331, each with its interval, as if
   exact. Each part is rounded down, so the printed values need not add (here they give
   0.0068), and the three intervals are separate bootstrap intervals, each with its own
   percentiles over the same resamples, not sums.
4. **Limits.** The frozen Limits say the days are seven years old; the README gives only
   their dates. They also say the credit lines were not found changed in ten more filings:
   two more from the search were not read. One exhibit is not served, and one filing is
   about on-close cutoff times, as the section on the credit says.
