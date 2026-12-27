# Prediction: is queue position clearly worth something on Nasdaq's own book? (written before any dispatch on the Nasdaq day)

Written 2026-12-26, before any dispatch that reads the Nasdaq main-exchange day
`12302019.NASDAQ_ITCH50.gz` (DECISIONS.md D30). The scorer is
`scripts/fillgrade_nasdaq_score.py`; its constants are this file's numbers, and its claims
are `scripts/fillgrade_score.py`'s `claims()` with that file's bands, which this prediction
restates unchanged. The job is `scripts/fillgrade_job.sh --nasdaq`, the tool `itch_fillgrade`
(`src/itch/fillgrade.h`), the reduction `scripts/fillgrade_summarize.py`. The result goes in
`bench/results/fill-grade-nasdaq-<date>.json` (the scorer's `build` output) and under
`## Results` below, whichever way it comes out. Nothing above `## Results` is edited after
this file is pushed; corrections go in a dated addendum.

## Why a follow-up

Project B's scored BX run (`bench/predictions/2026-12-26-fill-grade.md`,
`bench/results/fill-grade-bx-20261226.json`) left claim 1 undefined, so not held: QV, the
value of queue position at the 60 s markout, was 0.088 ticks with a 95% interval of
[−0.0058, 0.219], which reaches 0. Only 3 of its 50 stocks were large-tick, and the mean
half-spread was 7.31 ticks. The hypothesis it left, untested: on BX's wide spreads few
names are large-tick, so QV is near 0 there. This prediction asks claim 1's question on
the venue where the tick should bind more often, Nasdaq's own book, on the same date.

## What is measured

Exactly Project B's measurement (D23 to D29), on the Nasdaq day instead of the BX day: for
the 50 stocks with the most E and C executions from 09:30 to 10:00 and 1,000 seeded
placement times each, a buy and a sell at each time, a regular order (back of the best
level) and a front order, truth from the handler's per-order FIFO (D24), and seven
estimators fed only their own data (D25). Each order's value is the execution price
against the mid 60 s after its fill, in ticks of $0.01, 0 if it does not fill (D28). QV is
the front orders' mean value minus the regular orders'. Where D26 and D28 say "BX" (the
large-tick test, the mid), the code reads the book of the file it is given, so here they
mean Nasdaq's own book: a stock is large-tick when Nasdaq's spread is exactly $0.01 at half
or more of the 1,800 one-second samples from 09:30 to 10:00. The ten choices fixed in the
BX prediction ("Choices D24 to D26 leave open") apply unchanged.

## What changes from the BX run (each named)

1. **The input:** `12302019.NASDAQ_ITCH50.gz`, 3,524,013,057 bytes by HEAD
   `content-length` on 2026-12-26 (D30), through the job's new `--nasdaq` mode.
2. **The checksum:** Nasdaq publishes none for this day (the listed `.md5sum` answers 404),
   so there is no sha256 to compare with before the run. The job checks the HEAD size and
   the size on disk, computes the file's sha256 and logs it on one line
   (`input: <name> <bytes> bytes sha256 <hex> (D30)`), and the tool checks the gzip
   stream's own CRC-32 and length for every member as it reads; a damaged or truncated
   stream ends the tool with an error and the dispatch has no result. Every dispatch must
   log the same sha256.
3. **The tool streams a file** instead of loading it and its decompressed copy whole
   (`stream_file` in `src/itch/load.h`; the day decompresses to an unknown size, likely
   several times the 3.5 GB file). The handler and the observer are unchanged
   (`src/itch/fillgrade.h` is byte for byte main's); only how bytes reach `feed` differs.
   Tests: `FillGradeStream.*` in `tests/itch_fillgrade_test.cpp` (a plain file and a
   two-member gzip file streamed in 1 MiB, 4,093 and 37-byte chunks give the in-memory
   run's every order, arm, time, mid and queue sample; a truncated, a trailer-less and a
   bad-CRC gzip file are errors; a partial message at the end is reported), and the
   scorer tests run the built tool on a two-member gzip file named as the job names the
   day, and on one with a bad CRC. The synthetic day and the prefix cut (`--cut-ns`) are
   fed from memory as before.
4. **The scorer** `scripts/fillgrade_nasdaq_score.py`: the BX scorer's claims and bands,
   with the void rules for this input (below), the sha256 rule (2), two new void rules
   (handler anomalies, no messages), claim 1's condition on QV stated as its own line, and
   a report that tolerates an empty large-tick group.
5. **A preflight dispatch** before the pin (below), which downloads nothing.

## What has been seen before writing this

- **The Nasdaq day: nothing from inside the file.** Only emi.nasdaq.com's directory
  listing and a HEAD request (size, date) were read (D30). No Project A or Project B figure
  exists for it, on the Mac or a runner.
- **The BX day of the same date, scored.** All its verdicts and figures are known: claim 1
  undefined (above), claim 2 held (`on_through`'s fill share 0.0009), claim 3 missed
  (`queue_none`, not `queue_all`, had the largest P&L error), claim 4 undefined (with
  `l3_fifo`'s precision 0.993 and recall 0.988), claim 5 held (count 0); the large-tick
  group (3 stocks) had a QV interval above 0, reported there, not scored. So **claims 2
  to 5 below are informed by the BX outcome, not blind**, and claim 1's expectation is
  shaped by it.

## Claims

Each reads the "all" group (the 50 stocks) at the 60 s markout. "Held" needs every part.
The bands are the BX prediction's, unchanged.

1. **Primary: a fill-on-touch backtest overstates P&L by at least half the value of queue
   position, on Nasdaq's book.** QV's 95% bootstrap interval lies above 0, and the lower
   end of `on_touch`'s P&L error as a multiple of QV (the ratio computed in each resample,
   D28) is at least **0.5**. If QV's interval does not lie above 0 (a lower end of exactly
   0 does not), the claim is **undefined** and counts as not held. Claim 1's first part,
   **"is QV clearly positive on this venue?"**, is also reported on its own line as held
   (the interval lies above 0) or missed; it is part of claim 1, not a second primary.
   Expected: held. The main exchange has deeper queues and more executions at the best
   than BX, and more of its most active names should trade at a one-tick spread (D30);
   the BX large-tick group's interval was already above 0. The risk is the same as on BX:
   the 50 most active names include high-priced stocks with spreads of several ticks,
   where queue value is small, and one day's 60 s markout is noisy.
2. **`on_through` is pessimistic by design.** Held when the upper end of its fill rate
   minus truth's 95% interval is below 0 and its fill rate is at most **0.5** of truth's
   regular fill rate. Expected: held (it was on BX).
3. **`queue_all` is the most optimistic queue model.** Its P&L error's 95% interval lies
   above 0, and its absolute P&L error (point value) is the largest of the four queue
   models. Restated unchanged although it missed on BX; expected: missed again, for no
   reason that the BX run tested.
4. **`l3_fifo` is close to truth.** Its precision and recall against truth are both at
   least **0.9**, and the point value of its P&L error as a multiple of QV is within
   ±**0.25**. Undefined, counted as not held, if QV's interval does not lie above 0.
   Expected: held if defined.
5. **Rule (c) never fires first while displayed orders are at p.** The count of regular
   orders whose truth fill came first from a P at or past p while their level still held a
   displayed order is 0. If it is not 0, the headline metrics are also reported with (c)
   off (the summary's `c_off`). Expected: held.

## Reported, not scored

Everything the summary holds, for both groups, as in the BX prediction; the number of
large-tick stocks among the 50 (a small group's figures are reported with its n); QV in
the large-tick group beside Moallemi and Yuan's Table 3 range (gap 0.05 to 0.17 ticks,
nine large-tick Nasdaq stocks, 2013) as a comparison, not a claim; the handler's message
count and peak live orders; the day's sha256. Any comparison with the BX day is two
venues on one date, one run each: reported, never scored.

## Run, voids and stopping rule

- **Preflight (before the pin, not scored):** one dispatch of `offload -L -t 30 -n
  Savi-Swar/exchange-engine <pushed 40-character SHA> bash scripts/fillgrade_job.sh
  --nasdaq --preflight`: it builds the tool, checks the HEAD `content-length` against
  3,524,013,057 and that the runner has room for twice the file, prints
  `fillgrade_job preflight ok` and stops. It downloads nothing and produces no figure any
  claim reads; its log line is not the scored run's `fillgrade_job ok`. Its outcome goes
  in an addendum before the pin.
- **Job:** `offload -L -t 30 -n Savi-Swar/exchange-engine <pinned 40-character SHA> bash
  scripts/fillgrade_job.sh --nasdaq`, one dispatch in flight. The runner downloads the
  file into its own directory outside the upload folder, checks the HEAD size and the size
  on disk, logs the sha256, and the tool streams it. The file and the per-order rows are
  deleted when the job ends; the upload holds the tool's aggregate counts, the summary and
  the host record only (D11, D29, D30). Nothing is timed; the CPU model is recorded, not
  gated. A pessimistic job is about 15 minutes (setup, a 3.5 GB download, the sha256, the
  streamed pass and the reduction); the limit is 30.
- **Void** (the scorer's `void_reasons`): a mode other than `nasdaq`; no sha256 recorded,
  or one that is not the log's input line; another input name or size than
  `12302019.NASDAQ_ITCH50.gz` and 3,524,013,057 bytes; any handler anomaly (unknown type,
  bad length, unknown or duplicate reference and the rest the tool counts), since truth
  would then rest on a misread book; no messages read; any tool setting other than these
  (placement seed 1, 50 stocks, 1,000 times per stock, $1.00, the 09:30 to 10:00 window,
  placements 10:00 to 15:30, cutoff 15:59, no prefix cut); a bootstrap other than 10,000
  resamples, seed 1, over stocks; fewer than 50 stocks chosen; any placement after the
  input's end; any markout with no mid at all; the summary's input, settings, handler or
  counts not the tool's; the summary's order or stock count not the tool's.
- **The scorer refuses** (no outcome at all): two dispatches that log different sha256s,
  a log whose input line names another file or size, a log at another commit, a run id
  given twice, more than 3 dispatches, or a dispatch after a result.
- **Attempts:** the scored result is the first dispatch that completes (`--- rc=0` and the
  job's `fillgrade_job ok` line) with no void reason. A dispatch with no result may be
  repeated twice, three dispatches at most; an offload exit 75 is not a dispatch. No
  dispatch after a result. Three dispatches without a result: "not measured". Every
  dispatch reads the same one file; no other day is read (D30).
- **What is committed:** the scorer's output, which embeds the three uploaded files
  (aggregates only), plus a README section beside the BX one that leads with claim 1's
  verdict in these terms and reports every missed or undefined claim as such.

## Results

(empty until the scored dispatch)

## Addendum, 2026-12-26 (before the pin; the preflight's outcome, before any dispatch that downloads the day)

The preflight ran once, at the pushed commit `5e0b2530222ff42310a51441adb4711ca2467433`:
offload run 52012811659 on ubuntu-latest (Ubuntu 26.04.1 LTS), `bash
scripts/fillgrade_job.sh --nasdaq --preflight`. Its log shows `--- rc=0`, `--- reaped 0`
and `--- alive after the group kill: 0`. The tool built. HEAD `content-length` was
3,524,013,057, matching. The runner had 89,481,188 KB free, more than twice the file. The
last line was `fillgrade_job preflight ok`. Nothing was downloaded, and the run gave no
figure any claim reads. Nothing above this addendum changes.

## Addendum, 2026-12-26 (before the pin; Control's two additions on the checksum, before any dispatch that downloads the day)

- **The server's identifiers for the file.** Each `--nasdaq` dispatch logs one line from
  its HEAD request, `head: content-length <n> etag <value> last-modified <value> (D30)`,
  read from the last response after redirects. A header that response leaves out is
  logged as `none`. The scorer refuses to score, giving no outcome, when two dispatches'
  head lines differ in any of the three. `none` in one dispatch and a value in another
  counts as a difference (the strictest reading). A dispatch that completes without a head
  line is void. The scored outcome records the head line beside the sha256. At a HEAD
  checked at 2026-12-26 21:58 UTC the values were 3,524,013,057 bytes, ETag
  `"64b3281599bfd51:0"` and Last-Modified `Tue, 31 Dec 2019 05:13:48 GMT`. These are not
  constants of the scorer: it compares dispatches with each other, as for the sha256.
- **D30 now says it plainly:** "D17's checksum verification is replaced for this file by
  size, gzip member CRC and cross-dispatch sha256 equality, because Nasdaq publishes no
  checksum (the .md5sum link returns 404, checked 2026-12-26 21:58 UTC)."
- The new test of the job's header parsing found that a redirect's headers would have been
  read as the file's. The parsing now resets at each status line. This was found and fixed
  before any dispatch logged a head line. The preflight (run 52012811659, at
  `5e0b2530222ff42310a51441adb4711ca2467433`) predates the head line. It was not a
  dispatch of the scored job and gives no head line to compare.

Nothing above this addendum changes.

## Addendum, 2026-12-26 (before the pin; Verifier 2's early read at 5e0b253, before any dispatch that downloads the day)

- **Which dispatches are compared (a change of rule, asked for before the pin).** The text
  above says every dispatch must log the same sha256, and every dispatch the same head
  line. A download of the right size whose gzip CRC then fails would log a sha256 of
  damaged bytes; a clean retry would log another, and the scorer would refuse for ever.
  From this addendum on, the sha256 and the head line are compared only across dispatches
  whose size and CRC checks passed. The job marks those with the line
  `input: size and gzip CRC checked (D30)`, printed only after the tool exits 0 having
  read every gzip member to its end. Two such dispatches that differ in the sha256, the
  size, the ETag or the Last-Modified still make the scorer refuse.
- **A dispatch that fails a check is void.** The job prints
  `input check failed: size (D30)` when the HEAD size or the size on disk is not
  3,524,013,057, and `input check failed: crc (D30)` when the tool fails on the gzip
  stream (a CRC-32 or length mismatch, or a stream cut short). The scorer lists such a
  dispatch as void, and it counts toward the three. A dispatch that completes without the
  checked line is also void.
- **Stopping rule, restated with voids:** at most three dispatches in all, so at most two
  retries after a void or no-result dispatch. The first dispatch that completes with no
  void reason is the result; no dispatch follows it. Three without a result: "not
  measured".
- **"Verified" means undamaged and the same file on every compared dispatch**, not
  authenticated against a published hash, since Nasdaq publishes none. D30 says this too.
- **Job fix found by the new preflight test:** a failed check (here, too little disk) left
  the job's MemAvailable sampler running with the job's output open. Every exit path now
  stops it. The scored path is otherwise unchanged.
- **New tests, each pinning a mutant that survived Verifier 2's read:**
  - the preflight run with stub commands makes no GET and ends `fillgrade_job preflight ok`;
  - it stops without room for twice the file;
  - `--preflight` with `--bx` is refused (exit 2);
  - the tool fails on a gzip stream that ends mid-message;
  - `handler.bytes_fed` counts every chunk of a stream over 16 MiB (1,300,000 14-byte
    messages).

Nothing above this addendum changes except the comparison rule in its first item, which it
names.

## Outcome, 2026-12-27 (after the scored dispatch; written by script from the scorer's output)

Two dispatches were made, both at the pinned commit
d61199aeccd9ae445ef8282b00fb1af9ba8f62c5 (tag `fill-grade-nasdaq-pin`, tag object
586cece7590f4966acae5857ed8eb4f022e6c0fa, made 2026-12-26 23:27:09 UTC, before PR 228
merged as c7e627320cd0109774aee61f15f519ffc823bab3). Record:
`bench/results/fill-grade-nasdaq-20261226.json`, built and checked by
`scripts/fillgrade_nasdaq_score.py`.

- **Dispatch 1, offload run 52025178772: void, "cancelled before replay: time limit too
  short".** Dispatched 23:30:20 UTC with `-t 30`. Its log names the pinned commit
  (23:30:41), then the OS line (Ubuntu 26.04.1 LTS) and the head line (23:31:01):
  `head: content-length 3524013057 etag "64b3281599bfd51:0" last-modified Tue, 31 Dec
  2019 05:13:48 GMT (D30)`. The download was still running when the run was cancelled
  (requested 23:33:57, effective 23:34:02): no input line, no checked line, no tool
  output and no figure. The cancel followed the rule that a time limit is at least twice
  a pessimistic estimate: 3,524,013,057 bytes not received in 181 s puts the rate under
  19.5 MB/s, and a pessimistic total of about 17 minutes (a 5 MB/s download, a tool pass
  3 times slower per message than BX's), times 1.5, times 2, came to more than 30
  minutes. The scorer lists it as no_result (no `--- rc=` line, no `fillgrade_job ok`);
  its checks did not pass, so its head line is not compared. It counts toward the three.
  The scored dispatch took 1,008 s in all, so this one would have fit in 30 minutes; the
  scored dispatch's download and checksum ended at about 4 MB/s.
- **Dispatch 2, offload run 52025778494: the result.** Dispatched 23:35:29 UTC with
  `-t 90` from the same commit; Ubuntu 26.04.1 LTS, Intel Xeon 6975P-C, 4 vCPUs. Its log:
  `--- rc=0 seconds=1008`, `--- reaped 0`, `--- alive after the group kill: 0`,
  `fillgrade_job ok`; the head line identical to dispatch 1's;
  `input: 12302019.NASDAQ_ITCH50.gz 3524013057 bytes sha256
  ef03df46a27e6bda4dead017f84c2e3979df7211f02c7868b51d53fceb99c689 (D30)`;
  `download and checksum in 888 s`; `input: size and gzip CRC checked (D30)`;
  `itch_fillgrade done in 70 s; peak RSS 376888 KB`; `summarize done in 14 s`. No void
  reason. Under the stopping rule no further dispatch is made.

Verdicts at the 60 s markout, the "all" group: one day (2019-12-30, a holiday-week
Monday), 50 stocks, 100,000 orders.

- **Claim 1 (primary): NOT HELD.** QV at 60 s was −0.0587 ticks, 95% interval
  [−0.0995, −0.0242], wholly below 0. The scorer gives undefined, which the text above
  counts as not held: no multiple of QV is formed when QV's interval does not lie above
  0. **"Is QV clearly positive on this venue?": missed;** the interval lies below 0.
- **Claim 2: held.** `on_through`'s fill rate minus truth's is −0.182, 95% interval
  [−0.219, −0.147]; its fill rate is 0.058 of truth's regular fill rate.
- **Claim 3: missed.** `queue_all`'s P&L error interval is [−0.0069, 0.0124] ticks, which
  does not lie above 0, and the largest absolute P&L error of the four queue models is
  `queue_none`'s (0.0141), not `queue_all`'s (0.0028).
- **Claim 4: not held (undefined),** because QV's interval does not lie above 0.
  Observed: `l3_fifo`'s precision against truth is 0.939 and its recall 0.944.
- **Claim 5: missed.** The count is 36. The `c_off` figures are therefore reported: with
  rule (c) off, QV at 60 s is −0.0557, 95% interval [−0.0948, −0.0228].

Reported, not scored: the large-tick group has 23 of the 50 stocks (n = 23); its QV at
60 s is −0.0072, 95% interval [−0.0290, 0.0165], which spans 0. The handler read
268,744,780 messages (8,251,407,909 bytes decompressed) with 0 anomalies and a peak of
1,924,078 live orders. The tool's peak RSS was 376,888 KB, and MemAvailable went from
14,696,912 KB at the start to a lowest 14,524,848 KB. Every other figure is in the record
and in the README section "Backtest fill estimators against one Nasdaq main-exchange
day's true queue". No further day was taken; another needs Savi's OK (D30).

## Correction, 2026-12-27 (after the outcome addendum above; Verifier 2's read of PR 230, before merge)

- **Dispatch 1's status.** The outcome addendum above calls dispatch 1 (52025178772) void,
  "cancelled before replay: time limit too short". The record lists it as `no_result`,
  and this file's rules separate a void dispatch (a void reason or a failed check) from one
  with no result. The correct statement: no result; lane B cancelled it during the
  download, before any figure, because the 30-minute limit was judged too short. The limit
  itself did not fire. It counts toward the three either way.
- **The time limit is a change from the Job line.** The Job line above gives
  `offload -L -t 30`; the scored dispatch (52025778494) ran with `-t 90`. The limit was
  raised after dispatch 1, under the rule that a time limit is at least twice a
  pessimistic estimate, before any figure existed. No claim reads the limit.
- **Two items the outcome addendum left out.** As "Reported, not scored" above asks, the
  large-tick group's QV at 60 s (−0.0072, 95% interval [−0.0290, 0.0165]) is set beside
  Moallemi and Yuan's Table 3 range (gap 0.05 to 0.17 ticks, nine large-tick Nasdaq
  stocks, 2013) as a comparison, not a claim. And for claim 5's "headline metrics ... with
  (c) off": besides the c_off QV given above, `on_touch`'s P&L error at 60 s with rule (c)
  off is −0.055, 95% interval [−0.094, −0.022].

Nothing above this correction changes.
