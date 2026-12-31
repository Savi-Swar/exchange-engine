# The book head-to-head rematch: the id map that starts small, against Liquibook on two CPU models

Written 2026-12-31, before any dispatch of this rematch. The scorer is
`scripts/book_h2h_rematch_score.py`, and its constants are this file's numbers; a test
(`tools/tests/test_book_h2h_rematch_score.py`) reads them back from this file. The result goes in
`bench/results/book-h2h-rematch-*.json` and under `## Results` below, whichever way it comes out.
Nothing above `## Results` is edited after this file is pushed. Corrections go in a dated
addendum. Where this text and the scorer disagree before the pin, the scorer moves to the text's
strictest reading. A verifier reads the scorer before the pin tag is cut.

## What this is

A replication. The original head-to-head (`bench/predictions/2026-12-30-book-h2h.md`, scored
on an AMD EPYC 9V74) found Liquibook faster on the BX day: ours/Liquibook 0.78 blended, add
0.42, match 0.41, cancel 1.57. An attribution study then found the id side dominant on add and
match, and an A/B (PR 252, `bench/results/idmap-ab-20261230.json`) measured the change that
shipped: each book's id map now starts sized for 1,024 orders instead of 65,536. In that A/B,
in process, on an AMD EPYC 9V45, change/Liquibook was 1.671 blended (1.658 change first, 1.702
Liquibook first), 1.234 on add, 1.453 on match and 1.679 on cancel. **Phase 2 already measured
the effect; this rematch asks whether it holds on fresh runners, on two CPU models, with
Liquibook in the same job.** It runs on what PR 252 shipped, on main, and nothing else changes
in the book.

Every claim is scoped against Liquibook at commit c2bc8e6, as in the original. The harness, the
streams, the parity gate, the process order (ours, Liquibook, Liquibook, ours, twice; order
groups ours-first 0/1 and 4/5, Liquibook-first 3/2 and 7/6), the figures and the void rules are
the original's, unchanged: the rematch scorer imports `scripts/book_h2h_score.py` (byte for byte
the copy pinned with the original) and uses its reading of a dispatch.

## Claims (the BX stage)

All are ratios ours / Liquibook from one job (higher means this repo's book is faster). Each
holds on a model only when the job's ratio **and** both order groups are inside the band, and
holds overall only when it holds on **both scored models** (the two-model rule, below).

0. **Parity gate:** equal on all four streams, otherwise void (the original's rule).
1. **Primary, the real day, unchanged in definition:** BX blended, in the band below.
2. **The real day per op type, new bands:** BX add, match and cancel ops per second (the
   original's class rate: the class's op count over its summed per-op time, less the stamps'
   own cost).
3. **Kept from the original unchanged**, so the two runs stay comparable: flow blended at or
   above 10 (band 30 to 300 reported in or out), phases cancel at or above 5 (band 8 to 60
   reported), phases add at or above 1.5, phases match at or above 1.0.

## Bands

**The rule (approved before this file):**

- low = (the lower Phase 2 order group) / (max/min) x 0.9
- high = (the higher Phase 2 order group) x (max/min) / 0.9
- max/min is the spread of main/Liquibook across four CPU models in committed records. The 0.9
  is a noise allowance: Phase 2's worst BX A/A ratio was 0.93 (main against main), rounded down.
- Edges round toward a narrower band, which is against this repo.

**The inputs**, all on main:

- Phase 2's change/Liquibook order groups, AMD EPYC 9V45 (`bench/results/idmap-ab-20261230.json`,
  `inproc.figures.bx.vs_liquibook`).
- main/Liquibook on four models: the EPYC 9V45 (Phase 2's main arm, same file); the EPYC 9V74
  (the original's scored run, `bench/results/book-h2h-bx-20261230.json`); the Xeon Platinum
  8370C and the EPYC 7763 (the base build of the attribution study,
  `bench/results/book-h2h-attribution-20261230.json`, its forward and reverse jobs: Liquibook's
  time per op over the base build's). **Two of the four come from the attribution build, not
  from main's own scored harness run.**

| Class | main/Liquibook: 9V45, 9V74, 8370C, 7763 | max/min | Phase 2 order groups | Arithmetic | Band |
|---|---|---|---|---|---|
| Blended | 0.7376, 0.7880, 0.8584, 0.8548 | 1.1638 | 1.6580 / 1.7027 | 1.2821 to 2.2018 | **1.29 to 2.20** |
| Add | 0.3793, 0.4288, 0.4788, 0.5163 | 1.3612 | 1.2076 / 1.2419 | 0.7984 to 1.8783 | **0.80 to 1.87** |
| Match | 0.3581, 0.4161, 0.4588, 0.4662 | 1.3017 | 1.3853 / 1.4830 | 0.9578 to 2.1451 | **0.96 to 2.14** |
| Cancel | 1.5213, 1.5723, 1.3714, 1.6075 | 1.1721 | 1.6419 / 1.6951 | 1.2607 to 2.2076 | **1.27 to 2.20** |

Every figure in the table is cut to four places, toward zero; the arithmetic uses the unrounded
values from the files (`python3 -I` over the three files reproduces each column).

**The scaling assumption, labelled as one:** the spread comes from main's ratio and is applied
to the change's, which assumes the change scales across CPU models the way main does. Nothing
measured the change on more than one model before this rematch.

**Committed evidence against that assumption.** The attribution study's A7 arm started both
the id map **and the order pool** at 1,024 entries, so **it is a different build from what PR
252 shipped** (which keeps the pool at 65,536). On the Xeon 8370C, where main/Liquibook is the
highest of the four models, A7 read ours/Liquibook **0.87 on add and 0.86 on match** (Liquibook's
time per op over A7's: 0.8748 and 0.8675); on the EPYC 7763, 1.23 and 1.15. Under the
assumption, the change on the 8370C would read about 1.45 x 0.4588 / 0.3581 = 1.86 on match.
That reading sits below match's band (0.96) and near add's low edge (0.80). It is priced into
the target readings' probabilities below; the bands are not moved for it. Control's reason,
quoted: "widening a band after evidence that points low would make it easier to hit; a lower
stated probability is the honest version."

**Earlier band figures, dropped.** A draft of this rematch computed other bands (blended 1.21 to
1.99, add 0.78 to 1.56, match 0.78 to 1.88, cancel 1.35 to 2.03) by a method that was never
approved: a per-model estimate of change/Liquibook (two of them the A7 arm above, one a product
of ratios from two machines), widened by 0.9 and rounded outward. Those figures are not used.

**Probabilities that each band claim holds on both models:** blended 0.70, add 0.55, match 0.50,
cancel 0.75. The kept claims: flow 0.95, phases cancel 0.95, phases add 0.80, phases match 0.80
(Phase 2, change/Liquibook on the 9V45: flow 80.3, phases cancel 42.3, add 2.46, match 1.55).

## Target readings (Control's, yes or no)

Each reads yes only when the BX ratio and both order groups are at or above the target on both
scored models; with one scored model it reads "two-model requirement not met". These are
targets, not bands: the bands above are what the evidence predicts, and no band was moved
toward a target.

| Reading | Target | P(yes) |
|---|---|---|
| blended | >= 1.2 | 0.75 |
| add | >= 1 | 0.40 |
| match | >= 1 | 0.45 |
| cancel | >= 1 | 0.90 |

Without the 8370C A7 readings the add and match figures would have been about 0.65 and 0.75: on
the 9V45 the lower order groups were 1.207 and 1.385, and on the 7763 A7 read 1.23 and 1.15. The
lower figures price in the chance that a scored model reads like A7 on the 8370C; they are not
lower still because the shipped build keeps the pool at 65,536 and may do better there than A7
did.

## The two-model rule and the stopping rule (BX stage)

- Dispatch `book_h2h_job.sh --stage scored` at the pin tag, one job in flight. Each job runs
  both orders inside itself, as the original.
- The first job that is not void on each CPU model is that model's scored job. A later job that
  is not void on a model already scored is recorded, not scored.
- Stop once two distinct models each have a scored job. **Cap: 6 dispatches**, every outcome
  counted; an offload exit 75 (not dispatched) is not a dispatch. A directory after the second
  scored job is void ("after the scored dispatches").
- Each model's job is scored alone against the same bands, never pooled across models. A claim
  holds overall only if it holds on both scored jobs; each model's verdicts are reported.
- **If the cap is reached with one model:** that model's verdicts are reported, and every
  combined claim, reading and class reads "two-model requirement not met". Nothing is
  extrapolated to a second model.
- Any x86 model is accepted and named; void rules are the original's (parity on all streams,
  pinning, invariant TSC and residual, op counts, the switch-rate cap, one model per job).

## Frozen wording

Per class (all operations, add, match, cancel), from the BX ratio and both order groups on both
scored models, unrounded:

- **faster:** every one of those six values at or above 1.0 (the same as on the figure rounded
  down to two places);
- **about as fast:** not faster, and every value at or above 0.6, the original band's lower edge
  (its upper edge is replaced by the faster rule);
- **slower:** otherwise.

The phrases, with R the lower and higher model ratio rounded down ("1.31 to 1.52", or one figure
when both print the same):

- "faster than Liquibook on X (ours/Liquibook R)"
- "about as fast as Liquibook on X (ours/Liquibook R)"
- "Liquibook is faster on X (ours/Liquibook R)"

The headline is assembled by rule: "Against Liquibook on a real day (BX, 2019-12-30), on M1 and M2: "
followed by the four phrases in the order all operations, add, match, cancel, joined by "; ",
with a full stop. With one scored model the headline is "two-model requirement not met". The
scorer holds these strings (`PHRASE`, `BX_HEAD`, `NOT_MET`).

## The Nasdaq stage (secondary, separate)

- **The day:** the Nasdaq main-exchange ITCH file of 2019-12-30 (D30, `12302019.NASDAQ_ITCH50.gz`,
  3,524,013,057 bytes, sha256 `ef03df46a27e6bda4dead017f84c2e3979df7211f02c7868b51d53fceb99c689`,
  the checksum both fill-grade dispatches logged; Nasdaq publishes none). **This day was already
  seen:** the fill study read it. It is described as "the 24 most active stocks of a Nasdaq day",
  never as the full day.
- **The 24 stocks:** the BX rule, frozen: the 24 tickers with the most add orders (A + F), ties
  by ticker in byte order, chosen by a counting pass over the day. The job streams the 3.5 GB
  file twice in chunks (`map_itch_file`, never held whole; a test checks it writes what the
  whole-buffer mapping writes), keeps the 24 tickers' engine records and deletes the day; every
  process then reads those records as stream `nq`, through the same rewrite as BX. No ticker
  name or per-stock count leaves the runner (D11).
- **One blind dry run before the pin** (`--stage nq-dry`, all 8 processes `--blind`): parity,
  op counts, memory and time. If parity fails there, or the job cannot finish on a hosted
  runner, the Nasdaq stage is dropped before the pin and an addendum says so. Never after.
- **At the pin:** `--stage nq`. **Cap: 2 dispatches** of its own, run after the BX stage. The
  first job that is not void on each CPU model is scored for that model; a later one on the same
  model is recorded. No two-model requirement: each model's readings are reported as they are.
- **Void rules:** the original's, for the one stream `nq` and the job stage `nq`; the op count
  per timed pass must equal the parity run's own count (this day has no count fixed in advance).
- **No band.** No figure of either book on this day exists in any committed record, and a band
  borrowed from BX would be a guess. Target readings only, per model, each yes when the ratio and
  both order groups are at or above the target:

| Reading | Target | P(yes) |
|---|---|---|
| nq blended | >= 1.2 | 0.45 |
| nq add | >= 1 | 0.35 |
| nq match | >= 1 | 0.40 |
| nq cancel | >= 1 | 0.85 |

  The most active Nasdaq stocks carry far more orders than BX's: deeper books grow the id map
  past its small start (the flow stream's case) and make Liquibook's cancel walk longer, hence a
  higher cancel figure and lower add and match figures than on BX.
- **Its wording**, per model, by the same class rule on that model's three values, then the
  four phrases joined as for BX (`NQ_HEAD`):
  "Against Liquibook on the 24 most active stocks of a Nasdaq day (2019-12-30), on M: "

## Rounding

Control's rule, as in the original: a ratio ours/theirs prints rounded down, our latencies and
allocation counts up, their throughput up and their latency down. Claims and readings are
judged on unrounded values.

## Order of work

PR 252 merged (main `cb8a426`) → this file, the scorer and the Nasdaq job stages in one PR, with
the CI-equivalent → the Nasdaq blind dry run → a verifier's scorer read → the pin tag → the BX
dispatches → the Nasdaq dispatches → the outcome PR.

## The commands (offload, at the pin)

```
~/Projects/bin/offload -L -t 60 Savi-Swar/exchange-engine <pin SHA> 'bash scripts/book_h2h_job.sh --stage scored'
~/Projects/bin/offload -L -t 90 Savi-Swar/exchange-engine <pin SHA> 'bash scripts/book_h2h_job.sh --stage nq'
python3 scripts/book_h2h_rematch_score.py build OUT.json <pin SHA> --bx DIR... [--nq DIR...]   # then: check OUT.json --bx DIR... --nq DIR...
```

## Scoring and reporting

`build` keeps every attempt with its status (scored, recorded or void, with reasons) and writes
the combined BX verdicts, the target readings, the wording and the Nasdaq readings; `check`
recomputes from the same directories and must agree. The outcome PR commits the scorer's JSON
(aggregates only) and fills `## Results` with every claim and reading, held or not.

## Results

Not run yet.

## Addendum 2026-12-31 13:52 UTC, before the pin: the Nasdaq blind dry run

Appended by script after `date -u`; every value is read from the run's log, not typed. The text
above is unchanged (a byte prefix). No scored dispatch has run and no timing figure of the dry
run was read: its timed processes ran `--blind`, and its log holds booleans and counts only.

- **The run:** offload run `52942739369` at commit `87ac0776a4c034bb587339212d31b7d5e855642a` (the CI-equivalent passed at the same
  commit), on an `Intel(R) Xeon(R) 6973P-C` (4 vCPUs, `Ubuntu 26.04.1 LTS`, `GNU 15.2.0`). The log reads
  `RESULT book_h2h_job stage=nq-dry ok=1 bad=0 parity=1 pinned=1 streams=1 order=8` and `--- rc=0 seconds=1567`; 0 processes reaped,
  0 alive after the group kill.
- **Counts:** the streamed mapping read 268,744,780 messages and wrote 25,477,279
  engine records for 24 stocks. Parity against Liquibook: equal (`equal=1`),
  25,666,475 operations, every resting order of both books compared
  26 times (`books=26`).
- **Nasdaq stage kept.** Parity held and the job finished on a hosted runner, so neither
  condition for dropping it is met. The claims, readings, caps, wording and void rules above
  are unchanged.

## Result addendum 2026-12-31 17:03 UTC: the scored dispatches

Appended by script after `date -u`; every figure is read from the scorer's record `bench/results/book-h2h-rematch-20261231.json` (`build` at the pin, `check` reports "same") and the run facts `bench/results/book-h2h-rematch-run-20261231.json`, not typed. The text above is unchanged (a byte prefix).

- **The one miss: the Nasdaq match reading on the AMD EPYC 9V45.** Match >= 1 reads **no**: ours/Liquibook 0.91 (0.90 ours first, 0.96 Liquibook first), in the frozen wording "about as fast as Liquibook on match (ours/Liquibook 0.91)". Its stated P(yes) was 0.40. On the Intel Xeon 6975P-C the same reading is yes, 1.05. Every other claim and reading below held or reads yes.
- **The four dispatches,** at the pin tag `book-h2h-rematch-pin` (commit `a089c8a676568ccde4d301c2b172adc3721c9d10`), each on a 4-vCPU GitHub-hosted runner, none void:

  | Stage | Offload run | CPU model | Log | Status |
  |---|---|---|---|---|
  | BX | `52993862475` | Intel(R) Xeon(R) 6975P-C | `stage=scored ok=1 bad=0 parity=1 pinned=1 streams=4 order=8`, rc 0, 1241 s | scored, void: none |
  | BX | `52997260247` | AMD EPYC 9V74 80-Core Processor | `stage=scored ok=1 bad=0 parity=1 pinned=1 streams=4 order=8`, rc 0, 822 s | scored, void: none |
  | Nasdaq | `52999449319` | AMD EPYC 9V45 96-Core Processor | `stage=nq ok=1 bad=0 parity=1 pinned=1 streams=1 order=8`, rc 0, 779 s | scored, void: none |
  | Nasdaq | `53001622668` | Intel(R) Xeon(R) 6975P-C | `stage=nq ok=1 bad=0 parity=1 pinned=1 streams=1 order=8`, rc 0, 914 s | scored, void: none |

  The BX stage stopped after its second dispatch, the first two models each having a scored job (2 of the cap of 6). The switch-rate cap was hit in no wall pass of any dispatch, and no wall pass lacked its window.
- **The Nasdaq dispatch rule, set by the coordinator after the pin and before any reading.** The text above gives the Nasdaq stage a cap of 2 and no stopping rule, so choosing whether to dispatch the second job after reading the first would be optional stopping. The ruling, recorded at 2026-12-31 16:27:25 UTC when no figure of either stage had been read: dispatch both, whatever the first gives, void or not; read neither beyond its void check and log line until the second has ended; then score once. The two Nasdaq jobs landed on two models, so both are scored.
- **BX stage: every claim held on both CPU models,** each model scored alone against the same bands:

  | Claim, ours/Liquibook | Intel Xeon 6975P-C (ours first / Liquibook first) | AMD EPYC 9V74 (ours first / Liquibook first) | Band | Verdict |
  |---|---|---|---|---|
  | BX day, all operations | 1.87 (1.87 / 1.86) | 1.52 (1.51 / 1.53) | 1.29 to 2.20 | held on both |
  | BX day, add | 1.22 (1.22 / 1.22) | 1.13 (1.13 / 1.13) | 0.80 to 1.87 | held on both |
  | BX day, match | 1.18 (1.18 / 1.18) | 1.20 (1.19 / 1.21) | 0.96 to 2.14 | held on both |
  | BX day, cancel | 1.49 (1.47 / 1.50) | 1.72 (1.72 / 1.72) | 1.27 to 2.20 | held on both |
  | Kept: deep-book stress case (synthetic flow), blended | 122.75 (119.98 / 124.02) | 73.65 (68.77 / 75.45) | >= 10 | held on both |
  | Kept: phases, cancel | 45.02 (45.02 / 43.79) | 27.62 (27.33 / 27.93) | >= 5 | held on both |
  | Kept: phases, add | 3.42 (3.42 / 3.37) | 2.90 (2.91 / 2.91) | >= 1.5 | held on both |
  | Kept: phases, match | 1.59 (1.52 / 1.69) | 1.73 (1.70 / 1.73) | >= 1 | held on both |

  Control's target readings on BX (blended >= 1.2, add, match and cancel >= 1, the ratio and both order groups on both models): all four read **yes**. The headline, assembled by the scorer from the frozen wording:

  "Against Liquibook on a real day (BX, 2019-12-30), on AMD EPYC 9V74 80-Core Processor and Intel(R) Xeon(R) 6975P-C: faster than Liquibook on all operations (ours/Liquibook 1.52 to 1.87); faster than Liquibook on add (ours/Liquibook 1.13 to 1.22); faster than Liquibook on match (ours/Liquibook 1.18 to 1.20); faster than Liquibook on cancel (ours/Liquibook 1.49 to 1.72)."

  It covers the BX day on these two CPU models, in process, one thread.
- **Nasdaq stage (the 24 most active stocks of the 2019-12-30 Nasdaq day), per model, no band:**

  | Reading, ours/Liquibook | AMD EPYC 9V45 (ours first / Liquibook first) | Intel Xeon 6975P-C (ours first / Liquibook first) | Target | Yes on |
  |---|---|---|---|---|
  | Nasdaq, all operations | 2.42 (2.40 / 2.49) | 2.76 (2.73 / 2.77) | >= 1.2 | AMD EPYC 9V45 and Intel Xeon 6975P-C |
  | Nasdaq, add | 1.33 (1.33 / 1.39) | 1.47 (1.48 / 1.45) | >= 1 | AMD EPYC 9V45 and Intel Xeon 6975P-C |
  | Nasdaq, match | 0.91 (0.90 / 0.96) | 1.05 (1.05 / 1.05) | >= 1 | Intel Xeon 6975P-C only |
  | Nasdaq, cancel | 2.65 (2.58 / 2.75) | 2.63 (2.64 / 2.62) | >= 1 | AMD EPYC 9V45 and Intel Xeon 6975P-C |

  The two readings in the frozen wording:

  "Against Liquibook on the 24 most active stocks of a Nasdaq day (2019-12-30), on AMD EPYC 9V45 96-Core Processor: faster than Liquibook on all operations (ours/Liquibook 2.42); faster than Liquibook on add (ours/Liquibook 1.33); about as fast as Liquibook on match (ours/Liquibook 0.91); faster than Liquibook on cancel (ours/Liquibook 2.65)."
  "Against Liquibook on the 24 most active stocks of a Nasdaq day (2019-12-30), on Intel(R) Xeon(R) 6975P-C: faster than Liquibook on all operations (ours/Liquibook 2.76); faster than Liquibook on add (ours/Liquibook 1.47); faster than Liquibook on match (ours/Liquibook 1.05); faster than Liquibook on cancel (ours/Liquibook 2.63)."
- **Against the prediction's expectation for Nasdaq:** it expected a higher cancel figure and lower add and match figures than on BX. **The add expectation was wrong:** Nasdaq add came out higher, 1.33 and 1.47 against BX's 1.13 and 1.22 (each pair lowest first). Match came out lower, 0.91 and 1.05 against 1.18 and 1.20, and cancel higher, 2.63 and 2.65 against 1.49 and 1.72, as expected. On the one CPU model in both stages, the Xeon 6975P-C: add 1.47 on Nasdaq against 1.22 on BX, match 1.05 against 1.18, cancel 2.63 against 1.49.
- **The all-operations ratio is not a mean of the class ratios.** On the Xeon 6975P-C it is above every class: 1.87 on BX against add 1.22, match 1.18, cancel 1.49, replace 1.56 and reject 0.46; 2.76 on Nasdaq against 1.47, 1.05, 2.63, 1.95 and 0.76. A weighted mean of rates measured one way cannot leave their range, and these are not measured one way: the all-operations figure is operations over wall-clock time in the wall passes, which carry no per-operation stamps; a class figure is its count over the summed per-operation time in the separate per-op passes, two TSC stamps around each operation, less the stamps' own cost (the median of an empty stamp pair). The two are not comparable. Why the gap goes this way on this model is not tested (for example, the stamps can change how much one operation overlaps the next, and the subtracted cost comes from an empty loop). In the original run (EPYC 9V74) the all-operations ratio, 0.78, lay inside its class range (0.19 reject to 1.57 cancel).
- **The one model in both runs, not a scored comparison:** the AMD EPYC 9V74 read 0.78 in the original (2026-12-30, pin `book-h2h-pin`) and 1.52 here. These are two runs on different days and different VMs of the same model, at two commits with #252's id-map default between them; no claim compared them.
- **CPU models:** scored here, the Intel Xeon 6975P-C (BX and Nasdaq), the AMD EPYC 9V74 (BX) and the AMD EPYC 9V45 (Nasdaq). The earlier head-to-head records name the EPYC 9V74 (the original's scored run) and the EPYC 7763 and Xeon Platinum 8370C (the attribution), so **the Xeon 6975P-C and the EPYC 9V45 are new to this head-to-head**. The Xeon 6973P-C ran only the blind dry run, which no claim reads.
- **Costs:** the rematch measures the id-map default of #252; that change's costs (order-entry RTT p99, shard bytes per resting order, phases-bench cancel p50) are in its own README row and section, unchanged here.

## Addendum 2026-12-31 17:43 UTC: replace and reject, recorded with no claim; the timing of the Nasdaq ruling

Appended by script after `date -u`; every ratio is read from the scorer's record `bench/results/book-h2h-rematch-20261231.json` and every count from the run facts, not typed. The text above is unchanged (a byte prefix). The prediction made no claim and set no band on these two classes; the record carries them, and the README tables now list them, marked recorded.

- **Liquibook is faster on reject on every scored job:** ours/Liquibook 0.46 (Intel Xeon 6975P-C) and 0.20 (AMD EPYC 9V74) on the BX day, 0.70 (AMD EPYC 9V45) and 0.76 (Intel Xeon 6975P-C) on the Nasdaq stocks. Rejects are 417 of the 4,839,295 timed operations per pass on the BX day and 8,359 of the 25,666,475 on the Nasdaq stocks: the class counts in the run facts `bench/results/book-h2h-rematch-run-20261231.json`, the same in every process of every dispatch, which the harness counts in its untimed pass. The BX count also follows from the table of `bench/predictions/2026-12-30-book-h2h.md` (the stream's total less its add, match, cancel and replace counts).
- **Both classes, each job scored alone:**

  | Class, ours/Liquibook, pooled (ours first / Liquibook first) | BX, Intel Xeon 6975P-C | BX, AMD EPYC 9V74 | Nasdaq, AMD EPYC 9V45 | Nasdaq, Intel Xeon 6975P-C |
  |---|---|---|---|---|
  | Replace | 1.56 (1.57 / 1.56) | 1.40 (1.37 / 1.40) | 1.80 (1.77 / 1.87) | 1.95 (1.96 / 1.96) |
  | Reject | 0.46 (0.50 / 0.45) | 0.20 (0.19 / 0.20) | 0.70 (0.67 / 0.73) | 0.76 (0.73 / 0.79) |

- **The headline in the result addendum above,** "faster than Liquibook on all operations", stays as frozen. All operations is the whole stream's pooled throughput over wall-clock time, not every operation type: Liquibook is faster on rejects (0.20 to 0.46 on the BX day; no claim).
- **The timing of the Nasdaq ruling:** Nasdaq job 1 (`52999449319`) was dispatched at 2026-12-31 16:27:02Z (the run's creation time on GitHub), and the ruling was recorded at 16:27:25Z, before that job had finished. The ruling is recorded in the coordinator's notes and the lane's dispatch ledger, which are not in the repo. So "before any reading" is exact; "before job 1" would not be.