# Why add and match were slower than Liquibook's on the BX day: the attribution plan, written before any timed run

Written 2026-12-30, 06:50 UTC, before any dispatch of the attribution job. This is an analysis
plan for a diagnostic, not a prediction with claims: nothing here is a pre-registered claim, and
no README claim row comes from it. The method below is frozen once this file is pushed. The
report script `scripts/book_h2h_attr_report.py` computes exactly what this file says, and it is
frozen with it (byte-identical from the first timed dispatch on; tests may be added). Nothing
above `## Results` is edited after the push. Corrections go in a dated addendum, appended by
script.

## What is being explained

The scored head-to-head (`bench/predictions/2026-12-30-book-h2h.md`, offload run 52677414668,
`bench/results/book-h2h-bx-20261230.json`) measured, on the Nasdaq BX day of 2019-12-30, per
operation from the latency passes (1e9 over each class rate):

| Class | This repo's book | Liquibook | Gap G |
|---|---|---|---|
| add | 148.6 ns | 63.7 ns | 84.9 ns |
| match | 146.0 ns | 60.8 ns | 85.2 ns |
| cancel | 46.0 ns | 72.3 ns | this repo faster |

This plan splits the add and match gaps across costs that this repo's book pays and the
adapter-driven Liquibook arm does not. Cancel and the blended figure are reported the same
way, as secondary figures.

## Counters: none on the runners

One check ran on an offload runner before this plan (offload run 52696037547, ubuntu-latest,
AMD EPYC 9V45, kernel 7.0.0-1024-azure, Microsoft hypervisor). The VM exposes no hardware
performance-monitoring unit: no `cpu` event source, no `arch_perfmon` or `perfctr_core` CPU
flag, no rdpmc. With perf 7.0.14 and `perf_event_paranoid` set to -1, every hardware and cache
event (cycles, instructions, branches, cache, L1D, dTLB, LLC) reads "not supported"; only
software events count. So this plan has no instructions or cache misses per op. Every figure
is time from the constant, non-stop TSC that the harness already reads.

That runner was a 9V45; the scored run's was a 9V74. Hosted runners vary, so every figure
here is computed within one job, and each job records its CPU model.

## An untested hypothesis, stated so the arms can test it

The add and match gaps are nearly equal (84.9 and 85.2 ns), which suggests one shared cost on
the path of an id the book has never seen. **Untested hypothesis:** the duplicate check's probe
of the order-id hash map (`IdMap`) for a fresh id lands on a cache line that is not in cache.
The map starts at 2^17 slots of 16 bytes per book (2 MiB; about 48 MiB over the 24 books), and
a fresh id hashes to a random slot. An add pays that probe in the duplicate check and again
on insert; a match (an IOC taker that does not rest) pays it in the duplicate check only; a
cancel finds an id that was inserted recently, so its line is likely warm. The Liquibook arm's
adapter writes a vector slot indexed by a sequential id instead. Nothing in this file treats
the hypothesis as true; arms A1, A6, A7 and A8 test it, and the result says what they show.

## The arms (diagnostic only)

Each arm is a separate binary, `book_h2h_ablate_<mask>`, built from the same source with
`H2H_ABLATE=<mask>` (`src/exchange/ablate.h`). The default build sets no mask: every hook
compiles out (`tests/ablate_default_test.cpp` asserts this at compile time, and that the
duplicate, band and self-trade checks still act). No arm is ever a proposed change: each one
switches a safety check or a cost off only to measure what it costs.

| Arm | Mask | What it switches off |
|---|---|---|
| base | 0 | nothing: the default code (the base binary also runs the Liquibook arm) |
| A1 | 1 | the duplicate check's `IdMap` find (the id-history check stays) |
| A2 | 2 | the id history: `find` answers "never seen", `remember` keeps nothing |
| A3 | 4 | the price-band checks (`ArrayLevels::in_band` always true) |
| A4 | 8 | the self-trade comparison in `match` |
| A5 | 16 | the event sink's storage: the seq is stamped, no 48-byte event is kept |
| A6 | 32 | `IdMap` replaced by a vector indexed by id, shared by the books |
| A7 | 64 | a small id map to start: `initial_orders` 1,024 instead of 65,536 |
| A8 | 128 | an oracle prefetch of the id-map slot of the op 8 ahead |
| Aall | 31 | A1 to A5 together |
| liquibook | 0 | the Liquibook arm, from the base binary |

Notes that limit what each arm can show:

- **A5:** the timed passes drop events; the hash pass keeps them (the arm sets the drop flag on
  the timed path only). So A5's parity gate covers fills and book state, not the event stream.
- **A6** assumes every id is at most 2^31 and unique across symbols within each fresh run (the
  stream's ids come from one counter). `book_h2h` checks both on the BX stream before anything
  is timed and exits with an error if either fails, which makes the arm void. Its table is one
  vector of 4-byte slots for the whole process, sized to the largest id.
- **A7** shrinks the order pool's reserve too (both come from `initial_orders`), so the pool
  may grow, and allocate, inside the timed passes.
- **A8** is an oracle: no live book knows the next op. It tests whether the cost is waiting on
  memory rather than executing instructions, which the missing counters cannot show. The
  distance is fixed at 8 ops.
- **Allocation is not an arm.** This repo's book allocates 0 times per op on the BX day and
  the Liquibook arm 0.5099 times (the scored record), so allocation cannot explain this repo's
  slower add and match.
- **Level lookup gets no attribution of its own.** `ArrayLevels` is a direct array index and
  no arm changes it. Only the id-side lookup is tested (A6, A7, A8). The level cost stays
  inside the residual, and the result must not suggest it was covered.
- **Stage timing was dropped** from the design before this plan: it needed stamps inside
  `new_order` and `match`, and the core hooks stay limited to the small blocks listed above.

## The parity gate, per arm, per job

In each job, an arm counts only if its fills hash and book hash (the untimed hash pass of
`book_h2h --mode time`) equal those of the job's first base process. On the BX day there are
no duplicate ids, no out-of-band prices and no self-trades after the stream's rewrite, so an
arm that passes the gate changes cost only. An arm is **void** in a job when its file is
missing, its process failed, it ran blind, its pass counts differ from the job's, it is not
the mask or arm the plan names, its stream is not the BX day, the log is not this commit's,
or the gate fails. A void arm is reported as void, with its reason, never dropped silently.

## The method

For one process and one class, **t** is the median, over its 3 latency passes, of the class's
summed time less the two stamps' own cost (`stamp_overhead_ticks` per op), over its op count.
That is the scored run's per-class figure. For the blended figure, t is the median over its 5
wall passes of ns over ops.

In each job:

- **base** = the mean of the two base processes (first and last).
- **D_k** = base − t(arm k), the time arm k saves.
- **G** = base − t(liquibook), the gap.
- **share_k** = D_k / G.
- **residual** = G − (D_A1 + D_A2 + D_A3 + D_A4 + D_A5). It is None if any of A1 to A5, or
  Liquibook, is void.
- **interaction** = D_Aall − (D_A1 + ... + D_A5), the part that does not add up.
- A6, A7 and A8 are reported beside these, as evidence about where a component's cost comes
  from. They are not added into the sum.

Across the two jobs:

- **The floor**, per class, is the larger over both jobs of |t(base, first) − t(base, last)|,
  the A/A difference of two identical processes at the two ends of the job.
- **Resolved:** an arm's effect counts only if |D_k| exceeds the floor in both jobs, with the
  same sign in both. Otherwise it is "not resolved", never zero and never a cost.
- **Dominant:** an arm is dominant for a class if it is resolved, G exceeds the floor in both
  jobs, and share_k ≥ 0.5 in both jobs. Judged on unrounded values.

If the two jobs ran on different CPU models, the result names both and gives every figure per
job; the rules apply unchanged.

## Runs, at most 3 dispatches

All on offload runners (`-L`, `-t 30`, one in flight), at the commit that carries this file:

1. A dry run, `bash scripts/book_h2h_attr_job.sh --stage dry`: every arm, forward order,
   `--blind`, one pass each. It checks the build, the gate and the A6 id check. No timing is
   read from it.
2. `--stage forward`: base, A1 to A8, Aall, liquibook, base. One process each, 5 wall passes
   and 3 latency passes, pinned to CPU 2, as in the scored run.
3. `--stage reverse`: the same arms in the reverse order.

If the dry run fails, one fix and one retry count against the 3. Then only one timed job
fits, and the method needs both orders. In that case nothing is attributed, and the result
says so.

Liquibook is fetched and built on the runner only, at commit c2bc8e6 with the committed sha256
manifest. The BX day is checked against its size and sha256 and deleted at the end of the job.
Each process writes its aggregates JSON as it finishes; logs carry aggregates only, never raw
ITCH.

## How the result is written

- It leads with what was resolved and what was not.
- It states the residual and the interaction plainly.
- It says "explains most of" a gap only when the dominant rule above says so.
- It states no cause beyond what an arm shows: an arm shows what switching its cost off saves,
  on this day, on this runner.
- D_k and shares round toward explaining less (down). The residual and the floor round up. G
  is given unrounded beside them (as recorded, in ns to three decimals).
- The record is the report script's output, `bench/results/book-h2h-attribution-*.json`; the
  README gets a section with no claim row.

A fix comes only afterwards, as a new frozen prediction with its own rematch under the same
pin rules. It must keep every safety check, and it is proposed only if one component is
dominant. One example, not tested: checking the id history's watermark before the `IdMap`
probe would also need `restore_resting` to raise the watermarks for resting ids, or a book
restored from an image could accept a resting id as new.

## Results

Not run yet.

## Addendum 1 (2026-12-30, 07:14 UTC, after the dry run, before any timed run)

The dry run (dispatch 1, offload run 52699187999, at 97314373a715c222c2c9645b3e4be2eb29d622b1)
failed on one arm. 11 of its 12 processes finished with rc 0 and passed the parity gate (fills
hash, book hash and class counts equal to the job's base). The A6 process (mask 32) stopped
with SIGSEGV before writing its JSON. The cause: while it loads an ITCH stream, the tool's
stream rewrite builds its own shadow engine, before any arm reset, so the id table that A6
shares across books was still empty at that engine's first insert. The synthetic streams
have no rewrite, so the local blind checks never reached it. The fix (commit
8f2c5c5, "size the A6 id table before the stream rewrite") sizes the table from the input's
ids inside the rewrite, under `H2H_ABLATE & 32` only. With it, main.cpp preprocesses to the
same bytes as before for every other mask; the A6 binary runs the BX day blind under address
and undefined-behaviour sanitizers with no report, and its fills hash, book hash and class
counts equal the dry run's base.

The dry run was blind: no timing figure existed or was read. Before any timed run, the
coordinator replaced the "one fix and one retry" sentence of "Runs, at most 3 dispatches":
there is no retry. Dispatch 2 is `--stage forward` and dispatch 3 is `--stage reverse`, still 3
dispatches in all, one at a time, both at the same commit (the one that carries this
addendum). Nothing else in the method changes.

Fallbacks, fixed now:

- A crash or a parity-gate failure of any arm in either timed job makes that arm void in both
  orders. It is not re-run.
- If a whole timed job fails (rc not 0 for a reason beyond one void arm, or a base or the
  liquibook process missing), nothing is attributed, and there is no 4th dispatch.
- If A6 is void, the A1 to A5 attribution stands: A6 explains and is not in the sum.

Two changes to `scripts/book_h2h_attr_report.py`, also before any timed run. It writes
`attributed` (false, with the reason, when a timed job did not print its final RESULT line
with all 12 processes, or a base or the liquibook process is void; then no arm and no gap is
resolved). And its parity gate now uses the job's first process in both orders, as "The parity
gate" above says; in the reverse job it had compared against the base that runs last.

## Addendum 2 (2026-12-30, 07:59 UTC): the result

Dispatch 2 (`--stage forward`, offload run 52705634160, an Intel Xeon Platinum 8370C) and
dispatch 3 (`--stage reverse`, offload run 52706276220, an AMD EPYC 7763) ran at
53faeb99e3c97deafd12a87fa9b515908e350267, one after the other. Each printed its final RESULT
line with ok=1, bad=0 and 12 processes, and ended rc 0; every arm passed the parity gate in
both jobs, so no arm is void and the report's `attributed` is true. The record is
`bench/results/book-h2h-attribution-20261230.json` (`scripts/book_h2h_attr_report.py build`,
then `check`: same). The two jobs ran on different CPU models, so every figure is per job.

Under the rules above, unrounded in the record and rounded here as "How the result is written"
says (D and shares down, residual and floor up, G to 3 decimals up):

- add: G 88.835 and 73.574 ns (forward, reverse), floor 4.59 ns. Resolved:
  A2, A6, A7, A8, Aall. Dominant: A6, A7, A8. Residual of A1 to A5:
  68.9 and 72.9 ns; interaction 3.2 and 20.5 ns.
- match: G 89.458 and 84.420 ns, floor 5.17 ns. Resolved:
  A1, A2, A6, A7, A8, Aall. Dominant: A1, A6, A7, A8, Aall. Residual of A1 to A5:
  -4.5 and -33.7 ns (the sum exceeds G); interaction 1.3 and 3.9 ns.
- cancel: G below zero in both jobs (this repo's book faster), so no arm is dominant.
- blended: dominant A6, A7, A8, Aall.

What is resolved: on add and match, A6, A7 and A8, each alone, removed at least half of the
gap in both jobs; on match A1 did too. What is not: A3, A4 and A5 on add and match, A1 on
add, and on add most of the gap as A1 to A5 sum (the residual above). The fresh-id cold-line
hypothesis stays untested: no counters, and the arms show where the time goes, not why. The
README section "Why add and match were slower than Liquibook's: the attribution (2026-12-30)"
gives the per-arm figures.
