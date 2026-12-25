# Prediction: the ten-shard RTT p99 with the order reserve set for the run's size

Written 2026-12-25 and frozen when first pushed, together with the scorer, the workflow
inputs and the shard flag, before any run of them that produces a figure a claim reads.
The outcome goes below it, and corrections go in a dated addendum.

## Why

The ten-shard run's latency claim missed by far: RTT p99 was 62.9 to 218.1 ms in the 17
cell-rounds at 1M/s per shard, against a predicted 2 ms
(`bench/predictions/2026-12-18-ten-shards.md`, run 50549981570).

The diagnosis that followed (`bench/predictions/2026-12-24-tenshard-diag.md`) is
exploratory and unscored. Its rule 7 reads an arm as implicated when the arm's p99 is at
most 0.5x the same job's `r1m` p99. Under that rule it found the book reserve implicated
in all three arm jobs. With `--initial-orders 524288` (524,288 orders and 1,048,576 id
slots per book), loadgen's RTT p99 was 311,296, 360,448 and 1,114,112 ns, against the same
jobs' `r1m` at 83,886,080, 56,623,104 and 96,468,992 ns. The default books double their
order pool and id map three times inside a 10M-message round, on the binary worker, under
`mu_`. That mechanism is inferred: the trace has no resize record.

This plan scores the latency claim once, in the configuration the diagnosis points to.
**The claim is about the shard with the order reserve set for the run's size
(`--initial-orders 524288`), not the default.** The ten-shard p99 row with the default
books stays missed. Making a larger reserve the default is a product decision and Savi's
call; a proposed, unsigned DECISIONS entry (D21) goes with this plan. Unless he signs it,
the README never says the row is met without that qualifier.

## Definitions

- **Cell.** As in the 2026-12-18 plan: one runner, one unreplicated `exchange_server
  --shard 0 --shards 1 --symbols 8 --binary-port P --binary-threads 1`, and one `loadgen
  --mode binary --binary-client tick --binary-tick-us 50 --pace file` over loopback, open
  loop, a fresh shard per round. The shard also gets `--initial-orders 524288
  --book-stats` (`scripts/ten_shards_cell.py --server-arg`).
- **The run.** One dispatch of `.github/workflows/ten-shards.yml`, the workflow the
  2026-12-18 run used, so the row is measured as it was defined: ten cells on ten hosted
  runners at the same time. Each cell builds the shard, loadgen and replay in Release at
  the pinned commit and generates the 2026-12-18 input (`gen-flow -n 10000000 -k 8 -s 1`).
  Every cell then runs one round of 10,000,000 messages at 1,000,000/s from the start of
  the input, starting on one wall-clock instant T0. The workflow's plan job sets T0 to its
  own clock + 900 s, the 2026-12-18 lead, and each loadgen gets `--start-at-unix-ms T0`
  (message 0 is due at T0 on its runner's NTP clock).
- **Together.** The pool starts the ten jobs when it can, so they start at different times
  and wait. They count as together because the round starts at T0 on every runner, not
  when a job starts. A cell that is not ready by T0 fails its round rather than start
  late: loadgen refuses a start under 300 ms away. The rest of the spread is the runners'
  clock offsets. Each job records them (`chronyc tracking` in its facts file), and they
  are not corrected; a 1 ms offset moves a 10 s window by 0.01%. Each cell also records
  when its harness started (`cell_started_unix_ms`), so the outcome gives how long before
  T0 each was ready. In the 2026-12-18 run every cell that ran a round started it on T0:
  its scorer's `start_skew_ns_max`, loadgen's start against T0, was 0 in all seven
  rounds. That start is the scheduled due time, so the clock offsets are the real spread.
- **OK cell.** All of these hold:
  - loadgen exit 0, 0 errors, 0 status frames, and all 10,000,000 messages sent and
    answered;
  - the shard's exit 0, and its admitted input replayed by `replay` to events with the same
    SHA-256 as its events log;
  - an answered rate of at least 990,000/s (the 2026-12-18 plan's claim 1);
  - the shard's own `books reserve` line reads 524,288 orders and 1,048,576 id slots,
    read back from the books, so the flag took effect;
  - the round started on T0: the round's `start_unix_ms` is T0, and loadgen's
    `start_unix_ns` is T0 in ns;
  - a `--book-stats` line for each of books 0 to 7.
- **RTT** is loadgen's: from a request's send to its answer. loadgen reports a percentile
  as the lower bound of its histogram bucket. There are 16 buckets per power of two, so
  between 2^20 and 2^21 ns (1.05 to 2.10 ms) a bucket is 65,536 ns wide.

## Is the reserve big enough for the round? (checked before writing this plan)

Each book's resting count over the scored input comes from
`scripts/tenshard_reserve_sizing.py`, outside the server: it runs the input
(`gen-flow -n 10000000 -k 8 -s 1`) through the Python reference book, which the
differential tests hold to the C++ engine's events byte for byte, and records every
book's resting orders and running peak at 1M, 2M, 5M, 8M and 10M messages. Its output is
`bench/predictions/2026-12-25-tenshard-reserve-sizing.json`, with the input's sha256.
These are counts, not timings. (The figures were first read from `replay` with a scratch
patch at 979f3f8; the script's output gives the same numbers.)

| Messages | Smallest book | Largest book | Largest book's peak so far |
|---|---|---|---|
| 1,000,000 | 39,675 | 40,756 | 40,756 |
| 2,000,000 | 79,575 | 81,113 | 81,114 |
| 5,000,000 | 199,416 | 201,141 | 201,143 |
| 8,000,000 | 319,985 | 321,669 | 321,669 |
| 10,000,000 | 399,960 | 401,724 | 401,724 |

- The input is even across the 8 books, about 0.040 resting orders per message per book.
  The eight books sum to 3,208,446 at 10M, the diagnosis plan's total. No book's peak
  passed its count at the time by more than 6 orders.
- **When a book grows**, read from the code:
  - The pool takes a new slot only when its free list is empty (`order_book.h`,
    `alloc`/`release`), so its size is the peak resting count. It reallocates when that
    size passes its capacity: 524,288 with the flag.
  - The id map removes entries by backward shift, with no tombstones (`id_map.h`). It
    doubles when (live entries + 1) x 2 passes its slots: past 524,288 live orders at
    1,048,576 slots.
  - So neither grows in a book until it holds more than 524,288 orders at once.
- **Headroom.** The largest book peaks at 401,724 in 10M messages, 76.6% of the reserve,
  leaving 122,564 orders. At that book's own rate, 524,288 would be reached near 13.05M
  messages. The round is 10M. The scorer refuses a round past 12M messages. A longer run
  would grow again; this plan says nothing about one.
- **Two assumptions:**
  - The counts are the reference book's, not the server's. The server runs the C++
    `Engine` and books, whose events the reference book matches. The scored rounds
    measure this directly instead of assuming it: at shutdown the shard prints each
    book's resting orders, pool size (its peak), pool capacity and id slots, beside the
    capacity and slots the book was built with (`--book-stats`).
  - Each cell's shard gets this whole 8-symbol input. That is how the 2026-12-18 run fed
    its cells: `ten-shards.yml` generates `gen-flow -n <largest round> -k 8 -s 1`, 10M
    there, and `ten_shards_cell.py` starts every shard with `--shards 1 --symbols 8`. The
    scored run uses the same workflow and harness, and its one round of 10M messages
    makes the input the same 10M.

## Claims

1. **p99 under 2 ms in every cell, with the reserve set for the run's size.** Every one
   of the ten cells is OK, and its RTT p99 bucket lies wholly under 2 ms: loadgen's
   `rtt.p99_ns` <= 1,900,544. That is the bucket [1,900,544, 1,966,080) ns; the next one,
   [1,966,080, 2,031,616), reaches past 2 ms. No bound here is finer than that bucket.
2. **No growth inside the reserve.** In every cell, books 0 to 7 each report, as integers,
   a pool capacity equal to the reserve they were built with (524,288), id slots equal to
   the slots they were built with (1,048,576), and a peak of at most 524,288 orders. Any
   growth changes the capacity or the slots, so equality is exactly "no growth"; no grow
   count is derived, since that would depend on the library's growth factor. A missing or
   non-integer figure, or a book id missing or given twice, makes the claim false. If a
   round shows growth, claim 1 is still scored as measured, because that is the honest
   p99, and the outcome says the reserve was exceeded.
3. **Memory.** Every cell's shard has a peak RSS (VmHWM, read after loadgen ends and
   before the SIGTERM) of at most 1 GiB (1,048,576 kB). A missing figure makes it false.

**Recorded, with no claim on them:** each cell's MemAvailable when its shard starts; its
start-up time, from the shard's spawn to its first accepted connection; RTT p50, p90,
p99.9 and max; the answered rate; each book's resting count and peak; the CPU model; and
how long before T0 each cell was ready.
Start-up gets no bound, because the diagnosis jobs did not record it.

## What to expect, and where each figure comes from

- **Claim 1.** The evidence is the diagnosis's three reserve-arm jobs: three jobs on
  three CPU models, unscored. loadgen's RTT p99 was:
  - Xeon 6975P-C (job 51715968669): 311,296 ns, bucket [311,296, 327,680);
  - Xeon 6973P-C (job 51717784966): 360,448 ns, bucket [360,448, 376,832);
  - EPYC 9V74 (job 51719051761): 1,114,112 ns, bucket [1,114,112, 1,179,648).
  The outcome's reduced figures, from the shard trace, are 0.32, 0.37 and 1.17 ms. Those
  rounds were traced and the scored cell is not. In the plan jobs, untraced `r1m`'s p99
  was 0.94x to 1.12x the traced one, but at 63 to 122 ms, a different regime.
  - **Band:** for a cell on one of those three models, p99 within 0.25 to 1.25 ms.
  - **A cell on a model none of the arm jobs ran on** has no band. It is scored against
    2 ms like every cell, and the outcome lists it as outside the evidence. The
    2026-12-18 run's EPYC 7763 cells, which had the lowest ceiling and the worst tails,
    are such a model.
  - Claim 1 is the least certain of the three. Ten cells must all pass, the evidence is
    three rounds, and the slowest arm job's p99 was already 1.11 ms.
- **Claim 2:** no book grown, in all 80 books, from the headroom table above.
- **Claim 3, by arithmetic.** RSS was not recorded in the diagnosis.
  - The id map is filled at construction: 1,048,576 slots x 16 B = 16 MiB per book.
  - The pool reserves 524,288 x 48 B = 24 MiB per book, but only touches the slots it
    uses, about 401,724 x 48 B = 18.4 MiB at the round's end.
  - So the books touch about 8 x 34.4 = 275 MiB, plus the process's other memory. The
    bound of 1 GiB leaves room for that. The full reserve, if every slot were touched,
    is 320 MiB per shard, 3,200 MiB (3.1 GiB) across ten shards.

## The scored run

1. This plan, `scripts/tenshard_reserve_score.py`, the workflow's new inputs and the
   `--book-stats` flag are pushed together, in one commit. A verifier has already read
   the plan and scorer in place, and that push carries the exact bytes it read. That
   commit is pinned (tag `tenshard-reserve-pin`). The workflow runs on a dispatch, or on
   a push to `claude/ten-shards-run` only (the 2026-12-18 defaults). `ci.yml` runs on
   pushes to main and on pull requests, and never runs it.
2. **One smoke** through the same workflow at the pin, on one runner:
   `gh workflow run ten-shards.yml --ref tenshard-reserve-pin -f cells=1 -f rounds=1@200000x2 -f seconds=2 -f lead_s=600 -f server_args="--initial-orders 524288 --book-stats" -f omit_host=true -f scorer=tenshard_reserve`.
   The scorer refuses it, because its round table is not the plan's, so it can never
   count. Its run id goes in the outcome.
3. **The scored run** is the next dispatch at the pin:
   `gh workflow run ten-shards.yml --ref tenshard-reserve-pin -f cells=10 -f rounds=10@1000000 -f seconds=10 -f server_args="--initial-orders 524288 --book-stats" -f omit_host=true -f scorer=tenshard_reserve`.
   `lead_s`, `period_s` and `tick_us` keep their defaults (900, 45, 50).
   - **A void cell** is one whose job never writes its round: no runner by T0, a failed
     build or input, or a runner killed before the round's row. It is listed in the
     outcome with its cause, and every claim then reads not held, because each claim
     needs all ten cells.
   - **Nothing is rerun.** One dispatch is the scored run, whatever happens in it. If it
     is lost before any cell's job starts (a workflow that never starts, or a plan job
     that fails), the outcome says so with the run id, and the next dispatch is the
     scored run.
4. The workflow's last job runs `scripts/tenshard_reserve_score.py aggregate OUT --run RUN
   --commit <pin> cells/cell-*.json` (`build`, with its exit code and output saved), and
   `check OUT` repeats it. The scorer refuses results that are not the plan's run:
   - a cell given twice or numbered outside 0 to 9;
   - another round table, rate, input or shard arguments;
   - another client: loadgen's record must read mode `binary`, binary_client `tick`,
     binary_tick_us 50, pace `file` and warmup 0;
   - no common start, or cells from different starts;
   - more than one round in a cell, or a round past 12M messages.

   A refusal is the scorer's exit 2 only. The workflow saves the scorer's exit code,
   stdout and stderr to `tenshard-reserve-gha-RUN.rc.json`, uploaded with the aggregate
   artifact, and writes REFUSED and the reason in the step summary. A refusal does not
   fail the job, since it is the smoke's expected end; any other non-zero exit fails it.
   The cells' artifacts hold the raw results either way.
   - **A refused scored dispatch** makes every claim not held, and it is final: nothing is
     rerun, and the outcome quotes the refusal.

## What this does not show

- The default configuration. The row with the default books stays missed.
- A run longer than 10M messages per shard. The reserve keeps growth out of this round
  only, and a longer run grows again past about 13M messages.
- That growth is the mechanism. That stays inferred. Claim 2 shows the reserve held; it
  does not show what the default's tail was made of.
- Ten shards on one host or one network: each cell's client and shard share a runner, over
  loopback, as in the 2026-12-18 run.
- The cost of making 524,288 the default for every deployment. That is the DECISIONS
  entry's question.
