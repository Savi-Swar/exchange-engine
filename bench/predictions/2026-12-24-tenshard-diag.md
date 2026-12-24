# Plan: where the 10-shard RTT tail waits (exploratory, not scored)

Written 2026-12-24, committed before the first diagnosis job. **This is exploratory and
not scored.** It names the instruments, the rounds and the rules that will read the
results, so the reading cannot move after the run. Corrections go in a dated addendum
below; this text stays a byte prefix of the file.

## Why

The scored 10-shard run (`bench/predictions/2026-12-18-ten-shards.md`, run 50549981570)
missed its latency claim: RTT p99 at 1M/s per shard was 62.9 to 218.1 ms against a
predicted 2 ms. The sender was on schedule (at most 1.3 ms behind), so the wait comes
after the send. That run kept only whole-round summaries, which leave the cause open.
What they do show:

- **The shard's worker was on CPU for the whole window.** `bin-work-0` used 9.97 to
  10.02 CPU-seconds per ~10.006 s window in all 17 cell-rounds at 1M/s. Allowing for the
  ~70 ms of `wall_s` after the last answer and the 10 ms tick, it was off CPU for at
  most ~20 to 40 ms per round. That rules out a 100+ ms block (write, journal, mutex)
  or a 100+ ms preemption. Hypervisor steal counts as CPU time inside the guest and was
  not recorded.
- **No fsync on this path.** The unreplicated shard's logs are `fwrite` calls into
  1 MiB stdio buffers under `mu_`. The main thread `fflush`es both every 200 ms, also
  under `mu_`, and the binary worker takes `mu_` for every batch
  (`binary_batch` in `src/server/server_main.cpp`).
- **The worker is self-clocked at 100%.** Its CPU per message is 1/rate at every rate
  it kept up with (1.000 µs at 1M/s, 0.80 at 1.25M/s). Eight connections, each sending
  every 50 µs, give it ~159k small batches a second. Its real headroom is the large-batch
  capacity C minus the rate R. C is 1.31 to 1.47M/s on the EPYC 7763 and 1.19 to
  1.59M/s on the 9V74 (`bench/results/scaling-score-50857947570.json`). A stall of S ms
  of work then takes S x R / (C - R) to drain.
- **The tail is per runner and repeatable.** Cell 0's p99 was 96 to 105 ms at N = 1, 2,
  4 and 10. It ranks with C by CPU model: the 7763 is worst.
- **It tracks how far into the input a round went, not its rate.** p99 was 25 to 58 ms
  at 1.25M/s over the first 6.25M messages, against 63 to 109 ms at 1M/s over 10M
  messages, on the same 7 cells. Round order is a confound.
- **The reader is not implicated, but not excluded.** It used ~0.1 to 0.27 cores, and
  the server never held 1 MiB unsent on a connection (0 paused passes). That second
  point is weak evidence: kernel socket buffers hold more than that.

## Instruments (all off by default)

- **Shard trace.** `exchange_server --order-trace` now also works on an unreplicated
  shard. On the binary path it writes three record kinds (`src/server/order_trace.h`),
  in steady_clock ns:
  - `Batch`: one per connection per worker pass: the connection's symbol, its first
    client tag, the number of requests, and the times {poll returned, recv returned,
    batch applied (logs written), send returned}, plus the bytes left unsent.
  - `LogWrite`: each log `fwrite` that hands its 1 MiB buffer to `write()`. That is
    detected with glibc's `__fpending`; elsewhere every call is timed. It records the
    message count at the time and its start and end.
  - `LogFlush`: each 200 ms flush, with the times {lock wanted, `mu_` acquired, fflush
    done, `mu_` released}.
    `--order-trace-file PATH` writes the trace without `--log-dir`.
- **Client trace.** The existing `loadgen --trace` records each request's send time and
  answer time (the recv that returned it).
- **Sampler.** Runs in the harness every 10 ms and records:
  - for `bin-work-0`, `lg-send-0` and `lg-read-0`: schedstat (on-CPU ns, runqueue-wait
    ns) and the CPU each thread is on;
  - per-CPU `/proc/stat`, including steal;
  - Dirty and Writeback from `/proc/meminfo`;
  - `/proc/pressure` totals.
    Once per job it records `lscpu -e` and every CPU's `thread_siblings_list`.
- **Reduction on the runner** (`scripts/tenshard_diag.py`). It joins each request to its
  `Batch` by (symbol, tag) and splits its RTT three ways:
  - `wait_in` = recv returned minus sent: the request sat in the kernel before the
    worker read it;
  - `pass` = send returned minus recv returned: it was inside the worker's batch;
  - `wait_out` = client recv minus send returned: the answer waited for the reader.
    The output holds percentiles per segment, a series in 10 ms bins (by send time), and
    episodes. Artifacts hold aggregates only, never per-request rows.

## The jobs

Three offload jobs, one at a time, at one commit. Each is one 4-vCPU `ubuntu-24.04`
runner, on whatever CPU model it gets (recorded). Each job builds the shard, loadgen
and replay, generates the scored run's input (`gen-flow -n 10000000 -k 8 -s 1`), and
runs these rounds with a fresh shard each. Raw JSON is written after every round.

| #   | Name           | Rate        | Window | What differs                                                           |
| --- | -------------- | ----------- | ------ | ---------------------------------------------------------------------- |
| 1   | `r1m`          | 1,000,000/s | 10 s   | traced (the scored load)                                               |
| 2   | `r1m-short`    | 1,000,000/s | 6.25 s | traced; only the first 6.25M messages                                  |
| 3   | `r1.25m`       | 1,250,000/s | 5 s    | traced (the scored run's round 4)                                      |
| 4   | `r1m-nolog`    | 1,000,000/s | 10 s   | traced; no `--log-dir` (no logs, no replay check)                      |
| 5   | `r1m-pinned`   | 1,000,000/s | 10 s   | traced; shard on one CPU, loadgen on the CPUs of another physical core |
| 6   | `r1m-untraced` | 1,000,000/s | 10 s   | no shard trace (repeat of 1; the shard trace's own cost)               |
| 7   | `r0.75m`       | 750,000/s   | 10 s   | traced; **a different load**                                           |
| 8   | `r0.5m`        | 500,000/s   | 10 s   | traced; **a different load**                                           |

Every round uses tick 50 µs, `--pace file`, 8 symbols, 8 connections, one binary worker
and one unreplicated shard, as in the scored run. The client trace and the sampler run
in every round. Loadgen takes the client trace's times anyway, so "untraced" means
without the shard trace. Rounds 7 and 8 are other offered
loads. They are reported beside the 1M/s result and are never the target.

## Definitions

- **Tail requests** of a round: those with RTT at or above the round's exact p99.
- **Segment shares**: for the tail requests, total `wait_in`, `pass` and `wait_out`,
  each divided by their total RTT.
- **Hot bin**: a 10 ms bin (by send time) whose largest RTT is over 2 ms. An
  **episode** is a run of hot bins with gaps of at most one bin. It **starts** at its
  first hot bin. Its **onset window** runs from 50 ms before the start to the bin with
  its largest RTT. Its **weight** is its share of the round's excess, the sum over
  requests of max(0, RTT - 2 ms).
- **Input position** of a time: (send time - round start) x rate. Under `--pace file`,
  message n is due at start + n / rate.

## Decision rules

Rules 1 to 3 read the traced rounds 1, 2 and 3 of each job. Each job takes the mean
of the three rounds' tail shares, and pools their episode weights (each round's weights
sum to 1; the job uses their mean). Round 6 feeds rule 2's input/state match and rule 5.
A conclusion needs 2 of the 3 jobs to agree. Where they disagree, the result is "mixed"
and the outcome says so.

1. **Segment.** In the tail requests:
   - `wait_in` share at least 0.6: a queue in front of the worker (shard side);
   - `wait_out` share at least 0.6: the reader;
   - `pass` share at least 0.6: inside the worker's batch;
   - otherwise mixed.
2. **Cause, for a shard-side queue.** Each episode is labelled by its onset window. The
   cause is the label carrying at least 60% of the weight, else "several". Labels are
   tried in this order; the first that fits wins:
   - **flush loop**: the onset window has a `LogFlush` with `mu_` held at least 1 ms
     and the episode starts within 10 ms of that release. Also reported: the share of
     gaps between consecutive episode starts in round 1 that fall within ±20 ms of a
     multiple of 200 ms (the flush period). By chance alone that share is about 0.2.
   - **log write**: a `LogWrite` of at least 1 ms in the onset window.
   - **worker off CPU**: worker on-CPU share under 0.8 in the onset window (schedstat).
     If runqueue wait is over 0.1 of the window, it is preemption; otherwise it is
     blocked.
   - **steal**: steal on the worker's CPU is at least 10% of the onset window.
   - **placement (SMT)**: the worker and the sender sit on one physical core (siblings
     per `thread_siblings_list`) for at least half the onset window's samples, and for
     under 20% of the samples outside episodes.
   - **input/state**: the episode's start in round 1 has an episode within ±50,000
     messages of input position in round 6. For the round as a whole to count, round
     2's p99 must also be at most 0.5 x round 1's.
   - **unattributed on-CPU slowdown**: none of the above, with the worker on CPU at
     least 0.95 of the onset window. The next step is a perf profile of that stretch.
   - **unlabelled**: none of the above (the worker on CPU 0.8 to 0.95 of the window).
3. **Reader.** When rule 1 says reader, the reader's on-CPU and runqueue-wait shares
   over the tail requests' answer times are reported. Runqueue wait at least 0.1 means
   CPU contention; otherwise the reader is slow per answer.
4. **Arms.** Compare each arm's p99 with the mean of rounds 1 and 6:
   - round 4 (no logs) at most 0.5 x: logs implicated;
   - round 5 (pinned) at most 0.5 x: placement implicated;
   - otherwise not implicated.
     An arm whose p99 is at least 2 x is reported as worse.
5. **The trace's own cost.** Round 6's p50 and p99 are given beside round 1's. If p99
   differs by more than 2 x either way, the trace perturbs the run, and rules 1 to 3
   are marked weak for that job.
6. **Lower loads (rounds 7, 8).** p99 is reported at 0.75M/s and 0.5M/s, with whether
   it is under 2 ms. These are different loads, stated as such.

## What follows (attempt B), by cause

A fresh frozen prediction at the scored load: 1M/s per shard, 10 runners, tick 50 µs,
8 connections. Its scorer gets a verifier pass before the dispatch. The candidate fixes:

- **Flush loop or log write**: no stdio flush under `mu_`. The worker hands its full
  buffers to a writer thread, and the flush takes no engine lock.
- **Placement or steal**: a tick sender that sleeps until ~20 µs before each tick instead
  of spinning (frees a CPU), plus thread placement in the cell. Steal cannot be fixed.
  The prediction would say so and bound the cells it affects.
- **Input/state** (for example pool or id-map growth): pre-size or chunk the structure
  that grows.
- **General margin with no single cause**: cheaper worker passes.
- **Reader**: a reader that keeps up (no work between recvs beyond the parse).

A bigger tick or fewer connections changes the configuration. It would be stated as a
different configuration, never as the target. Chances as stated to the coordinator
before this plan: p99 under 2 ms in all 17 cell-rounds at 1M/s ~25%, and on the
non-7763 cells only ~50%.

## Addendum (2026-12-24, before any diagnosis job): a hypothesis stated in advance

This addendum adds no rule and changes none. The rules above read the results as
written. It records one hypothesis and the evidence for it, written down before the
first diagnosis job.

**Evidence.** The scored input's resting book grows almost linearly with the messages
applied. `replay --json` on prefixes of `gen-flow -n 10000000 -k 8 -s 1` (Mac, a count,
not a timing) gives these resting orders:

| Messages | Resting orders |
|---|---|
| 1,000,000 | 321,574 |
| 2,000,000 | 643,044 |
| 4,000,000 | 1,282,596 |
| 6,250,000 | 2,004,362 |
| 6,500,000 | 2,085,387 |
| 7,500,000 | 2,406,066 |
| 10,000,000 | 3,208,446 |

Each symbol's book reserves 65,536 orders in its pool (`BookConfig::initial_orders`).
Its id map starts at 131,072 slots and keeps its load at or under 0.5. So both double
when a symbol's resting count crosses 65,536, 131,072 and 262,144. With 8 symbols of
about equal share, those crossings fall near input positions 1.63M, 3.27M and 6.54M.
Each doubling happens on the binary worker, under `mu_`, on CPU: a vector copy with
fresh pages, and a rehash. The worker's thread CPU would not show it. The scored run's
1.25M/s round (5 s, 6.25M messages) stops just before the third doubling. That fits the
tail's dependence on input position.

**Hypothesis (H-growth):**
- In `r1m`, the episodes with the most weight start within ±5% of input positions
  1.63M, 3.27M or 6.54M, and the largest one comes near 6.54M.
- Rule 2 labels them `input_state` or `unattributed_on_cpu`: the worker is on CPU.
- `r1m-short` (6.25M messages) has a p99 at most half of `r1m`'s.

If it holds, attempt B's candidate fix is to size or chunk the pools and id maps so
they never copy on the order path.

## Correction (2026-12-24, before any diagnosis job): the log buffers are 4 KiB on the runners

The text above says the shard's logs go through "1 MiB stdio buffers". That is what
the code asks for (`setvbuf(f, nullptr, _IOFBF, 1 << 20)`). glibc ignores the size
when the buffer pointer is null and allocates `st_blksize` instead, which is 4 KiB on
ext4. On the Linux runners each log therefore calls `write()` about every 85 messages
(input.bin) or 70 messages (events.bin), on the worker, under `mu_`. macOS honours the
size.

This came to light in the CI-equivalent run of the instruments (offload 51642707294).
There, the live test's `LogWrite` count was 0, because the detection compared against
1 MiB. The detection now uses the buffer's real size (`__fbufsize`), and each
`LogWrite` record carries that size. The rules are unchanged: a `LogWrite` of at least
1 ms in an onset window is still the log-write label. The server's behaviour is
unchanged too, so the diagnosis measures the scored run's shard as it was.

## Addendum (2026-12-24, before the arm jobs): two separation arms

There are now two leads: the 4 KiB `write()` path under `mu_` (correction above) and
the pool and id-map doublings (H-growth). Neither is fixed before it is measured. The
server's default behaviour is unchanged, and jobs 1 to 3 run the eight planned rounds
exactly as written. Three more jobs, after those, separate the two leads.

**Flags.** Two server flags, both off by default. Neither changes the event log; the
replay check runs on every round.
- `--log-buffer-bytes N` gives each log a stdio buffer of N bytes that the server
  allocates itself. That way the size takes effect: glibc honours a supplied buffer.
- `--initial-orders N` sets `BookConfig::initial_orders`, which reserves each book's
  order pool and id map.

**Rounds.** Each arm job (`tenshard_diag.py run --set arms`, ubuntu-24.04, one runner,
same input and client as the plan) runs four traced rounds at 1M/s for 10 s, in this
order:

| Round | Extra server flags |
|---|---|
| `r1m` | none: the same job's control |
| `r1m-buf1m` | `--log-buffer-bytes 1048576` |
| `r1m-reserve` | `--initial-orders 524288` (the largest book in the scored input stays under it, so nothing doubles) |
| `r1m-both` | both of the above |

**Rule 7.** Compare each arm's p99 with the same job's `r1m`:
- at most 0.5x: the arm is *implicated*;
- at least 2x: *worse*;
- otherwise: *not implicated*.

A conclusion needs 2 of the 3 arm jobs. Each round also reports `growth_weight`: the
share of its episode weight in episodes that start within 5% of input positions
1.634M, 3.268M or 6.536M.

**What each outcome means:**
- *reserve implicated, buf1m not.* The doublings explain the tail. It is corroborated
  if `growth_weight` is at least 0.5 in `r1m` and near 0 in `r1m-reserve`. Attempt B's
  fix is books that never copy on the order path, through sizing or chunked storage.
- *buf1m implicated, reserve not.* The 4 KiB writes under `mu_` explain it. Attempt
  B's fix is a supplied log buffer, or log writes moved off the worker.
- *both implicated alone.* Both contribute, and `r1m-both` gives the combined effect.
  Attempt B fixes both.
- *neither implicated alone, `r1m-both` implicated.* Each lead hides the other, and
  the tail needs both removed. Attempt B fixes both.
- *none implicated, `r1m-both` included.* Neither lead explains the tail. The
  diagnosis rests on rules 1 to 6.
- *buf1m worse.* A 1 MiB `write()` under `mu_` holds the lock longer than many small
  ones. This is a negative result for that fix, and is reported as one.

**Limits.**
- `r1m-reserve` removes the copies and rehashes. It does not remove first-touch page
  faults in the reserved pool, which are spread over the round.
- The id maps of 8 books × 2^20 slots are built at start-up, before the round.
- Like the rest of this plan, the arms are exploratory and not scored.

## Addendum (2026-12-24, before the first diagnosis job): the commit every job runs at

All six diagnosis jobs run at this addendum's commit: the three plan jobs (the eight rounds above) and the three arm jobs. They run on one SHA, one job at a time. Earlier messages said the plan jobs would run at 98ccd9d. That changed because the arms (a0084f4) and the per-model agreement and default-flag tests (0fbc805) landed before any of those jobs had dispatched. Job 1 at 98ccd9d was queued at offload's cap, stopped before dispatch, and never ran. No diagnosis job ran at 98ccd9d. The only runner work there was the smoke (offload run 51650649727: r1m, r1m-pinned and r1m-nolog at `--scale 0.05`), which stays reported as a smoke at 98ccd9d. The plan set's rounds behave the same at the new commit: both new flags are off by default.

## Addendum (2026-12-24, before the first diagnosis job): Verifier 3's review of 98ccd9d

This changes no threshold. The rules read the results as written, apart from the one
fix in item 1 and the combination rule in item 3b. Both are stated here before any
diagnosis job.

1. **The onset window starts no earlier than the round's start.** As built, the window
   ran from 50 ms before an episode to the end of its peak bin. The sampler starts
   0.5 s before message 0, so an episode in a round's first 50 ms took in intervals
   from before the load, while the worker still idled. In the smoke (offload
   51650649727, r1m), the episode at 0 ms read `worker_run` 0.17 while the round's own
   series read 0.978 to 1.001, and the job's cause came out as `blocked` at weight
   0.9995. The window is now clipped at message 0, and a test pins this. The
   first-bin episode itself is kept: it is reported as seen and weighs what its excess
   weighs.
2. **An added measurement: the longest applies.** Each Batch record carries recv
   returned (t[1]) and applied (t[2]). The applied-minus-recv gap is the order path's
   own time under `mu_`. For each round the reduction keeps:
   - the 20 longest applies, each with its time from message 0, its input position
     (its first request's send time × rate) and its request count;
   - the applies' percentiles.

   Each episode keeps the longest apply that began in its onset window, with that
   apply's input position. Log writes are also counted by log (input, events). No rule
   reads these figures. This is the direct measurement of H-growth: a doubling of a
   book's pool or id map shows as a long apply at an input position near 1.634M,
   3.268M or 6.536M.
3. **Where the rules above cannot say what they mean to:**
   1. *`input_state` can carry at most 1/3 of the weight.* Only round 1's episodes can
      match round 6, so it can never reach the 60% a cause needs. The 60% rule stays
      as it is. Input dependence is read from `growth_weight`, the longest applies
      (item 2) and the arms (rule 7), not from the cause.
   2. *"Worker off CPU" is one label in the plan and two in the code* (`preempted`,
      `blocked`). For the cause their weights sum as `worker_off_cpu`
      (`cause_weights`). Both stay in `label_weights` separately. A test pins this.
   3. *A core round with no episode adds no weight.* The pooled weights are means
      over the three core rounds, so a label seen in one round only carries at most
      1/3. For example, flush in round 1 and nothing in rounds 2 and 3 gives
      `{flush: 0.3333}` and `several`. A cause therefore has to recur across rounds:
      60% needs the label in at least two of the three.
   4. *"Elsewhere every call is timed" (the LogWrite text above) is wrong off glibc.*
      There, `traced_fwrite` records nothing. The runners are glibc.
   5. *"On the same 7 cells" is 8 cells*: the ones that are not EPYC 7763 (0, 1, 2, 4,
      5, 6, 7, 9). Over them, the 1.25M/s rounds' p99 was 25.2 to 58.7 ms and the 1M/s
      rounds' was 62.9 to 109.1 ms. The events log writes every 72 messages, not 70
      (1.188 events a message).
4. **What rule 2 cannot see.** The smoke recorded 12,811 log writes at a mean of
   5.1 µs: about 65 ms of a 500 ms window, 13% of the worker's time, spent in write()
   under `mu_`. Each write is far under rule 2's 1 ms log-write label. Only the no-log
   arm (rule 4) and the buf1m arm (rule 7) can show that cost.
5. **The pinned arm pins the whole server.** `taskset` puts the shard's flush thread
   and gRPC threads on the worker's one CPU, along with the worker. Rule 4's placement
   arm is read with that in mind.
6. **Correction to the addendum on the commit every job runs at.** That addendum said
   all six jobs run at its own commit (c966078). They run instead at the PR head that
   Verifier 3 clears. That head is the code at a90de0b038dc364136151ddd58fc4217e9f7f6f2 (with origin/main 7c30a2a merged
   in and the review fixes above) plus this text-only commit. The outcome addendum
   records the head's full SHA beside each job's run id. Still, no diagnosis job has
   run at any commit. The only runner work so far is the smoke at 98ccd9d (51650649727),
   the CI-equivalents, and the verifier's and the owner's mutant runs.
7. **Correction to item 6 (2026-12-24).** The code commit is 6d9acd971379c9138c5691f0b19a2f3e22955726, not a90de0b. At
   a90de0b the gtest for bytes left unsent failed on Linux: loopback's autotuned socket
   buffers took all 1.5 MiB of its answers (CI-equivalent 51667020626, rc=8). 6d9acd971379c9138c5691f0b19a2f3e22955726
   raises that output to 24 MiB. Nothing the diagnosis reads changed. The jobs run at
   6d9acd971379c9138c5691f0b19a2f3e22955726 plus this text-only commit, the head Verifier 3 clears.
8. **Correction to item 7 (2026-12-24).** The code commit is 5e7aed9fd17cda5bf2f316d629984c4bde1492dc, not 6d9acd9. At
   6d9acd9 the same gtest still failed, this time in the ASan ctest of CI-equivalent
   51668001127. The Release ctest passed. Under ASan the slow server built its answers
   after the client had started reading. 5e7aed9fd17cda5bf2f316d629984c4bde1492dc has the client read only after the
   worker's record, and the worker's stamped-batch count now increments after the
   record. Nothing the diagnosis reads changed. The jobs run at 5e7aed9fd17cda5bf2f316d629984c4bde1492dc plus this
   text-only commit.
9. **Correction to item 8 (2026-12-24).** The code commit is 48da57885e76f03ac676f8a420c0dd4cba29e934, not 5e7aed9. The
   wait at 5e7aed9 (the first stamped batch) was still a race on Linux, where the
   server's send buffer can take a first batch's answers whole. The CI-equivalent at
   fbe7342 was cancelled before it finished. 48da57885e76f03ac676f8a420c0dd4cba29e934 has the client read nothing until
   the server pauses the connection at 1 MiB unsent, so the test depends on no clock;
   the bytes-left-unsent assertion is now at least 1 MiB. Nothing the diagnosis reads
   changed. The jobs run at 48da57885e76f03ac676f8a420c0dd4cba29e934 plus this text-only commit.

## Addendum (2026-12-24, before the first diagnosis job): Verifier 3's re-read of 79894b4

None of the six jobs has run, so these are still rules set before any data.

1. **Each set votes only on its own conclusions.** Rules 1 to 6 (segment, cause, logs
   arm, placement arm) read the three plan jobs only. Rule 7 (the three separation arms)
   reads the three arm jobs only. An arm job's r1m round still gets a segment and a
   cause, but it does not vote on them. Each job file records its set (`run --set`).
   Before this, `agree()` pooled all six jobs, so the arm jobs' r1m rounds could
   outvote the plan jobs: 3 unknown against 3 shard_queue, or a cause winning 2 of 6.
2. **A conclusion is a strict majority of its set.** It needs at least 2 jobs to share
   a value and no other value to have as many; otherwise it is "mixed". The earlier
   code broke a tie by hash order, so `check` could disagree with `build`. A job
   without the verdict (a skipped round) does not vote, so 1 against 1 reads mixed.
3. **What happens with other than 3 jobs in a set.** The plan did not say.
   - `build` and `check` refuse anything but exactly 3 finished jobs per set, and
     exit non-zero naming the count. A job of picked rounds (`--only`) is in no set.
   - A job that does not finish is run again once, at the same commit. Its run id is
     reported in the outcome beside the rerun's.
4. **An arm counts only if its round shows what the arm was meant to have.**
   - exchange_server now prints each book's own reserve, read back from the books'
     containers after they are built (not echoed from the flag): the order pool's
     capacity and the id map's slots. It prints this with --order-trace or an arm flag,
     and each round records it as `book_reserve`.
   - For each arm round, and for the job's r1m (every arm's base), rule 7 checks the
     round table's flags against the record:
     - the reserve arms (r1m-reserve, r1m-both) need 524,288 orders and 1,048,576 id
       slots per book; the others need the default 65,536 and 131,072;
     - the buffer arms (r1m-buf1m, r1m-both) need a 1 MiB buffer on both logs; the
       others need a buffer on both logs that is not 1 MiB.
   - A mismatch makes that arm's verdict "void", with the reason. `build` and
     `check` refuse a void arm job, and it is run again once at the same commit. If
     the rerun is void too, nothing is built and the owner reports it before anything
     else is decided.
   - Before this, a reserve arm reading not_implicated could not be told apart from a
     reserve that did nothing. Verifier 3's mutant, which builds the books with the
     default reserve whatever the flag says, passed every test.
5. **Rule 7's thresholds are unchanged** (at most 0.5 implicated, at least 2 worse).
   Tests now sit at exactly 0.5, between 0.5 and 0.6, and at exactly 2.
6. **Known limit: traced rounds' end times.** On this branch loadgen stamps its end
   after writing its `--trace` file (PR 185 moves it). So a traced round's
   `achieved_rate`, `seconds` and `end_unix_ns` include that write: about 77 ms
   per 2M records on a hosted runner, roughly 0.4 s of a 10M-message round. No rule
   reads them, and the outcome does not quote them for traced rounds.
7. **The episode's `apply_max_us` window** (recorded, read by no rule) is pinned at
   both ends: its upper end is the end of the episode's peak bin.
8. **Correction to item 9 of the previous addendum.** The code commit is cc53954bb34fcc904e5a8581b2e29d44d16c999a, not
   48da578. All six jobs run at cc53954bb34fcc904e5a8581b2e29d44d16c999a plus this text-only commit, the head Verifier 3
   clears. The outcome records that head's full SHA beside each run id.
