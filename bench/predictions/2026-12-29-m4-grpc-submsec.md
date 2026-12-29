# Prediction: the sleep-paced gRPC client on the M4, with a frozen void-and-replace quiet rule (2026-12-29)

Written and pushed before any run of this prediction. The outcome goes in a dated addendum
below; the text above it stays unchanged. Corrections go in dated addenda.

## Disclosure first

- Both earlier windows of this cell are public, and their figures were known when this
  text was written: the #3 run (2026-12-24, `bench/results/m4-3shard-grpc-quiet-20261224.json`)
  and the sleep-pacing run (2026-12-27, `bench/results/m4-3shard-grpc-sleep-20261227.json`).
  **The bands and odds below were set with both windows' figures seen.**
- **A known difference between those two windows:** they ran different builds, 7c30a2a3f691c597cc29323b80b9b49ad2b20fa7
  (12-24) and ac28499b99133f35c409be7a31e8ca7c4fae72b1 (12-27). Between them
  `src/server/server_main.cpp` and `src/server/loadgen_main.cpp` changed, among other files.
  This text gives no cause for any difference between the two windows' figures.

## Why

- The roadmap's single-host gRPC row: 3 shards, 50,000 orders/s each, p99 under 1 ms.
- The spinning client `cb1conn` missed it on 2026-12-17 (RTT p99 1.05 to 1.25 ms). On
  2026-12-24 that window was not decided (its quiet record failed in 1 of 12 runs).
- The sleep-paced client `cb1sleep` (callback API, one connection per shard,
  `--wait sleep`) was judged on response p99 from the intended send on 2026-12-27. Not
  decided: its quiet record failed in 1 of 12 runs.
- This is a third attempt, with its own client and a quiet rule of its own (below). It is
  never described as meeting the target with the 12-17 client. The README keeps the
  earlier rows unchanged and adds this one beside them.

## What the two not-decided windows show (committed records only)

- **The failing run.** In both windows the only unquiet run is index 7 of 12 (block 1,
  cb1conn, engine). In each, one process of the indexing category used about 7
  core-seconds inside that run: 0.298 core over 21.4 s on 12-24 (busiest 1 s interval
  1.648 cores) and 0.337 core over 21.3 s on 12-27 (1.544). The category's process count
  in that run was 5 and 4 (2 to 10 in other runs), so the burst came from an existing
  process, not new ones.
- **The same size before.** The two 2026-12-17 BX records
  (`m4-3shard-bx-20261217.json`, `m4-3shard-bx-quiet-20261217.json`) hold 3 bursts of 7.45
  to 7.72 core-seconds (0.227 to 0.235 core over 33 s runs). Those records predate the
  categories rule and split the category by sub-process: all three bursts were in its
  app-content part, and its file-indexing part stayed at or under 0.02 core.
- **Timing.** The first burst in each window started 2:45, 4:16, 3:25 and 3:04 (min:s)
  after the window's first run started (BX, BX quiet, #3, sleep-pacing). The one window
  with two bursts had them 5:32 apart. The two gRPC windows ran the same order with the
  same run lengths (about 26.5 s per run), so the same delay fell on the same position;
  in the BX design it fell on runs 3 and 6.
- **What was written before run 7.** Run 4 (engine: 3 shard logs and 3 replay outputs,
  about 0.5 GB, into the harness's work dir, which carries `.metadata_never_index`), then
  two echo runs (echo shards write no log). Run 3 had the same predecessors (engine, echo,
  echo) and was quiet in both windows. The record does not single out what was written
  just before run 7.
- **Hypothesis, untested:** a background task of about 7 core-seconds in the indexing
  category, first some 3 to 5 minutes after the cell's load starts, then recurring. The
  records have no per-second timestamps and, since 12-17, no sub-process split, so they
  cannot test it. If it holds, most 5 to 6 minute windows catch one burst inside a run, and
  under the earlier rule (one unquiet run makes the window not decided) another window
  would likely end the same way in any run order.

## What changes

Nothing in the venue, loadgen, the clients, the run order, the gate or any quiet bound.
Three things change.

**1. A replacement rule, new to this prediction.** #3 and the sleep-pacing prediction had
none: there, one unquiet run made the whole window not decided.

- After each run, `scripts/m4_grpc_submsec.py` takes the void decision from that run's
  CPU, power and soundness fields only (`quiet_view`), by the pinned quiet scorer's own
  per-run test (`scripts/m4_grpc_quiet_score.py` `per_run`, sha256-pinned). The function
  that decides (`decide`) refuses any other field, so it never receives a latency figure.
- A run is **void** when it is sound and not quiet. An unsound run is never void and never
  replaced.
- A void run's cell (its block, client and arm) gets one replacement run, appended after
  the 12 in the order the voids happened. A replacement keeps its cell's block, client and
  arm; nothing chooses which cell to run. A void replacement is itself void and queues
  another. **At most 3 replacements in the window.**
- The decision is written to the void log (one JSON line, flushed and fsynced) before the
  run's row is written to the result and before the next run starts. The wrapper prints
  and reads no latency figure. Known limit: the harness's `run_once` parses each run's
  loadgen JSON into the row before the wrapper sees the row, as in every earlier run of
  the harness; the wrapper then passes only `quiet_view` to `decide`.
- The scored set is each cell's last run: its one quiet run or, when the bound ran out, a
  void run (and claim 2 then fails).
- Void runs' full figures, both clients, against the bound, are published beside the
  scored set (the scorer's `voided_runs` and `voided_over_bound`).

**2. No-index markers.** The wrapper puts a `.metadata_never_index` file in the build dir,
the result's dir and the input's own dir (the harness's work dir has had one since 12-17).
A file in a folder, no system setting. The bursts on record came from the app-content
part, not file indexing, so little is expected of this.

**3. More recording, in no claim** (`scripts/m4_3shard.py --indexing-detail`, off by
default; the wrapper turns it on; no other field changes value or meaning with it, and a
test checks that byte for byte):

- `indexing.parts_cores`: the indexing category's cores over the run by part, file
  indexing and app content (named by function; the processes are matched in code, and no
  row holds a name). The parts add up to `spotlight.cores` but for rounding.
- `indexing.series`: per interval between two of the harness's samples, the interval's end
  in seconds from the harness's start, its length, the indexing category's cores, each
  part's, and the foreign total's cores. `indexing.loadgen_start_s` is the run's start on
  the same clock.
- These come from the same `ps` samples the harness already takes for `foreign` and the
  indexing figure: no new sampling process.
- `sampler`: the harness's own cost while loadgen runs. `harness_cores` is the harness
  process's ps cumulative time over the run, the method `shard_cores` uses.
  `ps_children_cores` and `ps_calls` are the harness's ps calls in that time (the 1 s
  samples), from the kernel's CPU accounting of each reaped ps child. All of it counts as
  the harness's own: as before, `foreign` leaves out the harness and its children.

## Run

```
python3 scripts/m4_grpc_submsec.py --build build --input bench/flow_3m_24sym.bin \
  --out OUT/RESULT.json --void-log OUT/void.jsonl --replace-max 3 \
  --mode stream --repeat 3 --gate 0.5 --gate-cap-s 600 \
  --client 'cb1conn=--stream-client callback --stream-channels per-target' \
  --client 'cb1sleep=--stream-client callback --stream-channels per-target --wait sleep'
python3 scripts/m4_grpc_submsec_score.py build OUT/RESULT.json bench/flow_3m_24sym.bin
```

- **Commit:** the pin tag `m4-grpc-submsec-pin`, made on main after a verifier clears this
  file's scorer and it merges, and before the window. Release with gRPC, built in a fresh
  clean worktree at that tag before the lock.
- **Input:** `gen-flow -n 3000000 -k 24 -s 1`, warmup 30,000; sha256
  a9961146dbf05c7d581b8640bcec2594f956b6cff6de7779edd65512a27382ab (the 12-17 file), which
  the scorer checks.
- **Load:** 3 shards, 24 symbols, 150,000 orders/s in total (50,000 per shard).
- **Clients:** `cb1sleep` is primary. `cb1conn` is the reference in the same blocks; claim
  3's fairness rule needs it.
- **Order:** the harness's rotated blocks, ABBA over 3 blocks, as in #3 and the
  sleep-pacing run:
  - block 0: cb1conn engine, echo, then cb1sleep echo, engine;
  - block 1: cb1sleep engine, echo, then cb1conn echo, engine;
  - block 2: cb1conn engine, echo, then cb1sleep echo, engine;
  - then any replacements, in void order.
- **The window:** one HARD bench-lock window on AC power, after a fresh check (AC, lid
  open, no clamshell sleep, settled load, no foreign 1 GB+ process, no photo-analysis CPU,
  no other lock, both public servers safe). The lock covers the timed runs only. Estimate
  12 minutes; the lock's expiry 24.
- **Stopping rule:** one window. Inside it, at most 3 replacements. A window that ends
  early leaves a partial set, which is not scored. There is no second window under this
  prediction.

## Reading a percentile, and the instrument's resolution

- loadgen keeps RTT and response time in `LatencyHistogram` (`src/exchange/histogram.h`):
  16 buckets per power of two (`kSub = 16`), and a percentile is its bucket's lower bound.
- Between 524,288 (2^19) and 1,048,576 ns a bucket is 2^19 / 16 = 32,768 ns wide.
- **950,272 ns = 29 x 32,768 is a bucket's lower edge.** That bucket ends at 983,040 ns
  (30 x 32,768), under 1 ms. So a reported 950,272 ns or less means under 1 ms.
- 983,040 ns straddles 1 ms (its bucket runs to 1,015,808 ns): undecided, counted as not
  met. More is over.
- The only latency bound here is 950,272 ns, which sits on a bucket edge. No bound is
  finer than the instrument. (The CPU bounds, 0.25 to 1.0 core over runs of about 21 s,
  are far coarser than ps's 0.01 s CPU time; the gate's 0.5 is a multiple of the busy-core
  reading's 0.1 step.) A test checks the edges from the header's own arithmetic.

## Claims

Scored by `scripts/m4_grpc_submsec_score.py build|check`, pushed with this file.

**The replacement rule above is new to this prediction; #3 and the sleep-pacing
prediction had no replacement rule.** The scorer refuses the run set as not a scored set
if:
- the first 12 runs are not the order above;
- a replacement exists for a quiet run or an unsound run, or names another cell;
- a replacement is out of void order;
- more than 3 replacements exist;
- a void run lacks a replacement while the bound allows one (a partial window);
- a row's recorded void flag or replaced run disagrees with the rule, or the rule's
  settings are not these.

Claims 1 to 6 are the sleep-pacing prediction's claims, scored by
`scripts/m4_grpc_sleep_score.py` `score()` unchanged, on the scored set (one run per cell):

1. **Sound:** as #3, with its settings check (rate, clients' flags, gate, clean tree, run
   order, the 12-17 input's sha256). It covers every run, void ones included: a void run is
   sound by the rule, and an unsound run is never replaced.
2. **Quiet, every scored run:** as #3 (cool-down gate met with cpubusy at most 0.5; every
   foreign process under 0.5 core and the foreign total at most 1.0; the indexing category
   at most 0.25 core; AC power before and after).
3. **Fair (a void rule).** Needs 1 and 2. Every scored cb1sleep run achieved at least 99%
   of 150,000/s, and in every block and arm cb1sleep's response p99 is at most cb1conn's.
   If claim 3 fails, claims 4 to 6 are void.
4. **The target (primary).** Needs 1 to 3. Every scored cb1sleep engine run's **response
   p99**, from the intended send, reads at most 950,272 ns.
   - 4b (secondary, labelled RTT). Every scored cb1sleep engine run's RTT p99 reads at most
     950,272 ns.
5. Needs 1 to 3. Every scored cb1sleep echo run's response p99 reads at most 950,272 ns.
6. **The mechanism.** Needs 1 to 3. In every block and arm, cb1sleep used fewer loadgen
   cores than cb1conn.

Recorded, in no claim: the void runs' figures and decisions, `max_behind_schedule`, each
client's median p99s, cb1sleep over cb1conn per block, p99.9 and max, `indexing` and
`sampler`.

## How sure (set with both earlier windows' figures seen)

- **Claim 1: about 95%.** All 24 runs of the two windows were sound.
- **A complete quiet set within 3 replacements: about 85%.** Each earlier window had one
  unquiet run; every window that recorded the category had one or two bursts.
- **Claim 3: about 85%.** cb1sleep's response p99 was at most cb1conn's in 12 of 12 pairs
  (ratios 0.46 to 0.73).
- **Claim 4: about 45%.** cb1sleep's engine response p99 read 1,048,576, 983,040 and
  1,114,112 ns on 12-24 (0 of 3 under) and 819,200, 851,968 and 819,200 ns on 12-27 (3 of 3).
  3 of 6 runs under.
- **Claim 4b: about 85%.** Its engine RTT p99 was under the bound in 6 of 6 (655,360 to
  884,736 ns).
- **Claim 5: about 75%.** Its echo response p99 was under in 6 of 6 (655,360 to 851,968 ns).
- **Claim 6: about 90%.** Fewer loadgen cores in 12 of 12 pairs (0.74 to 0.79 times).

## What would mean what, and the README wording (frozen)

**The wording rule, for the README row and the outcome, in every branch below:**
- The result is said to hold "on runs the frozen quiet rule kept".
- They say "N runs voided as unquiet and replaced under the frozen rule" (or "no run was
  voided"), and that the rule is new to this attempt.
- Every voided run's response p99 and RTT p99 (both clients) goes in the same row or
  paragraph as the result, never in a footnote. If any voided run's p99 is over the bound,
  the same sentence says so.
- The earlier rows (12-17, 12-24, 12-27) stay unchanged beside the new one.

Branches:
- **Claims 1 to 4 hold:** "Met for the sleep-paced client (callback API, one connection per
  shard, `--wait sleep`) on runs the frozen quiet rule kept: engine response p99 from the
  intended send X, Y and Z µs in 3 runs, each at most 950,272 ns. N runs voided as unquiet
  and replaced under the frozen rule, a rule new to this attempt: <run>, response p99 A µs
  and RTT p99 B µs[, over the bound]. One machine, the client on it, loopback."
- **Claims 1 to 3 and 4b hold, 4 fails:** "Not met with the sleep-paced client on runs the
  frozen quiet rule kept: RTT p99 X to Y µs is under 1 ms, but response p99 from the
  intended send is X to Y ms", then the void runs as above.
- **Claims 1 to 3 hold, 4 and 4b fail:** "Not met with the sleep-paced client on runs the
  frozen quiet rule kept: response p99 X to Y ms, RTT p99 X to Y ms", then the void runs.
- **Claim 3 fails:** "Void by the frozen fairness rule: the sleep-paced client's response
  p99 was above the spinning client's in block N (<arm>)", then the plain reading on the
  figures and the void runs.
- **Claim 2 fails (the bound ran out):** "Not decided: N runs voided as unquiet, and the
  3-replacement bound ran out (<what, by category>)", then both clients' figures per run.
- **Claim 1 fails:** "Unsound: <the check that failed>", figures as recorded and no
  reading drawn.
- Claim 6 is reported either way and does not change the wording.

## Limits, known before

- One machine, over loopback, unreplicated. The client shares the machine with the shards.
  The roadmap means one shard per pod.
- The replacement rule keeps runs the quiet record calls quiet. A void run's tail may be
  raised by the burst that voided it; that is what a quiet rule leaves out, and its figures
  are published beside the result. Replacements run later in the window than the runs they
  replace.
- The quiet record is CPU only. Another process's disk or network activity is not in it.
- A burst that splits across two runs or a cool-down can stay under each run's 0.25-core
  limit; the per-interval series records it, in no claim.
- The public demo servers on :8790 (launchd) and :8000 keep running through the lock; their
  CPU is recorded per run.
- macOS's wake-up delay for `sleep_until` is not measured on its own.

## Addendum 2026-12-29 (Verifier 4, round 1), before the pin and before any run

Written after the text above was pushed (at 36ab9973366fb15004ed876b8eb16cd0ceaaedbb; the
file is unchanged since 043801076ee71af3adb3b6d651610146a181e034) and before the pin tag
or any run under it. The text above stays as pushed. Where this addendum corrects it, this
addendum holds. It changes no claim, band, bound, odd or rule; the scorer and the run are
unchanged. Each item corrects a sentence of the diagnosis or of "What changes".

1. **Correction, burst size.** "about 7 core-seconds" for the one process in run 7: it used
   6.3 core-seconds on 12-24 and 7.1 on 12-27 (0.295 and 0.335 core over 21.4 and 21.3 s);
   the whole indexing category used 6.4 and 7.2.
2. **Correction, burst timing.** The times 2:45, 4:16, 3:25 and 3:04, and the 5:32 between
   the two bursts in one window, are the start times of the runs that held the bursts
   (each row's `machine_before.time`), measured from the window's first run. When a burst
   itself began inside its run is not recorded.
3. **Correction, file-indexing part.** "stayed at or under 0.02 core" holds in the three
   burst runs (0.002 to 0.005 core). Over all 24 runs of the two 12-17 BX records the
   file-indexing part reached 0.033 core (BX quiet, run 5).
4. **Correction, run spacing.** "about 26.5 s per run" fits the 12-27 window, whose run
   starts were 25 to 27 s apart. In #3's 12-24 window they were 26 to 47 s apart, about
   29.3 s on average over the seven gaps before run 7, so the same delay fell on the same
   position there only approximately.
5. **Correction, what the wrapper prints.** "The wrapper prints and reads no latency
   figure" is true of the wrapper's own code. On a failed loadgen run the harness's
   `run_once` prints the tail of loadgen's output, as it always has, and that tail can hold
   figures. Such a run is unsound, is never replaced, and its void decision is the same
   whatever the tail says, so the void decision is unaffected.

## Outcome 2026-12-29: the scored window

Written after the run and scored by `scripts/m4_grpc_submsec_score.py` at the pin. The text
above stays as pushed. Record: `bench/results/m4-3shard-grpc-submsec-20261229.json` (the
harness's output plus the scorer's `scored` and `input_detail`; `check` matches) and the
void log beside it, `bench/results/m4-3shard-grpc-submsec-void-20261229.jsonl` (the file
the record names `void.jsonl`, byte for byte).

**Verdict (frozen branch: claims 1 to 3 and 4b hold, 4 fails).** Not met with the
sleep-paced client on runs the frozen quiet rule kept: RTT p99 688.1 to 917.5 µs is under
1 ms, but response p99 from the intended send is 0.85 to 1.11 ms. 1 run voided as unquiet
and replaced under the frozen rule, a rule new to this attempt: the spinning client's
engine run in block 1, response p99 2,228,224 ns and RTT p99 1,245,184 ns, both over the
bound.

- **Claim 4 (primary): not met.** cb1sleep's engine response p99 per block: 851,968 ns
  (under), 983,040 ns (undecided: the bucket straddles 1 ms, not met) and 1,114,112 ns
  (over).
- **Claim 4b: met.** Its engine RTT p99: 688,128, 786,432 and 917,504 ns, all under.
- **Claim 5: met.** Its echo response p99: 688,128, 688,128 and 950,272 ns, all under
  (950,272 is the bound itself, a lower bucket edge, and counts as under).
- **Claim 6: met.** cb1sleep used 0.73 to 0.78 times cb1conn's loadgen cores in every
  block and arm.
- **Claim 3: met.** cb1sleep's response p99 was at most cb1conn's in 6 of 6 block-arms
  (ratios 0.26 to 0.81), and both kept the rate.
- **Claim 2: met** on the scored set: 12 of 12 kept runs quiet (cool-down met; foreign
  total 0.156 to 0.397 core; no foreign process over 0.073 core; indexing category at most
  0.038 core).
- **Claim 1: met.** All 13 runs had 0 errors and reached 99.62% of 150,000/s; every engine
  run's shard logs replayed to the same events.
- **The reference client against the same bound, scored set:** cb1conn's engine response
  p99 3,276,800, 1,966,080 (the replacement) and 1,769,472 ns, RTT p99 1,507,328,
  1,245,184 and 1,114,112 ns, all over; its echo response p99 1,572,864, 1,114,112 and
  1,179,648 ns, all over, RTT p99 917,504, 753,664 and 786,432 ns, all under.
- **The void run** (seq 7, block 1, cb1conn, engine) read response p99 2,228,224 ns and
  RTT p99 1,245,184 ns, both over the bound. Its decision, fsynced to the void log before
  its row was written: sound, not quiet, indexing category 0.347 core against the 0.25
  limit (app-content part 0.345, file-indexing part 0.002). Its replacement ran as seq 12,
  after the 12. The bound did not run out (1 of 3 used).

**What the new recording shows (facts, not a cause).** For the third window in a row the
only unquiet run was block 1's cb1conn engine run, index 7. The per-interval series puts the
burst 13.8 s into that run's load and 202.6 s after the first run's load began: 5 intervals
of about 1.07 s at 1.12 to 1.62 cores, 7.41 core-seconds for the category in that run,
7.36 of them in the app-content part. Every other run's indexing category stayed at or
under 0.038 core. Why it fell on run 7 again is unexplained by any recorded field. The
earlier hypothesis (a background task some 3 to 5 minutes after the cell's load starts)
remains untested.

**The window.** Fresh check at 19:01:25Z, by category: AC power, lid open, 0.19 busy cores
by ps (1-min load 3.08, falling), no 1 GB+ resident process, no photo-analysis CPU, no
other lock, both public servers safe (launchd, and run with the server flag). HEAD = the
pin commit, a clean tree apart from the no-index marker the wrapper writes, and the input's
sha256 were checked in the command that wrote the lock. HARD lock 19:01:37Z to 19:07:47Z
(the take and release lines in `~/Projects/.bench-lock.log`, each from the `date -u` of the
command that wrote or removed the lock; estimate 12 min, expiry 24). The 13 runs' load ran
19:01:45.930Z to 19:07:30.909Z (loadgen start and end stamps), inside the lock. The
harness, the 3 shards and loadgen ran at nice 0 (pri 31), sampled in the first seconds;
the harness was started directly, not through the bench guard. The public servers' CPU was
at most 0.001 core in every run. Build: Release with gRPC, a fresh detached worktree at
the pin tag `m4-grpc-submsec-pin` (fda54ec94cb5d15894dc70e060577caeb2bdead3). The head
the verifier cleared, 3752f97506d2674646d7be49993efd213bbc2c6c, differs from it only by
the other PR merged in between (a decisions file and one test file); the code delta is
identical. One window; no second window under this prediction.
