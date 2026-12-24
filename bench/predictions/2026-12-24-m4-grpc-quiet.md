# Prediction: the 3-shard gRPC cell on a quiet M4 (2026-12-24)

Written and pushed before any timed run of this cell since 2026-12-17. The outcome goes
below, never above. Pushed text is frozen; corrections go in dated addenda.

## Why

The roadmap's first-quarter gRPC row: RTT p99 under 1 ms at 50,000 orders/s per shard,
3 shards, over gRPC. On one host it is not met. On 2026-12-17 the best client,
`cb1conn` (`--stream-client callback --stream-channels per-target`), read 1,048,576,
1,179,648 and 1,245,184 ns on the Apple M4
(`bench/results/m4-3shard-grpc-clients-20261217.json`). The 3-runner row
(`bench/results/grpc-shards-gha-50693803425.json`) meets it with one shard and its client
per runner. That is a different shape, and it does not count here.

What the 12-17 run says about the miss (diagnosis from the committed result, no new
measurement):

- **Not resolution.** loadgen's percentiles are the lower bound of a bucket 1/16 of a
  power of two wide (`src/exchange/histogram.h`). A reading of 1,048,576 ns means at least
  that. All three runs were over 1 ms whatever the bucket width.
- **The engine adds little.** The echo arm (no matching, no log) read 819,200, 884,736
  and 1,245,184 ns. Most of the tail is gRPC, the client and the CPUs they share.
- **No hot thread.** cb1conn's three pacers spin between sends (the default
  `--wait spin`) and were its busiest threads, at 0.60 to 0.75 of a core each. No gRPC
  client thread was at a full core; that was the binary row's sender. Each shard spread
  1.25 to 1.38 cores over 19 threads, the busiest four at 0.14 to 0.15 each.
- **The machine was full.**
  - loadgen used 3.88 to 3.95 cores and the shards 4.11 to 4.12, so 8.0 cores in every
    cb1conn engine run.
  - A Spotlight process (`spotlightknowledged`) used 95% to 100% of a core before every
    run, so about 9 of the M4's 10 cores (4 performance, 6 efficiency) were busy.
  - Across all 18 callback runs, ours totalled 7.6 to 8.1 cores whatever the client. When
    `--wait sleep` saved loadgen cores (cbsleep against cb), the shards used more (3.9 to
    4.4 cores, with CPU per message up too). Freed cores do not simply add up.
  - Run-queue wait was not measured; macOS has no per-thread scheduler statistics.
- **The host.** A 4-vCPU runner cannot hold this cell. Shard plus client was 2.5 cores
  per shard on an EPYC 9V45, so the cell needs about 7.5. On those runners one shard at
  100,000/s already read 39.8 to 436.2 ms. Free hosted runners are no larger, so this
  single-host target is tried on the M4 again. The run needs a HARD bench-lock window.

Hypothesis: the 12-17 tail is CPU contention on a machine with about 9 of 10 cores busy.
Spotlight's core was the one thing in it that was not the cell. With no foreign process
taking a core, the same client on the same machine reads under 1 ms.

## What changes

Nothing in the venue, loadgen or the client. The change is the machine's state, plus
what the harness records:

- `scripts/m4_3shard.py` now records foreign CPU over each run: every process but the
  three shards, loadgen, the public servers on :8790 and :8000, the harness and its own
  children (`ps`, `lsof`, `top`).
  - It comes from cumulative CPU times sampled about every second while loadgen runs
    (`foreign`).
  - It records total cores, cores by category (spotlight, browser, claude, python,
    photos, ollama, windowserver, other), and the busiest single process's cores and
    category.
  - It also records the largest one-second total and single process. `kernel_task` goes
    on its own line (`kernel_cores`), because it carries the run's own loopback traffic.
  - Categories, not names, are recorded.
- The cool-down gate is the quiet one used for the BX cell: at most 0.5 busy cores,
  waiting at most 600 s.
- Nothing stops or reconfigures Spotlight or any other process. The gate waits, and the
  record says what ran.

## Run

One HARD bench-lock window on the M4, on AC power, with the clamshell check (`pmset -g
batt` and `pmset -g log` sleep events) before it. The build is Release with gRPC at the
commit the verifier cleared, which holds this file unchanged: Homebrew gRPC 1.85.4,
protobuf 36.2.

```
python3 scripts/m4_3shard.py --build build --input bench/flow_3m_24sym.bin \
  --out RESULT.json --mode stream --repeat 3 --gate 0.5 --gate-cap-s 600 \
  --client 'cb1conn=--stream-client callback --stream-channels per-target' \
  --client 'cb1sleep=--stream-client callback --stream-channels per-target --wait sleep'
python3 scripts/m4_grpc_quiet_score.py build RESULT.json bench/flow_3m_24sym.bin
```

- **Load:** 3 shards, 24 symbols, 150,000 orders/s in total. Symbol s goes to shard s % 3,
  so each shard gets 50,000/s and each stream 6,250/s.
- **Input:** `gen-flow -n 3000000 -k 24 -s 1`, warmup 30,000. It must be the 12-17 file:
  sha256 a9961146dbf05c7d581b8640bcec2594f956b6cff6de7779edd65512a27382ab, which the
  scorer checks.
- **Clients:**
  - `cb1conn` is primary: the 12-17 row's client, flags unchanged.
  - `cb1sleep` is the same with `--wait sleep` (the 3-runner row's pacing). It is
    recorded only and appears in no claim.
- **Order:** the harness's rotated blocks, which for two clients is ABBA over 3 blocks.
  Each client's arm order alternates by block:
  - block 0: cb1conn engine, echo, then cb1sleep echo, engine;
  - block 1: cb1sleep engine, echo, then cb1conn echo, engine;
  - block 2: cb1conn engine, echo, then cb1sleep echo, engine.

  12 runs, about 20 s each, plus cool-downs.

- **No reruns:**
  - A run that fails the quiet record still counts, and claims 3 to 5 then fail.
  - If the window ends early, the partial result is not scored. That is stated, and the
    whole set reruns in a later window.
- Per run, the harness records:
  - the loadgen JSON;
  - shard and loadgen CPU and the busiest threads;
  - Spotlight's CPU and the foreign CPU over the run;
  - the public servers' CPU;
  - the machine before and after;
  - for engine runs, a byte-for-byte replay of every shard log.

## Reading a percentile

Between 524,288 and 1,048,576 ns a bucket is 32,768 ns wide:

| Reading       | Its bucket            | Says about 1 ms                 |
| ------------- | --------------------- | ------------------------------- |
| 950,272 ns    | [950,272, 983,040)    | under                           |
| 983,040 ns    | [983,040, 1,015,808)  | undecided, counted as not under |
| 1,015,808+ ns | at or above 1,015,808 | over                            |

## Claims

Scored by `scripts/m4_grpc_quiet_score.py build|check`, pushed with this file. The run set
must be 3 blocks x 2 clients x 2 arms, or the scorer refuses it. A claim that needs a
figure a run did not record is false.

1. **Sound, every run:**
   - 0 errors, 0 failed streams and 0 status frames;
   - at least 99% of 150,000/s achieved;
   - every engine run's 3 shard logs replay to the same events;
   - the input's sha256 is the 12-17 file's.
2. **Quiet, every run:**
   - the cool-down gate was met;
   - foreign CPU was recorded, every single foreign process stayed under 0.5 core over
     the run, and the foreign total was at most 1.0 core;
   - Spotlight used at most 0.25 core over the run;
   - the Mac was on AC power before and after.
3. **The target (primary).** Needs claims 1 and 2. Every cb1conn engine run's RTT p99
   reads at most 950,272 ns.
4. Needs claims 1 and 2. Every cb1conn echo run's RTT p99 reads at most 950,272 ns.
5. Needs claims 1 and 2. The median cb1conn engine RTT p99 is below 1,179,648 ns (the
   12-17 median).

How sure:

- Claim 1: about 95%. All 24 of the 12-17 runs were sound.
- Claim 2: about 75%. A quiet Mac sat at 0.2 to 0.5 busy cores in the BX quiet run, but a
  Spotlight burst or another app can land in a 20 s run, and no run is replaced.
- Claim 3: **about 40%.** It needs every run to read at most 950,272 ns: 9.4% under the
  lowest 12-17 reading (1,048,576 ns) and 19% to 24% under the other two. In true values,
  under 983,040 ns against at least 1,048,576 ns, so at least 6.25% lower than the best
  12-17 run. One core out of about 9 busy is a real change, but the cell itself still uses
  about 8 cores. Sleeping and efficiency-core scheduling on macOS are not measured.
- Claim 4: about 55%. Two of the three 12-17 echo runs were already under 1 ms.
- Claim 5: about 70%.

## What would mean what

- **Claims 1 to 3 hold:** the README's single-host gRPC row reads "met on a quiet M4"
  with this run's figures, labelled one machine, the client on it, over loopback. The
  12-17 figures stay beside it, labelled as the run with a Spotlight core busy.
- **Claims 1 and 2 hold and 3 fails:**
  - "Not met" stands, with the new figures beside the old ones.
  - If claim 5 holds, the foreign core was part of the tail but not enough.
  - If claim 5 fails, Spotlight was not the cause, and the next suspect is the cell's
    own CPU (about 8 cores of thread hops).
- **Claim 2 fails:** the machine was not quiet. No claim about the target is drawn, and
  the result is recorded as not decided.
- **cb1sleep reads lower than cb1conn** in every block: reported, not claimed. It does
  not make the target met, because it was not the primary client.

## Limits, known before

- One machine, over loopback, unreplicated. The roadmap means one shard per pod.
- The client shares the machine with the shards. This is not the shards' latency alone.
- The public demo servers on :8790 and :8000 keep running through the lock; their CPU is
  recorded per run.
- macOS gives no per-thread run-queue wait, and nothing pins threads to performance
  cores.

## Addendum 2026-12-24: after Verifier 1, round 1 (before any timed run)

Written before the window, with no timed run of this design. The text above is unchanged.
No bound changes: 950,272 ns, 983,040 ns, 1,179,648 ns, 0.5 core per process, 1.0 core in
total, 0.25 core of Spotlight, 99% of the rate, the 0.5 gate and its 600 s cap all stand.
The verifier found the harness and scorer short of what the text says in the ways below.
The coordinator's rulings are recorded here, and the code changed to match them.

**1. Foreign and Spotlight CPU are summed interval by interval.**
- Before: `foreign` and `spotlight` took each process's CPU from the first and last
  sample only. A process that exited before the last sample was dropped. A process at
  0.9 core for 19 of 20 s read 0.05.
- Now each process's CPU is summed over the 1 s intervals (`interval_cpu`): the time
  each sample adds to the one before. A process that exits mid-run keeps what it used
  up to the last sample it was seen in. Twenty 1 s processes in turn are all counted.
- A pid whose time goes down or whose category changes counts from zero (the pid was
  reused).
- Still unseen: a process born and gone inside one interval, and what a process used
  between its last sample and its exit.
- `spotlight` now comes from the same samples as `foreign`: from loadgen's start to one
  sample after it ends. Before, it came from one reading before the run and one after.

**2. The run's settings are checked.** Claim 1 now also needs all of these to be the
text's (`settings_mismatch` names each that is not):
- rate 150,000, mode stream, warmup 30,000, 24 symbols;
- both clients' flags exactly as in the run command, and no other loadgen flags;
- the gate (0.5 busy cores, 600 s cap), both at the top and in every run's cool-down;
- a clean source tree (`source_dirty` false);
- the run order: the recorded order and the rows as run must both be the ABBA order
  above;
- `input_detail.file` equal to the result's `input`.

**3. A failed run (coordinator's ruling).** Before, a loadgen run that failed (exit
status not 0, or no JSON) stopped the harness and left a partial file. The text had no
rule for it. Now:
- The harness records the failed run as a row with its `error` and goes on with the
  remaining runs.
- The scorer scores that window: claim 1 false, and claims 3 to 5 "not scored (needs
  1)". The failed run is listed in `failed_runs`.
- There is no rerun.
- Only a window that ends early (an external stop) leaves a partial set. That set is not
  scored, as written above.
- The scorer now also gives each claim in words (`status`): met, not met, or not scored
  (needs 1 / needs 2).

**4. Correction to the text above.** It says the kernel's own process goes on its own
line (`kernel_cores`). That is wrong: ps on macOS does not list pid 0, so that line always
read 0.0. The kernel's CPU is not measured. The field and its category are removed.
Loopback work the kernel does for the run is in no foreign figure.

**5. A dry run through the real harness**, unscored and functional only, with no lock
taken and no timing claim:
- run under `guarded` with no lock file present;
- a 60,000-message input, `--repeat 1` (one cb1conn and one cb1sleep run of each arm),
  the gate cap cut to 5 s;
- every row carried `foreign` and `spotlight` with categories only;
- the scorer refused the file as not a scored set;
- the output was deleted and never committed.

**Known risks, recorded with no change to any bound:**
- The 0.5 gate may not be met even on a quiet Mac: the 12-17 cool-downs read about 0.3
  to 0.5 busy cores without Spotlight. Then claim 2 fails after the 600 s waits. That
  stands.
- `foreign` and `spotlight` figures are rounded to 3 places before they are compared
  with the bounds.
- The public servers on :8790 and :8000 are outside claim 2's bounds. On 12-17 they used
  0.000 to 0.001 core.

## Addendum 2026-12-24, second note: after Verifier 1, round 2 (before any timed run)

The text above and the first addendum are unchanged. No bound changes.

**1. Correction to the first addendum: an exec is not a reused pid.** The first addendum
says a pid whose category changes counts from zero. That double-counted a process that
exec'd into another program: its time kept rising, but its whole lifetime CPU was added
again in one interval. On real samples, one change added 15.79 s in a single interval,
so the busiest process read 15.8 cores on a 10-core machine. Now:
- A pid counts from zero only when its cumulative time goes down (the pid was reused).
- A category change with the time not lower is the same process: the difference counts,
  under the new category for that interval.
- `by_category` splits such a process's time by the category it had in each interval.
  The busiest process's figure is its whole total, named by the category it spent most
  of that time in.

**2. Claim 2 is stricter.** A run's cool-down now counts as met only if
`quiet_gate_met` is true **and** the recorded busy-core reading is at most 0.5.
Before, the flag alone was trusted.

**3. More tests that pin the window**, with no change in behaviour:
- a committed test runs the real argparse and `doc()` on the Run section's command, as
  frozen above, with the runs faked, and expects no settings mismatch;
- a failed run whose loadgen figures look clean stays unsound;
- a non-zero exit status with the JSON written is a failed row, and so is exit 0 with no
  JSON;
- a setting absent from the file is a mismatch;
- the last run's cool-down is checked;
- claims 3 and 4 are false when a cb1conn run has no p99.

**Known limits, recorded:**
- A process that has exited but not yet been reaped reads CPU time 0. Its last interval
  counts as a reused pid at zero, so that interval counts nothing for it.
- A process missing from one sample and present again in the next counts from zero when
  it returns, so its earlier time is counted again. The verifier saw none in 188 real
  samples.
- As the first addendum says, a process born and gone inside one interval is unseen.
