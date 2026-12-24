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
