# Prediction: three shards at 50,000 orders/s each, binary entry, one M4 (2026-12-16)

Written before any timed run. The text below the line is frozen once pushed;
corrections go in a dated outcome.

---

## Why

The roadmap's first-quarter end-to-end target is RTT p99 under 1 ms at 50,000
orders/s per shard, with 3 shards. The README's only 3-shard measurement of it
dates from 2026-12-04 at aa1c7e3, and it is far off: 125.8 ms with the gRPC stream
client on the M4. Its echo server, which does no matching, was at 104.9 ms at the
same rate, so that miss was the client and gRPC path, not the engine.

Since then, binary order entry (DESIGN.md 17) and its shared client (17.1) have
landed. One shard at 50,000/s met the target on a Xeon 6975P-C and an EPYC 9V74, and
missed it on the EPYC 7763. The 3-shard cell has not been measured again. This run
measures it, today's code, nothing changed.

**Not the roadmap's deployment shape.** The client and all three shards share one
10-core Apple M4, with 4 performance and 6 efficiency cores, over loopback. The
roadmap means one shard per pod. The public demo servers on :8790 and :8000 keep
running, and their CPU is recorded for every run. **The roadmap's target names
gRPC; this run measures the binary protocol.** The gRPC miss above stands either way.

## Run

`scripts/m4_3shard.py` on main's code (65b4bf8 plus this branch's script), Release
build with gRPC:

- **Load:** 3 shards with `--binary-port`, 24 symbols, and
  `loadgen --mode binary --binary-client shared` at 150,000/s in total (symbol s to
  shard s % 3, so 50,000/s per shard).
- **Input:** `gen-flow -n 3000000 -k 24 -s 1` (synthetic Poisson flow), warmup 30,000,
  so about 20 s per run.
- **Arms:** two, `engine` and `echo` (`--echo`: the same transport with no lock,
  engine or log). Order: engine, echo, echo, engine, engine, echo (3 runs each).
- **Machine gate:** the bench lock is HARD for the timed script only, on AC power.
  Before each run there is a cool-down until `cpubusy` is at most 1.5 cores, waiting
  at most 3 minutes. Each run records:
  - before and after: `cpubusy`, the top 10 processes, processes over half a core or
    1 GB resident, free memory, swap and the power source;
  - CPU per shard process and per loadgen thread (from 1 s `ps -M` samples);
  - CPU of the :8790 and :8000 servers;
  - for engine runs, a byte-for-byte replay of every shard's log.
- **Smokes:** two runs at 5,000/s on a 50,000-message input checked the script
  before this was written. Their numbers are not results.

**What "the client saturates" looks like.** The shared client has one sender
thread for all 24 connections, which makes 150,000 sends per second, and one reader
that polls them. A run's client is saturated if any of these holds:

- its busiest thread is at 0.90 of a core or more;
- it achieves under 99% of the offered rate;
- its response time (from the intended send) has a p99 over twice its RTT p99.

If the echo arm misses the same way at the same rate, the limit is the client and
loopback path on this machine, not the shards.

## Claims

| #   | Claim                                                                                                                    | On                 |
| --- | ------------------------------------------------------------------------------------------------------------------------ | ------------------ |
| 1   | Sound: errors 0, status frames 0, achieved at least 99% of 150,000/s; engine runs' shard logs replay to the same events. | every run          |
| 2   | The target: RTT p99 under 1,000 µs.                                                                                      | every engine run   |
| 3   | The client kept its schedule: response-time p99 under 2,000 µs.                                                          | every engine run   |
| 4   | The client has headroom: the busiest loadgen thread under 0.80 of a core.                                                | every run          |
| 5   | The engine's share is small: the median engine RTT p99 over the median echo RTT p99 is at most 1.5.                      | the 3 runs per arm |

Recorded, not claimed:

- each shard's cores and CPU per order;
- the loadgen's two busiest threads;
- the public servers' cores;
- the response-time p99 of echo runs.

Not measured: which cores (P or E) any thread ran on.

## What would mean what

- **Claims 1 and 2 hold:** the 3-shard cell meets p99 under 1 ms on one M4 with the
  binary protocol. The README's 3-shard row gets that result, labelled binary and
  one machine. The gRPC miss stays as measured.
- **Claim 2 fails, with the client saturated in the failing runs:** the client is the
  limit. The next step is a client change, for example one sender per shard, with
  its own prediction. The shards are not touched.
- **Claim 2 fails, the client not saturated, and echo also over 1 ms:** the limit is
  loopback and scheduling on this shared machine (three shards' and the
  client's threads on 4 performance cores), not the engine.
- **Claim 2 fails while echo stays under 1 ms:** the shards' own cost. The shard
  cores and claim 5 say how much.

## Outcome (2026-12-16)

Run as written, six runs in the stated order, between 23:37:03Z and 23:39:45Z on the M4
under a HARD bench lock and on AC power: `bench/results/m4-3shard-binary-20261216.json`,
scored by `scripts/m4_3shard_score.py build|check` (its `scored` block). The build was
65b4bf8's code; the branch adds only this file and the script (7963fa9). The input was
generated for the run with the command above and is not committed (`bench/*.bin`).

| Arm    | Runs | RTT p50 (µs) | RTT p99 (µs)   | RTT p99.9 (µs)   | Response p99 (µs) | Busiest loadgen thread | Shard cores    |
| ------ | ---- | ------------ | -------------- | ---------------- | ----------------- | ---------------------- | -------------- |
| engine | 3    | 57.3         | 131.1 to 155.6 | 204.8 to 5,767.2 | 163.8 to 196.6    | 0.996 to 0.999         | 0.266 to 0.361 |
| echo   | 3    | 45.1 to 55.3 | 98.3 to 139.3  | 163.8 to 819.2   | 118.8 to 180.2    | 0.997 to 0.999         | 0.188 to 0.332 |

Claims:

1. **Held.** Errors 0, status frames 0, 99.62% of 150,000/s achieved in every run, and
   every engine run's three shard logs replayed to the same events.
2. **Held.** Engine RTT p99 131.1 to 155.6 µs, under 1,000 µs in all three engine runs.
3. **Held.** Engine response-time p99 163.8 to 196.6 µs.
4. **Failed in all six runs.** The busiest loadgen thread used 0.996 to 0.999 of a core.
   The claim could not have held at this rate: loadgen's sender spins whenever its next
   send is under about 150 µs away (`--wait spin`, the default, `loadgen_main.cpp`
   header), and at 150,000/s on one sender sends are about 7 µs apart. So the thread's CPU
   says nothing about headroom here; the prediction should have used `--wait sleep` or a
   different headroom measure. It stands as failed.
5. **Held.** Median engine RTT p99 139.3 µs over median echo 110.6 µs: 1.259.

Saturation, by the prediction's three tests, run by run: the busiest-thread test fires in
all six runs (the spin above), the achieved-rate and response-time tests in none
(response p99 at most 1.353 times RTT p99). By the prediction's wording the client was
saturated in every run, on the thread test alone.

Per "What would mean what": claims 1 and 2 hold, so the 3-shard cell meets RTT p99 under
1 ms on one M4 with the binary protocol, and the README gets that result, labelled binary
and one machine. The gRPC miss from 2026-12-04 (125.8 ms) stands as measured: this run did
not measure gRPC.

Recorded, not claimed:
- Shard CPU per message sent (all three shards' CPU over the 3,000,000 messages, warmup
  included): 6.497 to 6.563 µs in engine runs, 4.133 to 6.023 µs in echo runs.
- The loadgen's second-busiest thread: 0.308 to 0.333 of a core (engine), 0.262 to 0.283
  (echo).
- Echo run 2 is the outlier: its shards used 0.188 to 0.199 cores against 0.253 to 0.332
  in the other echo runs, and it had the lowest RTT p99 (98.3 µs). XProtect was at 98.6%
  of a core when it ended. Why its shards used less was not measured.
- Engine run 1's RTT p99.9 was 5,767.2 µs against 204.8 and 245.8 µs in the other engine
  runs; its p99 (139.3 µs) was not affected. Not explained.
- The loadgen sender fell up to 1.27 to 7.54 ms behind its schedule at some point in each
  run (`max_behind_schedule_ns`), though response p99 stayed under 200 µs.

Machine:
- The cool-down gate was met before all six runs (1.5 to 8.0 s, 0.4 to 1.2 cores busy
  before each run). The 1-minute load was 3.65 to 4.81 before the runs; other sessions'
  processes were running. Claude's renderer used 2.07 cores before the first run, and a
  Python process 0.65 and XProtect 0.99 cores after the last two.
- Swap used 2,353 MB throughout (unchanged), free memory 69 to 70%, AC power every run.
- **:8000 was down throughout.** guarded stopped the search demo when the HARD lock
  appeared (23:36:54Z, per the control session). Its process still held the port at the
  first run, at 0.0 cores; no listener was there for runs 2 to 6. **:8790 was up** in all
  six runs, at 0.0 cores.

Addendum (2026-12-16, after control's review): **the 99.62% is not schedule slip.**
- The achieved rate is messages over loadgen's `seconds`, which runs from the first
  intended send until every thread has joined: 20.077 s in every run, against a
  20.000 s schedule (3,000,000 at 150,000/s). That is 76.9 ms past the schedule's end in
  all six runs, to within 25 µs.
- No order was sent more than 1.27 to 7.54 ms late (`max_behind_schedule_ns`, every
  order). So at least 69.4 ms of the 76.9 ms came after the last send: draining the
  last responses and closing 24 connections.
- Response time is measured from each order's intended send, so whatever lateness there
  was is inside the response p99 (163.8 to 196.6 µs, engine runs) and does not make the
  open-loop p99 look better than it was. The RTT figures leave it out by definition.
- The client was saturated by the prediction's thread test in every run, and the run
  does not show its headroom. Within this run it kept to its schedule. Whether a
  heavier load would have pushed it off schedule was not measured.
- The README row says binary protocol, single host, the client on the same machine and
  its full sender core, and that the roadmap's gRPC target is not met.

`scored.run_end` in the result holds these figures.

Correction to the addendum above (2026-12-16, found by the verifier): **its run-end
figures are wrong; its conclusion holds.**
- loadgen gives each of the 24 symbols its own connection, paced at 150,000 / 24 =
  6,250/s, and sends a symbol's message i at start + i / 6,250 (`per_thread_rate`). So
  the schedule ends at the busiest symbol's last message, not at 3,000,000 / 150,000 =
  20.000 s.
- The input (sha256 a9961146…, 144,000,000 bytes, now recorded in the result's
  `input_detail`) holds 124,179 to 125,481 messages per symbol. 14 of the 24
  connections are due to finish before 20.000 s, the first at 19.868 s; the busiest
  (symbol 2) sends its last message at 20.0768 s.
- Every run ended 0.104 to 0.129 ms after that last scheduled send: about one round
  trip. That is why `seconds` repeats to within 25 µs in both arms.
- So "against a 20 s schedule", "76.9 ms past the schedule", "at least 69.4 ms of it
  came after the last send" and "draining the last responses and closing 24
  connections" above are wrong. The 99.62% comes from the uneven split: the offered
  rate is 150,000/s until the first connection runs out, then tapers.
- What stands: no order was sent more than 1.27 to 7.54 ms late, and response time
  (from the intended send) includes that lateness. The schedule did not slip.
- `scored.schedule` and `scored.run_end` now hold the corrected figures. The scorer
  reads the per-symbol counts from `input_detail`, which `m4_3shard_score.py build
  RESULT INPUT.bin` records.

Machine note, from the verifier: during the run window it ran a few short commands on
this Mac (a restore of five files and a git status at 23:37:46Z, some gh API reads and
small Python reads of JSON), seconds of single-core CPU in all. Nothing of its was
under test.
