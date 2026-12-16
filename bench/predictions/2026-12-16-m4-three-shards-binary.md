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
