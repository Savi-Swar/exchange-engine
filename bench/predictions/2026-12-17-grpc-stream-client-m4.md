# Prediction: a callback gRPC stream client for the 3-shard cell on one M4 (2026-12-17)

Written before any timed run of the new client at the measured rate. The text below
the line is frozen once pushed; corrections go in a dated outcome.

---

## Why

The roadmap's first-quarter end-to-end target is RTT p99 under 1 ms at 50,000
orders/s per shard, with 3 shards, over gRPC. The README's gRPC row for that cell
dates from 2026-12-04 (aa1c7e3): 125.8 ms with loadgen's stream client on the M4, and
104.9 ms against the echo server, which does no matching. The binary protocol met
the target on the same machine on 2026-12-16 (131.1 to 155.6 µs). The gRPC row has
not been measured since the server moved to gRPC's callback API (2026-12-11).

**Today's client, measured first (exploration, not a result).** Three passes of
`scripts/m4_3shard.py --mode stream --repeat 1` at a90685c under the bench lock (times
in "Exploration" below). One run per cell:

| Client flags    | Arm    | RTT p50 (ms) | RTT p99 (ms) | Response p99 (ms) | Loadgen cores | Shard cores  |
| --------------- | ------ | ------------ | ------------ | ----------------- | ------------- | ------------ |
| default (spin)  | engine | 28.3         | 234.9        | 419               | 6.0           | 0.90 to 0.91 |
| default (spin)  | echo   | 11.0         | 192.9        | 369               | 6.2           | 0.90 to 0.91 |
| `--wait sleep`  | engine | 30.4         | 226.5        | 235               | 5.7           | 1.01 to 1.08 |
| `--wait sleep`  | echo   | 15.7         | 201.3        | 210               | 5.8           | 0.96 to 0.98 |
| default, again  | engine | 27.3         | 226.5        | 403               | 6.1           | 0.91 to 0.92 |
| default, again  | echo   | 11.0         | 192.9        | 386               | not sampled   | 0.87 to 0.88 |

What that says about the client (`--stream-client sync` from now on):

- It runs 62 threads: a sender blocked in `Write` and a reader blocked in `Read` for
  each of the 24 symbols, plus gRPC's own. Together they use about 6 of the Mac's 10
  cores (4 performance, 6 efficiency), twice what the three shards use (2.7). No one
  thread is busy: the busiest used 0.161 of a core. The cost is spread over thread
  wake-ups, about 40 µs of client CPU per order.
- Sleeping instead of spinning between sends changes nothing in RTT. The senders are
  behind schedule (up to 450 ms with the default, 183 ms with sleep), so they hardly
  wait at all. My first guess, that 24
  spinning senders were the cost, was wrong.
- The machine has about 8.7 of 10 cores busy. Each shard's threads are not busy
  either (19 threads, the busiest four at 0.107 of a core each).

So the hypothesis: the cell is short of CPU on this one machine, and most of the CPU
is the sync client's two thread wake-ups per order. A client on gRPC's callback API
needs no thread per stream.

## The change

`loadgen --mode stream --stream-client callback` (`src/server/loadgen_main.cpp`):

- the same streams as before: one channel and one `SubmitStream` call per symbol, the
  same requests in the same order;
- a `ClientBidiReactor` per stream. Pacer threads (`--stream-pacers`, default one per
  target, so 3 here) start each stream's write at its intended time; gRPC's threads
  run the write and read reactions. One write is in flight per stream: a write that
  comes due meanwhile starts when the one before completes, and its sent time is
  then, as with a sync sender blocked in `Write`;
- `--wait sleep` makes the pacers sleep to each send time instead of sleeping to
  100 µs before it and spinning;
- `--stream-channels per-target` puts a shard's 8 streams on one connection.

`--stream-client sync` stays the default and is the client of every earlier result.
`tools/tests/test_loadgen_stream.py` checks both clients against real shards (every
message reaches its shard once, in its symbol's order) and against a fake venue.

**Not the roadmap's deployment shape.** The client and all three shards share one
10-core Apple M4 over loopback. The roadmap means one shard per pod. The public demo
servers on :8790 and :8000 keep running where the lock leaves them, and their CPU is
recorded for every run.

## Run

`scripts/m4_3shard.py --mode stream --repeat 3` with four clients, on this branch's
code (Release build with gRPC, gRPC 1.85.4 from Homebrew):

| Client    | loadgen flags                                              |
| --------- | ---------------------------------------------------------- |
| `sync`    | none (today's client)                                      |
| `cb`      | `--stream-client callback`                                 |
| `cbsleep` | `--stream-client callback --wait sleep`                    |
| `cb1conn` | `--stream-client callback --stream-channels per-target`    |

- **Load:** 3 shards, 24 symbols, 150,000/s in total (symbol s to shard s % 3, so
  50,000/s per shard and 6,250/s per stream).
- **Input:** `gen-flow -n 3000000 -k 24 -s 1`, warmup 30,000: about 20 s per run. The
  same file as the binary run (sha256 a9961146…).
- **Arms:** `engine` and `echo` for every client.
- **Order:** 3 blocks. Each block runs every client once, both arms. The client
  order rotates by one per block (sync, cb, cbsleep, cb1conn; then cb, cbsleep,
  cb1conn, sync; then cbsleep, cb1conn, sync, cb), and each client's arm order
  alternates from block to block. 24 runs.
- **Machine gate:** HARD bench lock for the timed script only, on AC power, with the
  cool-down before each run (at most 1.5 cores busy, waiting at most 3 minutes).
  Each run records the machine before and after, CPU per shard process, the loadgen
  process's cores (ps time between its first and last 1 s sample) and thread count,
  and for engine runs a byte-for-byte replay of every shard's log.
- **Comparisons are within a block:** a claim about one client against another
  compares the two runs of the same arm in the same block, and must hold in each of
  the 3 blocks.

**Smokes, not results.** The new client ran in its tests (at most 6,000/s), and
`m4_3shard.py` ran three smoke passes at 5,000/s on a 50,000-message input with these
clients, on a machine other sessions were using. Those printed RTT p99 between 0.7
and 10 ms for every client, sync included, with no pattern I could read. No run of
the new client at 150,000/s exists.

## Claims

| #   | Claim                                                                                                                                                  | On                             |
| --- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------ |
| 1   | Sound: errors 0, failed streams 0, status frames 0, achieved at least 99% of 150,000/s; engine runs' shard logs replay to the same events.              | every run                      |
| 2   | The baseline reproduces: `sync` RTT p99 over 100 ms.                                                                                                   | every `sync` engine run        |
| 3   | The client was the bound: `cbsleep` RTT p99 is at most one tenth of `sync`'s.                                                                          | each block, engine and echo    |
| 4   | The callback client costs less CPU: `cbsleep` loadgen cores are at most two thirds of `sync`'s.                                                        | each block, engine and echo    |
| 5   | `cbsleep` RTT p99 under 10 ms.                                                                                                                         | every `cbsleep` engine run     |
| 6   | The roadmap's 1 ms is still not met over gRPC on this one machine: every client's median engine RTT p99 is 1,000 µs or more.                           | the 3 engine runs per client   |
| 7   | One connection per shard costs the shards less CPU: `cb1conn` shard CPU per message is below `cb`'s.                                                   | each block, engine runs        |

How sure: claim 2 is close to certain. Claims 3 to 5 stand or fall together on the
hypothesis; I put them a little better than even. Claim 6 about 70%. Claim 7 about
65%.

Why `cbsleep` is the client claimed for: with 160 µs between a stream's sends the
spinning pacers of `cb` may use most of 3 cores, on a machine whose problem is CPU.
I expect `cbsleep` to do at least as well as `cb` on RTT, and say so here without
making it a claim.

Recorded, not claimed:

- `cb` and `cb1conn` against `sync` on RTT p99 and loadgen cores, per block;
- response-time p99 and how far behind schedule every client fell;
- each shard's cores and CPU per message, per client;
- the public servers' cores.

Not measured: which cores (P or E) any thread ran on, and where the client's CPU
goes inside gRPC.

## What would mean what

- **Claims 3 and 5 hold:** the 12-04 row was the sync client's cost on a machine
  short of CPU. The README's gRPC 3-shard row becomes the callback client with the
  lowest median engine RTT p99 of the three, with all four clients' figures in the
  result file, labelled one machine and the client on it. The sync figure stays as
  the earlier client's. Whether 1 ms is met is claim 6.
- **Claim 3 fails while claim 4 holds:** the client got cheaper and the tail stayed,
  so the client's CPU was not the bound. The next suspect is the stream itself: the
  server handles one message in flight per stream (read, apply, write, read), a chain
  of callbacks per order. That gets its own prediction.
- **Claims 3 and 4 both fail:** the callback API costs this client as much as the
  sync API did. The row stays, with the new measurement beside it.
- **Claim 6 fails** (some client's median is under 1 ms): the README says the gRPC
  3-shard cell meets the target on one M4 with that client, with the same labels.
- **Claim 2 fails:** the baseline moved between the exploration and the run. Nothing
  about the change is concluded from this run.

## Exploration

The three passes above ran under the HARD bench lock on AC power at a90685c, with
today's client only: 01:59:03Z to 02:01:03Z (spin, then `--wait sleep`) and 02:01:42Z
to 02:02:43Z (spin again, with shard thread sampling added). The 1-minute load
before those runs was 3.8 to 25.0 (other sessions' work): the cool-down gate reads busy cores, not load, and
was met every time. They are not committed as results.

## Outcome (2026-12-17)

Run as written: 24 runs in the stated order between 02:34:22Z and 02:46:33Z on the
M4, under a HARD bench lock and on AC power, at f1cd917 (the client; this file was
pushed at f574d6c before it). Result: `bench/results/m4-3shard-grpc-clients-20261217.json`,
scored by `scripts/m4_grpc_clients_score.py build|check` (its `scored` block).

Ranges over each client's 3 runs per arm:

| Client    | Arm    | RTT p50 (µs)         | RTT p99 (µs)           | Response p99 (µs)      | Loadgen cores | Shard cores    | Shard CPU per message (µs) |
| --------- | ------ | -------------------- | ---------------------- | ---------------------- | ------------- | -------------- | -------------------------- |
| `sync`    | engine | 11,534.3 to 15,204.4 | 184,549.4 to 209,715.2 | 352,321.5 to 385,876.0 | 5.38 to 5.56  | 0.858 to 0.877 | 18.04 to 18.25             |
| `sync`    | echo   | 6,029.3 to 8,126.5   | 167,772.2 to 184,549.4 | 352,321.5 to 385,876.0 | 5.39 to 5.623 | 0.806 to 0.855 | 16.877 to 17.757           |
| `cb`      | engine | 442.4 to 507.9       | 3,538.9 to 6,815.7     | 9,437.2 to 33,554.4    | 3.71 to 3.918 | 1.284 to 1.379 | 26.747 to 27.997           |
| `cb`      | echo   | 360.4 to 409.6       | 2,621.4 to 4,194.3     | 7,602.2 to 12,582.9    | 3.949 to 4.055 | 1.24 to 1.31  | 25.943 to 27.117           |
| `cbsleep` | engine | 327.7 to 360.4       | 2,228.2 to 4,718.6     | 7,602.2 to 11,534.3    | 3.251 to 3.505 | 1.456 to 1.486 | 30.307 to 30.353          |
| `cbsleep` | echo   | 278.5 to 294.9       | 1,966.1 to 2,490.4     | 5,767.2 to 7,602.2     | 3.417 to 3.507 | 1.387 to 1.46 | 28.83 to 29.697            |
| `cb1conn` | engine | 245.8 to 254.0       | 1,048.6 to 1,245.2     | 1,966.1 to 2,097.2     | 3.877 to 3.947 | 1.361 to 1.381 | 28.287 to 28.377          |
| `cb1conn` | echo   | 221.2                | 819.2 to 1,245.2       | 1,245.2 to 3,407.9     | 3.939 to 4.074 | 1.254 to 1.311 | 25.973 to 26.97           |

Claims:

1. **Held.** All 24 runs: 0 errors, 0 failed streams, 0 status frames, 99.33% to
   99.62% of 150,000/s achieved, and every engine run's three shard logs replayed to
   the same events.
2. **Held.** `sync` engine RTT p99 184.5, 192.9 and 209.7 ms. The exploration had
   226.5 to 234.9 ms.
3. **Held.** `cbsleep` RTT p99 over `sync`'s in the same block: 0.0225, 0.0217 and
   0.0121 (engine); 0.0117, 0.0135 and 0.0114 (echo).
4. **Held.** `cbsleep` loadgen cores over `sync`'s: 0.6043, 0.5933 and 0.6304
   (engine); 0.618, 0.634 and 0.6383 (echo). The limit was two thirds.
5. **Held.** `cbsleep` engine RTT p99 2.2, 4.2 and 4.7 ms.
6. **Held, narrowly.** Median engine RTT p99: `sync` 192,938.0 µs, `cb` 6,815.7 µs,
   `cbsleep` 4,194.3 µs, `cb1conn` 1,179.6 µs. No client is under 1,000 µs; `cb1conn`'s
   three runs were 1,048.6, 1,179.6 and 1,245.2 µs.
7. **Failed in all 3 blocks.** `cb1conn` shard CPU per message over `cb`'s: 1.0576,
   1.0125 and 1.0149. One connection per shard cost the shards 1% to 6% more CPU, not
   less.

Per "What would mean what": claims 3 and 5 hold, so the 12-04 row was the sync
client's cost on a machine short of CPU. The README's gRPC 3-shard row becomes the
callback client with the lowest median engine RTT p99, which is `cb1conn`, labelled
one machine and the client on it. Claim 6 holds, so the roadmap's 1 ms is still not
met over gRPC on this machine.

What I got wrong or did not predict:

- **`cb1conn` was the best client on latency by a wide margin**, and I had made no
  latency claim for it: its engine RTT p99 was 0.0057 to 0.0061 of `sync`'s, and a
  quarter to a half of `cbsleep`'s in the same block. My one claim about it, on
  shard CPU, failed.
- **`cbsleep` against `cb`** (expected, not claimed, to do at least as well on RTT):
  lower in blocks 0 and 2 (4,718.6 against 6,815.7 µs; 2,228.2 against 6,815.7) and
  higher in block 1 (4,194.3 against 3,538.9), engine arm. Its loadgen used 0.34 to
  0.64 fewer cores than `cb`'s in every block and arm, not the 3 cores I feared the
  spinning pacers would cost: `cb`'s busiest thread used 0.519 to 0.661 of a core.
- **The shards cost more CPU per message with every callback client:** 25.9 to 30.4 µs
  against 16.9 to 18.3 µs with `sync`, for the same messages. Not explained. One
  guess, not measured: behind a backlog the server finds the next request already
  read, and with no backlog each request costs its own wake-ups.

Recorded, not claimed:

- `cb` against `sync`: RTT p99 ratio 0.0183 to 0.0369 (engine) and 0.0142 to 0.0227
  (echo); loadgen cores ratio 0.6896 to 0.7381.
- `cb1conn` against `sync`: RTT p99 ratio 0.0048 to 0.0067 over both arms; loadgen
  cores ratio 0.7011 to 0.7397.
- How far behind schedule a send got, at worst, per run: `sync` 368.9 to 425.6 ms;
  `cb` 27.03 to 124.63 ms; `cbsleep` 21.15 to 115.53 ms; `cb1conn` 10.07 to 33.11 ms.
  Response p99 stayed at or under 33.6 ms for every callback run, so those were short
  episodes.
- Threads: `sync` 62; the callback clients 17 to 21. Busiest loadgen thread: `sync`
  0.147 to 0.162 of a core, `cb` 0.519 to 0.661, `cbsleep` 0.307 to 0.327, `cb1conn`
  0.684 to 0.754.
- The public servers: both listening in all 24 runs, at most 0.001 cores.

Machine:

- **Spotlight used a full core throughout.** `spotlightknowledged` (pid 29463, started
  about 02:33Z, before the lock) was at 95.4% to 100% of a core before every run and
  77.4% to 98.1% after. The script did not record its CPU over each run. Every client
  and block ran beside it, so the comparisons within a block saw the same thing. The
  absolute figures, and with them claim 6's narrow margin, were measured on 9 free
  cores at best, not 10.
- The cool-down gate was met before all 24 runs (1.5 to 21.4 s). Busy cores read
  just before each run: 1.2 to 3.6. The 1-minute load was 7.19 to 22.8: other
  sessions' work, held by the lock during the runs, and the runs themselves.
- Free memory 60% to 64%, swap used 2,848 MB throughout, AC power every run.
