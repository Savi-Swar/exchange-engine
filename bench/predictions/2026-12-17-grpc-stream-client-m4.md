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
