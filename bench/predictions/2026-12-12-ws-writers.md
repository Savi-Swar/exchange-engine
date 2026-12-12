# Prediction: more writer threads in the websocket gateway (2026-12-12)

Written before any measured run of `md_ws_gateway --writers`.

## Why

- **The websocket leg missed the target.** The target is 1,000 subscribers at
  p99 under 2 ms (`bench/predictions/2026-12-11-ws-fanout.md`, PR 106). With 3
  reader threads in the client (`ws3`), p99 was:
  - 4.46 ms on an Intel Xeon 6975P-C;
  - 23.07 to 24.12 ms on an AMD EPYC 7763;
  - 10.49 to 15.20 ms on an AMD EPYC 9V74.
- **The named cause was one thread.**
  - The gateway's single poll() thread writes every connection.
  - On the EPYCs it used 0.95 to 1.01 cores at 100 orders/s, about 10 µs of
    CPU per connection per order (4 µs on the Xeon).
  - From 100 to 1,000 connections, the spread from first subscriber to last
    grew 9.2 to 10.5×.
- **The question:** does splitting the connections over K writer threads turn
  "not met" into met, and where does the curve flatten on a 4-vCPU runner?

## Design

- **`md_ws_gateway --writers K`** (default 1).
  - The main thread only accepts, and hands connection i to writer i mod K.
  - Each writer (`ws-write-<i>`) runs the old poll loop over its own
    connections: handshake, snapshot, reads, frames and writes.
  - The gRPC reader frames each update once and queues the shared frame to
    every writer under that writer's mutex, with one wake per gRPC batch.
  - A client gets its snapshot and then its live stream on one thread, as
    before.
- **Tests:**
  - every subscriber is complete at K = 1 and 4;
  - connections split 11/10/10/10 over 4 writers;
  - two clients on different writers see the gRPC stream's sequence;
  - the slow-consumer close works at K = 3;
  - `--writers` outside 1..64 exits 2.
- **Hand mutants (local), 2 of 2 killed:** every connection sent to writer 0;
  updates queued to the first writer only.
- **mdfanout:**
  - `--gateway-writers K` in a variant goes to the gateway, and each run checks
    the count against the gateway's exit line;
  - every run row carries `cpu_model`.
- **One machine:** the shard, the gateway and the 1,000 clients share the
  runner's 4 vCPUs. That is the likely ceiling here: K writers plus T client
  readers compete for the same cores, and a real deployment puts the clients on
  other machines.

## Run

- **Commit:** this file's.
- **Build:** Release, gRPC on, targets `exchange_server md_fanout
md_ws_gateway`, on a GitHub Actions `ubuntu-24.04` runner via offload.
- **Command** (`tools/`): `uv run mdfanout --build ../build --subscribers 1000
--rate 100,1000 --seconds 20 --repeat 4`, with six client variants:
  - `w1c1`, `w2c1`, `w4c1`: `--client ws --ws 127.0.0.1:30300 --ws-threads 1
--gateway-writers K`
  - `w1c3`, `w2c3`, `w4c3`: the same with `--ws-threads 3`
- **Order:** the variants alternate within each cell, and the order reverses on
  odd repeats. Repeats 0 and 2 are the forward order, 1 and 3 the reverse. That
  is 48 runs per runner.
- **Dispatch:** three runners, fixed now, whatever CPU model each draws, each
  reported per runner with its model. No further dispatch. One exception: a
  runner that fails before its first run for infrastructure (apt, checkout or
  build) is replaced by one new dispatch, and the replacement is disclosed.
- **Scoring:** `scripts/ws_writers_score.py`, pushed with this file.
  - A comparison holds on a runner only if it holds in each run order, on the
    median of that order's two repeats.
  - **The target, per variant:** p99 under 2 ms in each of the 4 repeats,
    complete, 0 dropped, and the sender not saturated.

**Cell A** is 1,000 subscribers at 100 orders/s.

## Predictions

On every runner, in each run order where it is a comparison:

1. **Two writers help.** `w2c3`'s p99 in cell A is at most 0.7× `w1c3`'s.
2. **The curve flattens at two.** `w4c3`'s p99 in cell A is at least 0.85×
   `w2c3`'s: four writers gain less than 15% more. With 3 client readers, the
   shard and the order sender also on 4 vCPUs, a fourth writer finds no free
   core.
3. **The target stays missed.** No writer count meets it in cell A with 3
   client readers (`w1c3`, `w2c3`, `w4c3`).
4. **The spread shrinks with two writers.** `w2c3`'s skew p50 (first to last
   subscriber per update) in cell A is at most 0.7× `w1c3`'s.
5. **The work does not shrink.** The gateway process's CPU in cell A with
   `w4c3` is at least 0.8× `w1c3`'s. Splitting moves the same writes onto more
   threads; it does not remove them.
6. **1,000 orders/s still misses.** `w4c3` at 1,000 orders/s has p99 of at
   least 2 ms in at least one repeat, or is INCOMPLETE.
7. **Completeness:** every run at 100 orders/s is complete with 0 dropped.

Confidence:

- High on 5, 6 and 7. Moderate on 1 and 4.
- Low on 2 and 3. The Xeon was at 4.46 ms with one writer, so half of that is
  near the line. If the clients' reader threads are not the ceiling, K = 4
  could keep falling.

Recorded, not scored: the `c1` variants against `c3` (in PR 106 one reader
thread did better on the EPYCs), machine-wide busy cores per run, and the
gateway's clients per writer.

## What follows

- **The README reports the sweep per runner and model** in the websocket
  paragraph, with p99 by writer count, labelled with the conditions above.
- **If the target is met at some K on some model:** the README says so for that
  model, with K and the client threads.
- **If more writers do not help (1 misses):** that is the finding. The README
  says the single writer was not the whole limit on this bench, and the next
  suspect is the clients' readers sharing the runner.
- **Then the binary order-entry path,** as planned.
