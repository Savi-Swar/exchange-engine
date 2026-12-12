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

## Outcome (2026-12-12)

Three runners at `e0f60be`, dispatched once, none replaced:

- offload 48936715255, Intel Xeon 6975P-C;
- 48936727436, AMD EPYC 7763;
- 48936739500, Intel Xeon 6975P-C.

On each runner, all 48 runs exited 0 and were complete with 0 dropped, at 99.98%
or more of the offered rate (none sender-saturated). Every row carries
`cpu_model`, and every gateway reported the writer count its variant asked for.
Result: `bench/results/wswriters-gha-48936715255-20261212.json`.
`python3 scripts/ws_writers_score.py check` on it recomputes every `scored`
block from the raw runs, and they match.

**Held: 7 of 7 on the EPYC 7763, 6 of 7 on each Xeon.**

Cell A (1,000 subscribers at 100 orders/s), `c3` = 3 client reader threads.
p99 is the range over the 4 repeats; ratios are medians, forward / reverse order.

| Runner           | `w1c3` p99     | `w2c3` p99   | `w4c3` p99   | w2/w1 p99     | w4/w2 p99     | w2/w1 skew    | w4/w1 gateway CPU |
| ---------------- | -------------- | ------------ | ------------ | ------------- | ------------- | ------------- | ----------------- |
| Xeon 48936715255 | 4.19–4.46 ms   | 2.88–3.15 ms | 2.75–3.15 ms | 0.712 / 0.682 | 0.957 / 0.978 | 0.569 / 0.561 | 0.912 / 0.886     |
| 7763 48936727436 | 23.07–24.12 ms | 6.03–6.29 ms | 5.51–6.29 ms | 0.261 / 0.255 | 0.957 / 0.936 | 0.426 / 0.435 | 0.958 / 0.929     |
| Xeon 48936739500 | 4.46–4.72 ms   | 3.15–3.41 ms | 3.15–3.28 ms | 0.714 / 0.714 | 1.000 / 0.980 | 0.593 / 0.574 | 0.961 / 0.934     |

1. **Two writers help: held on the 7763 (0.26×), missed on both Xeons.** The
   ratio was 0.682–0.714 there: about 0.7×, but above it in at least one order
   on each Xeon.
2. **Flattens at two: held everywhere** (0.936–1.000).
3. **Target still missed: held everywhere.** The lowest p99 in any repeat was
   2.75 ms (Xeon) and 5.51 ms (7763).
4. **Spread shrinks: held everywhere** (0.426–0.593).
5. **Work does not shrink: held everywhere** (0.886–0.961).
6. **1,000 orders/s misses: held everywhere.** Every variant missed there.
7. **Completeness: held everywhere,** at both rates.

Not predicted:

- **With one client reader thread, writers barely mattered.** p99 was 3.67–4.46 ms
  on the Xeons and 7.86–9.44 ms on the 7763 for 1, 2 and 4 writers, so the single
  reader was the limit in those variants. On the 7763, `w1c3` (23.07–24.12 ms)
  was far worse than `w1c1` (8.91–9.44 ms). PR 106 saw the same: three readers
  starve the one writer of a core.
- **At 1,000 orders/s four writers made `c1` worse** on every runner. `w4c1` p99
  was 12.06–15.73, 48.23–54.53 and 13.63–22.02 ms, against 7.60–7.86,
  19.92–24.12 and 8.13–8.39 ms for `w1c1`. The gateway used as many cores as it
  had writers (about 2.0 with two, up to 2.85 with four), and the runner reached
  3.99 busy cores of 4. The demand there is several cores (about 10 µs per
  connection per order × 1,000 × 1,000/s on the EPYC), more than the runner has
  once the clients take their share.

Reading: the single writer was a real limit. Splitting it cut p99 to a quarter
where the writer was saturated (the 7763, 1.0 core) and to about 0.7× where it
wasn't (the Xeons, 0.41–0.47 cores). It was not the only limit: on 4 vCPUs shared
with 1,000 clients the curve flattens at two writers, above the target on every
model. The next suspect is the clients and the gateway sharing one runner, which
needs clients on other machines to test. As planned, binary order entry comes
next.
