# Prediction: 10 shards, 10M orders/s aggregate end to end, one shard per runner

DRAFT, 2026-12-18, written before any timed run. It is frozen when it is pushed with
the client change, the harness and the scorer; until then it may change, and every
change is listed under "Changes from the draft". Afterwards the outcome goes below it,
and corrections go in a dated addendum.

## Why

The roadmap's Mar to May row asks for "10 shards, 10M orders/s aggregate, near-linear
scaling plotted". The README meets the aggregate only in process on one Apple M4,
with sublinear scaling past four shards (efficiency cores, shared memory bandwidth),
and says "one shard per machine is the run that would settle it". No committed run
measures one shard's end-to-end ceiling over binary order entry.

Two unscored probes on free 4-vCPU runners, at main 0ea9f08, with one unreplicated
shard (`exchange_server --shards 1 --symbols 8 --binary-port`) and `loadgen --mode
binary` on the same runner, 2M synthetic messages over 8 symbols:

- **The shared client caps the cell, not the shard.** With the default shared client
  (one sender thread, one 64-byte `send()` per order), the answered rate was 191,069
  to 198,075/s at every offered rate from 200,000 to 1,600,000/s (offload 50358443506,
  AMD EPYC 9V45), and 147,313 to 181,352/s at 800,000/s offered (offload 50370930998,
  AMD EPYC 9V74). Its sender thread used a full core.
- **The shard has room.** With the per-symbol client (8 sender threads) the same shard
  answered 627,990/s, its one binary worker using 1.95 s of CPU for 2M orders, about
  1.0 µs per order (offload 50370930998). RTT p99 was 973 ms there because the
  runner's 4 vCPUs were oversubscribed (9 client threads and the worker); the client
  could not keep the offered rate, so that latency is its backlog.
- With the shared client the worker used a full core at 181,352/s, about 6 µs per
  order: one frame per read makes the server pay a syscall per order. Batches are
  what make the server cheap.

At 1M orders/s a 4-vCPU runner has 4.0 µs of CPU per order for the shard and its
client together. The change: a client that, like `auction_loadgen --mode binary`
(DESIGN 11.3; 1,049,960 to 1,049,980 auctions/s with two shards and the client on one
runner), wakes every 50 µs and writes every request due by then to its connection in
one send, so each server read carries a batch.

## Definitions

- **Cell.** One runner: one `exchange_server --shard 0 --shards 1 --symbols 8
--binary-port P --binary-threads 1`, unreplicated, and one `loadgen --mode binary
--binary-client tick` (new) driving it over loopback, open loop: message n of the
  input is due at start + n / R.
- **Aggregate run.** N cells on N runners, started by one workflow run as N matrix
  jobs. Each job builds, then waits until a common start time (a wall-clock instant
  written into the run, at least 60 s after the last job is ready; jobs not ready by
  then fail the run). **Aggregate rate** = messages answered by all N cells ÷ (the
  latest last answer − the common start), on the runners' NTP clocks. One coordinated
  window; never a sum of separately measured cells.
- **Messages** are new orders, cancels and replaces, the README's unit. Every cell's
  shard log is replayed after the run and must equal its events log.

## Claims (draft)

1. **One cell sustains 1M/s.** At 1,000,000 messages/s offered for 10 s, a cell
   answers at least 990,000/s with 0 errors and its log replays identically, on every
   runner of at least 3 (any CPU models).
2. **Its ceiling.** On a rate ladder of 1.0, 1.25, 1.5 and 2.0M/s offered, the
   highest rate a cell answers at 0.99 of offered is 1.25 to 2.0M/s on every runner.
   Expected cost: 0.6 to 1.0 µs of server CPU per message with batched reads, and 0.4
   to 0.7 µs of client CPU (the auction client's measured range).
3. **Latency at 1M/s.** RTT p99 under 2 ms in every cell of claim 1. Less certain than
   claims 1 and 2: a 50 µs tick adds up to 50 µs, and two busy cores of four leave
   little slack.
4. **10M/s aggregate.** An aggregate run with N = 10 at 1,000,000/s per cell answers
   at least 9,900,000 messages/s over its window, with 0 errors and all 10 logs
   replaying identically.
5. **Scaling.** Aggregate runs with N = 1, 2, 4 and 10 at 1M/s per cell: aggregate ÷
   N within 2% of 1,000,000/s for every N. Plotted.

What claim 5 shows and does not: shards share nothing by design (each symbol lives on
one shard), so with one shard per runner the scaling is linear unless a runner falls
short. It checks that 10 cells keep the rate at the same time on whatever runners the
pool hands out, not a contended resource. It says nothing about one host with 10
shards, which the in-process table covers, nor about clients and shards on different
machines (the cross-host cell measured that at 150,000/s).

## Not decided yet

- Whether the tick client is a new `--binary-client tick` or replaces `shared`.
- The input: 10M messages per cell (10 s at 1M/s, 480 MB generated on the runner by
  `gen-flow`) or a shorter window.
- Free runner concurrency: 10 jobs at once uses half of the account's 20. If the pool
  will not start all 10 within the ready window, the run fails and is retried; it is
  not scored from fewer cells.

## Changes from the draft

(none yet)
