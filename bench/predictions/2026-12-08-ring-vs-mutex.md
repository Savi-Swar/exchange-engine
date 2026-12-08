# Prediction: ring vs mutex for handing orders to one matching thread (written before any run)

Written 2026-12-08, after `handoff_bench` and its unit tests compiled and before
any timed run of it anywhere. The results go in `bench/results/handoff-*.json`
and under `## Results` below, compared against the numbers here whichever way
they come out. This section is not edited after a run.

## Question

DESIGN.md 2.3: gRPC handler threads serialize on one mutex around the engine;
single-producer rings to a dedicated matching thread are deferred "until
measurement shows the mutex, not gRPC itself, is the latency floor". The e2e
table already shows gRPC dominating end to end (echo RTT p99 442 µs at
50,000 msgs/s offered, `bench/results/e2e-2026-12-04T025234+0000.json`). This
measures the handoff alone, in process, no gRPC: `MutexHandoff` (the server's
path: lock, apply, copy the events, unlock) against `RingHandoff` (one SPSC
ring per producer in, one back, a dedicated matching thread), with the ring's
waiters busy-spinning (`spin`) or spinning 128 times then yielding (`yield`).

## Setup the numbers assume

GitHub-hosted `ubuntu-24.04` runner, 4 vCPUs (shared host; the CPU model varies
by runner: EPYC 7763 and Xeon 6975P seen before), plain Release build. Input:
gen-flow, 1,000,000 messages, 8 symbols, seed 1; producer i owns the symbols
with symbol % N == i. Earlier Actions runs replayed a 4-symbol 1M flow at about
9.2M msgs/s in one thread (`bench/results/idhist-ab-actions-20261205.json`), so
the engine alone costs on the order of 110 ns per order there. Every cell is run
5 times, repeats interleaved; differences inside the spread of the 5 count as
no difference. Producers are synchronous (window 1, like today's handler
threads) unless the cell says window 8.

## Predictions

Closed loop (each producer sends its next order when the answer is back):

1. **One producer.** The mutex is uncontended and beats the ring: mutex 3 to 6M
   orders/s with RTT p50 150 to 300 ns; ring (either wait) 1 to 3M orders/s with
   RTT p50 300 ns to 1 µs, because every order moves the request and the
   response cache lines between two cores and back.
2. **Mutex under contention.** With 2, 4 and 8 producers the mutex's total
   throughput does not rise above its 1-producer number (it stays within its
   spread or falls by up to half), and producers spend 20 to 60% of their time
   waiting for the lock at 2 producers and over 50% at 4 and 8. Its RTT p99.9 at
   8 producers is tens of µs (futex sleeps and wake-ups), its max over 1 ms.
3. **Busy-spin ring and core count.** At 2 producers (3 spinning threads on 4
   vCPUs) the spin ring's throughput is above its 1-producer number. At 4 and 8
   producers (5 and 9 spinning threads on 4 vCPUs) it collapses: throughput below
   its 2-producer number and RTT p99.9 of 1 ms or more (a spinner holding the
   core the matching thread needs until the scheduler's timeslice ends).
4. **Spin-then-yield ring** at 8 producers has at least twice the spin ring's
   throughput and a lower p99.9; against the mutex at 8 producers it is within a
   factor of 2 either way on throughput.
5. **Async producers** (window 8, closed loop): the yield ring at 4 producers has
   the highest throughput of any cell, at least 1.5x the best mutex cell,
   because the matching thread drains a batch per pass instead of one order per
   round trip.

Open loop (message i due at start + i / rate; response time from the due time):

6. **100,000 orders/s** (a rate gRPC carries): the mutex's response p99 is under
   20 µs at every producer count and its lock-wait share under 2%; the yield ring
   is within 2x of it. The spin ring at 8 producers has a response p99 over
   100 µs (nine threads spinning on four vCPUs even while idle).
7. **1,000,000 orders/s:** the mutex keeps up at every producer count (achieved
   rate at least 95% of offered) with a response p99 under 50 µs; the spin ring
   at 4 and 8 producers does not keep up.

The decision this feeds: at rates gRPC can deliver, the handoff (either kind)
costs a few µs at p99 against gRPC's ~442 µs, so **the ring is not worth
building into the server now**.

## What would refute it

- The mutex's response p99 at 100,000 orders/s is above 44 µs (a tenth of the
  echo server's gRPC p99) at any producer count: then the lock is a visible
  share of end-to-end latency and the deferral is wrong.
- The yield ring beats the mutex on response p99 at 100,000 orders/s by more
  than 2x, outside both spreads, at 4 or 8 producers.
- The mutex's lock-wait share at 100,000 orders/s is above 10%.
- The ring beats the mutex at one producer (prediction 1 wrong: the round trip
  between cores is cheaper than assumed).

## What the benchmark does not cover

- The server's critical section is larger than the bench's: under the lock it
  also appends to the input and event logs, derives market data and routes
  executions. A longer hold time makes the mutex contend more than here; the
  ring moves that work to the matching thread too.
- No gRPC: the completion-queue threads, protobuf and the response path are
  not in these numbers, which is the point, but it means the bench cannot show
  how much a ring would change end-to-end numbers, only bound it.
- No pinning; runner vCPUs may be SMT siblings. Shared runners have
  neighbours: absolute numbers vary by runner, so only same-runner comparisons
  inside one job are compared.
- A blocking wait (futex/condition variable) for the ring is not measured.
