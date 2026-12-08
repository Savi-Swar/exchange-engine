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

## Results

Run 2026-12-08 on offload run 48118228291 (commit `aceaf59`, one
`ubuntu-24.04` runner: 4 vCPUs, Intel Xeon 6975P-C, 2 cores x 2 threads),
`bench/results/handoff-20261208T173550Z-48118228291.json`, 5 interleaved
repeats per cell. Medians, spread in brackets.

1. **One producer: mutex beats ring. Held in direction, numbers partly wrong.**
   Mutex 2.89M orders/s (2.84 to 3.05), just under the predicted 3 to 6M; RTT
   p50 0.22 µs, inside 150 to 300 ns. Ring 0.84M (spin and yield alike), under
   the predicted 1 to 3M; RTT p50 1.02 µs, just over the predicted 1 µs. The
   cross-core round trip costs more than assumed.
2. **Mutex under contention. Held, slightly worse than predicted.** 1.44M,
   1.13M, 1.21M at 2, 4, 8 producers: a fall of 50 to 61% (predicted at most
   half). Lock-wait share 48% at 2 (predicted 20 to 60%), 66% and 65% at 4 and 8
   (predicted over 50%). RTT p99.9 at 8: 90 µs; max 4.1 ms.
3. **Busy-spin ring. Half wrong.** At 2 producers 1.43M, above its 0.84M at 1
   (held). At 4 producers it did not collapse: 1.41M (1.33 to 1.88), the same as
   at 2, RTT p99.9 11.8 µs, not 1 ms (wrong). At 8 it did: 0.90M and RTT p99.9
   1,966 µs (held).
4. **Spin-then-yield ring at 8 producers. Held.** 1.89M against spin's 0.90M
   (2.1x) and p99.9 14.3 µs against 1,966 µs; against the mutex's 1.21M it is
   1.56x, inside the predicted factor of 2.
5. **Async producers, window 8. Wrong.** The yield ring at 4 producers made
   2.24M; the highest cell overall is the one-producer mutex at 2.89M. The
   window-8 rings sit at 2.2 to 2.5M (yield) whatever the producer count,
   about 2x the contended mutex but below the uncontended one.
6. **100,000 orders/s. Mutex held; ring wrong, worse than predicted.** Mutex
   response p99 5.9, 6.4, 4.9, 5.6 µs at 1, 2, 4, 8 producers (under 20 µs at
   every count), lock-wait share at most 0.02% (under 2%). The yield ring was
   within 2x only at 1 and 2 producers; at 4 and 8 it was 16.4 and 32.8 µs, 3.4x
   and 5.8x the mutex. The spin ring at 8 producers: 805 ms, far over the
   predicted 100 µs (its producers busy-spin while pacing and starve the
   matching thread); at 4 producers 130 ms.
7. **1,000,000 orders/s. Mostly held.** The mutex kept up at every producer
   count (achieved 1.000M). Response p99 under 50 µs held at 1, 2 and 4 (4.0,
   16.4, 38.9 µs; the 4-producer spread reaches 61.4) and failed at 8: 102 µs
   (90 to 475). The spin ring at 8 did not keep up (0.80M achieved); at 4 it
   achieved 0.97M but its response p99 of 151 ms shows a growing backlog.
   Not predicted: a one-producer ring of either kind cannot carry 1M/s at all
   (0.84M round-trip limit; response p99 159 ms and 185 ms).

**Refutation tests: none met.** The mutex's response p99 at 100,000/s never
came near 44 µs (highest repeat 7.9 µs), the yield ring did not beat it there
(it lost at 4 and 8 producers), the lock-wait share there stayed under 0.1%,
and the ring did not beat the mutex at one producer. The decision the
prediction fed stands: the ring is not worth building into the server now.

Caveat found in the run: open-loop cells were capped at exactly their run
length (3 s for 300,000 orders at 100,000/s), so the ring cells with 4 and 8
producers at 100,000/s stopped 1 to 9,461 orders short (`complete: false` in the
JSON); their response tails are lower bounds. The mutex cells all completed.
