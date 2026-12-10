# Prediction: one encoder for the fan-out senders, and where the 1,000-subscriber time goes (written before the run)

Written 2026-12-10, before the Actions run that measures it. The run is the
`fanout` workflow dispatched at this commit with `base_ref` = `main` at
`0c9a6a3` (PR 84's design): one 4-vCPU runner, base and change servers
alternating, 1, 100 and 1,000 subscribers at 10, 100, 300 and 1,000 offered
orders/s, 20 s each, 3 repeats. The result goes in `bench/results/` and is
compared with the numbers here, whichever way it comes out.

## The change

In PR 84 each of the 2 sender threads read MdLog and encoded every entry, so a
lone subscriber's update was encoded twice and every append woke both senders.
Now sender 0 alone reads MdLog and encodes each entry once into one shared
ring, and wakes the other senders only if they have streams; the first
subscription goes to sender 0. A lone stream again costs one wake and one
encode per entry. The ring now starts at the log's tail when the publisher is
built, not when a sender thread first runs.

## Where the time goes at 1,000 subscribers, 10 orders/s (measured, this branch)

Study: `bench/results/mdtrace-gha-48491078010-20261210.json`, from
`scripts/md_trace_profile.sh` at `a9784e8` (PR 84's publisher plus a timing
trace) on one 4-vCPU Actions runner (offload run 48491078010), 2 repeats of 20 s
per configuration, 200 orders each. The server records each entry's append,
the sender's wake, and the start and end of the write pass that followed; the
client records every receipt; both use the same steady clock.
`scripts/md_trace_report.py` splits each order's time into stages (µs, p50 /
p99 over the 200 orders, the two repeats' ranges):

| stage                                             | 1,000 subscribers, 2 senders    | 4 senders                       | server on cpus 0-1, client on 2-3 | 100 subscribers                 |
| ------------------------------------------------- | ------------------------------- | ------------------------------- | --------------------------------- | ------------------------------- |
| order: intended send to MdLog append              | 555 to 596 / 785 to 874         | 592 to 618 / 850 to 856         | 579 to 583 / 803 to 816           | 543 to 600 / 817 to 831         |
| wake: append to the senders awake                 | 36 to 41 / 263 to 281           | 138 to 190 / 1,300 to 1,421     | 133 to 155 / 763 to 935           | 32 to 35 / 207 to 243           |
| encode                                            | 10 / 19 to 26                   | 3 / 13 to 15                    | 7 / 18 to 21                      | 9 / 15                          |
| issue: the write pass, first to last StartWrite   | 4,712 to 4,889 / 7,306 to 7,477 | 2,700 to 2,805 / 5,654 to 5,784 | 5,443 to 5,855 / 11,765 to 12,171 | 567 to 570 / 1,065 to 1,122     |
| client: the senders' last OnWriteDone to the last receipt | 1,121 to 1,160 / 2,476 to 2,538 | 2,001 to 2,141 / 3,414 to 3,997 | 410 to 485 / 2,364 to 2,382       | 222 to 238 / 514 to 583         |
| last subscriber, from the intended send           | 6,744 to 7,029 / 8,187 to 8,588 | 6,489 to 6,516 / 7,804 to 7,816 | 6,787 to 7,064 / 12,861 to 13,197 | 1,544 to 1,557 / 1,989 to 1,996 |

Client CPU per delivery (md_fanout's own CPU over the drive / deliveries):
7.2 to 7.6 µs at 1,000 subscribers with 2 senders, 6.4 to 6.6 with 4, 8.7 to
8.9 pinned. PR 84's A/B measured the server at 3.8 to 6.2 µs per delivery in
the same cell.

What this says:

- Waking the senders is not the problem (36 to 41 µs at the median), nor is
  encoding (10 µs). The order itself takes 0.55 to 0.6 ms from its intended
  send to the log (the Submit call), which every subscriber pays.
- The largest stage is the server's write pass: about 4.8 ms at the median for
  each sender to call StartWrite on its 500 streams, about 9.6 µs a stream.
  The burst is CPU-bound on this machine: at 1,000 subscribers one update costs
  about 4 to 6 ms of server CPU and 7.2 to 7.6 ms of client CPU, 11 to 14 ms in
  all on 4 vCPUs, so no schedule can deliver the last copy sooner than about
  2.8 to 3.5 ms after the write pass starts, about 3.3 to 4.1 ms after the
  intended send.
- More senders shorten the pass but not the delivery: with 4 the pass halves
  (2.7 to 2.8 ms) and the last receipt moves from 6.7 to 7.0 ms to 6.5 ms at the
  median, because the clients then get their CPU later (the last receipt comes 2.0 to 2.1 ms
  after the last OnWriteDone instead of 1.1 to 1.2). Pinning the server and client to 2 cores
  each makes it worse (p99 12.9 to 13.2 ms): the server needs more than 2 cores
  during the burst.
- So the benchmark client is the larger half of the remaining cost. Its 7.2 to
  7.6 ms of CPU per update alone, spread over all 4 vCPUs, is 1.8 to 1.9 ms;
  with the 0.55 to 0.6 ms order path that is about 2.4 ms before the server
  does anything. **The 2 ms target at 1,000 subscribers cannot be met on one
  4-vCPU runner that also runs the 1,000 clients**, whatever the server does.
  Showing it needs the clients on other machines (not measured here, and not
  free on Actions within one job) or a client far cheaper per delivery.
- The server half is still worth cutting: 9.6 µs a StartWrite is the largest
  stage, and the server CPU per delivery is about 4 to 6 µs. This change does
  not target it.

## Predictions for the A/B (ratios against the same run's base, paired by repeat)

1. **One subscriber's server CPU per delivery falls at least 15%** at 300 and
   at 1,000 orders/s in every paired repeat (PR 84 raised it from 45 to 64 µs
   at 1,000 orders/s; one encode and one wake per entry should take back most of
   that).
2. **One subscriber's p99 is at most 1.5 times the base's** in every paired
   repeat at every rate.
3. **1,000 subscribers at 10 and 100 orders/s: p99 within 0.75 to 1.25 times
   the base's** in every paired repeat, and server CPU per delivery within 20%:
   encoding is about 10 µs of a write pass of about 4.8 ms, and this change does
   not touch the pass.
4. **100 subscribers meet the target** (p99 under 2 ms) at all four rates in
   every repeat, as with the base in PR 84's run.
5. **Completeness**: every subscriber gets every update in every run, 0
   dropped.
6. The 2 ms target at 1,000 subscribers is still missed at every rate, with
   either server (the section above).

## What would falsify it

- One subscriber's server CPU per delivery falling less than 5% at 1,000
  orders/s: the double encode and second wake were not the cause of PR 84's
  single-subscriber cost.
- Any incomplete subscriber or dropped stream: a correctness bug in the shared
  ring, which outranks the rest.
- 1,000-subscriber p99 more than 1.5 times the base's at 10 or 100 orders/s in
  the median of repeats: the senders now share one ring lock, and contention on
  it would show here.

## Limits known before the run

- One runner, 3 repeats per cell (2 per configuration in the study); the
  server, the clients and the order sender share its 4 vCPUs.
- The study's stage times come from one trace per entry and sender; the
  client stage starts at the latest OnWriteDone the senders saw before their
  next wake, which is exact only while each pass's writes finish before the
  next entry (at 10 orders/s entries come 100 ms apart). Its maxima include
  heartbeat completions and are not used.
- Free: public-repo Actions minutes, no spend.
