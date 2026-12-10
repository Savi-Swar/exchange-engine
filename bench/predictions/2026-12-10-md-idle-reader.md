# Prediction: the market-data reader idles while nothing subscribes (2026-12-10)

Written before any run of this A/B.

## Why

PR 96's profile (offload run `48615520425`, AMD EPYC 7763, 4 vCPU) ran a
sleeping client at 50,000 orders/s with no market-data subscriber. In that run:

- **Wake-ups:** `md-send` threads woke about 14,000 to 15,000 times a second
  unpinned and about 19,000 pinned.
- **CPU:** they used 0.14 to 0.16 CPUs, about 2.8 to 3.2 µs per order.
- **Why:** sender 0 reads MdLog with a timed wait, so every append's
  `notify_all` has a waiter to wake, and sender 0 encodes every entry into the
  ring whether or not any stream exists.

The machine was saturated, so that CPU becomes everyone's run-queue wait.

## Change

`src/server/md_publisher.h`:

- **Idling:** with no stream registered on any sender, the reader waits on its
  own condition variable (`idle_cv_`, 200 ms timeout) and does not read MdLog.
  Registering a stream wakes it.
- **Resuming:** it reads the backlog from where it stopped. If MdLog dropped
  part of it, Overrun restarts the ring at the oldest entry still held, which is
  never after a new stream's cursor.
- **The order path:** with no waiter on MdLog's condition variable, each
  append's `notify_all` has nothing to wake.

**Tests** (`tools/tests/test_md_stream.py`):

- A first stream after an idle spell, both inside and past the window, gets its
  snapshot and then every later update once, in order.
- On Linux, 400 orders with no subscriber wake `md-send-0` at most 10 + 10 × the
  seconds they took.

## Run

One offload on one Actions runner, at the commit of this file.

**Builds:**

- the base, main `b816493`;
- this commit.

Both are Release, gRPC. Loadgen is this commit's build for both arms, with
`--wait sleep`. Input: `gen-flow -n 600000 -k 8 -s 1`, one shard, 8 symbols,
stream client, no market-data subscriber.

**Cells,** pinned: the server on cpu 0 and its hyperthread sibling, loadgen on
the other CPUs, so the client's CPU stays off the server's physical core.

- sleep-engine at 50,000 orders/s;
- sleep-engine at 25,000 orders/s.

**Design:**

- 6 pairs per cell (base and change back to back).
- 3 pairs of each cell run base first and 3 change first. Pair order and first
  arm are seeded (20261211) and recorded.

**Measures per run,** over a 6 s window from 3 s in (`scripts/e2e_profile.py
--base-server`):

- server CPU, from schedstat over every thread;
- server CPU per order = server CPU ÷ achieved rate (the primary measure);
- `md-send` CPU and voluntary switches;
- run-queue wait;
- RTT p99;
- machine busy cores;
- whether the log replays.

**Also:** the new Linux test runs against each build.

## Predictions

"Median" is over the cell's 6 runs of an arm. "Each order" means the base-first
pairs and the change-first pairs scored separately; a claim holds only if it
holds in both, and pooled.

1. **md-send idles.**
   - In every change run, the `md-send` threads together use at most 0.01 CPUs
     and make at most 100 voluntary switches per window.
   - Every base run uses at least 0.08 CPUs and makes at least 50,000 switches.
2. **Server CPU per order falls by at least 3 µs at 50,000,** change median
   against base median, in each order and pooled. The 3 µs is md-send's own CPU;
   the order path's saved wake-ups come on top of it.
3. **At 25,000, the same holds with at least 3 µs.**
4. **RTT p99 at 50,000:** the change's median is at or below the base's, pooled.
   Low confidence: the server's two vCPUs are its own, so a saved 0.15 CPU may
   not move the tail.
5. **Correctness:** 0 errors, every engine log reproduces, and every achieved
   rate is at least 98% of offered.
6. **The Linux wake test** fails on the base build (one wake per order or close
   to it) and passes on the change.

## What follows

- **If 1 to 3 hold:** the change merges, with server CPU per order as the
  README's figure.
- **Then:** `SubmitStream` on the callback API, A/B'd the same way against this
  as its base, so the two effects stay apart.
