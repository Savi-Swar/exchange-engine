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

## Outcome

**Provenance.**

- This file and the change were committed in `0f62704` and pushed to
  `claude/md-idle-precheck` at 19:09:45Z.
- Offload run `48624853220` was created at 19:09:58Z on that commit; its base
  build is `b816493`. No output was read before it ended.

**Run.**

- Machine: AMD EPYC 9V74, 4 vCPU, uptime 1 min, load 2.24 before the A/B. That
  is another runner type again (PR 96's was an EPYC 7763), so no number here is
  compared with PR 96's.
- Pinned split: server on cpus 0-1 (one core), loadgen on 2-3.
- Input: sha256 `31e15940…`.
- Pair order and first arms are in the result's `order`.
- Result: `bench/results/mdidle-ab-gha-48624853220-20261210.json`.

Medians of 6 runs per arm:

| cell | arm | server CPU per order | md-send CPU | md-send switches / window | RTT p99 |
|---|---|---|---|---|---|
| sleep-engine-50,000-pinned | base | 37.3 µs | 0.159 to 0.171 | 165,878 to 173,193 | 1,180 µs |
| sleep-engine-50,000-pinned | change | 35.1 µs | 0.0002 to 0.0003 | 150 | 918 µs |
| sleep-engine-25,000-pinned | base | 65.4 µs | 0.105 to 0.112 | 106,956 to 108,390 | 410 µs |
| sleep-engine-25,000-pinned | change | 57.0 µs | 0.0003 | 150 | 328 µs |

Server CPU per order fell by these amounts (base median − change median):

| cell | base-first pairs | change-first pairs | pooled | per pair |
|---|---|---|---|---|
| 50,000 | 2.88 µs | 1.58 µs | 2.23 µs | −0.62 to 3.51 µs |
| 25,000 | 8.27 µs | 7.41 µs | 8.46 µs | 6.14 to 9.26 µs |

1. **Missed in part.**
   - The change's `md-send` CPU was 0.0002 to 0.0003, well under 0.01.
   - Every base run had at least 0.105 CPUs and 106,956 switches.
   - But the change's switches were 150 per window in every run, over the
     predicted 100. That is the reader's 200 ms idle timeout (5 a second) plus
     the second sender's 50 ms wait on the ring (20 a second). Both are timers,
     not orders; the threshold was wrong, not the idling.
2. **Missed.** At 50,000 the fall was 2.88 µs base-first, 1.58 change-first and
   2.23 pooled: under 3 µs in each order.
   - md-send's own CPU fell by about 0.165 CPUs, about 3.3 µs per order.
   - The server's total fell by less because its other threads used more. Their
     median CPU went from 1.685 to 1.739 CPUs, about 1.1 µs per order. Why was
     not measured.
   - The server's run-queue wait fell from 2.24–2.35 CPUs to 1.45–1.50.
   - One pair went the other way (−0.62 µs).
3. **Held.** At 25,000: 8.27, 7.41 and 8.46 µs, every pair 6.14 µs or more.
   That is about twice md-send's own 4.4 µs per order there. The server's other
   threads also fell, from 1.512 to 1.413 CPUs (61.0 to 57.0 µs per order
   without md-send). Presumably that is the `notify_all` that no longer wakes a
   waiter; it was not measured apart.
4. **Held.** RTT p99 at 50,000: the change's median was 918 µs against the base's
   1,180 µs. The change was lower in all 6 pairs.
5. **Held.** 0 errors in 24 runs, all 24 logs reproduced, achieved 99.2% everywhere.
6. **Held.**
   - On the base build, the Linux test saw 400 wake-ups for 400 orders and failed.
   - On the change it passed, with the idle-spell tests (3 passed).

4 held, 1 in part, 1 missed.

**Not predicted.** On this runner, pinned and with the sleeping client:

- The change's median RTT p99 at 50,000 orders/s was 918 µs, 5 of 6 runs under
  1 ms (786 to 1,049 µs).
- The base's median was 1,180 µs.
- That meets PR 95's per-shard bar (median p99 under 1 ms, achieved at least
  98%, 0 errors, every log reproduces) in this configuration.
- It was not a prediction, and it is one runner type. The response-time p99,
  which counts the sleeping client's late wake-ups, had a median of 1.03 ms.

**Decision.**

- The change merges. Server CPU per order is its figure: 37.3 → 35.1 µs at
  50,000 and 65.4 → 57.0 µs at 25,000, pinned, with no subscriber.
- With a subscriber, nothing changes: the reader works as before. This A/B has
  no subscriber cell.
- Next:
  - a confirmatory per-shard run with `--wait sleep` and pinning, predicted
    first, before the README says the target is met;
  - then `SubmitStream` on the callback API, A/B'd against this.
