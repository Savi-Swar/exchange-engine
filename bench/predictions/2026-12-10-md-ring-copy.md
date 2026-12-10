# Prediction: a per-sender copy of the ring, synced once per pass (2026-12-10)

Written before any run of the change.

## Change

Before this change, every stream's pump in a sender's pass took the shared
`ring_mu_` to read the ring: about 500 lock acquisitions per sender per update,
contended by the other sender, by the reader pushing, and by OnWriteDone pumps
on gRPC's threads.

With the change, each sender keeps its own `MdFanoutRing` copy
(`MdFanoutRing::sync_from`). It syncs the copy under `ring_mu_` once at the
start of a pass, and its streams' pass-time takes read the copy without the
lock. OnWriteDone pumps still read the shared ring under the lock. A stream
already past the copy's head waits, as it would on the shared ring.

Nothing else changes: the stream's own mutex, the ByteBuffer per write, and
StartWrite.

## Why this and not more

The profile (`bench/predictions/2026-12-10-md-write-profile.md`, offload
`48556839080`) put most of a write's sender-thread CPU in the kernel's TCP path
(one sendmsg per 1.2 to 5 writes) and in gRPC's per-call work. gRPC 1.51 gives
no public way to batch writes across streams, so neither is the sender loop's to
change. What the loop owns is a small share:

- `Stream::pump` at 4 to 6% of self time;
- mutexes at 3 to 5%;
- futex at 0.1 to 0.2 calls per write, part of which is `ring_mu_`.

So the expected gain is small. This run decides whether it is real.

## Run

`CONFIGS=ab BASE_SERVER=<base>/src/server/exchange_server scripts/md_trace_profile.sh <new build> OUT 20 5`, on one runner:

- **Base:** `c971a60`, the profile branch (sender threads named, no ring copy). **New:** this commit.
- Core-pinned as in `CONFIGS=corepinned`: the server on cpu 0's physical core, md_fanout on the other.
- 1,000 subscribers, 100 orders/s, 20 s.
- Both clients: `--client cq --cq-threads 1` and `--client callback`.
- 5 repeats of each of cqbase, cqnew, cbbase and cbnew, base and new alternating, with the order reversed on even repeats.
- Every run row records `cpu_model` and the server binary it ran.

**Metric:** sender-thread CPU per write, `pass_cpu.p50 / writes_started.p50` per run (CLOCK_THREAD_CPUTIME_ID over the write pass, tracing on in both arms).

**A win for a client needs both** (fixed before the profile ran):

- the new median over 5 repeats at least 20% below the base median;
- the new run below the base run in at least 23 of the 25 (new, base) pairs: one-sided Mann-Whitney U ≤ 2, p ≈ 0.016.

## Predictions

1. **Not a win for the cq client.** The new median per-write CPU is 0 to 15% below the base's.
2. **Not a win for the callback client.** The same, 0 to 15%.
3. **Nothing is lost or held back.**
   - Every run is complete with 0 unmatched.
   - Delivery delay (the per-order last-subscriber receipt, intended send to last receipt) has a median-over-repeats max within 1.25 times the base's for each client.
   - No new run's max is above twice the largest base max for that client.
4. **Typical latency does not move.** The new median-over-repeats last-receipt p50 is within 10% of the base's for each client.

## What follows

- **If either client is a win:** the change goes in with its tests and a README line.
- **If neither is:**
  - The server change is not merged; the code stays on its branch.
  - This outcome and the result land with the profile PR as a negative result.
  - The write pass is then reported as gRPC's and the kernel's per-stream cost on this rig.

Either way, the decision on the transport (gRPC streams or something else for the 1,000-subscriber fan-out) is Savi's.

## Outcome

**Provenance.** This file and the change were committed in `78f6b34` at
13:48:16Z, which was pushed to `claude/md-ring-copy-precheck` at 13:49:08Z. Offload run
`48560713462` was created at 13:50:13Z. Base `c971a60` was pushed to
`claude/md-write-profile-precheck` before that.

**Run.** Intel Xeon 6975P-C, 4 vCPU, the server on cpus 0,2 and md_fanout on
1,3. 20 runs, every row with `cpu_model` and its server binary. Result:
`bench/results/mdtrace-ringcopy-ab-gha-48560713462-20261210.json` (`summary`
holds the scoring below).

| | CPU per write, base (µs) | CPU per write, new (µs) | median change | new < base pairs | last max, median (ms) | last p50, median (ms) |
|---|---|---|---|---|---|---|
| cq | 1.27, 2.48, 1.25, 2.39, 1.57 | 1.38, 1.35, 1.31, 1.35, 1.69 | -13.9% | 14 of 25 | 7.70 → 5.94 | 3.46 → 3.65 |
| callback | 5.63, 4.03, 4.04, 5.53, 3.46 | 4.65, 1.60, 3.64, 2.48, 4.43 | -9.8% | 18 of 25 | 9.50 → 8.74 | 4.00 → 3.62 |

**Not a win for either client.** Both missed the 20% bar and the 23-of-25 rule.

**Run order.** Even the reduction that was measured cannot be credited to the change.
- Odd repeats ran cqbase, cqnew, cbbase, cbnew; even repeats ran new before base (cbnew, cbbase, cqnew, cqbase).
- New over base per repeat: cq 1.08, 0.54, 1.05, 0.56, 1.08; callback 0.83, 0.40, 0.90, 0.45, 1.28.
- The whole reduction is in repeats 2 and 4, the reversed-order ones. In repeats 1, 3 and 5 the new build was not lower: cq medians 1.38 new against 1.27 base, callback 4.43 against 4.04.
- So this A/B cannot separate the change from run order. Alternating within a repeat did not cancel an order effect this large.

1. **Held, mechanically.** cq: 13.9% lower at the median, inside 0 to 15%, but see run order above.
2. **Held, mechanically.** callback: 9.8% lower, inside 0 to 15%, with the same caveat.
3. **Held.**
   - All 20 runs were complete with 0 unmatched.
   - The median-over-repeats max delivery delay (last receipt) was 0.77 times the base's for cq and 0.92 times for callback.
   - The largest new max was 9.90 ms (cq) and 9.40 ms (callback), against twice the largest base max: 16.2 and 20.8 ms.
4. **Held.** The median-over-repeats last-receipt p50 was 1.056 times the base's for cq and 0.904 times for callback, both within 10%.

Not predicted:

- The base cq runs split in two: 1.25 to 1.57 µs in repeats 1, 3 and 5, and 2.39 to 2.48 µs in repeats 2 and 4. The slow ones are exactly the repeats where cqbase ran last. The new cq runs stayed between 1.31 and 1.69 µs; cqnew never ran last.
- The callback client's extra server CPU, which three repeats left unsettled in the baseline (A1 there), showed up in every base repeat here, core-pinned. Per repeat, cbbase over cqbase was 4.44, 1.62, 3.24, 2.31 and 2.20, all above that prediction's 1.3, in both run orders. This is the 5-repeat re-test the baseline's outcome promised, recorded as an observation: A1 stays missed in its own file.

**Decision, by the rule above.**
- The server change is not merged. It stays unmerged at `78f6b34` (branch `claude/md-ring-copy-precheck`), along with its `MdFanoutRing::sync_from` tests and the live cancelled-streams test.
- This outcome and the result land with the profile PR as a negative result.
- What remains of the write pass is gRPC's per-stream send path and loopback TCP. This sender loop cannot batch them through gRPC 1.51's public API, by its source. The one change left inside the loop did not reach the 20% bar.
