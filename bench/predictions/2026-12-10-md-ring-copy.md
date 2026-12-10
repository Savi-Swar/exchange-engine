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

(filled in after the run)
