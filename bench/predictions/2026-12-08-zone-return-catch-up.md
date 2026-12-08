# Prediction: why a replica that returns after a zone loss is Ready but not replicated to

Written 2026-12-08, before any run of the new catch-up metric or of a fix. The
results go next to it in `bench/results/` and are compared against the numbers
here, whichever way they come out. Every run is kind on one GitHub Actions
runner (4 vCPU), not GKE: all three "zones" are containers on one machine.

## Data

kind run 48079425233 (commit 4adf0f6), `bench/results/zoneloss-kind-48079425233.json`,
5 cycles of: cordon the Raft leader's node, delete its replica, hold 20 s,
uncordon, wait for the replacement pod to be Ready.

- The replacement was Ready a median 1.594 s after the uncordon (all 5 cycles).
- The final check, at least 7 s after the last replacement (shard0-1) was Ready,
  found it at commit_index 0, no known leader, 0 messages, at the leader's term 6.
- The replicas replaced in cycles 0 to 3 did catch up before the next cycle
  sampled them: cycle 1's infos_during shows shard0-0 (replaced in cycle 0) as
  leader at term 3 with 4,350 messages. Cycles are about 28 s apart after Ready,
  so catch-up took somewhere between 7 s and about 28 s after Ready.
- Client silences (longest stretch with no successful order while the zone was
  down): 90.2, 82.6, 8125.9, 1935.2, 61.2 ms. The two long ones (cycles 2 and 3)
  are the two cycles whose victim leader had itself been replaced in an earlier
  cycle (shard0-0: replaced 0, killed 2; shard0-2: replaced 1, killed 3). The
  three with a never-replaced victim were 61 to 90 ms. 2 of 2 against 0 of 3.

## What is known about the plumbing

- The replicas address each other by headless-service names
  (`shard0-N.shard0:50051`); the replacement pod gets a new IP.
- Peer channels (src/server/replica.h) set keepalive 1 s and reconnect backoff
  50 to 200 ms, but not the minimum connect timeout
  (GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 20 s by default; channel_args.h sets 1 s for
  every other client of the venue). A connect to a pod IP that no longer exists
  can therefore hang up to 20 s before the channel gives up on that address.
- The image's gRPC is Ubuntu 24.04's 1.51 (c-ares resolver by default).
  Re-resolution on a channel is rate limited by
  grpc.dns_min_time_between_resolutions_ms, 30 s by default. A failed resolution
  (NXDOMAIN while the pod is Pending and has no IP) is retried on the resolver's
  own backoff (my understanding: 1 s, x1.6, up to 120 s; not verified for 1.51).
- CoreDNS in kind runs with `cache 30`; it may hold an NXDOMAIN or the old record.

## Hypotheses for the catch-up delay

H1 (my first guess): the leader's peer channel to the returning replica does not
learn the new IP for many seconds, because of gRPC's resolver: either it
resolved the old IP (or NXDOMAIN) during the zone loss and the next resolution
waits out the 30 s rate limit, or the failure backoff has grown to 10 s or more
by the time the pod has an IP. A connect hanging on the old IP (20 s connect
timeout) would add to either.

H2: CoreDNS keeps answering with NXDOMAIN or the old IP for up to 30 s after
the pod has its new IP.

The two separate on one observable: a survivor pod runs `getent hosts` on the
victim's name once a second from the uncordon (this asks CoreDNS through libc,
not gRPC). Under H1 getent shows the new IP within about 2 s of Ready while
catch-up lags; under H2 getent itself lags and catch-up follows its first
correct answer within about 1 s. The gRPC trace on the replicas (cares_resolver,
client_channel, subchannel, pick_first) shows which addresses the leader's
channel resolved and tried, and when.

## Predicted numbers

New per-cycle metric `caught_up_after_ready_s`: from the replacement pod turning
Ready until it names a leader and its commit_index reaches the leader's
commit_index sampled at Ready (polled every 0.25 s, bound 90 s).

- Baseline (no fix), two runs of at least 10 cycles: median between 5 and 25 s,
  max at most 35 s, wide spread inside each run (the phase of the 30 s window or
  the backoff schedule). The two runs' medians within 8 s of each other; that
  difference is the noise floor.
- With the fix the evidence points to (if H1 with the 30 s rate limit: the
  channel argument at 1 s on the peer channels, plus the 1 s connect timeout if
  the trace shows connects to the dead IP hanging): median under 2 s, max under
  5 s, in both runs.

What refutes H1: getent showing the new IP late (then H2), or the leader's
channel resolving the new IP early and still not connecting (then neither: look
at the connect timeout, or at Raft itself, for example how the leader probes a
follower whose log is empty). What refutes the fix: catch-up median not below
the baseline's by more than the noise floor; I report that as a negative result.

## The long client silences

No hypothesis I can defend: this part of the run is exploratory. The client will
record every failed or retried call with its time, the replica it targeted and
the error, so a long silence can be read afterwards. The only guess I would put
weight on: a replica that came back carries channels that point the others'
traffic at it in some stale way (its peers' channels to it, or its own view of
who leads), so an election after its death takes longer. If the cycles with a
previously replaced victim again show silences above 1 s and the others below
200 ms, that pattern holds; if not, it was chance at n = 5.

## Addendum after the baseline, before any run of the fix (2026-12-08)

Baseline: kind run 48090891297 (commit cac8bbd, two runners, 10 cycles each,
`bench/results/zoneloss-kind-48090891297-r0.json` and `-r1.json`).

- caught_up_after_ready_s: median 0.524 s (r0) and 2.26 s (r1), max 8.526 and
  8.492 s. My prediction (median 5 to 25 s) was too high: about half the cycles
  catch up within 0.6 s. Noise floor between the two runs' medians: 1.74 s.
- H2 (CoreDNS) is refuted: in all 20 cycles getent on a survivor returned the
  new IP about 0.5 s before the pod was Ready, and never the old IP.
- H1 holds, with both parts visible in the leader's trace (r0 cycle 1): right
  after the delete the channel re-resolved the victim's name and got the OLD IP
  (the pod was still terminating); a connect to it ran 20.0 s and failed; the next
  resolution came 30.0 s after the first, returned the new IP, and the replica
  named a leader 8.24 s after Ready. In every slow cycle the replica's first
  answer comes within 0.3 s of Ready but it names a leader only at the
  catch-up time: the leader sends it nothing, the log copy itself is fast.
- The long client silences have the same cause on a different channel: a
  survivor whose channel to the other survivor still held that peer's IP from
  before an earlier replacement (followers do not talk to each other, so nothing
  had failed). In r0 cycle 3 the silence (10.2 s) ended 24 ms after that channel
  re-resolved. 8 of the 9 silences over 400 ms show such a re-resolution in the
  election window; no cycle with a never-replaced victim was over 131 ms.

Fix: 1 s minimum connect timeout and 1 s between re-resolutions on the peer
channels (commit be0a84a). Predicted for the two fix runs:

- caught_up_after_ready_s median at most 0.6 s in both runs.
- Max: here I am less sure. While the pod is Pending its name has no address,
  and a failed resolution is retried on the resolver's own backoff (1 s x1.6,
  not a channel argument in 1.51 as far as I know). If that backoff is what the
  channel waits on at Ready, single cycles can still take 3 to 6 s. So: max at
  most 6 s, and if any cycle is above 2 s I will look for that backoff in the
  trace before calling the fix complete.
- Client silences: none above 3 s; the cycles with a previously replaced victim
  no longer stand out from the others by more than the noise.

Refuted if: either run's catch-up median is above 1.5 s, or a silence above 3 s
comes with a stale-address connect in the trace.

## Addendum 2: the verifier's hypothesis and the settle question (2026-12-08, before the runs it predicts)

Written after the first fix runs were queued (run on commit 91bcd49, 5 s settle,
the harness without the Info watch) and before any run of the harness that adds
the 50 ms Info watch, the delete stamp after kubectl returns, and the 40 s settle.

Second hypothesis (from the PR 52 verifier, inferred and untested there): a
peer's channel to a replaced pod takes a variable few seconds to reach the new
IP, and an election needs both directions because Raft replies are separate Step
calls on the replier's own channel. This is the same cause as H1 above, with
one addition I had not stated: the reply direction. The baseline trace already
fits it (r0 cycle 3: the stale channel was the would-be leader's channel to the
other survivor, and the silence ended 24 ms after it re-resolved). What would
separate "one direction" from "both directions": in the 50 ms Info watch, a
survivor that reports itself leader in the new term while the other survivor
still names the old leader means votes came back (one direction worked) and
appends did not reach; both survivors naming the new leader at about the same
sample means the election and the first append went through together. Per-peer
send failures are not exposed by Info (only a total in the server, not served);
the per-peer gRPC trace in the artifact stands in for them.

The settle question (PR 52 review): at 5 s settle each later cycle deleted the
leader 5.6 to 5.9 s after the previous replacement was Ready. My reading is that
settle time is not what matters: a follower's channel to the other follower is
idle, so nothing fails on it and nothing re-resolves it however long it waits
(with the 30 s limit, only a failure triggers re-resolution). Predicted:

- Baseline code, 40 s settle: long silences (above 1 s) still appear in cycles
  whose survivors include a pod replaced earlier, at about the same rate as at
  5 s settle (5 of 20 cycles there; with 10 cycles, 1 to 5). Catch-up after Ready
  no shorter than at 5 s settle, up to about 8.5 s.
- Fix, 40 s settle: no silence above 3 s, catch-up median at most 0.6 s, the
  same as the fix at 5 s settle.
- Election timing from the watch (new field, counted from after kubectl delete
  returns): with the fix, a leader in the new term within 1 s of the delete in
  every cycle, both survivors naming it within 1.5 s.

Refuted if the baseline at 40 s settle shows no silence above 1 s in 10 cycles
(then the 5 s spacing mattered and my idle-channel reading is wrong or
incomplete), or the fix at either settle shows a silence above 3 s.
