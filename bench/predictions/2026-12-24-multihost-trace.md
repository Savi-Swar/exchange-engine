# Prediction: the cross-host cell with exact quantiles and a concurrent tunnel probe (2026-12-24)

Written and pushed before any timed run of this design. The outcome goes below, never
above. Pushed text is frozen; corrections go in dated addenda.

## Why

The README target: across two hosts, RTT p99 within 5 ms of the tunnel's own p99. On
2026-12-17 (run 50137987544, `bench/predictions/2026-12-17-multihost-cell.md`, 3 shards
on an EPYC 7763 runner, loadgen on an EPYC 9V74 runner, binary over WireGuard,
150,000/s) it was not met: 3.28 to 12.63 ms above the tunnel's p99 in the 6 remote rows,
as lower bounds.

What that run says, read from its committed result:

- **Resolution explains at most 2.10 ms a row, not the miss.**
  - loadgen's histogram (`src/exchange/histogram.h`, 16 buckets per power of two, a
    quantile reported as its bucket's lower bound) is 2.097 ms wide between 33.6 and
    67.1 ms.
  - The six rows lie in [3.40, 5.50], [3.28, 5.38], [3.53, 5.63], [12.63, 14.73],
    [7.42, 9.52] and [7.11, 9.21] ms.
  - Three are over 5 ms however fine the buckets. The old run kept no per-order data, so
    no finer reading of it is possible. This run is a new measurement on a new pair of
    runners, not a correction of the old one.
- **The tunnel's reference was taken separately, on an idle tunnel, and is the maximum of
  100 samples.**
  - Before and after each remote row: 100 closed-loop 48-byte TCP ping-pongs.
    `multihost_cell.pingpong` takes q[int(0.99 x 100)], which is the largest of 100.
  - The claim used the larger of before and after.
  - Over the run's 12 readings it ranged 37.42 to 42.74 ms, so the reference moves about
    5 ms. The three undecided rows are the three whose reference caught a spike.
- **A start transient sits inside the measured window.**
  - In all 6 remote rows the sender fell 594 to 605 ms behind schedule at some point, and
    response p99 read 452.98 ms. So at least 1% of measured orders went out at least
    ~415 ms late.
  - The warmup (30,000 answers, 1,250 per connection) covers only about the first 0.2 s.
  - While the sender is behind, an order's RTT includes its wait in the socket's send
    buffer: loadgen stamps it just before send().
  - Hypothesis, not shown: the p99 tail is the connections' first ~2 s (TCP's window
    opening over a 37 ms path, 24 connections of small TCP_NODELAY packets), not the
    steady state.

## What changes

Nothing in the venue or loadgen. The harness (`scripts/multihost_cell.py`,
`scripts/multihost_probe.py`, `.github/workflows/multihost.yml`) changes as follows.

- **Exact quantiles.**
  - Remote loadgen runs pass `--trace`: one record per answered order, with its send
    stamp and answer time on steady_clock.
  - The client runner reduces the trace to exact nearest-rank quantiles (the rank rule
    of `nearest_rank` in histogram.h) and deletes it. Only aggregates leave the runner.
  - The reduction covers:
    - every measured order (sequence at or above the warmup per connection, as loadgen
      counts);
    - orders sent from 2 s after the run's first send (`steady`);
    - orders sent before that (`first`);
    - each second of the run.
  - It checks that its measured count equals loadgen's histogram count. It also records
    whether each exact quantile falls in the histogram's bucket.
- **RTT is defined as the code has it**, unchanged: from the stamp taken just before a
  request's send() to its answer. Response time, from the intended send, is recorded but
  not scored.
- **A concurrent tunnel probe.**
  - 48-byte messages carrying (sequence, send time) at 1,000 per second, open loop, on
    their own TCP connection to the shard runner's echo server.
  - Send times are on CLOCK_MONOTONIC, the clock loadgen's trace uses, so windows are
    cut by the trace's send times:
    - the run, from its first to its last send;
    - steady, from 2 s on;
    - first, before 2 s.
  - The probe starts 1 s before loadgen, so its own connection's opening window has
    passed.
- **Idle probes.** The same probe for 3 s before and after each remote row, on an idle
  tunnel, after 0.5 s to settle.
- **The 2026-12-17 reference stays exactly as it was:** 100 closed-loop ping-pongs before
  and after each row, p99 = the largest of 100, the larger of before and after.
- **Remote rows only:** 3 blocks of engine and echo (engine first in blocks 0 and 2, echo
  first in block 1). The local rows of 12-17 are not repeated.
- **The punch (2026-12-24).** The probe dispatch on main (run 51635944005) drew an AWS
  runner behind an endpoint-dependent NAT next to an Azure runner with an
  endpoint-independent one. The old punch needs both endpoint-independent, so no tunnel
  came up. Now (`multihost_probe.plan`):
  - **Both endpoint-independent:** as before.
  - **Only one:** the endpoint-dependent side aims at the other's mapped port. The other
    side aims at its public IP, answers whatever address the pings come from, and gives
    WireGuard that address, or no endpoint so WireGuard learns it from the first
    handshake (roaming).
  - **Neither:** no tunnel.
  - Every result records the NAT pair drawn: each side's mapping type and cloud, plus
    the plan used.
- **Cloud and region** per runner from the instance metadata service (Azure, then AWS).
  An AWS and Azure pair is still two hosts in different regions; the result names the
  clouds.

## Run and the stopping rule

- **Dispatch:** `gh workflow run multihost.yml --ref <ref>` at the commit the verifier
  cleared, which holds this file unchanged. Both jobs run with `CELL_FLAGS` (`--rows
  remote --trace --probe-hz 1000 --idle-probe-s 3 --steady-from-s 2`).
- **Load:** the 12-17 input: `gen-flow -n 2000000 -k 24 -s 1`, 150,000/s, warmup 30,000,
  binary shared client, 3 shards with 24 symbols.
- **A run whose tunnel never comes up** writes `tunnel_error` and no rows. It is not
  scored and is not a result. Its NAT pair is recorded as data.
- **Redispatches:** at most 3 after the first dispatch, so at most 4 attempts. Only a
  tunnel failure allows one.
  - The first attempt whose tunnel comes up is the scored run, whatever its figures. A
    run that measured but failed for another reason is scored as it is.
  - If no attempt brings the tunnel up, the outcome is "not measured: rig unavailable",
    with every attempt's NAT pair.
- **One dispatch in flight at a time.**

## Claims

Scored by `scripts/multihost_trace_score.py build|check` on the client job's result,
pushed with this file. Claims 2 to 5 need claim 1. A figure a row did not record makes
its claim false.

1. **Sound:**
   - all 6 remote rows (3 blocks x engine and echo);
   - in every row: rc 0, 0 errors, at least 99% of 150,000/s;
   - every engine row's 3 shard logs replay identically;
   - the trace's measured count equals loadgen's;
   - the concurrent probe covers the run, and every probe sent came back;
   - both 100-ping references present.
2. **B1 (PRIMARY: the original definition made exact).** In every row, the exact RTT p99
   minus the idle100 p99 (the 2026-12-17 reference, unchanged) is at most 5 ms. This is
   the only claim that can say the README target is met, and then for this pair of
   runners, named.
3. **B2 (a different reference).** In every row, the exact RTT p99 minus the concurrent
   probe's p99 over the run is at most 5 ms. Labelled as a different reference, never as
   the original target met.
4. **B3 (a different window).** In every row, the steady RTT p99 (orders sent from 2 s
   on) minus the concurrent probe's steady p99 is at most 5 ms. Labelled as a different
   window, never as the original target met.
5. **Diagnostic.** In every row, the first-2 s excess (first RTT p99 minus the probe's
   first p99) is at least 3 x max(the steady excess of claim 4, 0.5 ms). The 0.5 ms floor
   keeps a near-zero steady excess from making any first excess pass.

How sure:

- Claim 1: about 85% for a run whose tunnel comes up.
- Claim 2: **about 30%.** The transient is inside the window, and the reference is the
  maximum of 100 idle samples.
- Claim 3: about 40%.
- Claim 4: about 65%. On 12-17 the mean RTT minus the tunnel's p50 was 0.92 to 1.21 ms.
- Claim 5: about 50%.
- A tunnel within 4 attempts: about 80%. One draw of two runners so far had an
  endpoint-dependent NAT, and whether the fallback works on Azure's NAT is not yet known.

## What would mean what

- **Claim 2 holds:** the README's cross-host row gets the new run beside the old one: the
  target is met on this pair, named (clouds, regions, CPU models). The 12-17 row stays,
  with its lower bounds.
- **Claim 2 fails, claim 4 holds, claim 5 holds:**
  - The original target is not met. The excess sits in the first 2 s, not in the steady
    state.
  - The README says so, with B3 labelled as a different window. It is not a met target.
- **Claim 4 fails:** the venue or client adds more than 5 ms at p99 across hosts even in
  the steady state, against the tunnel measured at the same time. Next comes per-hop
  timing, with its own prediction.
- **Not measured (rig unavailable):** the README row keeps the 12-17 miss, plus a line
  saying the rerun could not get a tunnel within 4 attempts, with the NAT pairs.

## Limits, known before

- **One pair of 4-vCPU runners** in one run. Their regions, clouds and distance are
  whatever GitHub assigns: 12 to 60 ms so far.
- **The network:** WireGuard over the public internet, not a data-centre network. Loss
  on the path reaches the tail of both loadgen and the probe.
- **The probe is Python:** its own scheduling adds to its readings (makes claims 3 to 5
  easier), likely well under 1 ms on an idle 4-vCPU runner. The probe's traffic (about
  1,000 small packets/s) is under 1% of the cell's.
- **No local rows:** this run says nothing about the one-host reference.

## Addendum 2026-12-24: the fallback probe (before any scored run)

Written before the scored dispatch and before the verifier's scorer pass. The text above
is unchanged, and so are the claims, the bounds, the run and the stopping rule (at most 3
redispatches; a run with no tunnel is not scored and is not a result).

**The two probes and the NAT pairs drawn.**
- multihost-probe run 51635944005 (main, dbf67c9, the old punch):
  - one AWS-hosted runner behind an endpoint-dependent NAT (two STUN servers saw two
    ports, 8890 and 60218);
  - one Azure runner behind an endpoint-independent NAT (one port, 61504);
  - no pong either way, so no tunnel.
- multihost-probe run 51647608732 (this branch, 4353db9, the one-sided fallback):
  - side a: AWS us-west-2, endpoint-dependent (54368 and 45046);
  - side b: Azure centralus, endpoint-independent (29696);
  - the plan chose `to-peer` on the AWS side and `learn` on the Azure side;
  - 600 pings each way, 0 received on either side; WireGuard got 0 of 200 pings; TCP
    timed out both ways.
- The 2026-12-17 cell run (50137987544) drew two Azure runners (WestUS3, westus2), both
  endpoint-independent, and its tunnel came up.

**Why the fallback did not open a path.** Azure's NAT also filters by source port: it
passes a packet only from an address and port that its own side has sent to. AWS's NAT
gives each destination a new port (54368 and 45046 here, not sequential), so the port
the AWS side uses toward Azure cannot be known in advance. The Azure side never sends to
that port, and its NAT drops every packet from it. A one-sided punch cannot pair these
two NAT types.

**Tunnel odds, revised.** The text above gave about 80% for a tunnel within 4 attempts.
That is now **about 55%**. The working assumption is that only two Azure runners give a
tunnel (every Azure runner seen so far was endpoint-independent):
- Today's two draws each had one AWS runner out of two, which suggests about half of
  runners are on AWS now.
- That gives about 25% per attempt and 68% over 4.
- Attempts made close together are likely to draw from the same mix, which lowers it
  further.
- Over all three known draws (2 AWS out of 6 runners) the figure would be higher. Today's
  draws are weighted more heavily because the scored dispatch follows them closely.

**A birthday punch was considered and not taken.** It would need one side to spray
about 1,000 UDP packets/s at random ports of a shared cloud NAT address, used by other
tenants. From a hosted runner that reads as a port scan. The coordinator ruled it out,
whatever the odds.

**The fallback code stays, as a path untested in the field.**
- Against the only NAT pair seen it does no harm: it ends where the old code ended,
  with no tunnel, written as `tunnel_error` with the NAT pair. It adds at most about
  70 s (a 10 s punch, then 60 s waiting for a tunnel ping).
- It is unit-tested on loopback (the plan, and learning the peer's real address).
- It can only help if a later draw pairs an endpoint-dependent side with an
  endpoint-independent side that does not filter by port. That has not been seen.

**One harness change since the text above.** The cell now writes *any* failure to bring
the tunnel up as data (`tunnel_error` with the exception's type, the NAT pair, no rows,
exit 0). Before, only the harness's own errors were written; a failing `wg` or `ip`
command would have ended the job with no result file. It is tested.
