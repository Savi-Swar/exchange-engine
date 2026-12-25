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

## Addendum 2026-12-24: after Verifier 2, round 1 (before any scored run)

No claim and no bound changes. One instrument fix (loadgen's end time, below) and the
scorer's checks are written out here.

- **Claim 1 also needs the predicted configuration.**
  - rate 150,000; warmup 30,000; `instrument.steady_from_s` 2.0;
    `instrument.probe_hz` 1000.
  - The input: `flow_2m_24sym.bin`, 96,000,000 bytes, sha256 `93e24780d2e5b16c...` (in
    full in `INPUT_SHA256`). That is `gen-flow -n 2000000 -k 24 -s 1`: the same bytes
    on this Mac and on a hosted ubuntu-latest runner (offload run 51657251044).
  - The client result now records `input_detail` (bytes, sha256). A key that is absent
    counts as different. `config_mismatch` lists each one that differs.
  - The 99% check reads 150,000 from the prediction, not from the file.
- **"Every probe came back"** covers the concurrent probe and both idle probes. Each
  must have sent > 0 and received == sent. Both 100-ping references need n == 100.
- **The stopping rule, in code:** `multihost_trace_score.py outcome build|check
  attempts.json`.
  - Only a client result (`role` client) is scored. The shards job's file is refused,
    and so is a client result with no rows and no `tunnel_error`. "Not measured" comes
    only from a client result that carries `tunnel_error`.
  - Every dispatched multihost.yml run counts as an attempt, whatever ended it.
    - A run that left no client result (an install or build failure, a runner never
      acquired, a cancel) is entered by hand as `no_tunnel_report`, with its run id
      and the reason.
    - A dispatch that never started a run is not an attempt.
    - The cap stays at 4.
  - The client prints `TUNNEL_UP` once the tunnel answers a ping. A client job that
    logged it and left no result file is entered by hand as `tunnel_up_no_result`. It is
    the scored run, with every claim false.
  - The outcome commits every attempt's client result, in dispatch order, with the
    attempts list.
    - The scorer refuses: a list out of order, a repeated run, a result whose `run_id`
      is not its entry's, more than 4 attempts, or any attempt after the scored one.
    - Fewer than 4 attempts with no tunnel reads "incomplete".
- **What would mean what, when claim 1 fails:**
  - Claims 2 to 5 are false by rule and say nothing about the mechanism.
  - The outcome reads "unsound: <the check that failed>", and the README says the rerun
    was unsound, naming the check. It is still the scored run.
- **The 99% rule and the path length**, checked against
  bench/results/multihost-cell-gha-50137987544-20261217.json:
  - loadgen's `achieved_rate` is messages divided by the seconds from the first
    message's due time to the last answer.
  - On 12-17 the six remote rows ended 108.0 to 109.7 ms after the ideal 13.333 s
    (148,776 to 148,795/s, 99.18% to 99.20%). The pings' tunnel p50 was 36.8 to 37.2 ms.
  - 99% allows 13.333 s / 0.99 - 13.333 s = 134.7 ms.
  - The file does not say how the 108 ms splits.
    - If it is one round trip plus a fixed ~71 ms, a tunnel p50 above ~63 ms fails claim
      1 by arithmetic alone.
    - If all of it scales with the round trip (2.9 of them), the line is ~46 ms.
    - The Limits section expects 12 to 60 ms.
  - The rule does not change. Such a run is recorded as "unsound: path too long for the
    99% rule", and it is still the scored run.
- **The trace write sat inside those seconds (fixed).**
  - Found while checking the arithmetic above: loadgen stamped the run's end after
    writing the `--trace` file.
  - For 2,000,000 records, building and writing them took 76.8 to 79.4 ms over 5 reps,
    using a copy of `write_trace` on a hosted ubuntu-latest runner (offload run
    51657712044).
  - On the 12-17 path that makes ~185 ms, past 134.7 ms. Every row would have read
    about 98.6% and failed claim 1 from the instrument alone.
  - loadgen now stamps the end at the last answer, before the trace write and the
    progress-thread join. That is what its JSON's own comment already said ("the last
    answer"). The 12-17 run had no trace, so its figures do not move.
  - Claim 1 odds go from about 85% to about 75%, for the path-length line above. The
    other odds stand.
- **Correction to "Why":** "The three undecided rows are the three whose reference
  caught a spike" holds for two of the three.
  - The undecided rows' references: 42.735 (block 0 engine), 38.665 (block 0 echo) and
    40.507 ms (block 1 engine).
  - The decided rows' references: 39.794, 38.714 and 39.026 ms.
  - Block 0 echo's 38.665 ms is the lowest of all six.
- **Tests and mutants:**
  - A test now pins the 12-17 reference as `q[int(0.99 x 100)]`, the largest of 100.
  - `client_role` runs with the network and loadgen faked: window bounds, the 2 s cut,
    `covers_run` at both ends, and probe samples keyed by send time.
  - Of Verifier 2's 126 hand mutants, 123 are killed. The other 3 sit on lines this
    round rewrote, and their equivalents are among 36 new mutants on the new lines,
    all killed.

## Addendum 2026-12-24: after Verifier 3, round 2 (before any scored run)

Text only. No code, scorer, test or workflow changes. The text above stays as pushed at
196cbf2cae6dc9168e5f509cb0f1b44854967e99. Claims 2 to 5, their bounds and the scoring are
unchanged.

### The start transient scales with the pair's distance

- **The mechanism.**
  - loadgen sets `start = now + 300 ms` (loadgen_main.cpp line 1118).
  - The binary shared client then opens its 24 connections one after another, each with
    a blocking `connect()` of one round trip (lines 1142 to 1150).
  - So the first send comes about 24 x RTT - 300 ms after `start`. The messages due in
    that gap go out in one burst as soon as the last connect returns.
- **The formula:** backlog = max(0, 24 x tunnel p50 - 300 ms) of schedule, at
  150,000/s.
  - None under 12.5 ms of tunnel p50.
  - At 37 ms it is 588 ms, about 88,000 messages.
  - At 60 ms it is 1.14 s, about 171,000 messages.
- **The 12-17 check.** In the six remote rows of
  bench/results/multihost-cell-gha-50137987544-20261217.json, 24 x the row's tunnel p50
  (the larger of before and after) - 300 ms = 584.4 to 592.2 ms.
  - The rows' `max_behind_schedule_ns` read 594.4 to 604.8 ms, 10.0 to 14.9 ms above it
    in every row.
  - The largest is in the row with the largest p50 (block 2 echo, 37.176 ms).
  - On Verifier 3's loopback dry run (no path), the first-2 s p99 is within 0.22 ms of
    the steady p99 in every row.
- **What it means for claim 5, and through it claim 2.** The first-2 s excess scales with
  the pair's distance through this term, not only with the venue. Whatever claim 5
  reads, the outcome does not attribute the first-2 s excess to the venue alone. A
  short pair can pass claim 2 and fail claim 5 with the venue unchanged. Outcome wording,
  written now:
  - **Claim 5 true:** "The first 2 s carried at least 3 times the steady excess in every
    row. Part of that is the client's own start: loadgen opens its 24 connections one
    after another, so on this pair (tunnel p50 X ms) it began sending 24 x X - 300 = Y
    ms behind schedule and sent that backlog at once. The excess grows with the pair's
    distance and is not the venue's alone."
  - **Claim 5 false:** "The first 2 s did not carry 3 times the steady excess in <rows>.
    The client's start backlog on this pair was Y ms (24 x X - 300; none under 12.5 ms
    of tunnel p50), so the first-2 s figure mixes the client's start with the venue's.
    It does not show what the venue's start costs alone."
- **Does the burst fall inside the excluded first 2 s?**
  - The steady quantiles take measured orders sent at or after t0 + 2 s. t0 is the first
    send stamp of the run, so it comes after the connects, not at `start`.
  - Every message of the backlog was due before t0, so it is stamped no later than
    t0 + `max_behind_schedule`.
  - The burst therefore falls wholly inside the first 2 s by send stamp whenever
    `max_behind_schedule` is under 2 s. That holds at 37 ms (about 0.60 s, as on 12-17)
    and at 60 ms (about 1.15 s, with the 10 to 15 ms seen on 12-17 added).
  - Of each connection's backlog, the first 1,250 messages are loadgen's warmup and are
    in no quantile. The rest (about 58,000 messages at 37 ms) are in the first-2 s
    quantiles and in the whole-run p99 of claims 2 and 3.
  - **Limit:** above a tunnel p50 of about 95 ms ((2 s + 300 ms - 15 ms) / 24), part of
    the backlog is stamped inside the steady window. Such a pair would already fail
    claim 1 by the 99% line below. The outcome states each row's
    `max_behind_schedule_ns` against 2 s.
  - **Limit:** a send stamp is taken before `send()`. Bytes queued in the kernel behind
    the burst may still be on the wire after the last stamp. The per-second RTT series
    in the result shows when the excess ends, and the outcome quotes its first 4 seconds.
- **The harness is not changed for this run.** Connecting before stamping `start` is a
  follow-up, not taken here, so the run stays comparable with 12-17.

### The 99% arithmetic, corrected

- **The fixed part is 71.3 ms.** loadgen paces each connection at 150,000 / 24 =
  6,250/s.
  - The largest of the 24 symbols in the predicted input has 83,780 messages. This is
    my count on a file generated with `gen-flow -n 2000000 -k 24 -s 1`, sha256
    93e24780...145e6, matching Verifier 3's.
  - Its last message (index 83,779) is due at 13.40464 s, 71.3 ms after
    2,000,000 / 150,000 s.
- **12-17 agrees.** 71.3 ms + tunnel p50 (36.84 to 37.18 ms) = 108.1 to 108.5 ms. The file
  reads 107.98 to 109.68 ms.
- **Corrected line.** 99% allows 134.68 ms, so the last answer's round trip may be up to
  about 63.4 ms. A run can read at most about 99.47% of the rate.
  - The "all of it scales, about 46 ms" branch of the addendum above does not apply.
  - The "path too long for the 99% rule" recording stands at about 63 ms.
- **Claim 1 odds** go from about 75% back to about 80%. The 46 ms branch is gone, and the
  pairs seen so far ran 12 to 60 ms. The other odds stand.

### Run rule: every attempt is a fresh dispatch

- Never `gh run rerun` a multihost run. A rerun keeps its run id, and the result does
  not record the run attempt, so `outcome` could not count it.
- Every attempt is a new `gh workflow run multihost.yml` at the cleared commit. Every
  listed run must read `run_attempt` 1.

## Outcome 2026-12-25: run 51688010696

Appended after the run. The text above stays as pushed at
cab892febd199fd51f6884e8b0e8ad385e8fe31f, the commit the run used.

**Verdict, as scored: claim 1 met; claims 2, 3, 4 and 5 not met. The row stays "not
met".** The frozen "claim 4 fails" branch applies. It reads: "the venue or client adds
more than 5 ms at p99 across hosts even in the steady state, against the tunnel measured
at the same time. Next comes per-hop timing, with its own prediction."

### The attempts

- One dispatch: run 51688010696 at cab892f, run_attempt 1, created 2026-12-24 23:40:58Z.
  It is the only multihost.yml run after 50137987544.
- The tunnel came up on the first attempt, so it is the scored run. The stopping rule
  ends there.
- `bench/results/multihost-trace-attempts-20261224.json` holds the one entry and
  `outcome` ("scored").
- The client result, `bench/results/multihost-trace-gha-51688010696-20261224.json`, is
  aggregates only. It records `commit` cab892f, `config_mismatch` [], and `scored` as
  `build` wrote it. `check` matches.

### The pair (not 12-17's pair)

- Client: Azure westus2, AMD EPYC 9V74, 4 vCPU. Shards: Azure southcentralus, Intel Xeon
  Platinum 8573C, 4 vCPU. Both NATs endpoint-independent.
- Tunnel ping-pong p50 53.62 to 53.70 ms in the rows (55.75 ms in the punch), against
  36.84 to 37.18 ms on 12-17's pair.
- The two runs are different pairs, so their p99s are not one comparison.

### Recorded figures (as recorded)

| row | B1 idle100 | B2 concurrent | B3 steady | first 2 s |
|---|---:|---:|---:|---:|
| block 0 engine | 13.41 | 12.51 | 1.10 | 34.52 |
| block 0 echo | 29.80 | 25.22 | 0.93 | 46.90 |
| block 1 echo | 26.91 | 21.45 | -0.19 | 30.26 |
| block 1 engine | 25.14 | 23.88 | 0.68 | 37.62 |
| block 2 engine | 31.37 | 28.46 | 2.09 | 35.66 |
| block 2 echo | 28.70 | 21.81 | 11.90 | 25.29 |

Added ms over each claim's reference; the claims bound B1, B2 and B3 at 5 ms.

- **Claim 1:** 148,596 to 148,612 orders/s against the 148,500 floor (99.06% to 99.07%).
  0 errors; every engine row's shard logs replayed identically.
  - Every probe came back: concurrent 14,961 to 14,972 per row, idle 3,502 of 3,502.
  - Both 100-ping references present; histogram buckets agree with the exact
    quantiles.
- **RTT:** p99 70.10 to 86.54 ms; steady p99 58.43 to 76.36 ms; idle100 p99 54.65 to
  56.81 ms; concurrent probe p99 57.59 to 63.70 ms.
- **Claim 4, arithmetic:** the fail rests on one row of six, block 2 echo at 11.90 ms.
  The other five steady excesses are -0.19 to 2.09 ms.
- **Claim 5: not met, and not by the floor.**
  - Block 2 echo's first-2 s excess, 25.29 ms, is under 3 x 11.90 = 35.69 ms.
  - The other five rows read 17.1 to 60.5 times their steady excess. Block 1 echo is read
    against the 0.5 ms floor, since its steady excess is -0.19.

### Isolated seconds in the steady window (a reading, not separated by the scorer)

- **Per-second RTT p99 over 70 ms, from 2 s on** (by send time from the run's first
  send):
  - block 0 echo: s9 72.9 ms, s12 93.2 ms (s12 is the last, partial second: 52,036
    orders);
  - block 1 echo: s11 105.2;
  - block 2 engine: s7 106.5, s9 71.4;
  - block 2 echo: s2 72.0, s3 99.9, s7 108.1.
  - Blocks 0 and 1 engine have none; their steady seconds peak at 60.7 and 62.3.
- **What the probe can see.**
  - The concurrent probe samples at 1,000/s, about 10,400 samples in the steady window.
    Its steady p99 moves only if more than about 104 of them are high, that is about
    104 ms of raised latency at one sample per ms.
  - One second of orders (about 150,000) moves its p99 if more than about 1,500 orders,
    about 10 ms of sends, are raised.
  - So an event of 10 to 100 ms can move an order second's p99 and still sit below the
    probe's p99. It can show only in the probe's p99.9 and max.
  - The probe's steady p99.9 and max:
    - block 1 echo: 105.3 and 115.6 ms;
    - block 2 echo: 106.9 and 111.8 ms;
    - block 0 echo: max 63.2 ms;
    - block 2 engine: max 66.6 ms.
  - So the probe caught a spike in two of the four rows with one, and not in the other
    two.
- **Cause not established.** Per-hop timing is the follow-up. It comes next, under a
  fresh prediction.

### The start backlog (per the addendum above)

- max_behind_schedule read 1,006.2 to 1,016.5 ms, all under 2 s. The formula gives
  24 x 53.67 - 300 = 988 ms, so the reading is 18 to 29 ms above it (12-17: 10 to 15 ms).
- The backlog falls wholly inside the first 2 s by send stamp. B1 and B2, which include
  the first 2 s, carry the client's own start backlog on this pair.
- The first-2 s excess is not attributed to the venue alone. Per-second p99 in second 0
  was 88.1 to 99.0 ms in every row.
- Connecting all 24 before stamping the start comes next, under a fresh prediction.

### The 99% line, confirmed on a second pair

- The rows ended 124.6 to 126.0 ms after 13.333 s (`seconds` 13.4580 to 13.4593). The
  addendum's fixed 71.3 ms plus the tunnel p50 (53.7 ms) gives 125.0 ms.
- That is about 9 ms under the 134.68 ms that 99% allows.

### Odds against results

| claim | stated odds | result |
|---|---|---|
| 1 | about 85%, then 75%, then 80% | met |
| 2 | about 30% | not met |
| 3 | about 40% | not met |
| 4 | about 65% | not met |
| 5 | about 50% | not met |
| tunnel within 4 attempts | about 80%, revised to about 55% | up on the first |

### Limits

- One pair of runners, one run; the public internet between two Azure regions.
- The pair differs from 12-17's (53.7 ms against 37 ms), so this run does not tell
  whether the old miss would recur on the old pair.
- Claims 2 and 3 include the client's start backlog. The steady seconds' spikes are not
  separated into path, runner or venue.

## Correction 2026-12-25: after Verifier 3's outcome review

The verdict is unchanged: the frozen scorer scores the run as it is, and claims 2 to 5
are not met. Four statements in the outcome above are corrected here; the text above
stays as pushed.

### 1. The start backlog was not sent wholly inside the first 2 s in two rows

- **Seconds 0 to 3 of every row** (the first 4 seconds the addendum's limit promised;
  the outcome quoted second 0 only). Each cell is measured orders sent in that second /
  RTT p99 in ms, by send time from the run's first send (t0). The last column is the
  orders still due and unsent at t0 + 2 s: messages due by then on loadgen's schedule
  (24 connections at 6,250/s each from `start`, read from `start_steady_ns`) minus the
  warmup plus the orders sent in seconds 0 and 1.

| row | s0 | s1 | s2 | s3 | behind at t0 + 2 s |
|---|---|---|---|---|---|
| block 0 engine | 192,725 / 94.8 | 225,894 / 57.8 | 150,212 / 57.8 | 149,580 / 57.2 | 301 |
| block 0 echo | 205,143 / 88.1 | 213,705 / 117.4 | 148,658 / 62.1 | 151,630 / 59.2 | 288 |
| block 1 echo | 190,346 / 94.5 | 219,252 / 62.2 | 158,218 / 58.6 | 151,145 / 58.5 | 9,826 |
| block 1 engine | 229,566 / 99.0 | 189,314 / 65.1 | 150,003 / 56.8 | 149,940 / 57.3 | 88 |
| block 2 engine | 234,939 / 96.4 | 184,152 / 57.6 | 149,625 / 60.2 | 150,474 / 56.6 | 213 |
| block 2 echo | 185,543 / 89.7 | 178,054 / 64.5 | 205,098 / 72.0 | 150,748 / 99.9 | 56,547 |

- **Block 2 echo** sent 205,098 orders in second 2, about 55,000 over the offered
  150,000/s, and was about 56,500 orders (about 0.38 s of the schedule) behind at
  t0 + 2 s. **Block 1 echo** was about 9,800 behind and sent 158,218 in second 2. The
  other four rows were within about 300 orders of the schedule at t0 + 2 s.
- So block 2 echo's steady window holds the end of its catch-up, and its second 2
  (p99 72.0 ms) is a catch-up second, not an isolated second of unknown cause.
- **The pre-run inference was wrong (addendum after Verifier 3, round 2, line 360).** It
  argued that the burst falls inside the first 2 s whenever `max_behind_schedule` is
  under 2 s. That bounds the send stamps of the messages due before t0 (each is sent
  by t0 + `max_behind_schedule`). It does not bound the catch-up: the messages due
  after t0 are late too, and each is sent by its due time plus `max_behind_schedule`,
  so the catch-up can run past t0 + 2 s while every lateness stays under 2 s. Block 2
  echo's did.
- **What changes in the reading:**
  - The row claim 4 fails on, block 2 echo, is the row still catching up at 2 s. The
    limit "claims 2 and 3 include the client's start backlog" also covers claim 4 in
    block 2 echo, and slightly in block 1 echo.
  - The aggregates cannot say what block 2 echo's steady excess would be without
    second 2. No estimate is made, and nothing here says claim 4 would have held.
  - **Isolated seconds, corrected:** without block 2 echo's second 2, seven steady
    seconds read a p99 over 70 ms, in four rows, 71.4 to 108.1 ms:
    - block 0 echo: s9 72.9, s12 93.2 (the last, partial second);
    - block 1 echo: s11 105.2;
    - block 2 engine: s7 106.5, s9 71.4;
    - block 2 echo: s3 99.9, s7 108.1. Both were sent at the rate (150,748 and 151,218
      orders). s3 directly follows the catch-up second; the aggregates do not separate
      a drain of bytes queued in the kernel from an unrelated spike.
    Their cause is not established.
- **Where the wrong sentence stood:** the outcome's "The start backlog" section
  ("falls wholly inside the first 2 s by send stamp"); the README row and paragraph and
  the PR description, which are corrected in place.

### 2. Claim 5's ratios, from unrounded values

The other five rows read 17.0 to 60.5 times their steady excess, not 17.1 to 60.5:
block 2 engine is 35.662731 / 2.091682 = 17.0498.

### 3. The 99% line's `seconds`

`seconds` read 13.4579 to 13.4593, not 13.4580 to 13.4593 (block 0 engine: 13.4579).
