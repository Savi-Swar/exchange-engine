# Prediction: the cross-host cell with every connection opened before the start stamp (2026-12-25)

Written and pushed before any cross-host run of this harness. The outcome goes below,
never above. Pushed text is frozen; corrections go in dated addenda.

## Why

The README target: across two hosts, RTT p99 within 5 ms of the tunnel's own p99. It
was not met on 2026-12-17 (run 50137987544, lower bounds) or on 2026-12-24 (run
51688010696, `bench/predictions/2026-12-24-multihost-trace.md`, exact quantiles: RTT
p99 13.4 to 31.4 ms over the tunnel's in 6 of 6 rows).

The 2026-12-24 outcome and its correction found the main cause in the client, not the
venue or the network:

- loadgen stamped `start = now + 300 ms` and then opened its 24 connections one after
  another, each a blocking `connect()` of one round trip. Every row therefore began
  about 24 x RTT - 300 ms behind schedule (988 ms predicted at the 53.7 ms tunnel p50;
  max_behind_schedule 1,006 to 1,017 ms recorded), and the orders due in that gap went
  out in one burst. Their wait in the socket counts in RTT, which is stamped just before
  send().
- On 12-17 (a shorter path) the same mechanism gave 594 to 605 ms. So on both pairs,
  max_behind exceeded the formula by 10 to 29 ms: the sender's own lag.
- After the first 2 s, five of the six 12-24 rows were within 2.09 ms of the concurrent
  probe. The sixth (block 2 echo, 11.90 ms over) was still sending the backlog after
  2 s.

PR 194 (merged before this file) changes loadgen: the binary shared and tick clients
open every connection before the start is stamped, and the JSON records `connect_ns`.
It is the default; it is a harness fix, since a real client connects before it trades.
This prediction is the third configuration of the cross-host cell: 12-17 (the old
loadgen, no trace), 12-24 (the old loadgen, trace and probe), and this one (the
connect-first loadgen, trace and probe, plus diagnostic rows). The two old misses stay
as they are, and no figure here is set beside theirs as one comparison.

## What changes

- **loadgen** (PR 194): connect first, then `start = now + 300 ms`. Over loopback the
  connects take about a millisecond, so single-host binary figures change by that
  much; their committed results stay as recorded at their commits.
- **The harness** (`scripts/multihost_cell.py`, `.github/workflows/multihost.yml`):
  - **The steady-window rule** (`--steady-late-ms 50`). Verifier 3 asked for a rule
    covering a row still behind schedule when its steady window would open. The steady
    window now opens at the first whole second k >= 2 after the row's first send such
    that every order sent in second k - 1 went out at most 50 ms after its intended
    time.
    - The intended time is loadgen's own: message i of a connection is due at start +
      i / (rate / workers), from the run's `start_steady_ns` and `workers`, as
      `send_one` computes it.
    - A row with no such second has no steady window, and claim 4 is false for it.
    - The trace reduction also records each second's sends (warmup included) with the
      largest lateness among them, and measured RTT per Unix second.
  - **Diagnostic rows** (`--diag-blocks 2`). After the 6 scored rows come 2 blocks of
    engine and echo (engine first in block 0, echo first in block 1). They differ from
    the scored rows in two ways:
    - the shards run with `--order-trace` (off by default), reduced on the shard
      runner by `scripts/serve_trace_summary.py` to per-second residence (recv
      returned to send returned, weighted by requests). The record read is main's
      `Batch` (PR 186, kind 6; PR 194 dropped its own Serve record for it): recv
      returned and send returned are its `t[1]` and `t[3]`, its requests are `idx`.
      On main the flag also takes the traced apply path (an `__fpending` check per log
      write on glibc) and writes LogWrite and LogFlush records, which the reduction
      counts but does not read. That work sits between the two stamps on engine rows,
      so it is inside the residence measured;
    - `scripts/path_sampler.py` runs beside the shards and beside loadgen: TCP
      counters, `ss` over the cell's sockets and the WireGuard interface's errors, at
      10 Hz, kept as per-second counts. `ss` prints both ends' addresses, so its lines
      are parsed on the runner and never written or logged.
    Only per-second aggregates leave either runner: no address, port or per-order
    record goes into any artifact or log.
  - **The clocks.** The runners' wall clocks are not synchronised. Before the first
    row and after the last, the client asks the shard runner for its time 5 times over
    the control channel (inside the tunnel) and keeps the exchange with the shortest
    round trip: offset = shard time minus the midpoint of the client's send and
    receive, with an error of at most half that round trip. The punch exchange would
    also bound the offset; the control channel gives a tighter bound on the same path.
- **What the scored rows run with.** The scored rows run as on 12-24: loadgen `--trace`
  (on in both arms of the cost A/B below), the concurrent probe, the idle probes and the
  100-ping references. They run with neither the shard trace nor the samplers.
  - **The cost of those two was measured once:** the single-host offload A/B in PR 194
    (run 51697055827, `bench/results/trace-cost-ab-offload-51697055827-20261225.json`),
    on one saturated 4-vCPU host (AMD EPYC 9V74), with trace and samplers together.
    It ran on the pre-merge, Serve-only trace (f09db3a: one Serve record per read and
    nothing else), not on main's `--order-trace`, which does the extra work above. The
    cost of main's trace has not been measured; it can only be larger, which is one
    more reason it stays out of the scored rows.
  - It raised client RTT p99 by 1,158 to 1,224 us against an off-against-off floor of
    20.39 us, over the bound of 20 us. The two parts were not measured separately, so
    neither is in a scored row.
  - The diagnostic rows carry that cost. Their RTT is read only by claim 6, never by
    claims 1 to 5 or a README figure.

## What has been seen before this file

- **The same lane wrote this file, the 2026-12-24 outcome and its correction**, and it
  wrote this file after reading 12-24's per-second series.
- **The 12-17 and 12-24 results**, cross-host with the old loadgen, in full. Their
  figures could have shaped:
  - claim 5's 50 ms bound: 10 to 29 ms over the formula on both pairs;
  - claim 5's send band: in 12-24's seconds 3 to 11, every row sent 146,588 to 154,349
    measured orders a second;
  - claim 6's 10 ms spike threshold: 12-24 had 8 steady seconds with an RTT p99 over
    70 ms in 4 of 6 rows, against probe steady p99s of 57.6 to 64.5 ms;
  - the odds below. Read without the backlog, 12-24's steady RTT p99 minus idle100 was
    1.85, 2.01, 4.46, 5.07, 5.34 and 19.55 ms. The last row still held backlog, and
    three rows are over 5 ms.
- **The single-host cost A/B** (run 51697055827) is the only run of the shard trace
  and the samplers in this harness's configuration. It ran on one host over loopback,
  never across hosts, on the pre-merge Serve-only trace; Batch stamps the same points
  (recv returned, handler returned as "applied", send returned), with the traced apply
  path's work now between them. Its figures could have shaped:
  - claim 6's 1 ms residence bound, set with its residence figures seen: residence p99
    37.3 to 39.0 us, largest per-second p99 65.8 us, handler p99 at most 15.1 us, on a
    saturated single host;
  - the decision that the scored rows run without the shard trace and the samplers
    (its verdict was "over").
  They did not shape claims 1 to 4, whose bounds are 12-24's unchanged, or claim 5's
  bounds, which come from the cross-host runs above. The A/B's own max_behind (1.04 to
  1.77 s) and connect time (0.97 to 1.12 ms) are from a saturated host over loopback,
  and no bound uses them.
- **No cross-host run of the connect-first loadgen or this harness has been made**,
  not even a tunnel test. The workflow's path was exercised only by single-host unit
  tests.

## Run and the stopping rule

- **Dispatch:** `gh workflow run multihost.yml --ref <ref>` at the commit the verifier
  cleared, which holds this file unchanged. Both jobs run with `CELL_FLAGS`:
  `--rows remote --trace --probe-hz 1000 --idle-probe-s 3 --steady-from-s 2
  --steady-late-ms 50 --diag-blocks 2`.
- **Load:** as on 12-24: `gen-flow -n 2000000 -k 24 -s 1` (`flow_2m_24sym.bin`,
  96,000,000 bytes, sha256 `93e24780d2e5b16c...`, in full in `INPUT_SHA256`),
  150,000/s, warmup 30,000 (1,250 per connection), the binary shared client, 3 shards
  with 24 symbols.
- **A run whose tunnel never comes up** writes `tunnel_error` and no rows. It is not
  scored and is not a result. Its NAT pair is recorded as data.
- **Attempts:** at most 4 (the first dispatch and at most 3 redispatches), one in
  flight at a time, each a fresh dispatch, never a rerun.
  - The first attempt whose tunnel comes up is the scored run, whatever its figures,
    and nothing follows it.
  - A run that never logged a tunnel and left no client result is entered by hand
    (`no_tunnel_report`). A client that logged `TUNNEL_UP` and left no result is the
    scored run, with claims 1 to 5 false and claim 6 void (`tunnel_up_no_result`).
  - None tunnel-up in 4 is "not measured: rig unavailable".
  - Applied by `scripts/multihost_connect_score.py outcome build|check
    attempts.json`, with the same refusals as 12-24's scorer: out of order, repeated,
    a result whose `run_id` is not its entry's, more than 4 attempts, or an attempt
    after the scored one.
- **A different pair of runners is drawn every time.** The result names both runners'
  clouds, regions and CPU models, and the NAT pair.

## Claims

Scored by `scripts/multihost_connect_score.py build|check` on the client job's result,
pushed with this file. Claims 2 to 6 need claim 1. A figure a row did not record makes
its claim false. "Every row" in claims 1 to 5 means the 6 scored rows; claim 6 alone
reads the 4 diagnostic rows.

1. **Sound:**
   - the 6 scored remote rows (3 blocks x engine and echo), and no local row;
   - in every row: rc 0, 0 errors, at least 99% of 150,000/s, and all 2,000,000 orders
     sent (loadgen's `messages`), so a dry or partial row is not sound;
   - every engine row's 3 shard logs replay identically;
   - the trace's measured count equals loadgen's;
   - the concurrent probe covers the run, and every probe (concurrent, both idle) came
     back;
   - both 100-ping references present (n = 100);
   - loadgen records `connect_ns` above 0 (the connect-first shared client; other
     clients record 0);
   - the trace records the steady rule's figures with the 50 ms limit;
   - no scored row carries the shard trace or a sampler;
   - the configuration is this file's: rate 150,000, warmup 30,000, rows remote, trace
     on, `steady_from_s` 2.0, `probe_hz` 1000, `steady_late_ms` 50, `diag_blocks` 2,
     and the input's name, size and sha256. Absent counts as different.
2. **B1 (PRIMARY).** In every row, the exact RTT p99 minus the idle100 p99 (100
   closed-loop ping-pongs before and after the row, p99 = the largest of 100, the larger
   of before and after) is at most 5 ms. This is the only claim that can say the README
   target is met, and then for this pair of runners, named.
3. **B2 (a different reference).** In every row, the exact RTT p99 minus the concurrent
   probe's p99 over the run is at most 5 ms. Labelled as a different reference, never
   as the target met.
4. **B3 (a different window).** In every row, the steady RTT p99 minus the concurrent
   probe's p99 over the same window is at most 5 ms. The window opens where the steady
   rule says. Labelled as a different window, never as the target met.
5. **The connect fix works.** In every row:
   - a. loadgen's `max_behind_schedule_ns` is at most 50 ms. Source: 10 to 29 ms over
     the formula on the old harness, on two pairs.
   - b. the first-2 s excess (RTT p99 of measured orders sent before t0 + 2 s, minus the
     concurrent probe's p99 over the same 2 s) is at most 5 ms, with at least 1,900
     probe samples in that window. The probe sends 2,000 there, so its p99 is the 20th
     largest. The orders' p99 there is over about 270,000 measured orders.
   - c. in every whole second from second 0 (from the first send), the orders sent,
     warmup included, number 142,500 to 157,500: 150,000/s +- 5%, where 5% is 50 ms of
     sends. The last, partial second is not judged.
6. **Diagnostic: where a steady spike sits.** Three-valued: held, not held, or void with
   its reason. It can never say the README target is met.
   - **A spike second** is a whole Unix second (client clock) inside a diagnostic row's
     steady window whose order RTT p99 exceeds the concurrent probe's p99 over the same
     second by more than 10 ms. A second where the probe has fewer than 900 samples is
     unresolved: it is listed and is not a spike.
   - **Held:** for every spike second u, the shard's residence p99 is under 1 ms in each
     of the shard-clock seconds u - 1, u and u + 1.
   - **Not held:** a spike second with residence p99 of 1 ms or more in one of those
     seconds, or with one of them missing.
   - **Void, with the reason, never "held":**
     - no spike second was drawn in any diagnostic row: the outcome says "no spike was
       drawn";
     - the diagnostic rows are unsound. Sound means: the 4 rows (blocks 0 and 1, engine
       and echo, remote); rc 0, 0 errors, at least 99% of the rate, all 2,000,000
       orders sent, engine replays identical, the trace count agrees, the probe covers the run and every probe came
       back; residence from 3 shards with 0 dropped records and requests summing to
       2,000,000; the per-Unix-second figures present on both sides. The
       samplers are recorded and read by no claim;
     - the clock offset plus its bound is over 1 s at either reading, or either reading
       is missing;
     - claim 1 is not met.
   - **The clock rule.** A client second [u, u + 1) is the shard's [u + offset, u + 1 +
     offset), which lies inside shard seconds u - 1 to u + 1 whenever the offset is at
     most 1 s. Hence the three-second window and the 1 s void line. The offsets are
     recorded.
   - **Resolution, per side, per second:**
     - the probe's per-second p99 is the 10th largest of about 1,000 samples;
     - the orders' is about the 1,500th largest of about 150,000, about 10 ms of sends;
     - the residence's is the request-weighted 99th percentile of that second's
       requests, again about 10 ms of them.
     So each side sees a rise only if it lasts about 10 ms or more within the second; a
     shorter spike moves none of them.
   - **What it can and cannot say.** The probe shares the tunnel with the orders, so a
     rise in the orders that the probe does not share points away from the tunnel, to
     one of:
     - the shard process (residence);
     - the client (loadgen's sender and reader on 4 vCPUs);
     - either kernel's handling of the 24 connections.
     Held puts a spike outside the shard's process, without saying which of the other
     two. Not held puts the shard process in the window, without proving it caused the
     spike. On engine rows the residence includes the trace's own work between its
     stamps (the traced apply path's log-write checks and LogWrite records), so a not
     held there may come from the trace itself.

How sure:

- Claim 1: about 80%, as on 12-24 (the 99% rule allows a path up to about 63 ms of
  tunnel p50; 12-24's was 53.7 ms).
- Claim 2: **about 30%** (25 to 35%). Without the backlog, 12-24's steady figures put
  three of six rows over 5 ms against idle100, and this run draws a new pair.
- Claim 3: about 35%.
- Claim 4: about 55%. Five of six 12-24 rows were within 2.09 ms.
- Claim 5: about 55%. The fix removes the 24 x RTT term; the first 2 s still hold TCP's
  window opening on 24 connections, which the 30,000-order warmup (about 0.2 s) mostly
  covers.
- Claim 6: about 45% held, 25% not held, 30% void.
- A tunnel within 4 attempts: about 55%, as revised on 12-24.

## What would mean what

Wherever the new result is cited, the README says "with all connections opened before
the start stamp", names the harness and the pair, and adds a third dated line to the
cross-host row. The 12-17 and 12-24 misses stay.

- **Claim 2 holds:** the target is met on this pair, named (clouds, regions, CPU
  models), with all connections opened before the start stamp.
- **Claim 2 fails, claim 5 holds:** the connect fix removed the start backlog on this
  pair, and the target is still not met there. B2 and B3 are given labelled as a
  different reference and a different window.
- **Claim 5 fails:** the connect fix did not remove the start backlog on this pair, and
  B1 and B2 still carry it. The README names which of a, b and c failed.
- **Claim 6:** given as a diagnostic line, never as part of the target.
  - Held: on this pair the steady spikes lay outside the shard's process.
  - Not held: the shard's residence rose to 1 ms or more around a spike.
  - Void: the reason, for example "no spike was drawn".
- **Claim 1 fails:** "unsound: <the check that failed>". Claims 2 to 5 are false by rule
  and say nothing about the mechanism; claim 6 is void. It is still the scored run.
- **Not measured (rig unavailable):** the README row keeps both misses, plus a line
  saying the third configuration could not get a tunnel within 4 attempts, with the NAT
  pairs.

## Limits, known before

- **One pair of 4-vCPU runners** in one run, whatever GitHub assigns. Regions so far
  have been 12 to 60 ms apart.
- **WireGuard over the public internet**, not a data-centre network.
- **The probe is Python**, as on 12-24: its own scheduling adds to its readings, which
  makes claims 3, 4 and 5b easier.
- **The diagnostic rows carry the trace and sampler cost** (1.2 ms of p99 on a
  saturated single host, measured on the pre-merge Serve-only trace; main's trace does
  more and its cost is unmeasured). Across hosts the shards have their own runner, so
  the cost there is unmeasured too.
- **The diagnostic rows run after the scored rows**, minutes later on the same pair.
  The path can change in between, so a spike in a diagnostic row is not the same event
  as one in a scored row.
- **No local rows:** this run says nothing about the one-host reference.
