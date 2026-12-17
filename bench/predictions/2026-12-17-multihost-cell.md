# Prediction: 3 shards on one runner, the client on another (2026-12-17)

Written and pushed before any timed run of this cell. The outcome goes below, never
above.

## Why

Every end-to-end number so far had the client and the shards on one machine. GitHub's
hosted runners cannot reach each other over TCP, but a UDP hole punch through their NATs
works, and kernel WireGuard over the punched port carries TCP. The probe on branch
`claude/multihost-probe` showed this. Run 50131775958, eastus2 to westus, gave:

- 48-byte TCP ping-pong p50 58.9 ms, p99 61.1 ms;
- 44.6 MB/s of 48-byte messages in bulk.

No account, no spend, no relay. Keys are made by root on each runner per run, and
only public keys are exchanged.

The runners land in different Azure regions from run to run: the four probe runs saw
12 to 60 ms round trips. So the raw RTT is the network's, not the engine's. This cell
claims two things:

- that the shards keep up across hosts;
- what the venue adds on top of the tunnel's own round trip, measured in the same run.

## What is measured

- **Shard runner (A):** 3 shards (`exchange_server --binary-port`, 24 symbols), each
  run with a fresh log directory. Engine rows replay each shard's log afterwards.
- **Client runner (B):** `loadgen --mode binary` (shared client), 150,000 orders/s in
  total, warmup 30,000, on `gen-flow -n 2000000 -k 24 -s 1`.
- **Rows:** 3 blocks of 4 rows, 12 in all:
  - `remote`: loadgen on B, shards on A, over the tunnel;
  - `local`: loadgen and 3 shards all on B, over loopback;
  - each with an `engine` and an `echo` arm (`--echo` answers without matching).
  - Block k runs the four in a rotated order.
- **Around each remote row:** 100 TCP ping-pongs of 48 bytes over the tunnel, just
  before and just after. Their p50 and p99 are the tunnel's own figures for that row.
- **Recorded per row:** each runner's Azure region, CPU model and load.
- **Control channel:** a small TCP channel over the tunnel coordinates the two runners.
  Nothing else crosses it.

## Claims

1. **Remote sound:** every remote row has 0 errors and achieves at least 99% of
   150,000/s, and every remote engine row's 3 shard logs replay to the same events.
2. **Local sound:** the same for every local row.
3. **Added at p50:** in every remote row, RTT p50 minus the tunnel's ping-pong p50
   (the mean of before and after) is between 0 and 1 ms.
4. **Added at p99:** in every remote row, RTT p99 minus the tunnel's ping-pong p99
   (the larger of before and after) is at most 5 ms.
5. **Matching hidden by the network:** across hosts, engine and echo are not
   distinguishable at p50. In each block, |remote engine p50 - remote echo p50| is
   at most that block's tunnel drift: the largest |before - after| of the
   ping-pong p50 across its two remote rows, plus 0.5 ms.
6. **Local tail:** every local row's RTT p99 is under 1 ms.

## Noise floor and how a difference is read

The tunnel's own ping-pong, taken before and after each remote row, is the floor.

- A remote figure is the RTT minus that row's tunnel figure.
- A difference between two remote rows is stated only when it is larger than the
  tunnel's drift within that block.
- Local rows are compared only with local rows.

## Scoring

`scripts/multihost_score.py build|check RESULT.json`, pushed with this file or
before any timed run. A claim that needs a figure a row did not record is false.

## Limits, known before

- **Regions:** the two runners' regions, and so the raw RTT, are whatever GitHub
  assigns.
- **Tunnel:** this is WireGuard over the public internet between Azure regions, not
  a data-centre network. It says the venue keeps up across hosts and what it adds on
  top of the tunnel; it is not a co-located latency.
- **One pair:** one pair of 4-vCPU runners, in one run.

## Outcome (2026-12-17, run 50137987544)

Result: `bench/results/multihost-cell-gha-50137987544-20261217.json`, scored by
`scripts/multihost_score.py`. **2 of 6 claims held** (1 and 6).

The run that produced it is the second. The first (run 50134457912) measured
nothing: one runner's package install took 6 min 54 s against 11 s on the other,
and the client's first download of the peer's address file returned a 404, which
ended its step. Commit 1a2c344 retries that download and waits up to 20 min; it
changes nothing in what is measured. The scored run is at that commit.

**The pair.** Shards on an AMD EPYC 7763 runner in westus2, the client on an AMD
EPYC 9V74 runner in WestUS3. The tunnel came up 1.4 s after the punch. Its 48-byte
TCP ping-pong before and after the remote rows: p50 36.84 to 37.18 ms, p99 37.42
to 42.74 ms. Between a row's before and after ping-pongs, p50 moved by at most
0.032 ms.

**Across hosts (remote rows, 6).** 148,776 to 148,795 orders/s, 99.2% of the
150,000/s offered, with 0 errors and 0 stalled connections; all 9 shard logs of
the 3 engine rows replayed identically. RTT p50 35.65 to 37.75 ms, p99 41.94 to
52.43 ms, p99.9 54.53 to 75.50 ms. Each shard process used 0.28 to 0.36 of a core.

**One host (local rows, 6, on the client's runner).** 134,470 to 136,127 orders/s,
89.6 to 90.8% of the offered rate, 0 errors, all 9 shard logs of the 3 engine rows
replayed identically. RTT p50 29.7 to 36.9 µs, p99 0.119 to 0.328 ms.

| Claim | Held | Measured |
|---|---|---|
| 1 Remote sound | yes | 99.2% of the rate in every remote row, 0 errors, logs identical |
| 2 Local sound | **no** | 89.6 to 90.8% of the rate (needs 99%); 0 errors, logs identical |
| 3 Added at p50 within 0 to 1 ms | **no** | -1.31 to +0.57 ms by the scorer; not decidable, see below |
| 4 Added at p99 at most 5 ms | **no** | 3.28 to 12.63 ms, lower bounds; at least 3 of 6 rows over 5 ms, the other 3 not decidable |
| 5 Engine and echo not distinguishable at p50 | **no** | equal in blocks 0 and 1; one histogram bucket apart (2.10 ms) in block 2 |
| 6 Local p99 under 1 ms | yes | 0.119 to 0.328 ms |

**Claims 3 and 5 were set finer than the instrument.** loadgen's latency histogram
has 16 buckets per power of two and reports a quantile as its bucket's lower bound.
Between 2^25 and 2^26 ns (33.6 to 67.1 ms) a bucket is 2.10 ms wide. Every remote
p50 is 35.65 or 37.75 ms, two adjacent lower bounds. A 0 to 1 ms band (claim 3) and a
0.5 ms margin (claim 5) cannot be read from those figures. Both verdicts stand as
scored; the error is in the prediction, which did not check the histogram's resolution
at a 37 ms RTT. The tunnel's p50 lies inside the RTT's p50 bucket, so the negative
"added" values in claim 3 say nothing about orders beating the tunnel.

**Claim 4's figures are lower bounds too.** At 42 to 52 ms a bucket is also 2.10 ms
wide, so each row's added p99 lies between its figure and 2.10 ms more. Three rows are
over 5 ms whatever the true value (7.11, 7.42 and 12.63 ms at least); the other three
(3.28, 3.40 and 3.53 ms at least, so under 5.38, 5.50 and 5.63 ms) cannot be decided.
The verdict, not held, stands; "3 of 6 over" means at least 3. (Corrected after
Verifier 1's review; the first version of this outcome stated them as exact.)

**Post hoc, not a claim:** the histogram's mean is exact. The mean RTT of each remote
row minus that row's tunnel p50 was 0.92 to 1.21 ms. That mean includes the tail and
the tunnel figure is a median, so it is an estimate of what the venue and the client
add across hosts, not a like-for-like figure.

**Claim 2 failed on the client's runner, not across hosts.** In every local row
loadgen fell behind its schedule by 1.35 to 1.54 s, and its response time p50 was
671 to 772 ms. There the 3 shards (0.52 to 0.56 of a core each) and loadgen shared 4
vCPUs; loadgen's own CPU was not recorded, so whether its sender or the shared
machine set the limit is not established. The remote rows, with only loadgen on that
runner, reached 99.2%. The local rows' RTT is measured from each order's actual send,
so their p99 (claim 6) does not include that lag.

**Also recorded.** Every remote row was at some point 594 to 605 ms behind its
schedule, then caught up: its 2,000,000 orders took 13.44 s against 13.33 s scheduled, and
response time p50 was 37.75 ms, the RTT's bucket. The cause (for example TCP's window
growing over a 37 ms path at the start) was not measured. The shard CPU figures above
are on two CPU models and under different loads, so they are not compared.

**Keys.** Each runner's private key was made by root into a root-only file and never
read by the harness; only public keys crossed between the jobs. Neither job's log nor
any artifact contains a private key, and the final step of both jobs removed the
interface and shredded the key file.

**Limits.** One pair of runners in one run, in two nearby western US regions; another
pair can land 12 to 60 ms apart. The tunnel is WireGuard over the public internet, not
a data-centre network. The local reference is on the client's runner (EPYC 9V74), the
shards' remote figures on another CPU model (EPYC 7763).
