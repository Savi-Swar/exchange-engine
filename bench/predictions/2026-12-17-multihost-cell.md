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
