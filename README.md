# exchange-engine

An exchange and the participant's side of its feed in C++20, measured piece by
piece: on the exchange's side a price-time matching engine and order entry over a binary
protocol and gRPC, replicated with Raft and deployable on Kubernetes; on the
participant's side an ITCH 5.0 feed handler with a tick-to-trade harness.
Deterministic: the same input file produces a byte-identical trade log every run, and
CI checks it. Results marked pre-registered were scored against a prediction committed
under `bench/predictions/` before the run, and misses are reported beside the hits.

## Problem

An exchange turns an ordered stream of orders into trades. The state machine
in the middle has to be fast, has to give the same answer every time it is
replayed, and must not lose or double an order it acknowledged when a server
dies. This project builds that from the order book up and measures each layer
on its own: the matching core in process, gRPC on top, Raft replication under
leader kills, and shards on Kubernetes.

## Headline results

Four results, each from its own run; its row below gives the full scope:
- **Matching core:** 20,363,675 messages/s on one thread in process, p99 216 ns per message (a bucket upper edge; Apple M4, 1M synthetic messages).
- **Durability:** 0 of 4,068,021 acknowledged orders lost through 1,000 Raft leader kills (3 replicas, fsync off).
- **Scale-out:** 9,964,045 orders/s answered together by ten shards on ten machines, every shard log replayed identically; the 2 ms RTT p99 target was missed.
- **Real market data:** the whole Nasdaq BX day of 2019-12-30, 29,156,757 messages, through the ITCH 5.0 handler at 23.2 ns per message, 43.1 million messages/s on one thread in process (Apple M4; 4 of the 12 processes are flagged contended).

Misses stay in the table, marked in their rows: 5 rows say **not met**, one says **not reachable**, nine report a pre-registered claim or reading missed (tick to trade twice, Raft log files, websocket fan-out, the book against Liquibook, the Liquibook rematch's Nasdaq match reading, both L2 bands against CppTrader (one row), all three gRPC claims against etcd (one row), and ten shards: the first run's RTT p99 is given against a predicted 2 ms, and the scored rerun of 2026-12-25 is **MISSED**), and one says **not decided** (the sleep-paced gRPC client, 2026-12-27). In the pre-registered head-to-head against Liquibook (2026-12-30, before the id-map change of #252), Liquibook was the faster book on the real day (its row below); there and in the rematch, the BX day is the 24 stocks with the most add orders, not the whole day. In the pre-registered rematch after that change (2026-12-31), this repo's book was faster than Liquibook in pooled throughput on the BX day on two CPU models (every claim held) and on the 24 most active stocks of a Nasdaq day; on match on the AMD EPYC 9V45 the pre-registered reading missed (0.91; its row below). The rows under "Platform and services" keep their earlier order and wording.

| | Result |
|---|---|
| **Tick to trade, ITCH 5.0 over loopback UDP**: the Nasdaq BX day of 2019-12-30 as 623,271 MoldUDP64 packets, one every 20 µs, into the ITCH handler and a toy strategy; one pre-registered run on an AMD EPYC 7763 GitHub-hosted VM (4 vCPUs), 27 lossless passes, through the kernel socket path, rdtsc stamps in process | Handler **158 ns p50, 445 ns p99 per message** (bucket upper edges: the histogram counts TSC ticks, and each edge is converted to ns at the run's measured tick rate); inline, from message start (the handler starting the message that moved the touch) to order encoded **220 to 230 ns p50, 481 ns p99**: in-process handler and strategy cost, not wire-to-wire. From packet received (`recv` returned the packet in the handler thread, not the packet's arrival at the machine) to order encoded, inline, same run: p50 6.89 to 6.96 µs, p99 54.85 to 54.92 µs, reported, not a claim; that span adds the packet's earlier messages and the blocking sends of earlier orders from the same packet, each part's share not measured. Time the packet waited in the socket before `recv` is in neither figure, only in loopback. Kernel context: the send call p50 8.42 to 8.43 µs, loopback p50 31.15 to 31.17 µs. The tails: inline loopback p99 5.43 ms (5.23 to 6.86 ms over all three EPYC 7763 runs, two of them unscored; the one EPYC 9V45 attempt, void for packets lost in its unscored warm-up pass, read 0.19 to 0.25 ms; cause not established); with the strategy on another core behind a ring, start to encoded p99 72.1 to 72.2 µs, so **claim 3 of 4 missed** (see [Tick to trade](#tick-to-trade-on-the-bx-day-itch-50-over-loopback-udp-2026-12-24)) |
| **Tick to trade, prediction 3: a changed ring arm (send moved to a third thread)**: the same BX day and harness; the strategy hands each order through a second ring to a send thread on its core's SMT sibling, which makes the send; one pre-registered run on an AMD EPYC 7763 GitHub-hosted VM (4 vCPUs), dated 2026-12-29 | **Primary not held: claim 5 missed**, over its edge: the send queue's p99 2.34 and 2.25 ms against a band of 20 to 300 µs. Claim 6 held: the changed arm's loopback p99 2.47 and 2.70 ms against inline's 5.53 and 5.50 ms, same run. Claim 3's band on the changed arm held, largely by construction (start to encoded now ends before the send). Prediction 2's claim 3 stays missed (row above). See [prediction 3](#tick-to-trade-prediction-3-a-changed-ring-arm-send-moved-to-a-third-thread-2026-12-29) |
| ITCH 5.0 handler, in process (Apple M4): the whole BX day of 2019-12-30, 29,156,757 messages into every stock's book, one thread | **23.2 ns per message**, the median of 12 process medians (5 timed passes each, the processes run one after another; process medians 22.5 to 24.1 ns), so **43.1 million messages/s** on one thread; 4 of the 12 processes are flagged contended in the record ([result](bench/results/itch-handler-bx-20261224.json)) |
| Matching, one shard in process (Apple M4, 1M synthetic messages) | **20,363,675 messages/s**, p99 216 ns per message (a bucket upper edge) |
| **The matching core against Liquibook**: one thread, in process, the same order streams through this repo's book and Liquibook at commit `c2bc8e6` (header-only, std::multimap price levels); the primary stream is the Nasdaq BX day of 2019-12-30, the 24 stocks with the most add orders, as 4,839,295 operations; one pre-registered run on an AMD EPYC 9V74 GitHub-hosted VM (4 vCPUs), dated 2026-12-30 | **Primary held**, in the frozen wording: "about as fast as Liquibook on a real day (BX, 2019-12-30): ours/Liquibook 0.78" (inside its band of 0.6 to 1.6), **but Liquibook was the faster book on that day**: 13.99 against our 11.01 million operations/s. **The add and match claims missed**, below their band of 0.5 to 2.0 (ours/Liquibook 0.42 on add, 0.41 on match), in the frozen wording "Liquibook is faster on add on the real day" and "Liquibook is faster on match on the real day", more than twice as fast on both; ours was faster on cancel, 1.57. In the deep-book stress case (synthetic flow, about 20,000 orders a side), 75.69. 6 of the 8 claims held. See [the head-to-head](#the-matching-core-against-liquibook-on-the-bx-day-2026-12-30) |
| **The matching core against Liquibook, the rematch after the id-map change**: the harness, Liquibook commit and BX day of the row above (the 24 stocks with the most add orders), at the merge of #252; the BX day on an Intel Xeon 6975P-C and an AMD EPYC 9V74 (the original's model), and the 24 most active stocks of the Nasdaq day of 2019-12-30 on an AMD EPYC 9V45 and the Xeon 6975P-C; one thread, in process; pre-registered, four GitHub-hosted VMs (4 vCPUs), dated 2026-12-31 | **The Nasdaq match reading missed** on the AMD EPYC 9V45: ours/Liquibook 0.91, "about as fast as Liquibook on match (ours/Liquibook 0.91)" (yes on the Xeon 6975P-C, 1.05). On the BX day every claim and target reading held on both CPU models; the scorer's frozen wording, for the BX day on these two CPU models, in process, one thread: "Against Liquibook on a real day (BX, 2019-12-30), on AMD EPYC 9V74 80-Core Processor and Intel(R) Xeon(R) 6975P-C: faster than Liquibook on all operations (ours/Liquibook 1.52 to 1.87); faster than Liquibook on add (ours/Liquibook 1.13 to 1.22); faster than Liquibook on match (ours/Liquibook 1.18 to 1.20); faster than Liquibook on cancel (ours/Liquibook 1.49 to 1.72)." All operations is the whole stream's pooled throughput over wall-clock time, not every operation type: Liquibook is faster on rejects (0.20 to 0.46 on the BX day; no claim). On the Nasdaq stocks, all operations 2.42 and 2.76, add 1.33 and 1.47, cancel 2.65 and 2.63 (EPYC 9V45, Xeon 6975P-C). The change's costs (order-entry RTT p99, bytes per resting order, cancel p50) are in [its row](#the-id-maps-starting-size-a-default-for-shallow-books-2026-12-30). See [the rematch](#the-matching-core-against-liquibook-the-rematch-after-the-id-map-change-2026-12-31) |
| **The ITCH handler against CppTrader's order books**: the whole Nasdaq BX day of 2019-12-30, 29,156,757 messages, every stock's book, one thread, in process; CppTrader at commit `d9625c8`, its L3 order book in four builds and its two L2 variants; one pre-registered series on two GitHub-hosted VMs (4 vCPUs), an AMD EPYC 9V45 and an AMD EPYC 7763, each job scored alone, dated 2026-12-31 | **Both L2 claims missed, each above its band.** A miss in this repo's favour is still a miss: the bands were wrong. CppTrader's time over ours: optimized L2 variant (price levels only) 3.12 on the EPYC 9V45 and 2.05 on the EPYC 7763, band 0.5 to 2.0; aggressive L2 variant (price levels only) 2.03 on the EPYC 9V45, over its band of 0.4 to 1.8, and 1.15 on the EPYC 7763, inside it. In the frozen wording: "2.05x faster than CppTrader's optimized L2 variant, which keeps price levels only" and "1.15x faster than CppTrader's aggressive L2 variant, which keeps price levels only". Both keep no queue of orders, so they do less work than this repo's handler does. The 1.15 comes from a block in which ours ran slow, cause not known. **Primary held**, at least 2.0 against each of the four L3 builds, in the frozen wording: "2.30x faster than CppTrader's L3 order book (MarketManager) at building every stock's order book from one day of Nasdaq BX ITCH (2019-12-30, 29.2M messages), against its fastest build, on 2 CPU models". Ours on these runners: 31.5 and 53.2 ns per message. See [the head-to-head](#the-itch-handler-against-cpptraders-order-books-on-the-bx-day-2026-12-31) |
| **Replicated order entry against etcd**: this repo's three-replica shard, taking New limit orders, and a three-member etcd v3.7.5 cluster, fsync on both; the highest acknowledged writes per second with p99 under a bound; all six servers and the client on one 4-vCPU GitHub-hosted VM, one shared virtual disk mounted `nobarrier,data=writeback`, loopback; one pre-registered series of 6 jobs on 3 CPU models (4 on an AMD EPYC 7763, 1 on an AMD EPYC 9V45, 1 on an Intel Xeon 6975P-C), every ratio formed inside one job, dated 2026-12-31 | **The primary claim missed**, through the same gRPC client as etcd and with p99 under 300 ms, in the frozen wording: "Not held: this repo's replicated order entry (New limit orders, through the same gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 300 ms: under 1.5x etcd's in 10 of 12 run orders (1.18x to 1.61x etcd's, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 7 of 12 run orders; client-limited rates at this bound: ours in 11, etcd in 12 of 12 run orders; ours did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines." **The 100 ms and 20 ms claims missed too**, each under 1.5x in 10 of 12 run orders: 1.19x to 1.64x etcd's with p99 under 100 ms, and 0.92x to 1.28x with p99 under 20 ms, where the other 2 run orders have no ratio. The 0.92x is a loss: with p99 under 20 ms etcd came out ahead in 2 run orders. **Neither side held its own highest passing rate for 60 s** (read after the series, part of no claim): both failed in 6 of 6 jobs. Any failed request fails an attempt: etcd's failed requests were 0.38% to 15.03% of what it was offered, and under 1% in 6 of its 12 attempts. The client was late in all 12 of those and in 0 of ours (the p99 of its send lag over 30 ms, a tenth of the bound). Offered different rates, ours acknowledged 10,052 to 23,843/s over the 60 s and etcd 15,842 to 23,365/s; our worse attempt was below etcd's worse one in 6 of 6 jobs, and our better one below etcd's better one in 3 of 6. The ratios come from 15 s windows, and this run does not show a lead holding for 60 s. **The rule's leader check failed in 22 of 185 of our gRPC attempts and in 0 of 198 of etcd's** (read after the series, part of no claim). 18 of the 22 had an election (17 on the EPYC 7763, 1 on the EPYC 9V45). In the other 4, all on the EPYC 7763, one follower lost the leader and found the same one again, with no election. Every member was alive and no correctness check failed; the cause is not established. **The binary order entry claim held**, through a different client protocol from etcd's gRPC: at least 4.36x etcd's with p99 under 300 ms in every run order (4.36x to 7.66x); ours passed 128,000/s in every run order, the top of the ladder, so its side of that ratio is a floor. Limits: 4 of the 6 jobs ran on one CPU model (EPYC 7763), and through gRPC only the Xeon 6975P-C reached 1.5x. Job 6, the one on the Xeon, was also on a different cloud platform: kernel `7.0.0-1021-aws` against `7.0.0-1024-azure` in jobs 1 to 5, a work disk device named `cow-root` against `root`, and 16,077,508 kB of memory against 16,366,600 kB. So the CPU model was not the only difference, and no cause is stated. The disk was mounted `nobarrier,data=writeback` in every job, which the prediction did not say: the sync calls are made and waited for, but this run does not show that an acknowledged write would survive a power loss, and that is the same for both sides. With `nobarrier`, ext4 does not ask the device to flush its write cache on a sync, so every ratio here is for such syncs, on both sides. Ours ran with `--raft-tick-ms 50`, so a heartbeat every 150 ms and an election after 500 to 850 ms without one (longer when a replica's own loop runs late); etcd ran its defaults, a 100 ms heartbeat and a 1,000 ms election timeout. See [the head-to-head](#replicated-order-entry-against-etcd-fsync-on-both-2026-12-31) |
| **The id map started small by default** (2026-12-30; an A/B of main against the change, not pre-registered): in process, one thread, the Nasdaq BX day (the 24 stocks with the most add orders), on an AMD EPYC 9V45 | **2.26x** blended operations/s, change over main. Costs, on an Intel Xeon 6975P-C: order-entry RTT p99 1.16x in the first server run (the change at its bucket's upper edge over the base arm at its lower edge, median over pairs), not cleared by the second; shard memory 128.6 against 74.9 bytes per resting order at defaults; and in process, phases-bench cancel p50 1.14x. See [the id map's starting size](#the-id-maps-starting-size-a-default-for-shallow-books-2026-12-30) |
| Replay | byte-identical trade log, checked in CI on every push |
| Real order flow: Nasdaq BX's day of 2019-12-30 for 24 stocks (4,811,565 records), 3 shards at 150,000 orders/s in total, **binary protocol, single host**: the shards and the client share one Apple M4 over loopback | RTT p50 **21.6 to 23.6 µs**, p99 **65.6 to 376.9 µs** in 3 runs (bucket upper edges), every shard log replayed identically; in process the day runs at 11.6 million messages/s, p99 216 ns and p99.9 464 ns per message (bucket upper edges, medians of 9 runs) (see [A real day](#a-real-day-nasdaq-bx-2019-12-30)). With every run started after a cool-down reading of at most 0.5 busy cores (the BX runs read 0.2 to 0.3 just before launch): RTT p99 **73.8 to 77.9 µs**, p99.9 163.9 to 237.6 µs in 3 runs (bucket upper edges) |
| Replicated order entry, 3 Raft replicas and the client on one 4 vCPU Actions runner, binary protocol, 25,000 orders/s, the replicas on one gRPC stream per peer (the path before Raft over TCP became the default in #119; see Raft over plain TCP) | RTT p99 **0.263 to 2.360 ms** on all six scored runners, of three CPU models, each the upper edge of its histogram bucket: 0.263 to 0.345 ms on four Xeon 6975P-C, 0.689 to 2.360 ms on an EPYC 9V45 and 0.787 to 1.049 ms on a Xeon Platinum 8370C; 0.185 to 0.313 of the previous replication path's in the same runs (change at its bucket's upper edge over the previous path at its lower edge), as medians: each runner's median over its pairs that ran the same arm first. The worst of the 24 pairs on the four Xeon 6975P-C runners was 4.2x (runner 0, run 49334040036, pair 6; base p99 at its bucket's lower edge over change p99 at its upper edge), and no change p99 there exceeded 0.35 ms (see Pipelined replication) |
| 1,000 leader kills, 3 Raft replicas, fsync off, 5 ms Raft tick, 1,953 acknowledged orders/s | **0 of 4,068,021** acknowledged orders lost, none accepted twice within the 6 s retry window |
| Unreplicated order entry, 3 shards at 50,000 orders/s each, **binary protocol, single host**: the shards and the client share one Apple M4 over loopback | RTT p99 **139.3 to 163.9 µs** in all 3 runs (bucket upper edges), every shard log replayed identically. Under 1 ms for binary on a single host only: the roadmap's target names gRPC, where it is not met (next row). The client's sender thread used a full core in every run (see Three shards over binary order entry) |
| The same 3-shard cell over **gRPC streams**, single host: load generator on gRPC's callback API with one connection per shard, the client and the shards on one Apple M4 over loopback | RTT p99 **1.12 to 1.32 ms** in 3 runs (bucket upper edges), every shard log replayed identically; the earlier thread-per-symbol client measured 184.5 to 209.7 ms in the same run (bucket lower edges, as for any comparator), which suggests most of the 130.1 ms (a bucket upper edge) recorded on 2026-12-04 was the load generator (that run had other input and an older server, so it is not one comparison). The roadmap's 1 ms is narrowly not met. A system indexing process used most of a core through the run (see Three shards over gRPC with a callback client). Rerun on 2026-12-24 with the M4 otherwise quiet: still not met, engine RTT p99 1.12 to 1.25 ms in 3 runs (bucket upper edges) (one of them with a system indexing process at 0.30 cores, over the 0.25 limit), so the miss was not the indexing process's core, nor other processes' CPU (0.31 and 0.35 cores in the two quiet engine runs; the record is CPU only); the cell itself uses 8.4 to 8.5 of the 10 cores in the engine runs of both clients |
| The same 3-shard cell over gRPC with a **sleep-paced client** (callback API, one connection per shard, `--wait sleep`), single host, 2026-12-27: a separate row and client from the one above, judged on response p99 from the intended send, the client and the shards on one Apple M4 over loopback | Not decided: the Mac was not quiet in 1 of 12 runs (a system indexing process over its 0.25-core limit). Reported, not scored, read without the quiet claim: engine response p99 852.0, 884.8 and 852.0 µs and RTT p99 720.9, 720.9 and 688.2 µs in 3 runs (bucket upper edges), each under the 950,272 ns bound; the spinning client in the same blocks (bucket upper edges), response p99 over the bound in 3 of 3 (1.77, 1.91 and 1.64 ms) and RTT p99 over, over and undecided (1.12, 1.12 and 1.02 ms; the bucket from 983,040 ns straddles 1 ms) (see Three shards over gRPC with a callback client) |
| The same 3-shard cell over gRPC with the **sleep-paced client under a frozen void-and-replace quiet rule**, single host, 2026-12-29: a new pre-registered attempt, judged on response p99 from the intended send, the client and the shards on one Apple M4 over loopback | The frozen outcome ([prediction](bench/predictions/2026-12-29-m4-grpc-submsec.md)) reads: "Not met with the sleep-paced client on runs the frozen quiet rule kept: RTT p99 688.1 to 917.5 µs is under 1 ms, but response p99 from the intended send is 0.85 to 1.11 ms" (under, undecided and over the 950,272 ns bound in its 3 runs; the bucket from 983,040 ns straddles 1 ms). The quoted figures are the frozen verdict's own, which are bucket lower edges, and every kept RTT bucket ends under 1 ms; the spinning client's figures in this row are bucket upper edges. 1 run voided as unquiet and replaced under the frozen rule, a rule new to this attempt: the spinning client's engine run in block 1, response p99 2.36 ms and RTT p99 1.32 ms, both over the bound. The spinning client's kept engine runs read response p99 1.84 to 3.41 ms and RTT p99 1.18 to 1.58 ms, all over (see Three shards over gRPC with a callback client) |
| **Three shards over gRPC, one per machine**: 3 GitHub runners (4 vCPUs each, all AMD EPYC 9V45), one unreplicated shard and its gRPC load generator (callback API, one connection) on each over loopback, 50,000 orders/s per shard, every load generator started on one wall-clock instant | RTT p99 **229.4 to 557.1 µs** in all 15 shard-rounds (bucket upper edges), 149,218 to 149,219 orders/s answered together per round, every shard log replayed identically. The roadmap's gRPC row (p99 under 1 ms at 50k orders/s per shard, 3 shards) is met on these runners, each client on its shard's machine, not across a network (see Three shards over gRPC, one per runner) |
| Unreplicated order entry **across two hosts**: 3 shards on one 4 vCPU Actions runner (AMD EPYC 7763), the load generator on another (AMD EPYC 9V74) in a different Azure region, binary protocol over a WireGuard tunnel, 150,000 orders/s offered | **148,787 to 148,794 orders/s** in the 3 engine runs (148,776 to 148,794 orders/s in all 6 cross-host runs; an echo run gives the low end), 0 errors, every shard log replayed identically. RTT p50 37.75 ms in each engine run (37.75 to 39.85 ms with the echo runs; an echo run gives the top end) against the tunnel's own ping-pong p50 of 36.84 to 37.18 ms, which lies inside the engine runs' p50 bucket: the round trip is the network's. RTT p99 46.14 to 48.24 ms in the 3 engine runs, 8.67 to 10.00 ms above the tunnel's p99; with the 3 echo runs, which give both ends, 44.05 to 54.53 ms and 6.63 to 16.97 ms; all of these and the p50s before them are bucket upper edges, and each added p99 is over the lower of the tunnel's two p99s (before and after the run): loadgen's latency buckets are 2.10 ms wide at these round trips; the predicted at most 5 ms was not met in at least 3 of 6 runs, 1 of them an engine run (the scored verdict, from lower edges); at upper edges every run is over 5 ms, so none is shown to have met it (see Across two hosts). Rerun on 2026-12-24 on another pair of runners (Azure westus2 to southcentralus, EPYC 9V74 client, Xeon 8573C shards, tunnel p50 53.7 ms; a different pair, so its figures are not one comparison with those above) with exact quantiles from a per-request trace: 148,609 to 148,611 orders/s in the engine runs (148,596 to 148,611 orders/s with the echo runs; an echo run gives the low end), 0 errors, every shard log replayed identically; RTT p99 70.10 to 86.54 ms, 13.5 to 31.4 ms over the tunnel's own p99, not met in 6 of 6; after the first 2 s, from 0.18 ms under (an echo run) to 2.10 ms over the concurrent probe in five runs (the engine runs 0.69 to 2.10 ms over) and 11.90 ms over in one, an echo run, so the predicted at most 5 ms is not met there either. The client starts 1.01 to 1.02 s behind schedule (24 connects in a row); in the run at 11.90 ms over, and slightly in one other, it was still sending that backlog after 2 s. Third run on 2026-12-25, with all connections opened before the start stamp, same harness, on a third pair of runners (Azure northcentralus to eastus, EPYC 9V74 client, EPYC 9V45 shards, tunnel p50 16.35 to 16.57 ms): **B1 MISSED**, RTT p99 6.04 to 7.67 ms over the tunnel's own p99 in the 3 engine runs and 4.62 to 6.71 ms in the 3 echo runs, over 5 ms in 5 of 6 runs, all 3 engine runs among them; 149,020 orders/s in each engine run (149,014 to 149,020 orders/s with the echo runs; an echo run gives the low end), 0 errors, every shard log replayed identically; the connect fix missed as well (up to 159.5 ms behind schedule, against at most 50 ms), and the diagnostic is void (a harness timeout, see Across two hosts) |
| **Platform and services** | |
| Simulated competition week (200 bots over gRPC, FIX and websocket; 7 days, each day in two chained parts on 4 vCPU Actions runners); target: 100M new orders, **met** | **100,003,237 new orders in 7 days** (run `51413915693`, pre-registered, 12 of 12 claims held), no incident; every shard log replayed identically, 2,520 account-days reconciled. The 14 parts ran on six CPU models, four of them not used by any full-size exploration part (see the competition week under Results) |
| Failover, kill to the next accepted order (3 x 1,000 kills on Actions); target: every one under 100 ms, **not met** | fsync on, v1 Raft files, 5 ms Raft tick, 499 to 667 acknowledged orders/s, the code of 2026-12-22 (`3d87352`, pre-registered, three runners, two CPU models): median 65.8 to 68.3 ms, p99 93.4 to 99.8 ms; **2,986 of 3,000** under 100 ms, 12 of the 14 slower ones with a replica's loop stalled. No runner was an AMD EPYC 9V74, the model on which those stalls were most common in exploration, so this figure may be the better side of the runner draw; the first scored run, before a Raft TCP fix, is in Failover tail. Fsync on, v2 Raft files (the server's default since 2026-12-24; `85233c1`, 2026-12-24, pre-registered A/B, three runners, two CPU models): this run met the row, **3,000 of 3,000** under 100 ms, median 63.6 ms, p99 90.6 ms, max 96.8 ms. Its runners were two AWS Xeon 6975P-C (root on device-mapper over Amazon EBS and EC2 instance-store NVMe) and one Azure EPYC 7763 (Virtual Disk), none with the MSFT NVMe Accelerator disk that all three scored runners of the Raft files A/B (predicted 2026-12-23, run 2026-12-24) had (the 2026-12-22 run's disk model is not recorded); the fsync probe saw 2, 0 and 7 syncs of 20 ms or more in 66 to 68 minutes of probing each. The same server, store and fsync flags had 13 of 600 kills of 100 ms or more on 2026-12-24 in the Raft files A/B, all on one of its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups where this run had fixed gaps and 500-kill groups ([Raft files A/B](bench/predictions/2026-12-23-raft-files-ab.md#outcome-2026-12-24-three-scored-runners-at-3e55b61)), so the row is not met. Fsync off the loop (`--raft-fsync-async`), same run: 2,999 of 3,000; the one slower kill, 133.7 ms, classed disk ([outcome](bench/predictions/2026-12-24-failover-fsync-loop-ab.md#outcome-2026-12-24-run-51657856929-at-85233c1)). Shared-disk floor run (`8ca9afd`, 2026-12-25, pre-registered; three runners whose disk probe saw at least 100 stalls of 20 ms or more an hour, out of nine drawn; [outcome](bench/predictions/2026-12-25-failover-shared-disk-floor.md#outcome-2026-12-25-three-scored-dispatches-at-8ca9afd)): this run did not meet the row, fsync on the loop 1 of 3,055 scored kills at 100 ms or more and `--raft-fsync-async` 8 of 3,058, with 28.0 and 0.0 spurious elections an hour in kill-free time. On a separate, dated line (2026-12-25), the non-default `--raft-tick-ms 2`: this run did not meet the row, 6 of 3,054, with 16.0 spurious elections an hour against async's 0.0. Fsync off (`48ec449`, 2026-12-07): median 65.5 to 65.9 ms, p99 91.8 to 93.9 ms; 2,994 of 3,000 under 100 ms, including all 2,986 in which no replica's loop stalled (see Failover tail) |
| **Ten shards, one per machine**: 10 GitHub runners (4 vCPUs each, 10 runners of 5 CPU models), one shard and its load generator on each, binary protocol over loopback, every load generator started on one wall-clock instant | **9,964,045 orders/s** answered together at 1M/s per shard, every shard log replayed identically. RTT p99 65.1 to 226.5 ms at that rate (bucket upper edges), against a predicted 2 ms. A scored rerun (2026-12-25) with every book reserved: RTT p99 **MISSED** again, 117.5 ms on one runner against 0.28 to 1.45 ms on the other nine (bucket upper edges), where the claim needed every runner under 2 ms (see Ten shards, one per runner) |
| Market-data fan-out to 1,000 subscribers over the shard's UDP multicast feed, pre-registered on 8 runners of four CPU models (4 vCPUs each; the subscribers share the shard's runner, loopback) | **p99 under 2 ms on all 8 runners**: 0.70 to 1.66 ms at 100 orders/s, every update delivered. On loopback the shard makes all 1,000 copies, where a network switch would make them, so its side is an upper bound; 2 of 12 unscored probes the same day missed (see the fan-out section) |
| Market-data fan-out to 1,000 subscribers over the **websocket gateway**, pre-registered on 8 runners of five CPU models (4 vCPUs each; the shard, the gateway and the subscribers share one runner, loopback) | **MISSED**: the claim that every runner is under 2 ms was not held (forecast 0.02); under 2 ms on 0 of 8 runners. Runner p99 (worst of 3) 2.604 ms on a Xeon 6973P-C to 6.101 ms on an EPYC 7763, at 100 orders/s, every update delivered (see the fan-out section) |
| Auction service: the roadmap's target of 1M auctions/s through the service | **Not reachable over unary gRPC on a 4-CPU runner**: at most about 100,000/s by the cheapest measured CPU cost (one unscored run). On the 3 A/B runners the gRPC callback server's ceiling was 34,029 to 48,885/s, 1.43 to 1.66 times the sync server's 20,610 to 33,684/s in the same jobs; one unscored change arm on an EPYC 9V45 reached 72,043/s. **Restated** as 1M/s per core in process, **met** at 1,356,079 to 1,831,483/s on one CPU on 4 runners, plus the service's throughput per runner with its server CPU per auction, 24 to 35 µs at the ceiling on the 3 A/B runners ([ceiling run](bench/results/ceiling-auction-gha-49431811810-20261215.json), [callback A/B](bench/results/callback-auction-ab-gha-49619212732-20261215.json); see Auction service). Load generator sending in bursts of its thread count (`--schedule burst`) |
| Auction service over binary entry: the same target, 2 shards and the load generator on one 4-vCPU runner | **Met** on 3 runners: 1,049,960 to 1,049,980 auctions/s answered at 1.05M/s offered, every answer equal to its shard's log; server CPU 1.061 to 1.789 µs per auction, 0.046 to 0.058 of the gRPC front end's in the same jobs. Bidders in process ([result](bench/results/eba1-auction-1m-gha-50266799034-50266822357-50266846485-20261218.json), `bench/predictions/2026-12-17-auction-1m.md`, 7 of 7 claims held; see Auction service). The gRPC comparison's load generator sent in bursts of its thread count (`--schedule burst`) |
| Auction service under bidder faults: a 7-day week through the gRPC exchange at 2,000 auctions/s, with one healthy, one flaky (5% of calls dropped), one hung then killed and one always-slow (80 ms) remote bidder; pre-registered, on three runners of three CPU models (4 vCPUs each, loopback) | **11 of 11 claims held on all 3 runners**: budget pacing within 1% of each day's target on 49 of 49 advertiser-days per runner (worst 0.281%, none overspent), read from the exchange's log; a bidder hang cost 136 to 141 timeouts and a bidder kill 69 to 78 errors over each 40 s fault (the breaker open for nearly all of it), and the healthy bidder never failed; every auction answered and the log replayed identically ([score](bench/results/faults-week-auction-score-gha-51284793698-51289663917-51294615086.json), `bench/predictions/2026-12-23-auction-faults.md`). A day here is 400,000 auctions, not 24 hours |
| Cost on GKE Autopilot per million new orders: an estimate from measured CPU, not a GKE run, against the roadmap's under $0.50 | **$0.0137 to $0.0142** for one shard at 50,000 messages/s, **$0.0182 to $0.0208** for 3 Raft replicas at 25,000/s, **$0.095 to $0.129** for the whole competition venue at 897 to 940 messages/s (every run: the shard and replica runs on Actions runners of six CPU models, the competition days on runners whose model was not recorded; each range runs from CPU requested at 1x the CPU used (Pods 100% busy, its low end) to 2x (Pods at 50% CPU, its high end), and the cost table below shows the 2x end; list prices retrieved 2026-12-16; clients excluded, the venue's client traffic not priced) |
| Raft log files, v2 against v1, on NVMe runners: a pre-registered A/B on 3 runners of two CPU models (two AMD EPYC 9V74, one Intel Xeon Platinum 8573C), 3 Raft replicas with fsync, one client call in flight | **Net win met: v2 is the default since #173** (`--raft-files v1` keeps the old files). v2 acknowledged 1.54 to 1.60 times v1's orders under steady load and 1.39 to 1.45 times in a log-rewrite stress phase, with every slow-pass count no worse and every block safe. 10 of 11 claims held: the failover-median band missed low, v2 faster than predicted. The prediction had said the net win would miss on one slow-pass count; it did not ([score](bench/results/raft-files-ab-score-gha-51518343797-51521586800-51524956481.json), `bench/predictions/2026-12-23-raft-files-ab.md`) |

Each number comes from committed JSON in `bench/results/`, shown in full under
[Results](#results) with its machine, load and commit. [Limits](#limits) says
what they do not cover.

Which transport the replicas used: Raft over plain TCP is the default since #119
(`e396317`; `--raft-transport grpc` keeps the gRPC stream). The replicated results run on
it or later used TCP: the TCP chaos soak (soak table), the EPYC 9V45 tail study in the
Raft-over-TCP section, both pre-registered failover rows (`bfb5d50`, and `3d87352` for the
headline failover row's fsync-on figures; every kill run's JSON records `raft_transport`
`tcp`) and the Raft files v2 against v1 A/B (`3e55b61`). Before #119 TCP was opt-in
(`--raft-tcp`): the Raft-over-TCP A/B measured both (its base arm is the stream, its change
arm TCP), and the cost estimate's replicated row prices that A/B's TCP arm. The only
replicated runs after #119 on the gRPC stream are the two short exploratory runs with
`--raft-transport grpc` named under Limits, chosen to compare the transports; they carry no
figures. Every other replicated result predates TCP. Runs on commits before pipelined replication (#113,
`5af7d97`) sent Raft messages as unary gRPC `Step` calls, one at a time per peer: the chaos
and kill soaks, the failover-tail table, the Kubernetes zone-loss runs and the binary order
entry campaign. Runs from #113 until TCP sent them on one gRPC `Raft.Pipe` stream per peer,
including the headline RTT row above. Unreplicated results send no Raft messages: the
competition weeks, the auction service runs and the Kubernetes pod-kill runs among them.

**Raft tick and load.** The replicated latency rows (pipelined replication, Raft over TCP) and the
etcd head-to-head ran at `--raft-tick-ms 50`: an election comes after 500 to 850 ms of silence.
The failover rows and the kill runs ran at the default tick of 5 ms: 50 to 85 ms, or 50 to
100 ms in the earliest runs, the 1,000-kill row's among them (one arm of the shared-disk study
ran at 2 ms). No run shows those failover times and those latencies in one configuration. The
kills came under light load: 1,953 acknowledged orders/s in the 1,000-kill row's run, and 364
to 1,268 over the `kills1000` runs and the fsync A/B's blocks on Actions, across the runners'
CPU models. The 48 h fault soak on `31e6ecb` acknowledged 92 to 98 orders/s in each segment.

## Quickstart

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release && cmake --build build
ctest --test-dir build                                    # unit tests
(cd tools && uv run gen-flow ../bench/flow_1m.bin -n 1000000 -k 4)
./build/src/replay/replay bench/flow_1m.bin --repeat 3 --out /tmp/a.bin
./build/src/replay/replay bench/flow_1m.bin --out /tmp/b.bin && cmp /tmp/a.bin /tmp/b.bin && echo identical
```

The full set (gRPC shards, replication, chaos runs, market data, FIX) is under
[How to run](#how-to-run). Design, data model and benchmark method are in
[DESIGN.md](DESIGN.md).

## Results

The committed results are also published as a static page by GitHub Pages
(`.github/workflows/pages.yml` runs `uv run site-build` over `bench/results/`):
every result on it names the load average of its run and, where its JSON
records one, its commit (the 2026-12-03 pacing runs predate that field). Every
number in this README is either inside a block generated from those JSON files
or declared in `readme-numbers.json` (a measurement with its JSON path, or a
literal such as a target with the reason it is not a measurement); CI runs
`uv run readme-check` and fails on anything else.

### Tick to trade on the BX day: ITCH 5.0 over loopback UDP (2026-12-24)

As the scorer read them, the per-message percentiles in this section's claim table are histogram bucket lower edges: the true value can be up to 6.25% above the printed one (the histogram counts TSC ticks, converted to ns afterwards); in the text they are tick bucket upper edges, marked where they appear, and the per-stage percentiles are exact.

**Claims 1, 2 and 4 held in both order groups; claim 3 (the ring's cost over inline)
missed in both**, on its p99 ratio. One pre-registered run: an AMD EPYC 7763
GitHub-hosted VM (4 vCPUs, Ubuntu 26.04, offload run 51677521504), the first dispatch of
the second prediction, which had added the EPYC 7763 to its allowed models. `itch_t2t`
replays one Nasdaq BX day (2019-12-30) as 623,271 MoldUDP64 packets, one every 20 µs
over 127.0.0.1, into the ITCH handler, which updates every book; a toy strategy watches
the busiest stock and sends a 32-byte order on every touch change (211,221 orders a
pass). 27 passes of the whole day: one unscored warm-up, the A/A round (inline twice),
then 6 ABBA rounds of 4 passes; every pass lossless.

- **Handler cost per message**: p50 158 ns, p99 445 ns (both groups; tick bucket upper edges).
- **Inline, message start to order encoded** (the clock starts before the handler
  decodes the message that moved the touch): p50 230 and 220 ns, p99 481 ns.
  These are in-process handler and strategy cost, not wire-to-wire.
- **Inline, packet received to order encoded, reported, not a claim** (the clock starts
  when `recv` returned the packet in the handler thread; not when the packet
  reached the machine): p50 6,953 and 6,883 ns, p99 54,914 and 54,843 ns, same run. By
  the code's structure the span holds what the handler thread did with the packet before
  the message that moved the touch: the earlier messages of the packet (the day is
  29,156,757 messages in 623,271 packets) and, inline, the decision, encoding and
  blocking send of every earlier order from the same packet (211,221 orders a pass in
  119,168 packets, at most 29 in one, by the queue model's deterministic replay of the
  same day and strategy, `bench/results/itch-t2t-queue-model-20261229.json`; the inline
  send call's p50 is 8.42 and 8.43 µs). How much each part adds is not measured by this
  run. Prediction 3's run does not split it either: its changed arm, with the sends on a
  third thread, had this span's p99 at 12.63 and 12.92 µs against inline's 54.58 and
  54.76 µs, but that arm also moved the strategy to another core.
- **Neither clock starts at arrival**: the time a packet waited in the socket before
  `recv` returned is in neither figure; of this run's figures only loopback includes it.
  Prediction 3's feed wait also holds it (from just before the sender's `sendto` to
  `recv` returning): inline p99 5.50 and 5.46 ms in that run (claim 7).
- **Kernel context**: the inline send call's p50 is 8.42 and 8.43 µs; loopback UDP
  (the feed packet's send to the order's arrival) p50 is 31.17 and 31.15 µs, on the
  VM's kernel socket path.
- **The tails that cut against those figures**: with the strategy on another core
  behind a ring, start to encoded has p99 72,188 and 72,084 ns, 150.1 and 149.9 times
  inline's; and inline's loopback p99 is 5.43 ms against the ring arm's 93.1 and 92.2 µs. So
  481 ns is the in-process tail of the inline path from message start, not an end-to-end tail.
- **Scope**: every figure is from loopback UDP on a GitHub-hosted VM, kernel socket
  path: no NIC, no kernel bypass. The p99 figures are about the scheduled-rate load,
  20 µs spacing, not burst handling: the sender's catch-up burst after a stall over 1
  ms is deliberately not sent (it re-anchors its schedule instead), while stalls of at
  most 1 ms still send their backlog back to back. In this run: the warm-up lost 0
  packets, 0 re-anchors in every pass with 0 ns shifted in total, and 6,826 packets
  went out late but under the threshold over the 26 A/A and scored passes, at most 403
  in a pass (0.065% of its packets).

| ns, pooled per order group (inline first / ring first) | p50 | p99 | band | |
|---|---|---|---|---|
| 1. Handler, per message | 150 / 150 | 419 / 419 | p50 20 to 250, p99 at most 2,000 | held |
| 2. Inline: message start to order encoded | 230 / 220 | 481 / 481 | p50 40 to 600, p99 at most 5,000 | held |
| 3. Ring: the same, strategy on another core | 513 / 499 | 72,188 / 72,084 | ring/inline p50 1.5 to 20, p99 1.0 to 30 | **missed**: p50 ratio 2.23 / 2.27 inside, p99 ratio 150.1 / 149.9 |
| 4. Inline send call; loopback | 8,416 / 8,426; 31,168 / 31,149 | | send 500 to 20,000, loopback 3,000 to 200,000, inline under a fifth of loopback | held |

- **What the miss means**: the band assumed the ring's tail would be a small multiple
  of inline's (a cross-core transfer added to a short path). It is not, when the
  consumer makes a blocking kernel send per order. That is the finding.
- **Unscored attempts, not a claim**: the first prediction's three attempts (harness
  7811a03, without the re-anchoring sender). The author and this lane read none of
  their latency figures before this outcome was pushed (`c3cf4f0`); a verifier read
  them privately before then, to check that the bands were not fitted, and passed
  nothing on. Claim 3's p99 ratio read 133.1 to 208.1 in all three attempts: over the
  band's 30 in all four runs, with the scored one. The inline loopback p99 read 5.23 to
  6.86 ms over all three EPYC 7763 runs (the two attempts and the scored run); the one
  EPYC 9V45 attempt (void for a warm-up loss) read 0.19 to 0.25 ms. The cause is not
  established: one VM per run does not separate the CPU model from the host, the
  hypervisor or the neighbours. Figures in the addendum of
  `bench/predictions/2026-12-24-itch-t2t.md`.
- **Why claim 3 missed: a reading from the pooled sub-stamps, not a claim, not tested
  here.** The ring arm's wait from the book update to the strategy's decision is p50
  316 and 309 ns, p90 12,998 and 12,843 ns, p99 72,020 and 71,954 ns; the strategy
  thread's send call is p50 5.94 and 5.93 µs; the ring was never full (0 full-ring
  spins in every pass). One reading: when a packet moves the touch several times,
  later signals wait behind earlier sends. The cause is not established. Follow-ups
  that would test it, not taken: batching the strategy's sends, or a send thread
  behind a second ring.
- The A/A round's second inline pass over its first, start to encoded p50: 0.957; the
  prediction voids a run outside 0.8 to 1.25. Handler per-message percentiles are
  histogram bucket edges (6.25% resolution); the others are exact.
- Prediction (claims, bands, void rules, the addendum before dispatch):
  `bench/predictions/2026-12-24-itch-t2t-2.md`; record:
  `bench/results/itch-t2t-bx-2-20261224.json`, scored by `scripts/itch_t2t_score_2.py`.

**The first prediction** for this harness (2026-12-24) was not measured:

`itch_t2t` replays the same BX day as MoldUDP64 packets over loopback UDP, through the
ITCH 5.0 handler and a toy strategy, with rdtsc stamps from packet received (`recv` returned, in the handler thread) to order
sent. Every figure it gives is from loopback UDP on a GitHub-hosted VM, through the kernel
socket path, not wire-to-wire. The pre-registered run
(`bench/predictions/2026-12-24-itch-t2t.md`) is **not measured: 2 dispatches on a model
outside the set (EPYC 7763), 1 void (3 packets lost in the unscored warm-up pass on an
EPYC 9V45)**. The frozen rules decided it. The record is
`bench/results/itch-t2t-bx-20261224.json`. The author and this lane read no latency figure
from these dispatches before the second prediction's outcome was pushed (`c3cf4f0`); a
verifier read them privately before then and passed nothing on. Since then they are
reported only as unscored attempts, not a claim (above). The fresh prediction scored new
dispatches only.

### Tick to trade, prediction 3: a changed ring arm, send moved to a third thread (2026-12-29)

The per-message percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one (the histogram counts TSC ticks, converted to ns afterwards); the per-stage percentiles are exact.

**Primary not held: claim 5 missed.** Claim 5 (the send queue's p99 between 20 µs and
300 µs) missed over its 300 µs edge in both order groups: p99 2.34 ms (inline first) and
2.25 ms (ring first). Claim 6 (the changed arm's loopback p99 at most inline's, same run)
held. The primary verdict needed both. Prediction 2's claim 3 stays **missed** as written
above; this run does not change it. One pre-registered run: an AMD EPYC 7763
GitHub-hosted VM (4 vCPUs, Ubuntu 26.04, offload run `52636838545`), the first dispatch at
the pin `itch-t2t-3-pin`, scored under the frozen rules: 6 of the 7 claims held.

- **The change**: the strategy thread decides and encodes, then hands the order's bytes
  through a second ring to a send thread on the strategy core's SMT sibling, which makes
  the blocking send. The send thread parks after 50 µs with nothing to send. The inline
  arm, the input and the passes are prediction 2's.
- **Claim 5, the send queue (from the order encoded to the send thread taking it)**: p50
  10.34 and 10.42 µs, p99 2.34 and 2.25 ms: over the 300 µs edge, so missed. The edge
  was narrowed from 5 ms to 300 µs before the pin, on Control's ruling (the prediction's
  addenda). Against the queue model's sweep,
  a reading and not a cause: the send thread's send call had p50 7,885 and 7,905 ns, and
  at a fixed 8 µs a send the model gave a p99 of 398 µs; the measured p99 is several times
  that. Nothing recorded here separates queueing behind sends from the wake latency of a
  parked send thread or from the core it shares with the strategy thread.
- **Parks and wakes, beside claim 5, not a claim**: the send thread parked 38,152 to
  43,483 times a pass (507,323 times over the 12 passes of the changed arm, with 507,379
  wakes and 378 cancelled parks), against 211,221 orders a pass: about a fifth of the
  orders found it parked and paid the wake. The prediction's estimate from the packet
  spacing was about half.
- **Claim 6, loopback (the feed packet's send to the order's arrival)**: p99 2.47 and
  2.70 ms against inline's 5.53 and 5.50 ms in the same run: held. The p50 moved the other
  way: 42.41 and 49.19 µs against inline's 31.20 and 31.26 µs.
- **Claim 3's band on the changed arm; holds largely by construction**: start to encoded
  now ends before the send; its p99 is 5.34 and 5.40 µs, 10.44 and 10.36 times inline's,
  inside the band of 1 to 30. This is not prediction 2's claim 3, which stays missed.
- **Packet received to order encoded, recorded, not a claim** (the clock starts when `recv`
  returned the packet in the handler thread): inline p50 7,173 and 7,264 ns, p99 54,572
  and 54,753 ns; the changed arm p50 4,849 and 4,926 ns, p99 12,628 and 12,917 ns. The
  changed arm takes both the sends and the strategy off the handler thread, so the
  difference is not the sends' share.
- **Claim 7, secondary**: inline's feed wait p99 is 5.50 and 5.46 ms, at least 0.6 of
  inline's loopback p99: held.
- **The controls, claims 1, 2 and 4, held**: handler p50 157 ns and p99 471 ns per
  message; inline message start to order encoded p50 231 ns, p99 511 and 521 ns; inline send call p50
  8,265 and 8,286 ns; loopback p50 31,199 and 31,259 ns. The A/A ratio was 0.963.
- **Scope and the sender**: loopback UDP on a GitHub-hosted VM, kernel socket path, at the
  scheduled rate (20 µs spacing, plus the short catch-up bursts of stalls up to 1 ms). The
  warm-up lost 0 packets; 0 re-anchors in every pass with 0 ns shifted in total; 6,755
  packets went out late but under the threshold over the 26 A/A and scored passes, at
  most 514 in a pass.
- Prediction (claims, bands, void rules, three blind dry runs, the addenda before the
  pin): `bench/predictions/2026-12-29-itch-t2t-3.md`; record:
  `bench/results/itch-t2t-bx-3-20261229.json`, scored by `scripts/itch_t2t_score_3.py`.

### Backtest fill estimators against the BX day's true queue (2026-12-26)

One pre-registered run grades the fill rules a backtest uses against the true queue of
one Nasdaq BX day (2019-12-30). The ITCH handler rebuilds every order's place in its
queue, so for each hypothetical order the run knows when it would truly have filled, and
compares each estimator with that. The sample is 50 stocks and 99,904 hypothetical
orders: at each of 1,000 seeded times per stock between 10:00 and 15:30, one order at
the best bid and one at the best ask, each followed until it fills or is withdrawn
(Moallemi and Yuan's protocol, D24). P&L is the 60 s markout in ticks per order. The
yardstick is QV, the value of queue position: the front order's value minus the back
order's (D28). One offload run (51936966759) on an AMD EPYC 9V74 GitHub-hosted VM (4
vCPUs, Ubuntu 26.04.1), the first dispatch at the pinned commit, scored under the frozen
rules. The day is not unseen: Project A read it (D23).

**Queue position: the L2 model closest to the true L3 position is queue_none.** The four
queue models (hftbacktest's family, D25) estimate the order's place from L2 data; truth
reads it from L3. queue_none, which never moves the order up on a cancel, has the
smallest mean absolute error at every age, as a fraction of the shares displayed at the
order's price and in shares (in brackets). The median error is 0 for every model at
every age. Samples are taken while the order is unfilled and its level is there: 82,021
at 1 s, 17,513 for queue_none at 60 s.

| age | queue_none | queue_power2 | queue_prorata | queue_all |
|---|---|---|---|---|
| 1 s | 0.002 (0.9) | 0.011 (10.5) | 0.018 (10.7) | 0.024 (15.6) |
| 5 s | 0.005 (4.8) | 0.038 (52.6) | 0.052 (55.5) | 0.070 (80.5) |
| 10 s | 0.009 (8.1) | 0.056 (92.0) | 0.076 (99.1) | 0.099 (140.3) |
| 30 s | 0.017 (19.2) | 0.079 (187.0) | 0.097 (207.2) | 0.123 (283.1) |
| 60 s | 0.021 (28.5) | 0.085 (208.9) | 0.099 (239.3) | 0.124 (306.4) |

**P&L error, ticks per order at 60 s** (an estimator's mean value minus truth's, over
every placement; a positive error overstates P&L), with the 95% interval from 10,000
bootstrap resamples over stocks. QV's interval reaches 0 over the 50 stocks, so no error
is stated as a multiple of QV (D28). For scale, the mean half-spread is 7.31 ticks.

| estimator | P&L error | 95% interval | fill rate minus truth's |
|---|---|---|---|
| on_touch | 0.088 | [−0.006, 0.219] | 0.123 |
| on_through | −0.066 | [−0.166, −0.010] | −0.085 |
| queue_none | −0.025 | [−0.071, −0.002] | −0.015 |
| queue_power2 | −0.007 | [−0.035, 0.011] | 0.041 |
| queue_prorata | −0.003 | [−0.031, 0.016] | 0.045 |
| queue_all | 0.006 | [−0.024, 0.024] | 0.048 |
| l3_fifo | 0.0004 | [−0.0005, 0.0014] | −0.0005 |

**queue_none is closest to the true queue position yet the most pessimistic queue model
in P&L.** Its 60 s position error is 0.021 of the level, and its P&L error is −0.025
ticks (95% interval [−0.071, −0.002]), the only queue model whose interval lies below 0.
This run does not say why.

**Claim 1 (primary): NOT HELD (undefined).** It predicted that a fill-on-touch backtest
overstates P&L by at least 0.5 of QV. QV at 60 s is 0.088 ticks with a 95% interval of
[−0.0058, 0.219], which reaches 0. The claim is therefore undefined, and the frozen text
counts undefined as not held. on_touch's P&L error equals QV here. That is by
construction, not a finding: on_touch's rule is close to the front order's, which the
prediction's addendum said before the run.

QV's interval also reaches 0 at the shorter markouts: at 1 s ([−0.038, 0.225]) and 10 s
([−0.031, 0.212]).

**Why QV is near 0 here: a hypothesis, not tested.** The mean half-spread is 7.31 ticks
and only 3 of the 50 stocks are large-tick, so queue position may be cheap on this day.
Testing that needs a large-tick venue or day; this run does not. The five held-out days
below are large-tick stocks on Nasdaq, not on BX.

The other claims, as scored:

- Claim 2 held: on_through's fill rate minus truth's is −0.085 (95% interval [−0.118,
  −0.056]), and it fills at 0.0010 of truth's rate. The prediction's reason, stated
  before the run: it fills only on a print past p, which a regular order at the best
  sees only when a sweep goes through its level.
- Claim 3 missed: queue_all's interval [−0.024, 0.024] includes 0; and the largest
  absolute P&L error of the four queue models is queue_none's (−0.025), not queue_all's
  (0.006).
- Claim 4 not held (undefined, because QV's interval reaches 0). Observed: l3_fifo's
  precision against truth is 0.993 and its recall 0.987.
- Claim 5 held: 0 orders were filled first by a hidden trade while a displayed order was
  still at their price. 105 truth fills came first from a hidden trade, each in the
  nanosecond its level emptied.

Context:

- Only 3 of the 50 stocks are large-tick (one tick wide in at least half of the
  one-second samples of the stock-selection window); 15 have under 10 truth fills and 5
  have none.
- Reported, not scored, n = 3: in the large-tick group QV's 60 s interval lies above 0
  ([0.091, 0.205] ticks), on_touch's multiple of QV is 1.0 and queue_all's 0.30.
- One run on one machine (AMD EPYC 9V74, 4 vCPUs, Ubuntu 26.04.1) over one day of one
  venue. BX's own mid stands in for the NBBO, and no fees or rebates are modelled.
- Prediction (claims, bands, void rules, the addendum before the pin and the outcome
  addendum): `bench/predictions/2026-12-26-fill-grade.md`; record:
  `bench/results/fill-grade-bx-20261226.json`, scored by `scripts/fillgrade_score.py` at
  the commit tagged `fill-grade-pin`.

### Backtest fill estimators against one Nasdaq main-exchange day's true queue (2026-12-26)

The pre-registered follow-up to the BX run above asks claim 1's question again on one day
of Nasdaq's own book: the same date, 2019-12-30 (a holiday-week Monday), 50 stocks and
100,000 hypothetical orders, with the BX run's placement protocol, markout, bootstrap and
bands unchanged (D30). The design differs only in the venue; the tool reads the file
streamed instead of whole. One offload run (52025778494) on an Intel Xeon 6975P-C
GitHub-hosted VM (4 vCPUs, Ubuntu 26.04.1), at the pinned commit, scored under the frozen
rules. It read 268,744,780 messages with 0 handler anomalies. Every figure in this section
is that one day's, for those 50 stocks and 100,000 orders.

**Claim 1 (primary): NOT HELD.** QV at 60 s was −0.0587 ticks, 95% CI [−0.0995, −0.0242],
wholly below 0. The claim predicted that a fill-on-touch backtest overstates P&L by at
least 0.5 of QV. On this day on_touch understated P&L (error −0.059, 95% interval
[−0.100, −0.024]). The frozen rule scores it undefined, which counts as not held, because no
multiple of QV is formed when QV's interval does not lie above 0. The "is QV clearly
positive?" line is missed: the interval lies below 0.

**The sign is a result, not an error.** On this day, under this fill model, a queued
order's mean value at 60 s was below zero (−0.0929 ticks per order at the back of the best
level, −0.1516 at the front), and the front order's was below the back order's. Adverse
selection at the front of the queue is a plausible reading; it is an untested hypothesis.

**P&L error, ticks per order at 60 s, on this day** (an estimator's mean value minus
truth's, over every placement; a positive error overstates P&L), with the 95% interval from
10,000 bootstrap resamples over stocks. No error is stated as a multiple of QV, since QV's
interval is not above 0. For scale, the mean half-spread is 2.40 ticks. on_touch's error is
close to QV by construction, as on BX: its rule is close to the front order's.

| estimator | P&L error | 95% interval | fill rate minus truth's |
|---|---|---|---|
| on_touch | −0.059 | [−0.100, −0.024] | 0.190 |
| on_through | 0.079 | [0.055, 0.104] | −0.182 |
| queue_none | 0.014 | [0.006, 0.022] | −0.041 |
| queue_power2 | −0.013 | [−0.021, −0.004] | 0.058 |
| queue_prorata | −0.006 | [−0.015, 0.003] | 0.064 |
| queue_all | 0.003 | [−0.007, 0.013] | 0.070 |
| l3_fifo | 0.012 | [0.001, 0.022] | 0.0010 |

The other claims, as scored:

- Claim 2 held: on_through's fill rate minus truth's is −0.182 (95% interval [−0.219,
  −0.146]), and it fills at 0.058 of truth's rate.
- Claim 3 missed: queue_all's interval [−0.007, 0.013] includes 0; and the largest absolute
  P&L error of the four queue models is queue_none's (0.014), not queue_all's (0.003).
- Claim 4 not held (undefined, because QV's interval does not lie above 0). Observed:
  l3_fifo's precision against truth is 0.938 and its recall 0.943.
- Claim 5 missed: 36 regular orders were filled first by a hidden trade while a displayed
  order was still at their price. With rule (c) off, as the frozen text then requires for
  the headline metrics, QV at 60 s is −0.0557 (95% interval [−0.0948, −0.0228]) and
  on_touch's P&L error at 60 s is −0.056 (95% interval [−0.095, −0.022]).

**Dispatches.** Two, both from the pinned commit (tag `fill-grade-nasdaq-pin`), at most
three allowed. The first (52025178772) has no result: lane B cancelled it during the
download, before any figure, because its 30-minute limit was judged too short. The download
had not finished after 181 s, so its rate was under 19.5 MB/s, and twice a pessimistic
estimate of the job came to more than 30 minutes. Its log holds the commit, the OS line and
the server's head line for the file, nothing more; the record lists it as `no_result`, and
it counts toward the three. The second (52025778494) is the result. It ran with a 90-minute
limit, a change from the 30 in the frozen job line made after the first dispatch under the
rule that a limit is at least twice a pessimistic estimate, before any figure existed. It took
1,008 s in all, so the first would have fit in 30 minutes: its download and checksum took
888 s, about 4 MB/s. Both
logged the same head line (size, ETag, Last-Modified); the second logged the file's sha256,
which the record holds, and passed the size and gzip CRC checks. No further day was taken for
this study; the five held-out days (D32) are the next section.

Context, each figure reported, not scored:

| figure, this day | value |
|---|---|
| QV at 1 s (95% interval) | 0.0071 [−0.0196, 0.0384], spans 0 |
| QV at 10 s (95% interval) | −0.0649 [−0.1051, −0.0301] |
| large-tick stocks (reported, not scored, n = 23): QV at 60 s, beside Moallemi and Yuan's Table 3 range as a comparison | −0.0072 [−0.0291, 0.0165], spans 0; their range: gap 0.05 to 0.17 ticks, nine large-tick Nasdaq stocks, 2013; their values count Nasdaq's 0.3-tick rebate in an order's premium (half-spread plus rebate, D32), ours count none (D28), and a credit on every fill moves the gap by the credit times the difference in fill rates (D32), so the two are not like for like |
| peak live orders in the book | 1,924,078 |
| tool peak RSS / lowest MemAvailable, KB | 376,888 / 14,524,848 |

**The two days side by side**, one run each on the same date, the same metric names. The
design is the same except the venue, and BX's thin-stock limit (stocks with under 10 truth
fills) does not apply to this day.

| metric | BX (51936966759) | Nasdaq main exchange (52025778494) |
|---|---|---|
| runner (outcomes do not depend on it; no timings compared) | AMD EPYC 9V74 | Intel Xeon 6975P-C |
| messages read | 29,156,757 | 268,744,780 |
| hypothetical orders | 99,904 | 100,000 |
| QV at 60 s (95% interval) | 0.088 [−0.0058, 0.219] | −0.0587 [−0.0995, −0.0242] |
| on_touch P&L error at 60 s | 0.088 | −0.059 |
| regular / front fill rate | 0.085 / 0.208 | 0.193 / 0.382 |
| mean half-spread, ticks | 7.31 | 2.40 |
| stocks with under 10 truth fills | 15 | 0 |
| l3_fifo precision / recall | 0.993 / 0.987 | 0.938 / 0.943 |
| claims 1 / 2 / 3 / 4 / 5 | not held (undefined) / held / missed / not held (undefined) / held | not held (undefined) / held / missed / not held (undefined) / missed |
| tool peak RSS, KB | 1,531,256 (file read whole) | 376,888 (file streamed) |

Limits:

- One run on one machine over one day of one venue (2019-12-30, a holiday-week Monday).
  Nasdaq's own mid stands in for the NBBO, and no fees or rebates are modelled.
- Prediction (claims, bands, void rules, the addenda before the pin and the outcome
  addendum): `bench/predictions/2026-12-26-fill-grade-nasdaq.md`; record:
  `bench/results/fill-grade-nasdaq-20261226.json`, scored by
  `scripts/fillgrade_nasdaq_score.py` at the commit tagged `fill-grade-nasdaq-pin`.

### Fill-on-touch on five held-out Nasdaq days, net of the add rebate (2027-01-01)

**Not held:** on five held-out Nasdaq days, net of Nasdaq's add rebate, three of the four
conditions failed. QV, the value of queue position, was 0.0069 ticks per placement in each
day's 50 most active large-tick stocks (95% interval [−0.0026, 0.0163], above 0 on four of
the five days). The interval resamples stocks: 115 distinct ones over 250 stock-days, 59 of
them on one day only. QV's pooled interval does not lie above 0; QV is not above 0 on every
day; the pooled interval of on_touch's P&L error less half of QV does not lie above 0. This
is Project B's third null, after one BX day and one Nasdaq day, and by D32 it closes the
question on this data.

| credit on every fill | verdict | QV, ticks [95% interval] | days with QV above 0 | on_touch's P&L error [95% interval] | error less 0.5 × QV [95% interval] |
|---|---|---|---|---|---|
| **primary: base credit by listing market** ($0.0015 or $0.0020 a share) | **not held** | 0.0069 [−0.0026, 0.0163] | 4 of 5 | 0.0072 [−0.0024, 0.0166] | 0.0038 [−0.0010, 0.0085] |
| gross, no credit | **not held** | −0.0263 [−0.0367, −0.0160] | 0 of 5 | −0.0260 [−0.0365, −0.0157] | −0.0129 [−0.0182, −0.0077] |
| $0.0015 on every fill | **not held** | 0.0012 [−0.0088, 0.0111] | 4 of 5 | 0.0015 [−0.0085, 0.0114] | 0.0009 [−0.0042, 0.0058] |
| $0.00305 on every fill: a reported line, the highest credit in the tier table for displayed orders other than Supplemental or Designated Retail Orders, before add-on credits, which a member must earn by volume; the claim used the base credit | **held** | 0.0296 [0.0199, 0.0392] | 5 of 5 | 0.0300 [0.0203, 0.0396] | 0.0152 [0.0102, 0.0200] |

**Before any credit, QV is negative.** Gross QV is below 0 on all five days, and its whole
interval is below 0: −0.0263 [−0.0367, −0.0160] ticks. The credit term, 0.0331 ticks, is
larger than that loss of 0.0263, which is why the net estimate is positive. That is
arithmetic from the record, not a cause.

The $0.00305 line held, but it is a reported line and not the claim: it is the highest
credit in the tier table for displayed orders other than Supplemental or Designated Retail
Orders, before add-on credits, which a member must earn by volume, and the claim used the
base credit, on which it is not held.

**The stock group and the net measure were chosen after two seen days.** The project's first
two studies (one BX day, one Nasdaq day) tested a gross claim on the most active stocks, and
neither held. Large-tick stocks (spread one cent in at least half of the samples of the
first half-hour) and the add credit were picked with those figures in view, so these five
days, which no project had read, were the test. They can be scored once.

One pre-registered job (offload run 53160811928, dispatch one of at most three, at the
commit tagged `fill-grade-heldout-pin`) on a GitHub-hosted VM (AMD EPYC 7763 64-Core
Processor, 4 vCPUs). It placed 500,000 hypothetical orders, with the placement protocol,
fill rules and 60 s markout of the two studies above. Every fill of every arm is credited
what Nasdaq pays a member on no volume tier for adding displayed liquidity (D32). The
interval is a bootstrap over stocks across days, 10,000 resamples. QV, on_touch's error, the
credit term and their interval ends are rounded down, so a loss is never shown smaller than
it is; the front order's and on_touch's fill rates are rounded down too, and the back
order's is rounded up.

| day | QV net, ticks | QV gross | fill rate, back / front of the queue | messages |
|---|---|---|---|---|
| 2020-01-30 | 0.0082 | −0.0259 | 0.2752 / 0.4641 | 423,285,709 |
| 2019-10-30 | 0.0137 | −0.0191 | 0.2734 / 0.4528 | 293,989,079 |
| 2019-08-30 | 0.0081 | −0.0257 | 0.2468 / 0.4330 | 310,317,357 |
| 2019-07-30 | 0.0208 | −0.0129 | 0.2810 / 0.4647 | 282,229,684 |
| 2019-03-27 | −0.0162 | −0.0478 | 0.2300 / 0.4074 | 422,264,305 |

QV net is below 0 on 2019-03-27. This study does not explain it.

QV net is QV gross plus the credit term: 0.0069 [−0.0026, 0.0163] is −0.0263 [−0.0367,
−0.0160] plus 0.0331 [0.0316, 0.0347] ticks. Each part is rounded down, so the printed
values need not add (here they give 0.0068), and the three intervals are separate bootstrap
intervals, each with its own percentiles over the same resamples, not sums. The credit term
is the credit times the difference in fill rates: the front order filled on 0.4444 of
placements, the back order on 0.2613 and on_touch on 0.4449. on_touch's rule is close to the
front order's by construction, so once QV is above 0 the third condition adds almost
nothing.

Reported, not scored:

- A Student's t interval over the five daily values of QV net: [−0.0104, 0.0242].
- QV net at 1 s: 0.0282 [0.0179, 0.0391]; at 10 s: 0.0145 [0.0057, 0.0239].
- Stock-days by listing market: 93 Nasdaq, 73 NYSE, 84 other exchanges, 0 on the fallback
  credit.
- Stocks present on one, two, three, four and five days: 59, 17, 14, 10, 15.
- Eligible large-tick stocks a day: 630 to 754; the most active fifty were taken. Handler
  anomalies: 0 on every day.

Limits:

- Five days Nasdaq chose to publish as samples, at or near month ends, from March 2019 to
  January 2020: not a random sample of days. One is a Federal Reserve statement day, one the
  day before a statement, one the day after.
- Nasdaq's own book and mid, not the NBBO: a fill here says nothing about a better price
  elsewhere, and large-tick is by this venue's spread alone.
- One flat base credit per listing market: no volume tier and no other fee. The credit lines
  were read in three filings and not found changed in ten more. Two more from the search
  were not read: one exhibit is not served, and one filing is about on-close cutoff times.
  The list of filings is from a full-text search, not an index.
- A hypothetical order has no size and no market impact; hidden liquidity is seen only as
  trades; the markout is 60 s. Nasdaq publishes no checksum for these files, so they were
  checked as undamaged, not authenticated.
- Prediction (claim, credits, void and finding rules, the addendum before the pin, the
  results and the corrections to their wording):
  `bench/predictions/2026-12-30-fill-grade-heldout.md`; record:
  `bench/results/fill-grade-heldout-20270101.json`, scored by
  `scripts/fillgrade_heldout_score.py`; this section is printed by
  `tools/exchange_tools/heldout_text.py`.

### The matching core against Liquibook on the BX day (2026-12-30)

**Primary held, and Liquibook was the faster book.** The primary claim held, in the
frozen wording: "about as fast as Liquibook on a real day (BX, 2019-12-30): ours/Liquibook 0.78",
inside the predicted 0.6 to 1.6 (0.78 with this repo's book first in its pair, 0.79 with
Liquibook first). The BX day here is the 24 stocks with the most add orders, not the whole day. Liquibook was the faster book on that day: 13.99 against our 11.01 million
operations/s. Per class, ours/Liquibook 0.42 and 0.41: **the add and match claims missed**,
below their band of 0.5 to 2.0, in the frozen wording "Liquibook is faster on add on the
real day" and "Liquibook is faster on match on the real day" (more than twice as fast on
both). Ours was faster on cancel, 1.57 (held). 6 of the 8 pre-registered
claims held. One pre-registered run on an AMD EPYC 9V74 GitHub-hosted VM (4 vCPUs,
`Ubuntu 26.04.1`, `GCC 15.2.0 -O3`, one binary for both books), offload run `52677414668`,
the first dispatch at the pin `book-h2h-pin`. Every figure is a ratio of the two books
measured in the same job, in alternating processes (ABBA, one book per process, pinned).

In the table, "BX day" is the 24 stocks with the most add orders.

| Claim, ours/Liquibook | Pooled | Ours first / Liquibook first | Band | Verdict |
|---|---|---|---|---|
| BX day, blended (primary) | 0.78 | 0.78 / 0.79 | 0.6 to 1.6 | held |
| BX day, add | 0.42 | 0.43 / 0.42 | 0.5 to 2.0 | **missed**, below |
| BX day, match | 0.41 | 0.41 / 0.42 | 0.5 to 2.0 | **missed**, below |
| BX day, cancel | 1.57 | 1.56 / 1.56 | 0.5 to 2.0 | held |
| BX day, replace | 0.71 | 0.71 / 0.71 | none | recorded, no claim or band |
| BX day, reject | 0.19 | 0.17 / 0.20 | none | recorded, no claim or band |
| Deep-book stress case (synthetic flow, about 20,000 orders a side), blended | 75.69 | 74.72 / 76.49 | at least 10; 30 to 300 reported | held, inside 30 to 300 |
| Phases, cancel | 30.22 | 30.54 / 28.94 | at least 5; 8 to 60 reported | held, inside 8 to 60 |
| Phases, add | 3.05 | 3.03 / 3.05 | at least 1.5 | held |
| Phases, match | 1.84 | 1.91 / 1.73 | at least 1.0 | held |

- **Replace and reject, recorded with no claim or band:** Liquibook was faster on both, ours/Liquibook 0.71 on replace and 0.19 on reject.
- **The per-class figures** come from the per-op passes (each op between two counter
  stamps, the stamps' own cost taken out); the blended figures from the wall-clock passes.
  Per-op latency on the BX day, beside the class claims and not a claim, stamp cost
  included: add p50 181 ns and p99 331 ns for ours, 80 ns and 145 ns for Liquibook; match
  181 ns and 321 ns for ours, 70 ns and 180 ns for Liquibook; cancel 61 ns and 201 ns for
  ours, 90 ns and 195 ns for Liquibook.
- **Allocations per op**, from a separate untimed build: Liquibook 0.50 on the BX day, ours
  none (its pool is sized up front).
- **Differences between the two books, disclosed and not tested as causes**: this repo's
  book checks each new id against its id map and its id history (the duplicate check),
  checks each price against the book's price band, applies self-trade prevention (the
  harness gives every new order its own account, so it never fires, but the check runs),
  and writes an event per outcome to its event sink. Liquibook's side finds an order
  through the adapter's direct-index table and keeps each side's price levels in a
  std::multimap. Which of these makes add and match slower is not established here; any
  reason given for it is an untested hypothesis.
  The attribution after the run, by diagnostic builds: [below](#why-add-and-match-were-slower-than-liquibooks-the-attribution-2026-12-30).
- **The same stream for both books**: before timing, a rewrite gives every new order its
  own account and turns a same-price smaller replace into a cancel and a new order, so
  neither book's in-place reduce is timed. A parity gate compared the two books' fills,
  rejects and cancels op by op on all four streams before any timing.
- **Scope**: one run on one runner model, one thread, in process (no network, no gRPC).
  The deep-book stress case is synthetic; the real day's books are shallow.
- **Known nits, accepted**: all 160 timed wall passes recorded a positive whole-pass window
  (the smallest 56.7 ms; run record), so the scorer's branch for a zero window never came
  up; a test added after the pin covers it, the scorer unchanged from the pin. The
  prediction's addendum before the pin calls `340bcaa` PR 13's head; it was the branch head
  at the run (force-pushed on 2026-12-06).
- Prediction (claims, bands, void rules, the blind dry run, the addendum before the pin,
  the result addendum): `bench/predictions/2026-12-30-book-h2h.md`; records:
  `bench/results/book-h2h-bx-20261230.json` (scored by `scripts/book_h2h_score.py`) and
  `bench/results/book-h2h-run-20261230.json` (run facts, `scripts/book_h2h_facts.py`).

### Why add and match were slower than Liquibook's: the attribution (2026-12-30)

**Resolved: the id side.** On add and match, each of three diagnostic builds on how this repo's book finds an order by its id removed at least half of the gap to Liquibook in both timed jobs, the plan's rule for **dominant**: the id map replaced by a direct table indexed by id (A6, the lookup the Liquibook adapter uses), the id map and the order pool both started at 1,024 entries instead of 65,536 (A7, so not the id map alone), and the id-map slot prefetched eight operations ahead (A8). On match, dropping the id-map lookup from the duplicate check (A1) was dominant too; on add it was not resolved. **Not resolved: most of the add gap, by the five hooked checks.** With A1 to A5 summed, the residual on add was 68.9 and 72.9 ns of a gap of 88.835 and 73.574 ns (the forward job on a Xeon 8370C, the reverse job on an EPYC 7763); on add only the id history, its lookup and its write together (A2), was resolved, and it was not dominant. The price band (A3), the self-trade compare (A4) and the event writes (A5) were not resolved on add or match. Level lookup had no arm of its own; its cost stays in the residual.

| Arm | What the build changes | add: D, ns, Xeon 8370C / EPYC 7763 | add: share of G, Xeon 8370C / EPYC 7763 | add | match: D, ns, Xeon 8370C / EPYC 7763 | match: share of G, Xeon 8370C / EPYC 7763 | match |
|---|---|---|---|---|---|---|---|
| A1 | no id-map lookup in the duplicate check | not resolved | not resolved | not resolved | 63.7 / 96.5 | 0.71 / 1.14 | **dominant** |
| A2 | no id history: its lookup answers never seen and its write keeps nothing | 19.5 / 6.1 | 0.21 / 0.08 | resolved | 20.4 / 6.2 | 0.22 / 0.07 | resolved |
| A3 | no price-band check | not resolved | not resolved | not resolved | not resolved | not resolved | not resolved |
| A4 | no self-trade compare | not resolved | not resolved | not resolved | not resolved | not resolved | not resolved |
| A5 | events counted but not written | not resolved | not resolved | not resolved | not resolved | not resolved | not resolved |
| Aall | A1 to A5 together | 23.3 / 21.2 | 0.26 / 0.28 | resolved | 95.3 / 122.0 | 1.06 / 1.44 | **dominant** |
| A6 | id map replaced by a direct table indexed by id | 121.0 / 101.8 | 1.36 / 1.38 | **dominant** | 116.1 / 109.1 | 1.29 / 1.29 | **dominant** |
| A7 | id map and order pool started small | 77.1 / 88.4 | 0.86 / 1.20 | **dominant** | 77.8 / 94.2 | 0.87 / 1.11 | **dominant** |
| A8 | id-map slot prefetched ahead | 79.2 / 86.8 | 0.89 / 1.18 | **dominant** | 60.1 / 90.6 | 0.67 / 1.07 | **dominant** |

- **How to read it**: D is the arm's time per op below the base build's (the mean of the job's two base processes), G the base's time per op above Liquibook's, both within one job; each cell and each pair is forward (Xeon 8370C) / reverse (EPYC 7763). The floor is the larger difference between a job's two base processes over both jobs: 4.59 ns on add and 5.17 ns on match. An arm is resolved when its D is above the floor in both jobs with the same sign; the two jobs differ in order and in CPU model, so that rule spans two orders and two CPU models at once. D, shares and the interaction are rounded down, toward explaining less; residuals and floors up. On match, G was 89.458 and 84.420 ns, and A1 to A5 summed were larger than it: the residual was below zero by 4.5 and 33.7 ns. The interaction (A1 to A5 removed together, less the sum of each alone) on add was 3.2 and 20.5 ns.
- **The id-side arms overlap and are not in the sum**: A6, A7 and A8 each act on the same lookup, so their D values do not add; a share above 1 means that build alone made this repo's book faster than Liquibook on that class in that job. A7 also starts the order pool small, so it does not isolate the id map.
- **What the arms do not show**: where the time goes, not why. The plan's untested hypothesis, that probing a fresh id lands on a cold cache line of an id map of 2 MiB per book, fits them: under it, A1 would remove match's gap but not add's, since an add still inserts on the same line, and that is what the arms show. Nothing measured cache misses: the hosted runners expose no hardware counters. On cancel this repo's book was faster in both jobs; cancel and the blended figures are in the record.
- **Runs**: two timed jobs at the commit carrying the plan's first addendum (`53faeb9`), every arm one process with 5 wall and 3 per-op passes, pinned, on BX (the 24 stocks with the most add orders) as in the scored run; the forward job on an `Intel Xeon Platinum 8370C` hosted runner (offload run `52705634160`), the reverse job on an `AMD EPYC 7763` (`52706276220`), so every figure is per job and the two CPU models differ from the scored run's. The order and the CPU model changed together, so the both-orders rule cannot tell an order effect from a machine effect: a resolved arm kept its sign on two machines in opposite orders, which is not a test of order alone. G differed by machine too: on add 88.835 ns on the forward job's Xeon and 73.574 ns on the reverse job's EPYC, against 84.9 ns in the scored run on the AMD EPYC 9V74. All 24 timed processes passed the parity gate: fills and book hashes equal to their job's first base process.
- **Disclosed: the dry run failed, and the budget changed before any timed run.** The blind dry run (offload run `52699187999`) stopped A6 with a segmentation fault: the stream rewrite's own engine ran before A6's shared table was sized. The fix (`8f2c5c5`) changes A6 only; every other build preprocesses to the same bytes as before it. The plan allowed a fix and a retry within three dispatches, which would have left one timed job and no attribution; the coordinator replaced the retry with none, in the plan's first addendum, before any timing existed, so the two timed jobs were dispatches two and three of three. Also before any timed run, the report's parity gate was brought in line with the plan (in the reverse job it had compared against the base that runs last).
- **The default build is unchanged**: every hook sits under `H2H_ABLATE`, which is 0 unless a diagnostic target sets it, and `tests/ablate_default_test.cpp` checks that no hook is compiled in and that the duplicate, band and self-trade checks act. The diagnostic binaries are built only with `EXCHANGE_H2H_ABLATE_BUILDS` (off by default).
- Plan (the arms, the gate, the formulas, the rules, both addenda): `bench/predictions/2026-12-30-book-h2h-attribution-plan.md`; record: `bench/results/book-h2h-attribution-20261230.json` (`scripts/book_h2h_attr_report.py build|check`). A diagnostic, not a claim: no table row. A fix, if any, comes later as its own frozen prediction.

### The id map's starting size: a default for shallow books (2026-12-30)

**What changed: one default.** Every book's id map now starts sized for 1,024 orders
(2,048 slots, 32 KiB) instead of 65,536 (2 MiB); the order pool keeps its reserve of
65,536. The map's structure, hash and probing are unchanged, and every check stays: the
duplicate check, the id history, the price band, self-trade prevention and the events. A
shallow book now probes a small table. A book that grows doubles its map as it goes, up to
the size it had before, so a deep book gains nothing and pays for the doublings. 1,024 is
the value the attribution's A7 arm used, not a tuned one. It is the default everywhere
because a map built for 65,536 orders in every book does not fit a venue with thousands of
symbols; its costs are measured below. On the server `--initial-orders N` now sets both
sizes, so `--initial-orders 65536` builds every book as before. What follows is an A/B of
main against this change, three offload jobs, not a pre-registered claim; a rematch against Liquibook comes later as its own frozen
prediction, and no claim rests on these runs.

- **The BX day (the 24 stocks with the most add orders), in process, one job on an AMD EPYC 9V45** (offload run `52752828455`):
  change/main 2.26 blended (2.29 with main first in its pair, 2.16 with the change first;
  the same build against itself, A/A, 0.93 and 0.99), and 3.25 on add, 4.05 on match, 1.10
  on cancel. In the same job ours/Liquibook was 0.73 for main and 1.67 for the change
  (1.65 with the change first, 1.70 with Liquibook first); per class 1.23 on add, 1.45 on
  match, 1.67 on cancel. Before any timing, both builds' fill and book hashes were equal on
  all four h2h streams, the change equal to Liquibook on all four, and replay's event logs
  equal on five flows (the fixture's equal to its committed hash).
- **Moved against the change, in process:** on the phases bench, cancel p50 went from 360
  to 411 ns, 1.14 (1.19 and 1.10 by order; A/A 0.99 and 1.06), and the cancel rate pointed
  the same way, 0.90, inside its A/A spread (1.02 and 0.87). Replay's p99 on a deep
  one-book flow: the change's was in the bucket from 672 to 704 ns in all four processes (its lower and upper edge),
  main's in that bucket in two of four and in the bucket below in the other two. **In its
  favour:** the phases bench's add rate, 1.49 (A/A 1.01 and 0.91), and replay on the 1M flow, 1.07 (A/A 1.00 and 0.95). The deep-book flow, the
  phases blended rate and the ptlike stream stayed inside their A/A spread.
- **How to read the latency figures**: the book_h2h per-op quantiles (phases) are exact
  ranks over every op. The replay and load-generator percentiles are histogram bucket lower
  edges: the true value can be up to 6.25% above the printed one. The server ratios below
  are medians of per-pair ratios of those raw lower edges, so each can be off by up to one
  bucket, 6.25%, either way, except the one marked as taken at bucket edges.
- **The server's binary order entry, 50,000 orders/s on a pinned shard, Intel Xeon
  6975P-C** (offload run `52755509743`; base = the same binary with
  `--initial-orders 65536`, books built as main builds them; 6 pairs with a balanced first
  arm, A/A of the default 4 pairs; median of per-pair ratios): **RTT p99 rose: 1.16 with
  the change at its bucket's upper edge over base at its lower edge, 1.10 on the raw lower
  edges** (raw, 1.13 with base first, 1.07 with the change first; A/A 1.03, by order 1.06
  and 1.03), above its A/A in both orders. p99.9 was 1.00 against an A/A of 0.95 (0.95 and 0.95 by
  order), which counts against the change under the same rule; p50 did not move. That
  input is the first million messages of the ten-shard sizing's flow, whose books hold at
  least 39,675 live orders each by then, so the change's map doubles several times per
  book inside the timed runs. Whether the doublings explain the p99 rise is an untested
  hypothesis.
- **A second e2e run, made because the first run's p99 pointed against the change**
  (offload run `52761065044`, on an AMD EPYC 7763, a different model; 12 pairs, A/A 6
  pairs, new seeds, its decision rule written before dispatch): **not reproduced in a
  second run** for p99, p99.9 or max. p99 was 0.94 against an A/A of 6.46, p99.9 1.05
  against 1.59, max 0.9653 against an A/A of 0.9651 (above its A/A in one order only, 0.9802
  against 0.9656 with the change first and 0.9497 against 0.9645 with base first, so not
  reproduced by the rule). On that runner each
  run's p99 fell in one of two modes about six times apart, in both arms and in the A/A,
  so this run's floor is far too wide to see a shift the size of the first run's: it
  neither confirms nor clears it. Both runs pooled (secondary): p99 1.06 against an A/A of
  1.09.
- **Memory: a cost of the default.** With the id map starting small, the slope of shard
  memory over resting orders (`scripts/mem_per_order.py`, 24 books, 943,876 resting) was
  128.6 bytes per resting order against 74.9 for books built as before, on the Xeon
  6975P-C: the slope now includes each map growing from 32 KiB to 2 MiB at this depth.
  Final resident memory was 222.3 against 220.0 MB. The README's 76.0 bytes per resting
  order (below) reproduces only with `--server-arg=--initial-orders --server-arg=65536`;
  the 74.9 here is on a different CPU model (Xeon 6975P-C against the fold A/B's EPYC 9V45).
- **The ten-shard cell** (1M orders/s offered for 10 s on one runner, ABBA, two runs per
  arm): RTT p99 56.6 and 62.9 ms for base (bucket lower edges), 63.0 and 65.1 ms for the
  change (bucket upper edges). No A/A ran on this cell, so these four runs have no floor to
  be read against. The scored ten-shard configuration passes
  `--initial-orders 524288`, which now sets both sizes, so it is unaffected.
- **Reproducing an older result**: every server result committed before 2026-12-30 ran with
  each book's id map built for 65,536 orders, which is `--initial-orders 65536` today.
  These harnesses can pass it: `ten_shards_cell.py --server-arg` (and `ten-shards.yml`'s
  `server_args`), `mem_per_order.py --server-arg`, `e2e_profile.py --base-args` and
  `--change-args`, `server_cpu_breakdown.py --server-args`; `tenshard_diag.py` adds it
  itself, and the scored ten-shard run's `--initial-orders 524288` already sets both sizes.
  These cannot pass it yet, so they reproduce an older result only at that result's own
  commit: `uv run e2e`, `m4_3shard.py`, `soak`, `compete-week`, `chaos`, the multi-host
  cell, `trace_cost_ab.py`, and `md_trace_profile.sh` and `udp_cost_profile.sh` (their
  server flags are fixed per configuration inside the script), and the in-process tools
  `replay`, `book_h2h` and `handoff_bench`, which have no server flags.
- Jobs: `scripts/idmap_ab_job.sh --stage inproc|server [--only e2e]`; record:
  `bench/results/idmap-ab-20261230.json` (`scripts/idmap_ab_report.py build|check`). A
  diagnostic A/B, not a claim; its headline row gives the costs beside the gain.

### The matching core against Liquibook, the rematch after the id-map change (2026-12-31)

**One reading missed: Nasdaq match on the AMD EPYC 9V45.** On the 24 most active stocks of the Nasdaq day of 2019-12-30, the match reading (>= 1 on the ratio and both order groups) read no: ours/Liquibook 0.91, in the frozen wording "about as fast as Liquibook on match (ours/Liquibook 0.91)"; on the Xeon 6975P-C it read yes, 1.05. On the BX day (the 24 stocks with the most add orders) every claim and target reading held on both CPU models, an Intel Xeon 6975P-C and an AMD EPYC 9V74, each CPU model scored alone; the scorer's frozen wording, for the BX day on these two CPU models, in process, one thread: "Against Liquibook on a real day (BX, 2019-12-30), on AMD EPYC 9V74 80-Core Processor and Intel(R) Xeon(R) 6975P-C: faster than Liquibook on all operations (ours/Liquibook 1.52 to 1.87); faster than Liquibook on add (ours/Liquibook 1.13 to 1.22); faster than Liquibook on match (ours/Liquibook 1.18 to 1.20); faster than Liquibook on cancel (ours/Liquibook 1.49 to 1.72)." All operations is the whole stream's pooled throughput over wall-clock time, not every operation type: Liquibook is faster on rejects (0.20 to 0.46 on the BX day; no claim). This is the same harness, streams and Liquibook commit as [the run of 2026-12-30](#the-matching-core-against-liquibook-on-the-bx-day-2026-12-30), rerun at the merge of #252, which [starts every id map small](#the-id-maps-starting-size-a-default-for-shallow-books-2026-12-30); ([prediction](bench/predictions/2026-12-31-book-h2h-rematch.md), [record](bench/results/book-h2h-rematch-20261231.json), [run facts](bench/results/book-h2h-rematch-run-20261231.json)).

In the first table, "BX day" is the 24 stocks with the most add orders.

| Claim, ours/Liquibook (each CPU model scored alone) | Xeon 6975P-C: pooled (ours first / Liquibook first) | EPYC 9V74: pooled (ours first / Liquibook first) | Band | Verdict |
|---|---|---|---|---|
| BX day, all operations | 1.87 (1.87 / 1.86) | 1.52 (1.51 / 1.53) | 1.29 to 2.20 | held on both |
| BX day, add | 1.22 (1.22 / 1.22) | 1.13 (1.13 / 1.13) | 0.80 to 1.87 | held on both |
| BX day, match | 1.18 (1.18 / 1.18) | 1.20 (1.19 / 1.21) | 0.96 to 2.14 | held on both |
| BX day, cancel | 1.49 (1.47 / 1.50) | 1.72 (1.72 / 1.72) | 1.27 to 2.20 | held on both |
| BX day, replace | 1.56 (1.57 / 1.56) | 1.40 (1.37 / 1.40) | none | recorded, no claim or band |
| BX day, reject | 0.46 (0.50 / 0.45) | 0.20 (0.19 / 0.20) | none | recorded, no claim or band |
| Kept: Deep-book stress case (synthetic flow), blended | 122.75 (119.98 / 124.02) | 73.65 (68.77 / 75.45) | at least 10 | held on both |
| Kept: Phases, cancel | 45.02 (45.02 / 43.79) | 27.62 (27.33 / 27.93) | at least 5 | held on both |
| Kept: Phases, add | 3.42 (3.42 / 3.37) | 2.90 (2.91 / 2.91) | at least 1.5 | held on both |
| Kept: Phases, match | 1.59 (1.52 / 1.69) | 1.73 (1.70 / 1.73) | at least 1 | held on both |

| Nasdaq stocks, ours/Liquibook (each CPU model scored alone) | EPYC 9V45: pooled (ours first / Liquibook first) | Xeon 6975P-C: pooled (ours first / Liquibook first) | Reading | Verdict |
|---|---|---|---|---|
| All operations | 2.42 (2.40 / 2.49) | 2.76 (2.73 / 2.77) | at least 1.2 | yes on both |
| Add | 1.33 (1.33 / 1.39) | 1.47 (1.48 / 1.45) | at least 1 | yes on both |
| Match | 0.91 (0.90 / 0.96) | 1.05 (1.05 / 1.05) | at least 1 | **missed** on the EPYC 9V45, yes on the Xeon 6975P-C |
| Cancel | 2.65 (2.58 / 2.75) | 2.63 (2.64 / 2.62) | at least 1 | yes on both |
| Replace | 1.80 (1.77 / 1.87) | 1.95 (1.96 / 1.96) | none | recorded, no claim or band |
| Reject | 0.70 (0.67 / 0.73) | 0.76 (0.73 / 0.79) | none | recorded, no claim or band |

- **Which classes carry a claim:** on the BX day (the 24 stocks with the most add orders) all operations, add, match and cancel carry a claim with a band, and on the Nasdaq stocks the same four carry a reading; replace and reject carry neither and are only recorded.
- **Throughput, BX day** (the 24 stocks with the most add orders; each CPU model scored alone): ours 27.38 against Liquibook's 14.62 million operations/s on the Xeon 6975P-C, 21.58 against 14.13 on the EPYC 9V74.
- **Liquibook is faster on reject on every scored job** (recorded, no claim or band; each CPU model scored alone): ours/Liquibook 0.46 and 0.20 on the BX day (Xeon 6975P-C, EPYC 9V74), where 417 of the 4,839,295 timed operations are rejects, and 0.70 and 0.76 on the Nasdaq stocks (EPYC 9V45, Xeon 6975P-C), where 8,359 of the 25,666,475 are.
- **The four dispatches,** at the tag `book-h2h-rematch-pin`, none void: BX `52993862475` (Xeon 6975P-C) and `52997260247` (EPYC 9V74), where the BX stage stopped by its rule once two models were scored; Nasdaq `52999449319` (EPYC 9V45) and `53001622668` (Xeon 6975P-C). The prediction gave the Nasdaq stage a cap and no stopping rule; the coordinator ruled after the pin and before any reading that both Nasdaq jobs are dispatched and scored once, whatever the first gave. Nasdaq job 1 was dispatched at 16:27:02Z on 2026-12-31 and the ruling was recorded at 16:27:25Z, before that job had finished, in the coordinator's notes and the dispatch ledger, which are not in the repo: the ruling came before any reading, not before job 1.
- **The all-operations ratio is not a mean of the class ratios:** on the Xeon 6975P-C it is above every class (1.87 on BX, the highest class replace at 1.56; 2.76 on Nasdaq, the highest cancel at 2.63). Reject is below the all-operations ratio and below 1 on every scored job, each CPU model scored alone (0.20 to 0.76). The definitions differ: all operations is operations over wall-clock time in wall passes with no per-operation stamps; a class is its count over summed per-operation time in separate passes, two stamps around each operation, less the stamps' measured cost. Why the gap runs this way is not tested. In the original run the all-operations ratio lay inside its class range.
- **Against the prediction:** it expected Nasdaq add and match below BX's; add came out higher (1.33 and 1.47 against 1.13 and 1.22, across the two stages' CPU models, each pair lowest first), so that expectation was wrong; match came out lower and cancel higher, as expected.
- **The EPYC 9V74 ran in both runs:** 0.78 on 2026-12-30, 1.52 here. Two runs on different days at two commits with #252 between them; not a scored comparison.
- **CPU models new to this head-to-head:** the Xeon 6975P-C and the EPYC 9V45; the EPYC 9V74 was the original's model, and the attribution ran on an EPYC 7763 and a Xeon Platinum 8370C.

### The ITCH handler against CppTrader's order books on the BX day (2026-12-31)

**Both L2 claims missed, each above its band.** A miss in this repo's favour is still a miss: the bands were wrong. Each figure is CppTrader's ns per message over ours, each job scored alone. Against CppTrader's optimized L2 variant (price levels only) it is 3.12 on the EPYC 9V45 and 2.05 on the EPYC 7763, over the band of 0.5 to 2.0 on both; against its aggressive L2 variant (price levels only) 2.03 on the EPYC 9V45, over the band of 0.4 to 1.8, and 1.15 on the EPYC 7763, inside it. The claims ask for the band on every scored job. In the frozen wording: "2.05x faster than CppTrader's optimized L2 variant, which keeps price levels only" and "1.15x faster than CppTrader's aggressive L2 variant, which keeps price levels only". The two variants are benchmark programs in CppTrader's repository that keep no queue of orders, so they do less work than this repo's handler does.

**The primary claim held**: at least 2.0 against each of four builds of CppTrader's L3 order book, which keeps every order in queue order as this repo's handler does, pooled and in each run order, on both CPU models. In the frozen wording: "2.30x faster than CppTrader's L3 order book (MarketManager) at building every stock's order book from one day of Nasdaq BX ITCH (2019-12-30, 29.2M messages), against its fastest build, on 2 CPU models" ([prediction](bench/predictions/2026-12-31-itch-h2h.md), [record](bench/results/itch-h2h-bx-20261231.json), [run facts](bench/results/itch-h2h-run-20261231.json)).

| Block, CppTrader's time over ours (each job scored alone) | EPYC 9V45: pooled (ours first / CppTrader first) | EPYC 9V45: ns per message, CppTrader's / ours | EPYC 7763: pooled (ours first / CppTrader first) | EPYC 7763: ns per message, CppTrader's / ours | Claim and band | Verdict |
|---|---|---|---|---|---|---|
| CppTrader's optimized L2 variant (price levels only) | 3.12 (3.13 / 3.02) | 97.1 / 31.1 | 2.05 (2.05 / 1.92) | 112.0 / 54.6 | claim 2, 0.5 to 2.0 | **missed**: above the band on both |
| CppTrader's aggressive L2 variant (price levels only) | 2.03 (2.03 / 2.04) | 63.0 / 31.1 | 1.15 (1.15 / 1.16) | 74.6 / 64.5 | claim 2, 0.4 to 1.8 | **missed**: above the band on the EPYC 9V45, inside it on the EPYC 7763 |
| CppTrader's L3 order book (MarketManager), its documented Release build | 2.42 (2.45 / 2.40) | 77.7 / 32.2 | 2.56 (2.54 / 2.57) | 130.4 / 50.9 | claim 1, at least 2.0 | held on both |
| CppTrader's L3 order book (MarketManager), its Release build on a reused manager | 2.30 (2.26 / 2.42) | 73.2 / 31.8 | 2.73 (2.73 / 2.73) | 140.6 / 51.5 | claim 1, at least 2.0 | held on both |
| CppTrader's L3 order book (MarketManager), built with link-time optimization | 2.70 (2.70 / 2.69) | 85.2 / 31.5 | 2.79 (2.69 / 2.79) | 144.7 / 51.9 | claim 1, at least 2.0 | held on both |
| CppTrader's L3 order book (MarketManager), built with link-time optimization, on a reused manager | 2.55 (2.55 / 2.55) | 77.7 / 30.5 | 2.75 (2.88 / 2.66) | 156.0 / 56.6 | claim 1, at least 2.0 | held on both |
| Small-start: this repo's handler started small, over itself as built (no CppTrader in it) | 1.24 | 39.0 / 31.3 | 0.93 | 60.9 / 65.4 | none | recorded, no claim or band |

- **Scope:** the whole Nasdaq BX day of 2019-12-30, every stock, one thread, in process, CppTrader at the pinned commit `d9625c8`, on two GitHub-hosted VMs. Both sides are built into one program per block and run in alternation, one process at a time, in both orders; both run orders are in the table. Before anything was timed, each CppTrader build's books were checked against ours at checkpoints through the day: the L3 builds order by order, the L2 variants on the price levels they keep. Ratios round down, our ns per message up and CppTrader's down; in the small-start row both sides are ours, so both round up.
- **This repo's own figure on these runners:** 31.5 ns per message on the EPYC 9V45 and 53.2 on the EPYC 7763, each job scored alone (claim 3, 30 to 90, held). It belongs to these runners and is not set against the Apple M4 figure in the headline table.
- **Our own figure moved on the EPYC 7763.** This is not scorer output; it was read after the scoring, from the run facts, each job scored alone. The medians of our processes run from 49.1 to 67.7 ns per message there, against 29.9 to 33.4 on the EPYC 9V45. On the EPYC 7763 they were 50.5 to 52.6 in the first block and highest in the last two: 60.2 to 67.7 beside the aggressive L2 variant and 65.1 to 65.6 beside small-start. So the 1.15 against the aggressive variant comes from a block in which ours was slow. That variant ran in no other block, so this run cannot say whether it was slowed as well; the 1.15 stands as printed and no adjusted figure is given. The cause is not known.
- **The re-read rule, applied to the small-start block.** The prediction has a verifier re-read an arm before any README line when a ratio is above 8 or below 1 in any block. The scorer's own re-read list, which covers the blocks against CppTrader, was empty. Small-start on the EPYC 7763 is 0.93, our handler against itself, and the rule was applied to it as written. The verifier found one program on the same messages, passes and clock, with only the three starting sizes changed; started small it does more work, not less (its order pool grew 6 times a pass, its level pool 5 and its reference table 4, against none as built), and no claim reads it.
- **The dispatches,** at the tag `itch-h2h-pin`, none void: `53014565106` (EPYC 9V45) and `53017641649` (EPYC 7763), where the series stopped by its rule, two CPU models being scored. No timed pass was hit by the disturbance rule.

### Replicated order entry against etcd, fsync on both (2026-12-31)

**The primary claim missed.** In the frozen wording: "Not held: this repo's replicated order entry (New limit orders, through the same gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 300 ms: under 1.5x etcd's in 10 of 12 run orders (1.18x to 1.61x etcd's, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 7 of 12 run orders; client-limited rates at this bound: ours in 11, etcd in 12 of 12 run orders; ours did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines." ([prediction](bench/predictions/2026-12-30-repl-h2h-etcd.md), [record](bench/results/repl-h2h-etcd-2027-01-01.json), [facts read after the series](bench/results/repl-h2h-etcd-facts-2027-01-01.json) and [more of them](bench/results/repl-h2h-etcd-facts-2-2027-01-01.json))

**The 100 ms and 20 ms claims missed too.** In the frozen wording: "Not held: this repo's replicated order entry (New limit orders, through the same gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 100 ms: under 1.5x etcd's in 10 of 12 run orders (1.19x to 1.64x etcd's, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 12 of 12 run orders; client-limited rates at this bound: ours in 12, etcd in 12 of 12 run orders; ours did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines." And: "Not held: this repo's replicated order entry (New limit orders, through the same gRPC client as etcd) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 20 ms: under 1.5x etcd's in 10 of 12 run orders; every rate etcd failed was client-limited in 2 of 12 run orders, so its capacity is not bounded; ours acknowledged 8,000/s (0.92x to 1.28x etcd's in the 10 run orders with a ratio, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 10 of 12 run orders; client-limited rates at this bound: ours in 12, etcd in 12 of 12 run orders; etcd's upper bound was moved past client-limited rates in 2 of 12 run orders; ours did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines." The 0.92x is a loss: with p99 under 20 ms etcd came out ahead in 2 run orders.

**Neither side held its own highest passing rate for 60 s** (read after the series, part of no claim; each job measured alone). After its ladders each gRPC side ran again for 60 s at its own highest passing rate of the job, two attempts at most; the prediction gave each side 0.6 to hold it in every job, and both failed in 6 of 6. The two sides were offered different rates: ours 21,668 to 45,255/s, etcd 16,000 to 28,100/s. Ours acknowledged 10,052 to 23,843/s and etcd 15,842 to 23,365/s; our worse attempt was below etcd's worse one in 6 of 6 jobs, and our better one below etcd's better one in 3 of 6. Of what it was offered, ours acknowledged 39.2% to 96.9%, and etcd 70.4% to 99.7%. Ours failed 11 of its 12 attempts by acknowledging under 99% of what was offered and 1 by failed requests; etcd failed all 12 of its by failed requests, and the client was late by the client-limited rule at 300 ms in all 12 of those and in 0 of ours. Any failed request fails an attempt: etcd's failed requests were 0.38% to 15.03% of what it was offered, and under 1% in 6 of its 12 attempts. The client counts as late when the p99 of its send lag is over 30 ms, a tenth of the bound, read at the upper edge of its histogram bucket; in etcd's 12 attempts that reading was 56.6 ms to 13,958 ms. The ratios come from 15 s windows, and this run does not show a lead holding for 60 s.

| Job, 60 s rungs (each job measured alone) | CPU model | Ours: offered/s | Ours: acknowledged/s, two attempts | etcd: offered/s | etcd: acknowledged/s, two attempts |
|---|---|---|---|---|---|
| 1 | EPYC 7763 | 23,629 | 12,279 and 10,556 | 16,708 | 16,553 and 16,318 |
| 2 | EPYC 7763 | 21,668 | 21,000 and 11,883 | 16,000 | 15,921 and 15,939 |
| 3 | EPYC 9V45 | 38,055 | 16,053 and 14,936 | 26,908 | 18,918 and 22,305 |
| 4 | EPYC 7763 | 24,675 | 12,352 and 10,296 | 16,708 | 16,507 and 16,550 |
| 5 | EPYC 7763 | 22,627 | 10,052 and 16,720 | 16,000 | 15,848 and 15,842 |
| 6 | Xeon 6975P-C | 45,255 | 23,843 and 18,841 | 28,100 | 23,280 and 23,365 |

**Our gRPC arm failed the rule's leader check under load and etcd did not** (read after the series, part of no claim; each job measured alone). The rule asks for the same leader, the same term on every member and no member that saw a leader change. That failed in 22 of 185 of our gRPC attempts (ladder and 60 s rungs), against 0 of 198 of etcd's and 0 of 101 of ours over binary order entry. 18 of the 22 had an election (17 on the EPYC 7763, 1 on the EPYC 9V45). In the other 4, all on the EPYC 7763, one follower lost the leader and found the same one again, with no election. Of the 6 jobs, 4 were on the EPYC 7763; the Xeon 6975P-C had none. etcd's own counter of leader changes, which the check reads, also counts a member that loses its leader and finds it again ([source](https://github.com/etcd-io/etcd/blob/v3.7.5/server/etcdserver/raft.go)). All 22 came at 20,749/s offered or above (131 attempts) and none at 19,027/s or below (54 attempts), which is a pattern, not a cause. 22 of the 101 binary attempts were offered 128,000/s. No member died and no correctness check failed in any attempt. An attempt that fails the leader check fails, on both sides. The cause is not established.

**The binary order entry claim held, through a different client protocol from etcd's gRPC.** In the frozen wording: "Held: this repo's replicated order entry (New limit orders, through its binary order entry, a different client protocol from etcd's gRPC) against etcd v3.7.5 on a single 4-vCPU runner, one shared virtual disk, loopback (fsync on both: an answer waits for a majority of disks), highest acknowledged writes per second with p99 under 300 ms: at least 4.36x etcd's in every run order (4.36x to 7.66x etcd's, 12 run orders of 6 jobs on 3 CPU models). Beside it: etcd is credited its own benchmark tool's figure in 7 of 12 run orders; client-limited rates at this bound: ours in 3, etcd in 12 of 12 run orders; ours through the gRPC client did not hold its highest passing rate for 60 s in 6 of 6 jobs; etcd did not hold its highest passing rate for 60 s in 6 of 6 jobs. Limits: one 4-vCPU runner, shared disk, loopback, C++ against Go, different state machines." Ours passed 128,000/s in every run order, the top of the ladder, so its side of that ratio is a floor; it has no 60 s rung.

Every ratio, ours over etcd, run order 1 / run order 2, rounded down:

| Job (each job measured alone) | CPU model | Primary: same gRPC client, p99 under 300 ms | Same gRPC client, p99 under 100 ms | Same gRPC client, p99 under 20 ms | Binary order entry, a different client protocol from etcd's gRPC, p99 under 300 ms |
|---|---|---|---|---|---|
| 1 | EPYC 7763 | 1.30x / 1.30x | 1.30x / 1.30x | 1.24x / 1.24x | 7.04x / 7.05x |
| 2 | EPYC 7763 | 1.19x / 1.22x | 1.19x / 1.22x | 1.09x / 1.07x | 7.35x / 7.25x |
| 3 | EPYC 9V45 | 1.41x / 1.18x | 1.42x / 1.21x | no ratio / no ratio | 4.75x / 4.55x |
| 4 | EPYC 7763 | 1.33x / 1.38x | 1.33x / 1.38x | 1.28x / 1.26x | 7.25x / 7.16x |
| 5 | EPYC 7763 | 1.35x / 1.31x | 1.36x / 1.31x | 0.96x / 0.92x | 7.66x / 7.41x |
| 6 | Xeon 6975P-C | 1.54x / 1.61x | 1.57x / 1.64x | 1.11x / 1.16x | 4.36x / 4.55x |

- **Scope:** 6 jobs on 3 CPU models. 4 of the 6 jobs ran on one CPU model (EPYC 7763), and through gRPC only the Xeon 6975P-C reached 1.5x. Job 6, the one on the Xeon, was also on a different cloud platform: kernel `7.0.0-1021-aws` against `7.0.0-1024-azure` in jobs 1 to 5, a work disk device named `cow-root` against `root`, and 16,077,508 kB of memory against 16,366,600 kB. So the CPU model was not the only difference, and no cause is stated. The platform is read from the kernels' names (`-aws`, `-azure`) and the disk device's name; the record has no provider field. With p99 under 300 ms ours is credited the rate it acknowledged at its highest passing rung, 20,749 to 45,255/s, and etcd the larger of its lowest failing rate that counts under the client-limited rule and its own benchmark tool's figure, 16,708 to 29,344/s.
- **What "fsync on" means here:** The disk was mounted `nobarrier,data=writeback` in every job, which the prediction did not say: the sync calls are made and waited for, but this run does not show that an acknowledged write would survive a power loss, and that is the same for both sides. With `nobarrier`, ext4 does not ask the device to flush its write cache on a sync (upstream kernel [documentation](https://www.kernel.org/doc/html/v7.0/admin-guide/ext4.html) and [source](https://github.com/torvalds/linux/blob/v7.0/fs/ext4/fsync.c)), so every ratio here is for such syncs, on both sides.
- **Timers:** Ours ran with `--raft-tick-ms 50`, so a heartbeat every 150 ms and an election after 500 to 850 ms without one (longer when a replica's own loop runs late); etcd ran its defaults, a 100 ms heartbeat and a 1,000 ms election timeout.
- **What it does not show:**
  - **Not a network.** All six servers and the client share one runner and talk over loopback.
  - **Not three disks.** The three members of either system sync to one shared virtual disk.
  - **Not the same state machine.** etcd keeps a versioned key-value store; this repo matches orders and writes an event log. Each does work per write that the other does not.
  - **Not the same language or runtime.** C++ against Go.
  - **Not etcd tuned.** It runs on its defaults apart from `--quota-backend-bytes`.
  - **Not this repo's whole order flow.** The writes are New limit orders only: no cancels, no replaces.
  - **Not open-source consensus systems in general.** Every claim is against etcd v3.7.5 as run here.
- **The series:** 6 dispatches of the cap of 8 at the tag `repl-h2h-pin` (6 jobs on 3 CPU models), every one scored and none void; it stopped by its rule at the third CPU model. Eight readings of the rules were set before the pin, because the frozen text does not spell them out; the prediction's result addendum lists them. Their record from before the pin is the lane's ledger, which is not committed. A second and a third result addendum correct and complete the first. Savi has not signed off on the pin.

### A real day: Nasdaq BX, 2019-12-30

Where not marked as upper edges, the load generator's RTT percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one. The in-process replay percentiles are bucket upper edges.

The day's order flow for 24 stocks from Nasdaq's BX TotalView-ITCH file, converted
by `exchange_tools.itch` (DESIGN.md 5.6) into 4,811,565 records, against the same
number of synthetic messages over 24 symbols. The ITCH file is not redistributed;
`data/README.md` says how to fetch and check it. Measured 2026-12-17 on the Apple M4,
on AC power, under the HARD bench lock. Every run started after a cool-down reading of
at most 1.5 busy cores; the reading just before launch was 0.5 to 4.6.

- **In process** (`replay --md`: risk, the engine and the market-data builder, as a
  shard runs them): the real day runs at a median 11.6 million messages/s over 11
  processes (10.5 to 12.3 million), synthetic flow at 6.28 million (5.64 to 6.51
  million). Per message, p99 216 ns and p99.9 464 ns (bucket upper edges of the medians
  of 9 runs), against 432 and 736 ns for synthetic flow. The real day's book stays small (at most 1,277 live orders over its
  24 stocks) while the synthetic book only grows, so this compares book sizes as much
  as order mixes. One real-day run stalled once and its p99.9 was 5,120 ns (a bucket upper edge).
- **End to end**, 3 shards at 150,000 orders/s in total, binary order entry, the client
  on the same machine, `loadgen --pace file` (the day's own order of messages at one
  rate): the real day's RTT p50 was 21.6 to 23.6 µs, p99 65.6 to 376.9 µs and p99.9
  0.30 to 2.89 ms in 3 runs (bucket upper edges), and every shard log replayed identically. Synthetic flow's
  p99 was 82.0 to 426.0 µs (bucket lower edges, as for the baseline input), a 5.2x spread between runs of one input, so this does not
  tell the two inputs apart.
- **What the tail follows** (read after the runs, not predicted): the 5 runs whose
  cool-down ended at 0.5 to 0.8 busy cores (0.5 to 1.1 just before launch) had p99
  57.4 to 82.0 µs, and the 7 whose cool-down ended at 1.4 to 1.5 (1.4 to 4.6 before
  launch) had 155.7 to 426.0 µs, with both inputs and both arms in each group.
- **On a quiet machine** (a second prediction, after the first): the same cell with
  every run started after a cool-down reading of at most 0.5 busy cores (0.2 to 0.8
  just before launch; 0.2 to 0.3 for the real day's runs). The real day's RTT p50 was
  22.6 to 23.6 µs, p99 73.8 to 77.9 µs and p99.9 163.9 to 237.6 µs in 3 runs (bucket upper edges), every
  shard log replayed identically. The synthetic engine runs now spread 1.09x (94.3 to
  102.4 µs, bucket lower edges, as for the baseline input), so the inputs can be told apart: the real day's p99 was 0.71 to 0.78 of
  synthetic's with matching and 0.76 to 0.81 without (the echo arm), each a ratio of bucket lower edges. Most of the gap
  is there without matching, so it is mostly outside the engine; this run does not
  say where. Prediction (6 of 8 held):
  `bench/predictions/2026-12-17-bx-quiet-gate.md`; result:
  `bench/results/m4-3shard-bx-quiet-20261217.json`.
- Matching is a small part of it: the in-process p99 is 0.30% of the median
  end-to-end p99.
- Limits: the converter drops ITCH's timestamps, so the day is replayed at a constant
  rate, not with its own timing or bursts; 150,000 orders/s is the offered load, not
  a capacity; one host, macOS.
- Prediction (5 of 9 held) and outcome: `bench/predictions/2026-12-17-bx-timed-replay.md`.
  Results: `bench/results/bx-inproc-20261217.json`, `bench/results/m4-3shard-bx-20261217.json`,
  scored into `bench/results/bx-replay-score-20261217.json`.

Single shard, in process. The table is generated by `uv run bench` from the JSON
in `bench/results/`; every result there records the commit, the input file's
hash and the machine, and results from 2026-12-04 on also record the load
average, swap in use and any other heavy process at the start of the run. The
run below was taken in a quiet-machine slot (one benchmark at a time across
every session on the machine, nothing building). It still started with 3,040 MiB
of swap in use and two browser processes over 1 GiB resident, which its
JSON records.

That slot also exposed a regression the earlier, noisier runs had hidden. The
pre-trade risk layer, in the replay path since it was added, had cut throughput
to under a quarter of the bare engine's, with byte-identical output (an
interleaved A/B against the commit before it,
`bench/results/ab-risk-20261204T030300Z.json`). Its own per-order hash index
doubled the random-access working set of a book holding a few hundred thousand
resting orders, so the engine's id lookups missed cache. The risk layer now
keeps per-account totals only and reads per-order facts from the book; with it
in the path the engine runs at about four fifths of its bare speed. The same
change fixed a key collision in that index (two accounts' orders on different
symbols could share a slot). DESIGN.md section 12 has the details.

The table is the engine with the order id history on at its default size
(DESIGN.md section 14.2: a New or Replace reusing a recent id is a duplicate).
On this machine (an Apple M4) the history costs about 4% on the fast book and 4% on the map
book: in the same slot, 20 interleaved rounds put this commit at 0.961 (fast)
and 0.966 (map) of the commit before it, with main against itself at 1.000, and
12 alternating bench invocations in a second slot agree at 0.952 and 0.963
(`bench/results/ab-idhist-m4-20261205T2117Z.json`). On the x86 Actions runners
the same history costs 10 to 21% (paired runs, both books, ids in order: 19%
and 21% on the fast book, 10% and 13% on the map book, one figure per runner;
Actions run 47563810271 at head `8c4cc83`, whose matching code is unchanged
since, with the nine runs before it in
`bench/results/idhist-ab-actions-20261205.json`), so the 4% here is this
machine's figure, not a general one.
Ten variants meant to make it cheaper were measured and none did; DESIGN.md
section 14.2 lists them. The table takes the median of 11 replay processes
rather than one: in the first slot, single processes of either build sometimes
ran about 20% slower for all ten of their runs, cause not confirmed, and every
run now records whether it ran on a performance core.
The table was measured with the replay of `17faa8b` (`e17e4bc` plus that
probe), before the id history was rebased onto the shard-layout fix, which
moved replay's timed loop into a shared helper. A relative A/B of the rebased
replay against that one, on a loaded machine, put it at 1.000 (fast) and 0.996
(map) of it (`bench/results/ab-idhist-rebase-20261205.json`): no change it can
detect, though not a proof within the noise floor.

<!-- bench:start -->
Measured 2026-12-05 at commit `e17e4bc` on Apple M4 (10 cores, 16 GB), macOS-27.2.1-arm64-arm-64bit. Release build (`-O3`), single thread, one shard. 1-minute load average at start: 2.1.

Input: `flow_1m_4sym.bin`, 1,000,000 messages over 4 symbol(s), **synthetic Poisson flow (tools/exchange_tools/gen_flow.py)**. Each throughput is the median over 11 separate replay processes, run one after another with the books alternating, of each process's median of 10 back-to-back runs; the noise floor is half the spread (max minus min) of those 11 medians as ± a percentage of the median, with the slowest and fastest process in brackets. Every timed run reported the share of its CPU time spent on performance cores; the lowest was 100%.

| Book | Throughput (msgs/s) | Noise floor | mean | p50 | p99 | p99.9 | max | Trades/run | Replay identical |
|---|---|---|---|---|---|---|---|---|---|
| fast | 20,363,675 | ±1.6% (20,089,314 to 20,709,918) | 50 ns | 44 ns | 216 ns | 304 ns | 608.65 µs | 152,346 | yes (`bc404ce9c6a5`) |
| map | 15,358,442 | ±1.1% (15,155,777 to 15,469,194) | 65 ns | 42 ns | 208 ns | 288 ns | 598.62 µs | 152,346 | yes (`bc404ce9c6a5`) |

Mean is total run time divided by messages (no per-message timer). The percentiles are `steady_clock` around each `apply()` call in the same process, from separate runs so the timer does not slow the throughput loop. \* The clock ticks every 41 ns on this machine, so a p50 at or below one tick means the median message is faster than the clock can resolve; p99 and above are well over one tick and are real. Histogram resolution is 6.25% (16 sub-buckets per power of two): the fast book's p50, p99 and p99.9 are bucket upper edges (the median plus the bucket width at the largest run's value), so the true value is below them; the map baseline's are bucket lower edges, so the true value is at or above them. The max is scheduler preemption: macOS, no core isolation.
<!-- bench:end -->

### Scaling across shards (one machine)

Shards share nothing, so the study runs P independent `replay` processes at
once on the same input and reports P times the slowest median: what P shards
on this machine sustain together. Generated by `uv run scale` from the latest
`bench/results/scale-*.json`:

<!-- scale:start -->
Measured 2026-12-04 at commit `7971e42` on Apple M4 (10 cores). Load average at start 1.7, swap in use 3040.3 MiB, 2 other process(es) above half a core or 1 GiB.

Input `flow_1m_4sym.bin` (1,000,000 messages per shard), fast book, 5 runs per shard process after one warm-up run.

| Shards | Aggregate (msgs/s) | Efficiency | Slowest shard | Fastest shard | Worst noise floor |
|---:|---:|---:|---:|---:|---:|
| 1 | 21,171,937 | 100% | 21,171,937 | 21,171,937 | ±2.0% |
| 2 | 32,374,748 | 76% | 16,187,374 | 16,345,311 | ±1.1% |
| 4 | 43,414,124 | 51% | 10,853,531 | 10,932,327 | ±3.9% |
| 6 | 49,621,260 | 39% | 8,270,210 | 8,499,357 | ±5.3% |
| 8 | 54,165,008 | 31% | 6,770,626 | 7,002,405 | ±6.6% |
| 10 | 56,839,620 | 26% | 5,683,962 | 6,737,680 | ±39.6% |
<!-- scale:end -->

Scaling is sublinear on this machine: two shards already lose about a quarter,
and past four the extra shards run on the efficiency cores (the M4 has four
performance and six efficiency cores). Each shard's working set with this flow
(book, order pool and id map, tens of MB) is also larger than the shared L2, so
shards compete for memory bandwidth; the two causes are not separated yet. The
roadmap's aggregate target for ten shards is met in process, though that row
has by far the widest noise floor (the efficiency cores are in use), and its
near-linear scaling is not; one shard per machine is the run that would settle it.

### Ten shards, one per runner

The load generator's RTT percentiles in this section are histogram bucket upper edges, so the true value is below the printed one; the diagnosis run's percentiles are exact.

The run the paragraph above asks for: one shard per machine, on 10 GitHub runners of 4 vCPUs each (10 runners of 5 CPU models), each with its own load generator on loopback (binary order entry, the tick client, one shard thread). Every load generator sent message 0 at one wall-clock instant; NTP put every runner's clock within 4.1 µs, its last correction within 81 µs. A round's aggregate is every answer divided by one window, from that instant to the last answer on any runner, never a sum of cells timed apart; at ten shards the window was 10.036 s. Predicted first (`bench/predictions/2026-12-18-ten-shards.md`, 3 of 5 claims held); result: [`bench/results/ten-shards-gha-50549981570.json`](bench/results/ten-shards-gha-50549981570.json).

| Shards at 1M/s each (10 runners of 5 CPU models) | Aggregate answered (messages/s) | Aggregate ÷ (shards × 1M/s) |
|---:|---:|---:|
| 1 | 999,418 | 99.94% |
| 2 | 1,998,611 | 99.93% |
| 4 | 3,982,881 | 99.57% |
| 10 | 9,964,045 | 99.64% |

Every shard-round at 1M/s, on all 10 runners of 5 CPU models, answered every message, and every shard log replayed to the same events. Past 1M/s, 7 of the 10 shards kept up at 1.25M/s and one at 1.5M/s; the two on EPYC 7763 runners answered 0.976 of 1.25M/s.

Latency missed its prediction by far: RTT p99 at 1M/s per shard was 65.1 to 226.5 ms over the 17 shard-rounds on the 10 runners of 5 CPU models, against a predicted 2 ms, while p50 was 95 to 1,377 µs (bucket upper edges). The load generator was never more than 1.3 ms behind its schedule, so the wait is after the send (the shard, its log writes or the reader); this run does not say which.

**Where that wait is: an exploratory diagnosis (2026-12-25, unscored).** Six single-runner jobs replayed the same input at 1M/s, one shard each, on six runners of five CPU models: three for the planned rounds and three for two separation arms. The plan was written and frozen first (`bench/predictions/2026-12-24-tenshard-diag.md`). Base p99 was 56 to 116 ms. All three plan jobs put the tail in the queue in front of the shard's worker, with the worker on CPU (wait_in 0.976 to 0.986 of the tail). The longest single applies, 13.4 to 17.9 ms, came at the input positions where every book's order pool and id map double. Under the plan's rule 7 (an arm at most 0.5x the same job's p99 is "implicated"), reserving each book at 524,288 orders and 1,048,576 id slots was implicated in all three arm jobs: p99 0.32, 0.38 and 1.17 ms, 0.4% to 1.2% of each job's own base. A 1 MiB log buffer was not (0.965x to 1.055x). No two jobs of a set shared a CPU model, so this is agreement across models only. These limits apply:
- the 10 s rounds end with about 401,000 orders per book, under the larger reserve, so the reserve keeps growth out of the round; it does not make growth free, and a run past about 13M messages would double again;
- the copy-and-rehash mechanism is inferred from timing and position: the trace records no resize;
- the larger reserve takes about 320 MiB per shard in all (the whole reserve, not its increase over the default), 3.2 GiB across ten (arithmetic, not measured);
- nothing here is scored, so the ten-shard p99 row stays missed until a scored attempt under a fresh prediction.

Outcome: [`bench/results/tenshard-diag-outcome.json`](bench/results/tenshard-diag-outcome.json).

**The scored attempt with the larger reserve (2026-12-25): claim 1 MISSED; claims 2 and 3 held.** A fresh prediction, frozen before any run (`bench/predictions/2026-12-25-tenshard-reserve.md`), ran the 1M/s round once more on 10 runners of six CPU models, each shard with every book reserved at 524,288 orders and 1,048,576 id slots. Both dispatches were at the tag `tenshard-reserve-pin`, on main's `0c1f92f`: the smoke, run 51774849976 (one runner, refused by the scorer as the plan says), then the scored run, run 51776372289, the one scored dispatch the plan allows. No cell was void: all 10 answered 10,000,000 messages from one start instant, and every shard log replayed to the same events. The scorer's verdicts, verbatim:

```
1_p99_under_2ms_every_cell: MISSED
2_no_growth_inside_the_reserve: held
3_peak_rss_under_1gib_every_shard: held
```

**Claim 1 MISSED.** It needed RTT p99 at or under 1,900,544 ns in every cell. Cell 0's p99 was 117.5 ms, against 0.28 to 1.45 ms in the other nine cells (bucket upper edges) (the run's 10 runners of six CPU models). Cell 0 is the only cell over the bound: p50 0.92 ms, p90 48.3 ms, p99 117.5 ms, p99.9 130.1 ms (bucket upper edges), max 131.9 ms. Its runner was an Intel Xeon Platinum 8370C. The two cells on CPU models the plan banded, a Xeon 6973P-C and a Xeon 6975P-C, were inside its 0.25 to 1.25 ms band, at 0.63 and 0.28 ms (bucket upper edges; their lower edges are inside it too). Outside the plan's evidence, as the plan defines it: eight cells, on four models none of the diagnosis's three reserve-arm jobs ran on, had no band, and the plan scored them against 2 ms like every cell. They are cell 0 (Intel Xeon Platinum 8370C), cells 1, 4, 6 and 9 (Intel Xeon Platinum 8573C), cells 3 and 8 (AMD EPYC 7763) and cell 5 (AMD EPYC 9V45). Cells 2 and 7 were the only banded cells.

**Cell 0's tail is unexplained by any recorded field.** Cell 0 against the other nine (10 runners of six CPU models): server CPU 10.03 s over the round (10.00 to 10.01 s); load generator CPU 11.04 s (11.62 to 12.92 s); busy cores 2.14 (2.19 to 2.33); MemAvailable at the shard's start 15,061,076 kB (14,899,940 to 15,064,928 kB); start-up 0.1026 s (0.1016 to 0.1021 s); answered 999,259/s (999,212 to 999,726/s); ready 67.5 s before the start instant (254.6 to 383.0 s); load average 1.05 when the cell was ready (1.05 to 1.20); NTP System time offset 0.9 µs (0.1 to 22.6 µs); replay of the shard's input after the round 2.48M msgs/s (3.25M to 4.07M msgs/s). Cell 0 is outside the other nine's range on six of these: server CPU (above), load generator CPU (below), busy cores (below), start-up (above), how long before the start instant it was ready (below) and the replay rate (below, the slowest of the ten). No recorded field establishes a cause, and the scored cells were not traced.

**Claim 2 held: the reserve kept growth out of the round.** In all 80 books (8 in each of the 10 cells, on 10 runners of six CPU models), pool capacity stayed at 524,288 orders and id slots at 1,048,576, the sizes each book was built with, so no book's pool or id map grew. The largest peak was 401,724 resting orders, under 524,288; every cell gets the same input, and the peak was the same in all ten. **Claim 3 held:** the largest shard peak RSS (VmHWM) was 335,444 kB, under 1 GiB (1,048,576 kB).

The ten-shard p99 row stays missed: the 2026-12-18 miss above stands, and this run, with the reserve, missed the 2 ms claim, on cell 0. The reserve is not the default; whether to make it one is D21 in DECISIONS.md, for Savi. Result: [`bench/results/tenshard-reserve-gha-51776372289.json`](bench/results/tenshard-reserve-gha-51776372289.json), the scorer's aggregate as the workflow wrote it; `scripts/tenshard_reserve_score.py check` repeats it.

Limits: each load generator shares its runner's 4 vCPUs with its shard and reaches it over loopback, so no network sits between client and shard. Shards share nothing, so this shows that the 10 runners of 5 CPU models the pool handed out keep the rate at the same time, not a contended resource.

**Near-linear at capacity, pre-registered: held.** The rounds above offered each shard 1M/s, below its ceiling, so they scale by construction. A second run, on 10 runners of four CPU models, offered every shard 2.5M/s, more than it can answer. It ran at six shard counts from one to ten, each twice (up, then down), so each shard's answered rate is its capacity on its runner: 1.19 to 1.86M/s. The rule was written before the run: scaling is near-linear only if no shard's rate with all 10 running falls below 0.95 of its own rate at its smallest shard count. That compares each runner with itself, so a mix of fast and slow runners can neither fake nor hide the result. It held. The ratios were 0.99 to 1.07 for the 8 shards that also ran at a smaller count, every round was complete, and every shard was saturated. Each shard runs on its own runner and shares nothing on the order path, so ratios near 1.0 show that shards do not interfere with each other, not that a coordinated system scales. No cross-shard path was exercised: each load generator sent straight to its own unreplicated shard, with no FIX or websocket gateway (both route across shards), no market-data subscriber and no Raft replication, and the venue has no cross-shard sequencer. At 10 shards the aggregate was 12.0 to 12.8M/s, with every answer counted in one window from the common start to the last answer on any runner. The slowest shard set that window, because each shard had the same 10M messages. The sum of the shards' own rates, each over its own window, was 15.1M/s. One of the four claims held by construction and tested nothing: the start-skew check reads the load generator's scheduled start, which a late generator never records, because it fails the run instead. The limits above still apply: shards that share nothing, loopback, and one draw of runners. The plot and a per-count table with each count's CPU models are on the results site. Prediction and outcome: `bench/predictions/2026-12-21-scaling.md`; result: [`bench/results/scaling-score-50857947570.json`](bench/results/scaling-score-50857947570.json).

### Three shards over gRPC, one per runner

Where not marked as upper edges, the load generator's RTT and response-time percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one.

The roadmap's gRPC row on the ten-shard harness: 3 GitHub runners of 4 vCPUs each, all three an AMD EPYC 9V45, each running one unreplicated shard (8 symbols) and a load generator on gRPC's callback API over loopback (one connection, sleeping pacers). The latency figures leave out the first 30,000 answers of each round; the answered rates count every message. Five rounds of 20 s at 50,000 orders/s per shard started on one wall-clock instant, a fresh shard for each. Predicted first (`bench/predictions/2026-12-20-grpc-shards.md`, 4 of 5 claims held; the fifth scores only CPU models the probes had seen, and none came up); result: [`bench/results/grpc-shards-gha-50693803425.json`](bench/results/grpc-shards-gha-50693803425.json).

| 15 shard-rounds at 50,000/s, 3 EPYC 9V45 runners | Range |
|---|---:|
| Answered per shard | 49,739.4 to 49,739.8 orders/s |
| RTT p50 | 102.4 to 110.6 µs (bucket upper edges) |
| RTT p99 | 229.4 to 557.1 µs (bucket upper edges) |
| RTT p99.9 | 442.4 µs to 2.50 ms (bucket upper edges) |
| Response p99, from the intended send | 344.1 to 753.7 µs (bucket upper edges) |
| All 3 shards together, one window per round | 149,218.2 to 149,219.1 orders/s |
| Busy cores of 4 | 2.47 to 2.56 |
| Shard CPU per message | 23.65 to 24.58 µs |

Every shard-round answered every message with no error and every shard log replayed to the same events. The answered rate is set by the input, not the shard: each symbol is paced at an eighth of the rate, and the busiest symbol's last order of a round is due at 20.104 s. Above the target, reported and not predicted: at 75,000/s per shard every message was still answered, with RTT p99 0.73, 1.25 and 2.63 ms on the 3 EPYC 9V45 runners; at 100,000/s they answered 97,952.6 to 99,696.2/s with RTT p99 39.9 to 436.3 ms, so on this CPU the queue builds between those two rates.

On an AMD EPYC 7763 runner the row is not met: a one-runner smoke of the same cell answered 49,393 orders/s at 50,000 offered with RTT p99 209.8 ms ([`bench/results/grpc-shards-smoke-offload-50599062712.json`](bench/results/grpc-shards-smoke-offload-50599062712.json)). The scored run drew no such runner.

Limits: every load generator ran on its shard's own runner, sharing its 4 vCPUs, and reached the shard over loopback, so no network sits between client and shard; this is not 3 shards behind one client, and not in a cluster. All 3 runners were one CPU model.

### End to end over gRPC

Where not marked as upper edges, the load generator's RTT and response-time percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one.

Three shard processes plus the load generator on one machine. The table is
generated by `uv run e2e` from `bench/results/e2e-*.json`; after each run every
shard's admitted input log is replayed through the single-threaded `replay`
tool and must reproduce the shard's event log byte for byte.

<!-- e2e:start -->
Measured 2026-12-04 at commit `aa1c7e3` on Apple M4 (10 cores), macOS-27.2.1-arm64-arm-64bit. Load average at start: 2.5.

3 shard process(es) and the load generator on the same machine, localhost TCP, gRPC stream RPCs, one client thread per symbol (24 symbols). Input `flow_600k_24sym.bin`, **synthetic Poisson flow (tools/exchange_tools/gen_flow.py)**. Median of 3 run(s); shards restart between runs. RTT is request-to-response; response time is measured from the intended (paced) send time, so it includes queueing when the offered rate is not met.

| Server | Shards | Offered (msgs/s) | Achieved | RTT p50 | RTT p99 | RTT p99.9 | RTT max | Response p99 | Errors | Rejects | Shard logs reproduced by replay |
|---|---|---|---|---|---|---|---|---|---|---|---|
| matching engine | 3 | 150,000 | 146,529 | 3670.02 µs | 130023.43 µs | 201326.60 µs | 294462.71 µs | 318767.11 µs | 0 | 0 | 9/9 |
| echo (gRPC only, no matching) | 3 | 150,000 | 146,925 | 2097.15 µs | 104857.60 µs | 142606.33 µs | 315709.29 µs | 301989.88 µs | 0 | 0 | n/a |

The echo row is the same server with `--echo`: the request is acknowledged without touching the engine or the logs, so it is the cost of gRPC, TCP loopback and the client threads alone. The difference between the rows is what matching plus the mutex plus the log append cost end to end.

The matching engine's RTT and response percentiles are histogram bucket upper edges (the median of the runs' upper edges), so the true value is below them; the echo row's are bucket lower edges, as for a control. Max is exact.
<!-- e2e:end -->

The block above is the stream client at the rate the earlier runs offered. It
is saturated: the engine and the echo server both top out just under the
offered rate, so its p99 is queueing in front of the client, not service time.
Below saturation the p99 is under a millisecond, but not at the target's rate:
at 50,000 msgs/s offered across 3 shards (16,667 per shard, a third of the
per-shard target rate) the RTT p99 was 476 µs with matching (the median of three
runs at 558 µs, 476 µs and 459 µs) and 442 µs for echo, so matching, risk and the log
append add tens of microseconds and gRPC over loopback is the rest
(`bench/results/e2e-2026-12-04T025234+0000.json`). At the target's rate the p99
is the 130.1 ms in the block above (a bucket upper edge) (the stream client on a quiet machine), and
the echo row's 104.8 ms at the same rate shows that most of it is the gRPC and
load-generator path, not matching. The unary client had a lower RTT p99 at that
offered rate, 1.2 ms, but it achieved only 52,157 msgs/s, so requests waited
before they were sent (response p99 7.3 s,
`bench/results/e2e-2026-12-04T022105+0000.json`); the stream client is the
headline because it is the only one that carries the target rate. The per-shard target of 50k msgs/s at p99
under 1 ms is therefore missed at the target rate, not merely undemonstrated.
These e2e runs and the auction runs below were built from `aa1c7e3`, the commit
before the risk fix above, so the slower risk layer is inside their numbers;
they have not been rerun. The 1,000-kill chaos run below is on `29fa47b`, which
includes the fix. That is one machine over loopback, not in-cluster, and not
the replicated path, where every order also waits for a Raft commit. The
synchronous unary client is concurrency-bound (one request in flight per symbol
thread).

**Three shards over gRPC with a callback client.** This run suggests that most of
the 130.1 ms above (a bucket upper edge) was the load generator, not the venue; that run had other input
and an older server, so the measured comparison is the one within this run's blocks
below. The stream client (`--stream-client sync`, the
default and every stream result before 2026-12-17) runs a sender and a reader
thread per symbol: 62 threads for 24 symbols, which used 5.38 to 5.63 of the M4's
10 cores at this rate, beside the three shards. loadgen's second stream client
uses gRPC's callback API (`--stream-client callback`): pacer threads start each
write at its intended time, one write in flight per stream, and gRPC's own threads
read the answers. The same cell, 3 shards at 50,000 orders/s each over 24 symbols,
was measured on 2026-12-17 with four clients, 3 engine and 3 echo runs each in
rotated blocks, the clients and the shards on one Apple M4 over loopback
([prediction and outcome](bench/predictions/2026-12-17-grpc-stream-client-m4.md),
`bench/results/m4-3shard-grpc-clients-20261217.json`).
- **Engine RTT p99 fell from 184.5 to 209.7 ms to 1.12 to 1.32 ms.** The first is
  the sync client (bucket lower edges, as for any comparator), the second the callback client with one connection per shard
  (`--stream-channels per-target`, bucket upper edges), 3 runs each in the same blocks. That client's
  RTT p50 was 245.8 to 254.0 µs and its response p99 1.97 to 2.10 ms. With one
  connection per stream the callback client's RTT p99 was 3.54 to 6.82 ms with
  spinning pacers and 2.23 to 4.72 ms with sleeping ones (`--wait sleep`).
- **The roadmap's 1 ms is still not met over gRPC,** narrowly: the best client's
  median engine run was 1,245.2 µs (a bucket upper edge). Without matching (the echo server) 2 of its 3
  runs were under 1 ms, 0.81 to 1.24 ms; with matching, none were.
- **Rerun with the Mac otherwise quiet, 2026-12-24: still not met.** The same cell
  and client (callback API, one connection per shard), rerun on the M4 under the
  bench lock ([prediction and outcome](bench/predictions/2026-12-24-m4-grpc-quiet.md),
  `bench/results/m4-3shard-grpc-quiet-20261224.json`). Engine RTT p99 was 1.12 to
  1.25 ms in its 3 runs (bucket upper edges), every one over 1 ms; with the echo server, 0.79 to 0.86 ms.
  All 12 runs were sound. In one of the 3 engine runs a system indexing process used 0.30 cores, over
  the prediction's 0.25 limit, so its target claims are not decided. That run was the
  lowest of the three (1.12 ms); the two quiet engine runs read 1.18 and 1.25 ms (bucket upper edges). So
  the miss above was not the indexing process's core, nor other processes' CPU (0.31 and 0.35
  cores in the two quiet engine runs; the record is CPU only). The cell itself uses
  8.4 to 8.5 of the M4's 10 cores in the engine runs of both clients, so the Mac is still near saturation by the cell's own work, and
  this run does not separate where that time goes. Another session's Python job
  (about 0.05 cores) ran through the window; it is inside the foreign CPU record.
- **Sleep-paced client on a quiet M4, 2026-12-27: not decided.** A separate client
  from the one above: callback API, one connection per shard, sleeping pacers
  (`--wait sleep`), judged on response p99 from the intended send, with the spinning
  client above as the reference in the same blocks
  ([prediction and outcome](bench/predictions/2026-12-24-m4-grpc-sleep-pacing.md),
  `bench/results/m4-3shard-grpc-sleep-20261227.json`). Not decided: the Mac was not
  quiet in 1 of 12 runs (a system indexing process over its 0.25-core limit). That run
  was the spinning client's engine run in block 1. It was the same block and position
  where the 2026-12-24 rerun failed its quiet record. All 12 runs were sound, and no second
  window was taken. Reported, not scored (the prediction's reading without the quiet
  claim, not the verdict): read without the quiet claim, the sleep-paced client's
  engine response p99 was under the 950,272 ns bound in 3 of 3 runs, 852.0, 884.8 and
  852.0 µs, and its RTT p99 720.9, 720.9 and 688.2 µs (bucket upper edges); with the echo server, response
  p99 655.4, 655.4 and 720.9 µs. The spinning client's engine runs in the same blocks
  read response p99 over the bound in 3 of 3 (1.77, 1.91 and 1.64 ms) and RTT p99
  over, over and undecided (1.12, 1.12 and 1.02 ms; the bucket from 983,040 ns straddles 1 ms),
  all bucket upper edges; each "over" bucket starts above the bound. The
  sleep-paced client used 0.75 to 0.79 times the spinning client's loadgen cores in
  every block and arm.
- **A new attempt under a frozen void-and-replace quiet rule, 2026-12-29: not met.**
  The sleep-paced client again (callback API, one connection per shard,
  `--wait sleep`), with the spinning client as the reference in the same blocks, under
  a rule new to this attempt: a sound run that is not quiet is void, and its cell runs
  once more after the first 12, at most 3 times in the window
  ([prediction and outcome](bench/predictions/2026-12-29-m4-grpc-submsec.md),
  `bench/results/m4-3shard-grpc-submsec-20261229.json`). The frozen outcome reads: "Not
  met with the sleep-paced client on runs the frozen quiet rule kept: RTT p99 688.1 to
  917.5 µs is under 1 ms, but response p99 from the intended send is 0.85 to 1.11 ms."
  Its engine response p99
  read 852.0 µs (under the 950,272 ns bound), 983.1 µs (undecided: 983,040 ns straddles
  1 ms) and 1.12 ms (over), the verdict's readings, bucket lower edges; with the echo server, 688.2, 688.2 and 950.3 µs, all under.
  1 run voided as unquiet and replaced under the frozen rule: the spinning client's
  engine run in block 1, response p99 2.36 ms and RTT p99 1.32 ms (bucket upper edges), both over the bound.
  In that run a system indexing process used 0.35 cores, over the 0.25 limit, at the
  same block and position as in both earlier windows; no recorded field explains why.
  The spinning client's kept engine runs read response p99 1.84 to 3.41 ms and RTT p99
  1.18 to 1.58 ms (bucket upper edges), all over the bound. All 13 runs were sound and the 12 kept runs were
  quiet. The sleep-paced client's response p99 was at most the spinning client's in
  every block and arm, and it used 0.73 to 0.78 times the spinning client's loadgen cores.
- **Sound:** all 24 runs had 0 errors and achieved 99.33% to 99.62% of the offered
  rate, and every engine run's shard logs replayed to the same events.
- **Client CPU:** the callback clients used 3.26 to 4.08 cores in 17 to 21 threads.
- **Not explained:** the shards used more CPU per message with the callback
  clients, 25.95 to 30.36 µs against 16.88 to 18.25 µs with the sync client, for
  the same messages.
- **Prediction:** 6 of 7 claims held. The one that failed: one connection per shard
  was predicted to cost the shards less CPU than one per stream, and it cost 1.02
  to 1.06 times as much. Its latency, the lowest of the four clients, was not
  predicted.
- **Limits:** one machine over loopback, unreplicated. A system indexing process
  was at 95.4% to 100.0% of a core just before every run,
  so the clients and the shards had 9 cores at best. The sync client's figure is
  higher here than on 2026-12-04; that run used a shorter input
  (`flow_600k_24sym.bin`, here `flow_3m_24sym.bin`) and a server from before the
  callback API, so the two are not one comparison. The comparisons above are
  within this run's blocks.

**Three shards over binary order entry.** The same cell, 3 shards at 50,000
orders/s each (150,000/s offered, 24 symbols), was measured again on the M4 with
binary order entry and its shared client (DESIGN.md 17.1) in place of gRPC, the
client and the shards on one machine over loopback.
- **The target is met with the binary protocol:** engine RTT p99 139.3 to 163.9 µs
  and response p99 172.1 to 204.8 µs in 3 runs (bucket upper edges); the echo server's RTT p99 was 98.3
  to 139.3 µs in 3 runs between them.
- **Sound:** every run achieved 99.62% of offered with 0 errors, and every shard log
  replayed to the same events.
- **Over gRPC it is not met:** this run did not remeasure it. It was 130.1 ms with
  the earlier stream client and is 1.12 to 1.32 ms with the callback client (bucket
  upper edges; the section above).
- **The client was saturated** by the prediction's own test: its one sender thread
  used 0.996 to 0.999 of a core in every run. That thread spins between sends at
  this rate, so the figure does not separate work from waiting, and the run does
  not show how much headroom the client had.
- **Its schedule did not slip; the 0.4% shortfall is the input's uneven split.**
  loadgen paces each of the 24 symbols' connections at 6,250 orders/s, and the
  symbols hold 124,179 to 125,481 messages each, so 14 connections were due to
  finish before 20 s and the busiest was due to send its last order at 20.077 s. Every run ended
  0.104 to 0.129 ms after that send was due, and no order was sent more than 7.54 ms
  late. Response time is measured from each order's intended send, so the lateness
  there was is inside the 172.1 to 204.8 µs above (bucket upper edges).
- One engine run's RTT p99.9 was 5.8 ms, not explained.
- Prediction (4 held, 1 failed) and outcome:
  `bench/predictions/2026-12-16-m4-three-shards-binary.md`. Result:
  `bench/results/m4-3shard-binary-20261216.json`.

**One shard on a runner.** The target is per shard, so one shard with 8 symbols
(its share of the 3-shard layout) was run alone on an Actions runner
(`INTEL(R) XEON(R) PLATINUM 8573C`, 4 vCPU), with the client on the same
machine over loopback.
- **Rates:** stream and unary clients at 10,000 to 75,000 orders/s, 3 repeats
  per rate.
- **At 25,000 orders/s it meets the 1 ms bar:** stream RTT p99 590 µs.
- **At 50,000 it misses by about 10x:** RTT p99 9.97 ms, with 99.2% of the
  offered rate achieved.
- **The tail is not matching:** the echo server, which skips matching, risk and
  the log, had a p99 of 9.43 ms at the same rate. By elimination, the tail is in
  what the echo run shares: gRPC's stream path, the client, and the CPUs that
  client and server share.
- **The client fell up to 14.6 ms behind its own schedule** in that cell. This
  run does not say whether its thread or the server held it back.
- **The unary client** reaches only 42.1% of the offered rate at 50,000 orders/s
  (sender-saturated).
- Prediction and outcome: `bench/predictions/2026-12-10-e2e-per-shard.md`.
  Result: `bench/results/e2eladder-gha-48606489503-20261210.json`.

**Where the 50,000 orders/s tail goes.** A profile on another runner type
(`AMD EPYC 7763 64-Core Processor`, 4 vCPU, the same single shard and stream
client, 3 repeats per cell) records each thread's CPU and its wait for a CPU,
in the server and the load generator. It found two causes.
- **The load generator's own wait.** It spun before each send, and at 50,000
  orders/s its 8 sender threads never slept. Waiting by sleeping instead
  (`loadgen --wait sleep`) cut RTT p99 from 31.5 ms to 6.56 ms, still over the
  1 ms target.
- **CPU.** Even with the client asleep between sends, 3.95 of the 4 cores were
  busy. The sync gRPC path costs about 37 µs of server CPU and about 42 µs of
  client CPU per order. In one perf run, the server's handler threads spent
  most of that in the kernel, waking threads and switching between them.
- Until that cost comes down, the target cannot be shown with the client on the
  same 4-vCPU runner. Here even 25,000 orders/s misses, at 1.64 ms.
- Prediction (4 held, 1 in part, 2 missed) and outcome:
  `bench/predictions/2026-12-10-e2e-profile-wait.md`. Result:
  `bench/results/e2eprof-gha-48615520425-20261210.json`.

**The market-data reader idles with no subscriber.** With nothing subscribed,
the market-data reader thread (`md-send-0`) still woke for every order, read it
from the log and encoded it. It now waits until a subscription registers. A
paired A/B on a third runner type (`AMD EPYC 9V74 80-Core Processor`, 4 vCPU)
pinned the server to one core and the sleeping client to the other two vCPUs.
It ran 6 pairs per rate, half of them base first.
- **Server CPU per order** fell from 37.2 to 35.1 µs at 50,000 orders/s and from
  65.4 to 57.0 µs at 25,000. The predicted fall of 3 µs at 50,000 was missed in
  both run orders.
- **RTT p99 at 50,000** fell from 1,179 µs to 918 µs, lower in all 6 pairs.
- **That is under the 1 ms target** on this runner, pinned, with the sleeping
  client. Response time, from the intended send, had a median p99 of 1.04 ms.
  None of this was predicted, so a confirmatory run comes before the target is
  called met.
- Prediction (4 held, 1 in part, 1 missed) and outcome:
  `bench/predictions/2026-12-10-md-idle-reader.md`. Result:
  `bench/results/mdidle-ab-gha-48624853220-20261210.json`.

**Per shard, by runner CPU model.** A predicted confirmation ran the same cell on
three fresh runners as predicted. Then it ran three more under an addendum written
after the first batch. The addendum added runs only, with a stop rule, and left
the predictions unchanged. The EPYC 9V74 came up only in the second batch.
The cell was 50,000 orders/s offered to one shard with 8 symbols, the
server pinned to one physical core, the sleeping stream client on the other
two vCPUs, loopback, no market-data subscriber, 5 runs each. Median RTT p99 per
runner:
- **AMD EPYC 9V74:** 885 µs on its one runner, every run under 1 ms. **Met.**
- **Intel Xeon 6975P-C:** 213 and 263 µs on its two runners. **Met.** That
  model was not predicted.
- **AMD EPYC 7763:** 2,491 to 4,064 µs on its three runners, with 3.9 of 4
  cores busy. **Missed.**
- All 30 runs, on the three CPU models, had 0 errors, reproduced their logs
  and achieved 99.2% of offered. The 3-shard cluster at 50,000 orders/s per shard was measured later, on
  the M4 (Three shards over binary order entry).
- Prediction (3 held, 1 missed, 1 not scored) and outcome:
  `bench/predictions/2026-12-10-confirm-50k.md`. Result:
  `bench/results/confirm50k-gha-48639001259-20261210.json`.

**Order streams on the callback API (callback vs sync SubmitStream, before the
no-sync change).** Until then `SubmitStream` parked one
gRPC handler thread per stream, woken from `Read` for every order. An
unreplicated shard then served it as a callback reactor on gRPC's own threads.
(Every method is now on the callback API and this path's
`--submit-stream sync` flag is gone; see below.) A paired A/B ran one
binary in both arms, 6 pairs per rate, half base first, pinned as above, on two
runners:
- **Intel Xeon 6975P-C:** server CPU per order 28.0 → 25.3 µs at 50,000
  orders/s and 29.3 → 24.8 µs at 25,000. Voluntary context switches per order
  3.4 → 1.4. RTT p99 at 50,000: 196 → 177 µs.
- **Intel Xeon Platinum 8573C:** 30.8 → 28.5 µs at 50,000 and 46.9 → 36.7 µs at
  25,000. Switches per order 2.3 → 0.9. RTT p99 at 50,000: 639 → 500 µs.
- **AMD EPYC 7763,** the model that misses the per-shard target, in a second A/B
  predicted for it: 37.6 → 36.1 µs and 37.7 → 36.1 µs per order on its two
  runners. That saving is under the 2 µs predicted. RTT p99 at 50,000 went
  2,555 → 2,032 µs and 2,621 → 2,098 µs. **The target is still missed,** with
  3.9 of 4 cores busy: this saving is too small there to close it.
- **Every pair** at 50,000, on all 8 runners of both A/Bs (4 CPU models), was
  cheaper on the callback path. There were 0 errors in 120 runs. Replicated
  shards stay on the sync path and were not measured on the callback path.
  Measured with 8 order streams and no market-data subscriber only: on the
  callback path, order handling shares gRPC's callback threads with the
  market-data streams.
- Predictions (6 of 6 held; on the 7763, 3 held, 1 missed) and outcomes:
  `bench/predictions/2026-12-10-callback-submit-stream.md`,
  `bench/predictions/2026-12-10-callback-7763.md`. Results:
  `bench/results/cbstream-ab-gha-48645930698-20261210.json`,
  `bench/results/cbstream7763-ab-gha-48649472109-20261210.json`.

**No sync gRPC methods.** From PR 84 until this change the server mixed callback
methods (market data, and from PR 99 SubmitStream on an unreplicated shard) with
sync ones. Linux gRPC 1.51 then held a sync reply for 90 to 100 ms roughly once a
second whenever no callback call was active. An SDK client sending 100 orders/s
with no subscriber saw 9 of 1,000 Submits over 20 ms on one shard and 12 to 17 on
three replicas, and drop-copy deliveries stalled with them. The trigger was
bisected to PR 84; the mechanism inside gRPC is a hypothesis. Every method, Raft's
`Step` included, now runs on the callback API (a replicated Submit is finished
from the Raft loop when its entry commits, or at its deadline), and the server
refuses to start with a sync method. A/B against main on two runners; each figure
is that runner's (AMD EPYC 9V45, Intel Xeon 6975P-C):
- **Stalls:** 0 Submits or drop-copy deliveries over 20 ms in all 16 change runs
  on each runner (32 in all), with 0 drop-copy events missing, against 9 to 17 in
  every base run. The slowest change Submit took 11.0 ms.
- **Cost:** server CPU per order at 50,000 orders/s (pinned, stream mode) showed
  no measurable cost: pooled change − base was −0.06 µs on the EPYC and −0.01 µs
  on the Xeon (median of 6 pairs; per pair −0.44 to 0.33 µs over both runners), and −0.2 and
  −0.06 µs at 25,000. RTT p99 at 50,000 went 606 → 623 µs and 163 → 156 µs; each
  figure is that runner's.
- **Breaking:** `--submit-stream` is gone, and exchange_server no longer serves
  gRPC reflection (nothing here used it).
- Prediction (6 of 6 held on both runners) and outcome:
  `bench/predictions/2026-12-11-no-sync-grpc.md`. Result:
  `bench/results/nosync-ab-gha-48687228662-20261211.json`.

**Where the EPYC 7763's CPU goes.** perf call stacks on an AMD EPYC 7763 runner
at 50,000 orders/s, pinned as above, on the callback path, split the server's
34.7 µs of CPU per order (36.1 µs in the runs without perf):
- **Kernel:** 18.5 µs. Of that, 15.2 µs is the network path; on loopback the
  server's sends also pay the kernel's receive work for them.
- **gRPC and protobuf:** 13.8 µs.
- **Our code:** 2.2 µs in all, for matching, risk, market data and the server
  glue. In process, `replay --md` takes 285 ns per message on the same runner.
- **So the 7763 miss is transport cost on a 4-vCPU box, not engine cost:** the
  kernel and gRPC are 93% of the server's CPU per order there, and the engine
  is 3%. The lever this points at is the transport. A length-prefixed binary
  order-entry protocol over plain TCP, beside gRPC as venues run one beside
  FIX, is now built and measured: the next paragraph.
- Expectations (7 of 7 held) and outcome:
  `bench/predictions/2026-12-10-server-cpu-7763.md`. Result:
  `bench/results/cpubreakdown-gha-48662866680-20261210.json`.

**Binary order entry beside gRPC cut server CPU per order to 0.28 to 0.38× gRPC's,
on three runners of two CPU models.**
`exchange_server --binary-port` (DESIGN.md section 17) takes 64-byte requests
over plain TCP and answers each with the event log's own 48-byte events. The A/B
ran one server with both listeners open, gRPC SubmitStream against
`loadgen --mode binary --binary-client per-symbol` (a sender and a reader thread per
symbol, the only binary client then), 6 pairs per rate, half base first, pinned as above, and
a ratio counts only if it holds in both first-arm groups:
- **Server CPU per order fell on three runners of two CPU models:** to 0.27 to
  0.28× gRPC's on both Intel Xeon 6975P-C runners (25.0 to 25.6 µs against 6.7 to 7.2 µs
  at 50,000/s), and to 0.36 to 0.38× on the AMD EPYC 7763 (35.8 to 36.1 µs against
  12.7 to 13.8 µs); 0.24 to 0.32× at 25,000/s.
- **On the EPYC 7763, binary RTT p99 at 50,000/s was 140 to 525 µs in five runs
  of six and 1,115 µs in the sixth**, against 1,966 to 2,228 µs over gRPC on the
  same runner, with 1.8 to 1.9 cores busy instead of 3.8 to 3.8. The prediction
  required every run under 1 ms, so the target is still **missed** there, by
  one run.
- **On the Xeons, binary's RTT p99 was higher than gRPC's:** 230 to 328 µs
  against 147 to 204 µs (1.48 to 1.62×). Its p50 was half (33 to 37 µs against
  69 to 73 µs) and its p99.9 a fraction (345 to 476 µs against 884 to 2,490 µs).
  Both transports are well under 1 ms there.
- **The client is the next suspect on the EPYC 7763:** its threads spent 2.1 to
  2.4 cores waiting in the run queue on the vCPUs left to them (6.5 over gRPC),
  and its CPU per order fell only to 0.59 to 0.61× of gRPC's.
- Prediction (on three runners of two CPU models: 4 of 6 held on the EPYC 7763,
  5 of 6 on each Xeon) and outcome:
  `bench/predictions/2026-12-12-binary-entry.md`. Result:
  `bench/results/binentry-gha-49010323364-20261212.json`.

**A cheaper binary client, on one runner each of three CPU models.** In the
binary runs the client's 16 threads (a sender and a reader per symbol) queued
for the two vCPUs left to them. `loadgen --binary-client shared` drives the same
connections on the same schedule, with the same timestamps, from one sender and
one poll() reader; DESIGN.md section 17.1 has the method and the pinning facts.
Both arms kept the offered rate, and the shared client's response-time p99
never rose:
- **The client's run-queue wait fell from 1.1 to 2.0 cores to at most 0.01**
  on one runner each of three CPU models, and the pinned RTT p99 at 50,000/s
  fell to 0.53 to 0.56× on the AMD EPYC 7763 (131 to 147 µs against 70 to 82 µs),
  0.85× on the Intel Xeon 6973P-C and 0.21 to 0.79× on the AMD EPYC 9V45.
- **On this EPYC 7763 runner both clients met p99 under 1 ms in every
  50,000/s run.** The per-symbol client did so with 2.0 to 2.0 cores of
  run-queue wait, against 2.1 to 2.4 on the runner where one run in six missed. The client's
  queueing roughly doubles the tail there, but it does not explain that miss,
  which stays a difference between runners.
- Prediction (7 of 7 held on each runner) and outcome:
  `bench/predictions/2026-12-12-binary-client.md`. Result:
  `bench/results/binclient-gha-49017094821-20261212.json`.

### Across two hosts: two GitHub runners over WireGuard

Where not marked as upper edges, the load generator's RTT percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one; the per-order trace's percentiles and the tunnel ping medians are exact.

Every other end-to-end number here has the client and the shards on one machine.
Hosted GitHub runners cannot reach each other over TCP, but a UDP hole punch
through their NATs works (public STUN servers, no account, no relay), and kernel
WireGuard on the punched port carries TCP. `scripts/multihost_probe.py` showed it;
`scripts/multihost_cell.py` runs the cell (`.github/workflows/multihost.yml`). Each
runner's key is made by root per run and never read by the harness; only public keys
cross between the jobs, and the last step shreds the key file.

One run, 12 rows of 2,000,000 orders at 150,000/s, EPYC 7763 shards and EPYC 9V74
client on runners in two Azure regions, about 37 ms apart. Rows ran in 3 rotated
blocks of remote and local, engine and echo. Before and after each remote row, 100 TCP
ping-pongs of 48 bytes measured the tunnel itself.

**Across hosts (EPYC 7763 shards, EPYC 9V74 client), the shards keep up.** 148,776 to
148,794 orders/s, 99.1% of the offered rate, in all 6 remote rows, with 0 errors; all 9
shard logs of the remote engine rows replayed identically. The round trip is the
network's: RTT p50 37.75 to 39.85 ms (bucket upper edges) against the tunnel's own ping-pong p50 of 36.84 to
37.18 ms. Buckets
at this RTT are 2.10 ms wide, so the p50 cannot say what the venue adds within a
millisecond, and engine and echo rows are not told apart by it. The tail adds more: RTT
p99 44.05 to 54.53 ms, 6.63 to 16.97 ms above the tunnel's p99 (bucket upper edges, less the lower of
the tunnel's p99 before and after the row). Scored from bucket lower edges, at least 3 of 6 rows went over the predicted at most 5
ms and the other 3 cannot be decided; at upper edges every row is over 5 ms, so none is shown to have met it.

**On the EPYC 9V74 client runner alone (local rows), the client fell behind.** 134,470
to 136,127 orders/s, 89.6 to 90.7% of the offered rate. There the 3 shards and the load
generator shared 4 vCPUs, and the load generator ran 1.36 to 1.54 s behind its schedule;
its own CPU was not recorded, so what set the limit is not established. RTT p99 stayed at 0.119 to 0.328 ms, measured from each order's actual send.

- Limits: one pair of runners in one run; the public internet between two Azure
  regions, not a data-centre network; the local reference is on the client's CPU model,
  not the shards'. Another pair of runners can land 12 to 60 ms apart.
- Prediction (2 of 6 held) and outcome: `bench/predictions/2026-12-17-multihost-cell.md`.
  Result: `bench/results/multihost-cell-gha-50137987544-20261217.json`, scored by
  `scripts/multihost_score.py`.

**Rerun with exact quantiles on another pair of runners, 2026-12-24: not met.** Shards on
an Intel Xeon Platinum 8573C runner in southcentralus, the client on an EPYC 9V74 runner
in westus2, tunnel ping-pong p50 53.62 to 53.70 ms. That is a different pair from the run
above, so the two runs' p99s are not one comparison. loadgen wrote every order's send and
receive times (`--trace`), so the quantiles are exact, and a probe sent 1,000 pings/s
through the tunnel during each row. 148,596 to 148,611 orders/s in all 6 rows, 0 errors,
every shard log replayed identically. RTT p99 70.10 to 86.54 ms, 13.5 to 31.4 ms over the
tunnel's own p99 (the run above's idle reference), so the predicted at most 5 ms was not
met in 6 of 6. From 2 s on, against the probe measured at the same time, the excess was
from 0.18 ms under to 2.10 ms over in five rows and 11.90 ms over in one, so it was not
met there either. That row was still sending the client's start backlog in second 2: it sent
205,098 orders in that second against the offered 150,000 per second, at a p99 of 72.1
ms. Its other steady seconds over 70 ms, seconds 3 and 7 (100.0 and 108.2 ms), were sent
at the rate, and their cause is not established. The aggregates cannot say what that
row's excess from 2 s on would be without second 2. The load generator opens its 24
connections one after another before its first send, so on this pair it started 1.01 to 1.02 s
behind schedule; the figures over the whole run carry that backlog in every row, and the
figures from 2 s on carry it in that row and slightly in one other.

- Prediction (claim 1 of 5 held) and outcome:
  `bench/predictions/2026-12-24-multihost-trace.md`. Result:
  `bench/results/multihost-trace-gha-51688010696-20261224.json`, scored by
  `scripts/multihost_trace_score.py`. Next, under a fresh prediction: connect all 24
  before stamping the start, and per-hop timing.

**Third run, all connections opened before the start stamp, 2026-12-25: B1 MISSED.** The
primary claim, B1, needed RTT p99 at most 5 ms over the tunnel's own p99 (the larger of the
100 ping-pongs before and after the row) in every row. It was 4.62 to 7.67 ms over: block 0
engine 6.04 ms, block 0 echo 4.62 ms, block 1 echo 6.71 ms, block 1 engine 7.67 ms, block 2
engine 6.38 ms, block 2 echo 6.14 ms. The prediction gave B1 about 30% (25 to 35%). The run
drew a third pair, so its figures are not one comparison with either run above: the client
on an AMD EPYC 9V74 runner in Azure northcentralus, EPYC 9V45 shards in Azure eastus, both
NATs endpoint-independent, tunnel ping-pong p50 16.35 to 16.57 ms. The harness is
`scripts/multihost_cell.py` as above, and the load generator now opens all 24 connections
before it stamps its start. A fresh prediction, frozen before any run, allowed at most 4
dispatches; the first, run 51816551771 at the tag `multihost-connect-first-pin` (main's
`d2f3e1d`), got a tunnel, so it is the scored run and nothing follows it.

```
1_sound                                 met       forecast about 80%
2_b1_idle100_le_5ms (primary)           MISSED    forecast about 30% (25 to 35%)
3_b2_concurrent_le_5ms                  met       forecast about 35%
4_b3_steady_le_5ms                      met       forecast about 55%
5_connect_fix_works                     MISSED    forecast about 55%
6_diagnostic_spikes_outside_the_shard   void      forecast 45% held, 25% not held, 30% void
```

On the same pair (EPYC 9V74 client, EPYC 9V45 shards), **claim 1, sound, met** (forecast
about 80%): 149,014 to 149,020 orders/s in all 6 rows, 0 errors, all 2,000,000 orders sent
in each, and every engine row's 3 shard logs replayed identically. **B2 and B3 met**
(forecasts about 35% and about 55%). They are a different reference and a different window,
not the target: RTT p99 minus the probe's p99 over the same run was from 4.41 ms under to
0.72 ms over, and from 2 s on, against the probe over the same window, from 1.34 ms under to
0.73 ms over. **Claim 5, the connect fix, MISSED on part a** (forecast about 55%): loadgen's
time behind its schedule had to stay at most 50 ms in every row, and it reached 31.0 to
159.5 ms, over 50 ms in 4 of 6 rows (block 0 engine 61.4 ms, block 0 echo 124.1 ms, block 2
engine 159.5 ms, block 2 echo 55.5 ms). Parts b and c held: in the first 2 s the orders' p99
was from 21.90 ms under to 0.63 ms over the probe's, with at least 1,999 probe samples, and
every whole second sent within 5% of the offered rate. The prediction set this reading for a
claim 5 miss, quoted as written: "the connect fix did not remove the start backlog on this
pair, and B1 and B2 still carry it." The outcome note in the
[prediction](bench/predictions/2026-12-25-multihost-connect-first.md) reads: "On this run's
figures B2 was met in every row, and B1's two largest excesses (7.66 and 6.71 ms) were in the
two rows least behind schedule (31.4 and 30.9 ms), so the second half of that reading is not
borne out here."

**Claim 6, the diagnostic, void** (forecast 30% void). After the 6 scored rows were written,
the client timed out waiting for the shard runner's reply to the first diagnostic row's stop:
its control socket has a 5 s receive limit, and that traced stop took longer. The result
therefore has no diagnostic rows and no clock readings, which the prediction makes void. It
is a harness bug, and it does not touch claims 1 to 5, which read only the 6 scored rows,
all written before the timeout.

- The cross-host row stays missed: the 2026-12-17 and 2026-12-24 misses stand, and this run
  missed B1 on a third pair. Prediction:
  `bench/predictions/2026-12-25-multihost-connect-first.md`. Result:
  `bench/results/multihost-connect-gha-51816551771-20261225.json`, scored by
  `scripts/multihost_connect_score.py` (`check` repeats it); the attempts and outcome:
  `bench/results/multihost-connect-attempts-20261225.json`.

### Handoff: ring vs mutex (in process, no gRPC)

The RTT and response-time percentiles in this section, from the handoff benchmark's and the load generator's histograms, are histogram bucket lower edges: the true value can be up to 6.25% above the printed one.

The server hands each order to the engine under one mutex: a gRPC handler
thread takes the lock, matches, copies the events out and unlocks (DESIGN.md,
gRPC front end). The planned alternative is one single-producer ring per
producer thread into a dedicated matching thread, and one ring back
(`src/exchange/handoff.h`), with the ring's waiters busy-spinning ("spin") or
spinning briefly then yielding the core ("spin then yield"). `handoff_bench`
measures the two handoffs alone, with no gRPC. Producer i owns the symbols with
symbol % N == i and submits its slice of the flow in file order (gen-flow,
1,000,000 messages over 8 symbols); every run checked each symbol's events
against a direct replay, and all matched.

Run `bench/results/handoff-20261208T173550Z-48118228291.json`, commit `aceaf59`,
on one GitHub-hosted runner with 4 vCPUs (`Intel Xeon 6975P-C`, SMT on, shared
with other tenants, no pinning), load average 3.2 at the start of the matrix and
4.2 at the end (the bench's own threads). Each cell ran 5 times with the repeats
interleaved, capped at 3 s; cells show the median and, in brackets, the lowest
and highest of the repeats. A difference inside both spreads is no difference.
The prediction was committed before the run:
`bench/predictions/2026-12-08-ring-vs-mutex.md` (its Results section says which
parts held).

Closed loop: each producer sends its next order when the previous answer is
back, so these latencies hide queueing. The window rows keep that many orders
in flight per producer, the shape of an asynchronous completion-queue thread.

| handoff | producers | M orders/s | RTT p50 µs | RTT p99 µs | RTT p99.9 µs | RTT max µs |
|---|---|---|---|---|---|---|
| mutex (today) | 1 | 2.88 (2.84 to 3.05) | 0.22 | 1.5 (1.4 to 1.5) | 2.7 | 67 |
| mutex (today) | 2 | 1.44 (1.38 to 1.76) | 0.44 | 9.8 (8.8 to 11.3) | 17.5 | 252 |
| mutex (today) | 4 | 1.13 (1.11 to 1.16) | 1.60 | 19.5 (18.5 to 19.5) | 30.8 | 828 |
| mutex (today) | 8 | 1.21 (1.18 to 1.25) | 1.67 | 36.9 (36.9 to 39.0) | 90.2 | 4,137 |
| ring, spin | 1 | 0.83 (0.82 to 0.87) | 1.03 | 2.5 (2.4 to 2.5) | 9.8 | 127 |
| ring, spin | 2 | 1.43 (1.39 to 1.47) | 1.00 | 2.6 (2.6 to 2.6) | 9.8 | 435 |
| ring, spin | 4 | 1.41 (1.32 to 1.88) | 1.35 | 3.1 (2.7 to 3.2) | 11.8 | 6,015 |
| ring, spin | 8 | 0.89 (0.79 to 1.24) | 1.41 | 3.2 (3.1 to 3.2) | 1,966.1 | 15,011 |
| ring, spin then yield | 1 | 0.83 (0.81 to 0.88) | 1.03 | 2.4 (2.4 to 2.5) | 9.3 | 291 |
| ring, spin then yield | 2 | 1.46 (1.44 to 1.49) | 1.00 | 2.5 (2.5 to 2.6) | 9.8 | 273 |
| ring, spin then yield | 4 | 1.71 (1.67 to 1.90) | 1.41 | 3.2 (3.0 to 3.2) | 11.8 | 3,060 |
| ring, spin then yield | 8 | 1.88 (1.77 to 1.94) | 1.28 | 3.0 (2.9 to 3.1) | 14.4 | 6,023 |
| ring, spin then yield, window 8 | 1 | 2.34 (2.25 to 2.60) | 2.82 | 5.4 (4.7 to 5.7) | 13.4 | 165 |
| ring, spin then yield, window 8 | 2 | 2.43 (2.14 to 2.54) | 3.20 | 19.5 (18.5 to 21.6) | 28.7 | 415 |
| ring, spin then yield, window 8 | 4 | 2.24 (2.04 to 2.29) | 3.59 | 49.2 (47.2 to 55.3) | 61.5 | 3,002 |
| ring, spin then yield, window 8 | 8 | 2.30 (2.05 to 2.54) | 3.46 | 86.1 (73.8 to 98.4) | 2,883.6 | 4,042 |

Open loop: message i of the file is due at start + i / rate, whichever producer
owns it, and the response time runs from that due time, so it includes waiting
behind a producer that fell behind. At a rate the gRPC front end carries:

| handoff | producers | achieved M orders/s | response p50 µs | response p99 µs | response p99.9 µs | response max µs |
|---|---|---|---|---|---|---|
| mutex (today) | 1 | 0.100 (0.100 to 0.100) | 0.40 | 5.9 (1.8 to 7.2) | 8.2 | 275 |
| mutex (today) | 2 | 0.100 (0.100 to 0.100) | 0.50 | 6.4 (3.0 to 8.0) | 9.8 | 611 |
| mutex (today) | 4 | 0.100 (0.100 to 0.100) | 0.61 | 4.9 (4.1 to 5.4) | 295.0 | 1,739 |
| mutex (today) | 8 | 0.099 (0.099 to 0.100) | 1.28 | 5.7 (4.9 to 7.7) | 376.9 | 4,104 |
| ring, spin | 1 | 0.100 (0.100 to 0.100) | 1.03 | 6.7 (3.8 to 9.3) | 9.8 | 352 |
| ring, spin | 2 | 0.100 (0.100 to 0.100) | 1.03 | 4.4 (3.6 to 7.5) | 11.8 | 644 |
| ring, spin | 4 | 0.099 (0.099 to 0.099) | 1.28 | 130,023.5 (2,883.6 to 243,269.7) | 167,772.2 | 182,082 |
| ring, spin | 8 | 0.098 (0.096 to 0.099) | 3,801.09 | 805,306.4 (503,316.5 to 973,078.6) | 1,006,633.0 | 1,046,768 |
| ring, spin then yield | 1 | 0.100 (0.100 to 0.100) | 1.28 | 5.7 (3.6 to 7.5) | 8.8 | 143 |
| ring, spin then yield | 2 | 0.100 (0.100 to 0.100) | 1.16 | 7.5 (6.2 to 8.8) | 10.8 | 445 |
| ring, spin then yield | 4 | 0.099 (0.099 to 0.099) | 1.67 | 16.4 (15.9 to 17.5) | 139.3 | 1,700 |
| ring, spin then yield | 8 | 0.099 (0.099 to 0.099) | 3.46 | 32.8 (30.8 to 32.8) | 409.6 | 1,906 |

At ten times that rate:

| handoff | producers | achieved M orders/s | response p50 µs | response p99 µs | response p99.9 µs | response max µs |
|---|---|---|---|---|---|---|
| mutex (today) | 1 | 1.000 (1.000 to 1.000) | 0.28 | 4.0 (3.8 to 4.4) | 36.9 | 136 |
| mutex (today) | 2 | 1.000 (1.000 to 1.000) | 0.44 | 16.4 (15.4 to 18.5) | 131.1 | 332 |
| mutex (today) | 4 | 0.999 (0.999 to 0.999) | 0.71 | 39.0 (30.8 to 61.5) | 852.0 | 1,770 |
| mutex (today) | 8 | 0.999 (0.999 to 0.999) | 12.29 | 102.4 (90.2 to 475.2) | 950.3 | 1,885 |
| ring, spin | 1 | 0.855 (0.847 to 0.870) | 71,303.17 | 159,383.6 (142,606.4 to 176,160.8) | 167,772.2 | 169,476 |
| ring, spin | 2 | 1.000 (1.000 to 1.000) | 1.09 | 11.3 (10.3 to 11.3) | 98.4 | 307 |
| ring, spin | 4 | 0.972 (0.907 to 0.999) | 851.97 | 150,995.0 (44,040.2 to 335,544.4) | 150,995.0 | 159,940 |
| ring, spin | 8 | 0.803 (0.692 to 0.878) | 159,383.56 | 1,006,633.0 (570,425.4 to 1,073,741.9) | 1,006,633.0 | 1,040,375 |
| ring, spin then yield | 1 | 0.838 (0.815 to 0.904) | 88,080.39 | 184,549.4 (100,663.3 to 218,103.9) | 184,549.4 | 192,358 |
| ring, spin then yield | 2 | 1.000 (0.999 to 1.000) | 1.09 | 11.3 (8.8 to 426.0) | 655.4 | 954 |
| ring, spin then yield | 4 | 0.976 (0.967 to 0.997) | 1.60 | 109,052.0 (79,691.8 to 134,217.8) | 121,634.9 | 127,527 |
| ring, spin then yield | 8 | 0.980 (0.969 to 0.994) | 34.82 | 301,989.9 (268,435.5 to 419,430.4) | 335,544.4 | 357,851 |

Time the mutex's producers spent waiting for the lock:

| load | producers | share of producer time waiting for the lock, % | orders that found the lock taken, % | lock wait p99 µs |
|---|---|---|---|---|
| closed loop | 1 | 0.0 (0.0 to 0.0) | 0.0 (0.0 to 0.0) | 0.0 (0.0 to 0.0) |
| closed loop | 2 | 48.4 (48.1 to 49.3) | 23.1 (19.8 to 25.7) | 8.2 (7.7 to 9.8) |
| closed loop | 4 | 66.2 (64.9 to 66.3) | 48.6 (48.0 to 50.3) | 17.5 (17.5 to 18.5) |
| closed loop | 8 | 65.4 (64.7 to 67.5) | 39.3 (38.2 to 40.5) | 32.8 (32.8 to 36.9) |
| 100,000/s | 1 | 0.0 (0.0 to 0.0) | 0.0 (0.0 to 0.0) | 0.0 (0.0 to 0.0) |
| 100,000/s | 2 | 0.1 (0.1 to 0.1) | 0.1 (0.1 to 0.1) | 0.0 (0.0 to 0.0) |
| 100,000/s | 4 | 0.1 (0.1 to 0.1) | 0.1 (0.1 to 0.1) | 0.0 (0.0 to 0.0) |
| 100,000/s | 8 | 0.1 (0.1 to 0.1) | 0.1 (0.1 to 0.2) | 0.0 (0.0 to 0.0) |
| 1,000,000/s | 1 | 0.0 (0.0 to 0.0) | 0.0 (0.0 to 0.0) | 0.0 (0.0 to 0.0) |
| 1,000,000/s | 2 | 7.4 (6.8 to 8.0) | 5.3 (5.1 to 5.4) | 3.9 (3.9 to 4.0) |
| 1,000,000/s | 4 | 18.1 (15.4 to 20.8) | 20.4 (18.5 to 22.2) | 9.3 (8.8 to 10.3) |
| 1,000,000/s | 8 | 34.8 (34.0 to 49.8) | 39.1 (38.4 to 46.8) | 26.7 (26.7 to 32.8) |

What it shows:

- With one producer the mutex is the faster handoff. An uncontended lock costs
  less than moving a request and its answer between two cores: 2.88 against
  0.83 million orders/s, RTT p50 0.22 µs against 1.03 µs.
- Saturated, the mutex stops scaling: from 2 to 8 producers it delivers 1.13 to
  1.44 million orders/s, and producers spend 49 to 67% of their time waiting for
  the lock. The spin-then-yield ring keeps rising, to 1.88 million at 8
  producers, with an RTT p99 near 3 µs. Busy-spinning breaks down with more
  threads than cores: at 8 producers its RTT p99.9 is 1,967 µs.
- At 100,000 orders/s the mutex's response p99 is 4.9 to 6.4 µs at every
  producer count, and the median share of time its producers wait for the lock
  is at most 0.02%. The ring is no better there, and worse at 4 and 8 producers: 16.4 and
  32.8 µs with spin then yield, 131 and 806 ms with busy-spin, whose producers
  spin through their idle time and starve the matching thread.
- At 1,000,000 orders/s every mutex cell keeps up (response p99 103 µs at 8
  producers). A ring with one synchronous producer cannot: its round trip caps
  it below that rate, so its queue grows (response p99 160 ms).

So the ring is not worth building into the server now. At a rate gRPC can feed,
the mutex handoff costs single-digit microseconds at p99, against the 442 µs
gRPC p99 of the echo server at 50,000 msgs/s offered in the section above (measured on the Mac, not on this runner). The
ring wins in two places: in the closed loop its RTT p99 is 2.5 to 3.2 µs at 2 to
8 producers against the mutex's 9.8 to 36.9 µs, and at 1,000,000 orders/s with 2
producers its response p99 is 11.3 µs against the mutex's 16.4 µs. At 1,000,000
orders/s with 4 and 8 producers it falls behind instead (response p99 110 ms and
302 ms with spin then yield, against the mutex's 39.0 µs and 103 µs), likely
because five or more busy threads share 4 vCPUs; no cell isolates that cause.
Those loads are far beyond what the gRPC front end delivers to
one shard, and the ring keeps a core busy waiting (2.1 cores busy with one
producer against 1.1 for the mutex).

Limits of this measurement: one runner and one CPU model; the bench's critical
section is smaller than the server's (no log append, market data or execution
routing under the lock), which flatters the mutex at high contention; no
blocking (futex) wait for the ring was measured; and the open-loop cells were
capped at exactly their run length (300,000 orders per run at 100,000
orders/s, not the whole flow file), so ring cells with 4 and 8 producers at
100,000 orders/s lost their last orders to the cap (`complete` is false in the
JSON) and their response tails are lower bounds. The ring pads its indices to
64-byte cache lines, as on these x86 runners; on Apple Silicon (128-byte lines)
head and tail would share a line, so these ring numbers do not carry over to a
Mac run unchanged.

### Kubernetes (kind, local)

The load generator's RTT and response-time percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one.

Validated on Docker Desktop + kind: the StatefulSet of shard pods with gRPC
readiness probes comes up, the load generator on the host reaches every shard
through NodePorts, and a deleted pod is replaced (`k8s/podkill.sh` times it by
waiting for a new pod uid; a plain `kubectl wait` can return while the old pod
is still terminating). Measured on kind on one 4-vCPU GitHub Actions runner, not GKE
(`bench/results/podkill-kind-48079425233.json`): 30 kills of a shard pod were
replaced and Ready in a median 2.75 s and at most 7.11 s, so the roadmap target
of every pod kill under 5 s was missed by 1 of 30 kills (the first). The restarted shard starts with an empty book, so
cancels for its old orders are rejected afterwards: expected until persistence
and replication land. kind on macOS routes through the Docker Desktop VM, so
latency through it is not a performance number; the end-to-end
table above is measured against shard processes on the host.

The scored rerun (`bench/results/podkill-score-50772755866.json`, against
`bench/predictions/2026-12-21-podkill.md`) ran 240 kills per arm on 4 runners of three CPU
models, each block of 30 kills on a fresh kind cluster. The change makes the shard stop
on a self-pipe instead of a 200 ms timer and probes readiness every 1 s instead of every
2 s; the base is main before it. **The target is still missed:** 6 of the change's 240
kills took 5 s or more (at most 6.04 s), and 5 of the base's (at most 7.33 s). Every one
of them was the first kill on a fresh node: none of the 464 later kills reached 5 s (at
most 4.27 s), and the first kill was the slowest of its block in 16 of 16 blocks. The
change recovers in a median 1.97 s against 2.88 s, and its old container is seen stopped
at a median 0.20 s against 0.41 s.

The warm-node run (`bench/results/podkill-warm-score-50795854026.json`, against
`bench/predictions/2026-12-21-podkill-warm.md`) is the same design, with each block's first
kill 30 s after its rollout, on 4 runners of four CPU models. **The target holds under 5 s
after a 30 s node warm-up:** all 480 kills recovered in under 5 s, the change's at most
4.15 s and the base's at most 4.28 s. Cold, on a node that had just come up, the first kills
took 3.53 to 7.33 s (the scored rerun above). The warm-up removed most of that penalty, not
all of it: the change's first kills took 1.86 to 4.15 s, and the median first kill was 0.45 s
above the median later kill. The change recovers in a median 1.94 s against 2.61 s. 4 of 5
claims held; the one missed was every change first kill under 3.5 s (4.15 s on an AMD EPYC
9V74).

The per-shard Deployments run (2026-12-25; `bench/results/podkill-variant-score-51713681072.json`,
against `bench/predictions/2026-12-25-podkill-deployments.md`) tried a second, non-default
manifest, `k8s/exchange-deployments.yaml`: the three unreplicated shards as one-pod
Deployments at a 500m CPU request, beside the default StatefulSet and the same StatefulSet
at 500m. On the node's 4 allocatable CPUs the requests came to 2.45 CPUs with three 500m
shards, in the Deployments arm and the 500m StatefulSet arm alike, against 3.95 with three
1-CPU shards, which would leave no room for a fourth 1-CPU pod (arithmetic: no arm ran
Deployments at 1 CPU). The run used 8 runners of three CPU models (hosted, kind v0.33.0), one dispatch, each block on
a fresh kind cluster. **With per-shard Deployments at a 500m request (the non-default manifest), every
pod kill recovered in under 5 s cold: 192 of 192, at most 2.437 s, the 24 first kills on a
node that had just come up at most 2.322 s. The replacement can be Ready while the old
container still runs:** the old container outlived the replacement's Ready on 2 of 192 kills
by containerd's exit event (at most 0.125 s after it), and on 20 of 192 by the API poll (the
old container reported stopped at most 2.648 s after it). The API poll saw each old
container stopped after containerd's exit event, on all 192 kills, by 0.089 to 3.637 s
(median 0.1555 s, first kills 0.999 s); which component adds that lag was not measured. W,
the overlap figure the frozen prediction defined before the run as the larger of the two
clocks' maxima, is therefore 2.648 s. The manifest does nothing to stop two pods of one shard running at once:
it has no lock and no shared volume. Each pod has its own emptyDir log directory and, as
every pod does, its own address, so the two share no files and no port, and both run as the
same shard until the old one exits. This run did not measure where Service traffic went
during that time. The variant is not for the replicated manifest.
Whether that overlap is acceptable is the proposal in DECISIONS.md (D19).

All 6 primary claims held. The
Deployments' first kills were faster than the default StatefulSet's in each run order
(medians 1.5595 against 3.946 s, and 1.8495 against 5.666 s) and on each of the 8 runners of three CPU models;
in this draw one CPU model ran in both orders (one runner in one, two in the other), all
three runners of a second model ran one order and both runners of the third the other, so
the run cannot separate the two. Their first-kill median was 0.094 s above their later kills'. Their replacement's
sandbox started at most 0.905 s after the delete, while every StatefulSet replacement started
its sandbox at least 0.454 s after the old container's stop returned. No replacement was
ever unschedulable; the 72 FailedScheduling events left out by the rule were all the
cluster's own system pods (coredns and the local-path provisioner, 3 per block, none an
exchange pod). No kill lacked its containerd times (0 of 576), and every job ran once.
The three arms, for description:

| Arm, over the 8 runners of three CPU models | Kills | 5 s or more | Median | First kills: median / max | Later kills: median / max |
|---|---:|---:|---:|---:|---:|
| Default StatefulSet, 1 CPU request | 192 | 10 | 1.945 s | 4.3435 / 7.187 s | 1.9255 / 4.294 s |
| StatefulSet, 500m request | 192 | 9 | 1.954 s | 4.238 / 6.289 s | 1.937 / 3.478 s |
| Per-shard Deployments, 500m request | 192 | 0 | 1.591 s | 1.679 / 2.322 s | 1.585 / 2.437 s |

Claims 5 and 8 were secondary in this attempt (the prediction's addendum) and both held.
Claim 8's count, 10 of 192 default StatefulSet kills at 5 s or more in this run over the 8 runners of three CPU models, only sets
this paragraph's wording. Claim 5: the 500m StatefulSet's median first kill was 0.106 s
below the default's. The default StatefulSet's own result is unchanged: missed cold (the
scored rerun above), met after a 30 s node warm-up.

The replicated shard on the three-zone kind cluster
(`bench/results/zoneloss-kind-48079425233.json`, also kind on one 4-vCPU GitHub
Actions runner, not GKE) placed one replica in each zone. Losing the leader's
zone (cordon its node, delete its replica, the k8s/README step) 5 times while a
client outside the zones sent 100 calls/s, new orders and cancels about half
each: the two survivors elected a leader in 5 of 5 cycles, and the replacement
stayed Pending in 5 of 5 cycles until
the uncordon (the scheduler cites the cordon and the replica's volume, which is
pinned to that node), then was Ready a median 1.6 s after it. The client's longest
stretch without a successful call while the zone was down was between 62 and 91 ms in
three cycles and 2.0 s and 8.2 s in the other two. 1 of 13,352 calls failed
after the client's 5 s retry budget, and that is not a per-request failure
rate: the client is closed-loop (one call at a time, no catching up), so in a
silence it stops sending. It made 1,271 calls in the window with the longest
silence against 1,816 to 2,048 in the others, and an open-loop client at the
same rate would have had hundreds of calls waiting or failing there. The five
cycles are not independent either: each later one deleted the leader 5.6 to 5.9 s
after the previous replacement was Ready, so one of the two survivors had only
just come back, and both long silences happened in that state. The JSON also
records a gap from the delete to the first success; its clock starts before the
delete is issued, so it measures one client interval and is not a failover
time. At the end the replica replaced in the last cycle still reported a commit
index of 0 and no leader several seconds after it was Ready. The run sampled it
once, so it could not tell slow from never. Later runs, again kind on one Actions
runner (`bench/results/zoneloss-kind-*-r*.json` with the run ids in the names),
polled every replica until all commit indexes agreed, and every returning replica
caught up. With the code unchanged it took a median 0.524 s and 2.26 s after Ready
in two jobs of 10 cycles at 5 s settle (the harness default then; those two
files predate its settle_s field), up to 8.6 s, and a median 8.46 s in a job at
40 s settle. The cause was the leader's gRPC channel to the returning replica: while
the pod was Pending its name did not resolve, and gRPC 1.51 looks a name up at most
every 30 s and waits 1 s growing 1.6 times after a failed lookup (no channel
argument sets that wait), so the leader learned the new address seconds after Ready.
Bounding lookups and connects at 1 s ended the long election stalls but left
catch-up at a median 5.9 s and 6.0 s. The fix that stands has each replica replace a
peer's channel, and with it the resolver, after 1 s of failed sends to that peer:
catch-up was then a median 0.514 s and 0.482 s (max 0.702 s) at 5 s settle and 0.446
s (max 0.454 s) at 40 s settle, and the survivors had a new leader a median 0.17 s
and 0.21 s after the delete returned. Those catch-up figures are the probe's
resolution, not a duration: its first poll lands 0.19 to 0.45 s after Ready and it
polls every 0.25 s, and all 30 cycles after the fix had caught up by the second
poll, so they are upper bounds. The baseline job with a median of 0.524 s sat at
that floor too (6 of its 10 cycles on the second poll); the fix shows in the tail
(8.6 s to 0.702 s) and in the other two medians (2.26 and 8.46 s to 0.482 and 0.446
s). At 5 s settle the client still went 1.2 to 2.9 s without a success in 4 of 20
cycles. All 4 came when the new leader had itself been replaced one cycle earlier,
as did 3 more cycles whose longest silence was 63 ms, 85 ms and 628 ms; every other cycle
stayed under 205 ms. At 40 s settle no such stretch passed 145 ms with
or without the fix, and why the short spacing matters is open. The renewal has a
limit of its own: a peer whose name lookup plus connect takes longer than 1 s is
never reached, because each renewal discards the attempt in progress. These runs
are of the branch before it took the LogStore change from main. One machine runs
every zone, so this shows placement, replacement time and zone-loss handling,
not cross-zone latency.

### Budget pacing (7-day simulation)

`pacing_sim` runs the auction core for 7 simulated days with an intraday value
curve (prices 1.5x at mid-day), lognormal private values, and budgets set to
20 to 80% of what each advertiser would spend unthrottled, so pacing is the only
thing between the advertiser and overspend. A run takes a few seconds
on one core (not a benchmark). Target from the roadmap: within 1% of
the daily budget on every advertiser-day.

<!-- pacing:start -->
| Advertisers | Seed | Days x auctions | Interval | Advertiser-days within 1% | Worst | Mean abs | Overspent | Load |
|---|---|---|---|---|---|---|---|---|
| 100 | 3 | 7 x 1,000,000 | 1000 | 700/700 (100%) | 0.47% | 0.03% | 0 | 3.5 |
| 20 | 1 | 7 x 1,000,000 | 1000 | 140/140 (100%) | 0.06% | 0.01% | 0 | 3.9 |
| 20 | 2 | 7 x 1,000,000 | 1000 | 140/140 (100%) | 0.19% | 0.01% | 0 | 3.8 |
| 20 | 3 | 7 x 1,000,000 | 1000 | 140/140 (100%) | 0.08% | 0.02% | 0 | 3.9 |
<!-- pacing:end -->

An earlier bang-bang controller (fixed nudges of the bid multiplier) missed
the target on most advertiser-days; its runs were not committed, so no numbers
are quoted for it. Two limits: the daily result is only as fine as one
impression, so a budget worth a handful of impressions cannot be paced to 1%,
and the controller needs on the order of a few hundred steps per day. Neither has
a committed run yet. Method and the controller design: [DESIGN.md](DESIGN.md) section 10.

### Auction service (real-time bidding)

The auction load generator's RTT and response-time percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one.

`auction_server` fans each impression out to registered bidders under one
deadline (`tmax`), excludes bidders that miss it, opens a circuit breaker on a
bidder after 5 consecutive misses, runs the second-price auction with budget
pacing and logs the bids it saw; `auction_loadgen --verify-log` replays the log
and must print `identical`. The
integration test (`tools/tests/test_auction_service.py`) asserts the timeout,
breaker, budget-cap and replay behaviour in CI. Throughput for the core alone,
the exchange with local bidders and the exchange with remote bidders, generated
by `uv run auction-bench` from the latest `bench/results/auction-*.json`:

<!-- auction:start -->
Measured 2026-12-04 at commit `aa1c7e3` on Apple M4 (10 cores). Load average at start 12.83, swap in use 3389.7 MiB, 1 other process(es) above half a core or 1 GiB.

Core alone: second-price auctions with reserve and pacing, 20 bidders, 5,000,000 auctions per process, median of 3 runs; the noise floor is half the spread of those runs.

| Processes | Aggregate auctions/s | Noise floor | Per process (median run) |
|---:|---:|---:|---|
| 1 | 2,365,811 | ±0.1% | 2,365,810 |
| 2 | 4,668,796 | ±0.0% | 2,334,400, 2,334,610 |
| 4 | 9,170,778 | ±0.3% | 2,292,690, 2,294,980, 2,298,190, 2,299,480 |
| 8 | 14,454,679 | ±0.6% | 1,806,840, 1,809,320, 1,814,310, 1,811,190, 1,828,470, 1,818,050, 1,813,060, 1,822,870 |

Exchange over gRPC: one `auction_server`, `auction_loadgen` with 64 synchronous client threads on the same machine, 5.0 s per rate, tmax 50 ms. Response time is from the intended send time.

| Bidders | Offered/s | Achieved/s | RTT p50 | RTT p99 | Response p99 | Bidder timeouts | Errors | Log replay |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 8 in process | 5,000 | 5,002 | 1376 µs | 2883 µs | 6815 µs | 0 | 0 | identical |
| 8 in process | 20,000 | 20,000 | 1179 µs | 2752 µs | 4718 µs | 0 | 0 | identical |
| 8 in process | 50,000 | 49,995 | 950 µs | 1703 µs | 29360 µs | 0 | 0 | identical |
| 4 bidder_sim over gRPC | 2,000 | 1,998 | 2752 µs | 7340 µs | 14155 µs | 0 | 0 | identical |
| 4 bidder_sim over gRPC | 10,000 | 9,997 | 2621 µs | 4194 µs | 5242 µs | 0 | 0 | identical |
<!-- auction:end -->

Load schedule of the gRPC rows above: `auction_loadgen` ran its default `--schedule burst`,
so its threads sent together, in bursts of 64 calls (its thread count), one burst every
`T / R` s, not one call every `1 / R`; `--schedule even` spaces them.

The core alone, at 2,365,811 auctions/s in one process on the Mac, clears the
roadmap's target of 1M auctions/s aggregate (a target for late 2027). The service over
gRPC does not, and on a small machine it cannot. On 4-CPU GitHub runners
([result](bench/results/ceiling-auction-gha-49431811810-20261215.json), from
`scripts/auction_ceiling.py`), one process of the core ran 1,356,079 to
1,831,483 auctions/s (on the 4 sweep runners). The gRPC service, then a sync gRPC server, levelled off
at 21,995 to 35,580/s across 9 runners, with no errors. At that ceiling each auction cost 52 to 85 µs
of server CPU and 30 to 59 µs of load-generator CPU, while the core's own share
is 0.55 to 0.74 µs. The limit sits in the gRPC layer, one unary call per
auction, not in the engine. At the cheapest cost measured, all 4 CPUs would
carry about 48,000 auctions/s, so 1M/s over unary gRPC is out of reach here by
construction; the roadmap number holds for the core in process. The profile is
in DESIGN.md section 11.1. Its load generator sent in bursts of its thread count
(`--schedule burst`), with 16 threads, 64 threads and 256 threads.

The service now runs on gRPC's callback API, so no gRPC thread is held while
an auction waits for its bidders. The A/B below used in-process bidders only,
so it measures the sync server's per-call threads going away, not the fan-out
to remote bidders under load
([A/B](bench/results/callback-auction-ab-gha-49619212732-20261215.json),
`bench/predictions/2026-12-15-auction-callback.md`). On 3 A/B runners (EPYC 7763
and two Xeon 6975P-C), each against the sync server in the same job with the
run order alternated, server CPU per auction at 20,000/s fell to 0.55 to 0.66 of
the sync server's, and the ceiling rose 1.43 to 1.66 times, to 34,029 to
48,885/s. RTT p99 at 20,000/s fell to 0.38 to 0.68 of the sync server's. The
sync server's thread churn (0.25 to 0.42 threads created per auction) went to at
most 0.001, and every log replay was identical. In both arms the load generator sent in
bursts of its 64 threads (`--schedule burst`).

The server is no longer the busy part: at the ceiling it used 1.19 to 1.22
cores, with about one CPU of the 4 idle. Doubling the load generator's 64
threads twice raised the rate at most 8% while RTT p50 more than tripled, so a
stage that does not use more CPU sets the limit. It is either gRPC's two
callback threads or the one-channel load generator, not yet told apart. One
unscored run on an EPYC 9V45 reached 72,043/s (one change arm, change first).
At that run's cheapest round (39.0 µs of server and client CPU per auction),
4 CPUs carry about 100,000/s. On the 3 A/B runners the whole machine's CPU per
auction at the ceiling puts 4 CPUs at about 64,000/s. Either way 1M/s through
the service is a fleet number. DESIGN.md section 11.2. These runs, too, sent in bursts of the
thread count (`--schedule burst`), with 64 threads, 128 threads and 256 threads.

**1M auctions/s over binary entry.** EBA1 is a fixed-size binary auction request and answer on the loop that binary order entry uses, with bidders in process. Two `auction_server` shards and one `auction_loadgen` shared one 4-vCPU runner, auctions alternating between the shards. On 3 runners of two CPU models (one AMD, two Intel), every round at 1.05M/s offered answered 1,049,960 to 1,049,980 auctions/s with response p99 0.377 to 1.049 ms, and every answer matched its shard's log ([result](bench/results/eba1-auction-1m-gha-50266799034-50266822357-50266846485-20261218.json), `bench/predictions/2026-12-17-auction-1m.md`, 7 of 7 claims held). The two shards used 1.061 to 1.789 µs of server CPU per auction, 0.046 to 0.058 of the gRPC front end's in the same jobs. At 1.5M/s offered every round kept up (1,484,180 to 1,499,960/s), but the AMD runner's p99 there was 60.9 to 121.7 ms. One shard alone topped out at 750k/s (AMD) and 1.05M/s (Intel), 0.50 to 0.53 of two shards' ceiling. This is not the gRPC service: bidders are in process, ids are integers, and the client shares the runner with the shards. DESIGN.md section 11.3. The binary client
does not send in bursts of a thread count: one sender thread writes whatever is due every
tick (`--tick-us 50`). The gRPC rows of those jobs did: bursts of 64 calls (`--schedule burst`).

Design and limits: [DESIGN.md](DESIGN.md) section 11.

### Cost on GKE Autopilot: an estimate from measured CPU, not a GKE run

Nothing here ran on GKE, and no money was spent. `scripts/cost_model.py` takes the CPU each process
used in committed runs, and where recorded its peak memory, with the message rate the run achieved;
it turns each process into a GKE Autopilot Pod request and prices it at Google's list prices.
DESIGN.md section 18 has the method.

**Prices.** Google Cloud list prices for us-central1 (Iowa), on demand, in US dollars, retrieved
2026-12-16 from the pages linked below. The values are kept in
`bench/prices/gcp-us-central1-20261216.json`, and a test checks this table against that file.

| Item | Price | Source page |
|---|---|---|
| Autopilot Pod vCPU, general-purpose class | $0.0445 per vCPU-hour | [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing) |
| Autopilot Pod memory, general-purpose class | $0.0049225 per GiB-hour | [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing) |
| Autopilot Pod ephemeral storage | $0.0001389 per GiB-hour | [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing) |
| Cluster management fee, one cluster | $0.10 per hour | [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing) |
| GKE free tier credit (not subtracted here) | $74.40 per month | [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing) |
| Smallest Pod, general-purpose class without bursting | 250m vCPU and 512 MiB | [Autopilot resource requests](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-resource-requests) |
| CPU request step without bursting (requests round up) | 0.25 vCPU | [Autopilot resource requests](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-resource-requests) |
| Memory per vCPU, general-purpose class | 1 to 6.5 GiB | [Autopilot resource requests](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-resource-requests) |
| Default ephemeral storage request | 1 GiB per container | [Autopilot resource requests](https://cloud.google.com/kubernetes-engine/docs/concepts/autopilot-resource-requests) |
| Forwarding rule for client traffic | $0.025 per hour | [Load balancing pricing](https://cloud.google.com/load-balancing/pricing) |
| Load balancer data processed | $0.008 per GiB in, $0.008 per GiB out | [Load balancing pricing](https://cloud.google.com/load-balancing/pricing) |
| Internet data transfer out, Iowa to North America, Premium Tier (the 1 to 1,024 GiB a month tier) | $0.12 per GiB | [Network pricing](https://cloud.google.com/vpc/network-pricing) |
| Data between zones of one region (replication) | $0.01 per GiB | [Network pricing](https://cloud.google.com/vpc/network-pricing) |
| Balanced persistent disk | $0.000136986 per GiB-hour | [Disk pricing](https://cloud.google.com/compute/disks-image-pricing) |

**Sizing assumptions.**
- Node type: none. Autopilot bills each Pod's requests in the general-purpose compute class and picks
  the machines itself, so no node pool and no unused node capacity are priced.
- Pods: one per venue process, each sized from that process's own measured CPU. An unreplicated
  shard is 1 Pod, a Raft group 3 (one per replica), the competition venue 5 (3 shards, the
  FIX gateway and the websocket gateway).
- CPU per Pod, the two ends of each range: the CPU used (Pods 100% busy) or 2 x the CPU used (Pods at
  50% CPU), at least 250m and rounded up to the next 0.25 vCPU, as Autopilot does on a cluster without bursting.
- Memory per Pod: the largest of the measured peak (recorded for replicas only), 1 GiB per requested
  vCPU and 512 MiB. Ephemeral storage: Autopilot's default 1 GiB per Pod.
- Replicas: the one-shard row is a single copy with no failover; the Raft row is the replicated shard.
- Logs: 24 hours kept on balanced persistent disk, at 48 bytes of input per message and 48 per
  event, plus 48 bytes of Raft log payload per message on each replica (lower bounds: no framing; the
  venue's shards at one event per message, since events were not recorded there).
- Clients: excluded; the load generator and the bots are the customers' machines. Their traffic is priced
  where it reaches Google Cloud and leaves it (load balancer data in and out, internet transfer out), in
  the binary runs only, at the binary protocol's sizes.
- Fixed costs: one cluster fee and one forwarding rule per venue, charged in full to that venue.
- Unit: messages are orders, cancels and replaces. The roadmap's target is per million orders, so each
  run is also priced per million new orders, using its input's messages per new order (1.37 in the binary
  runs' flow, 1.58 over the competition week), and the target is judged on that.

| Workload (the shard and replica runs on Actions runners of six CPU models; competition days' model not recorded) | Runs | CPU per message (µs) | $ per million messages, Pods 100% busy | $ per million messages, Pods at 50% CPU | $ per million new orders, Pods at 50% CPU | Compute's share at 50% CPU | Fixed costs' share at 50% CPU | Data transfer's share at 50% CPU |
|---|---|---|---|---|---|---|---|---|
| One shard, binary entry, 50,000/s offered | 18 | 7.6 to 15.2 | $0.0100 to $0.0102 | $0.0102 to $0.0104 | $0.0139 to $0.0142 | 3 to 5% | 6% | 85 to 87% |
| 3 Raft replicas over TCP, binary entry, 25,000/s offered | 72 | 41.8 to 91.2 | $0.0133 to $0.0139 | $0.0138 to $0.0152 | $0.0189 to $0.0208 | 10 to 18% | 9 to 10% | 64 to 70% |
| Competition venue (3 shards, FIX and websocket gateways), one row per day | 7 | 791 to 1,374 | $0.060 to $0.068 | $0.070 to $0.082 | $0.111 to $0.129 | 45 to 52% | 47 to 54% | not priced |

Every run, on runners of six CPU models (shard and replica runs) or of unrecorded model (competition days),
is under the roadmap's $0.50 per million new orders at both ends of its range; the worst, a competition day
with Pods at 50% CPU, is $0.129. What the cost is made of differs by workload. In the binary
runs most of it is data transfer, mainly the responses' internet transfer out. At the competition's
rate the cluster fee and forwarding rule are 47 to 54% of it with Pods at 50% CPU and 57 to 64% with
Pods 100% busy, and they alone pass $0.50 per million messages below about 69 messages/s: what a quiet venue costs per order depends mostly on how busy it is, not on the engine.

What this estimate leaves out:
- It is not a bill. The CPU was measured on GitHub Actions runners (the shard and replica runs on
  runners of six CPU models, the competition days on runners whose model was not recorded), not on
  the machines Autopilot would schedule.
- The competition venue's client traffic (gRPC, FIX and websocket bytes) was not recorded and is not
  priced. Its worst day would reach $0.50 per million new orders at about 1.97 kB of responses per message
  (load balancer data out plus internet transfer out).
- Replication bytes count 48 bytes of payload per message to each of 2 followers, and log bytes leave out
  framing: both are lower bounds.
- The shard runs (on runners of three of the six CPU models) recorded no memory, so their Pods request what the CPU ratio and floor give:
  0.50 to 1.00 GiB at 100% busy, 1.00 to 1.75 GiB at 50% CPU. The 24-hour soak saw a shard's memory
  grow to about 0.98 GB (0.91 GiB; see Limits).
- One shard and one Raft group are priced alone; a 10-shard venue would add Pods, not fixed costs.
- The free tier, the first free GiB of internet transfer each month, the lower transfer tiers at high
  volume, and committed-use or Spot discounts are not applied; each would lower these numbers.

## How to run

```bash
cmake -S . -B build -G Ninja && cmake --build build      # C++20, Release
ctest --test-dir build --output-on-failure               # GoogleTest
cd tools && uv sync && uv run pytest -q                  # differential tests vs Python reference book
```

Generate flow and replay it:

```bash
(cd tools && uv run gen-flow ../bench/flow_1m.bin -n 1000000 -k 4)
./build/src/replay/replay bench/flow_1m.bin --latency --repeat 3 --out /tmp/events.bin
```

gRPC shards and the load generator (needs gRPC and protobuf; `brew install grpc protobuf`).
Tested with gRPC 1.51 on Linux (Ubuntu 24.04's packages, used by CI, the Docker image and
the Linux suites in `scripts/ci-local.sh`) and gRPC 1.85 on macOS (Homebrew). gRPC as old
as 1.51 notices a restarted shard only when the client channel's backup poller runs, every
5 s by default, so `src/server/channel_args.h` sets it to 50 ms:

```bash
cmake -S . -B build -G Ninja -DEXCHANGE_BUILD_GRPC=ON && cmake --build build
cd tools && uv run gen-flow ../bench/flow_600k_24sym.bin -n 600000 -k 24 -s 3
uv run e2e --input ../bench/flow_600k_24sym.bin --shards 3 --symbols 24 --rate 150000 --with-echo
```

Every server result committed before 2026-12-30 ran with each book's id map built for
65,536 orders, which is `exchange_server --initial-orders 65536` today; the id map now
starts small. Which harnesses can pass that flag, and which reproduce an older result only
at its own commit: [Reproducing an older result](#the-id-maps-starting-size-a-default-for-shallow-books-2026-12-30).

Market data (L2 deltas, trade ticks, snapshots) over UDP and a gRPC server stream:

```bash
./build/src/server/exchange_server --port 50051 --shard 0 --shards 1 --symbols 4 --log-dir /tmp/s0 --md-udp 127.0.0.1:30100
./build/src/tools/mdsub --port 30100 --seconds 5                       # UDP: packets, updates, gaps
cd tools && uv run mdwatch --target 127.0.0.1:50051 --seconds 5       # gRPC: snapshot then live
```

The feed is derived from the event stream outside the matching core, so the
shard log still replays byte-identically with market data enabled. `mdsub`
reports gaps and reorders on the UDP feed.

**Status of the fan-out target: over UDP multicast, met on all 8 runners of a pre-registered
8-runner run, on loopback; not met over gRPC or the websocket gateway** (UDP on 8 runners of
four CPU models: runner p99 0.70 to 1.66 ms, with the shard making every subscriber's copy
on one host, where a network switch would make them; the first scored UDP run missed on an
AMD EPYC 9V45, and 2 of 12 unscored probes earlier the same day missed. UDP and websocket:
the last paragraphs of this section. gRPC: see the end of this section: in the timing trace the
largest stage was the server's write pass to the 1,000 streams, and a client at about half the
CPU cost lowered p99 to 4.1 ms at best, at 100 orders/s). The websocket gateway's own
pre-registered run on 8 runners **MISSED** on 2026-12-25, with no runner under 2 ms (the last
paragraphs of this section).

The market-data fan-out percentiles in this section that md_fanout takes from its histograms (delivery latency, skew and order RTT, over gRPC, UDP and websockets) are histogram bucket lower edges: the true value can be up to 6.25% above the printed one.

gRPC fan-out misses the roadmap target (1,000 subscribers at p99 under 2 ms) by
far. On one 4-vCPU GitHub Actions runner holding the shard, the order sender and
every subscriber (`uv run mdfanout`, `.github/workflows/fanout.yml`), with
1,000 orders/s offered for 20 s, 3 repeats on the same runner:
100 subscribers each received all 30,000 updates, at p99 12.4 to 12.9 s across repeats
(a percentile is reported as the lower edge of its histogram bucket, and these two
values are adjacent buckets, so the spread across repeats is one bucket).
With 1,000 subscribers the server dropped 2,387 subscriber streams over the 3 repeats
as too slow, and p99 was 56 to 129 s. Latency counts from each order's intended send
time, and the single synchronous order sender already fell behind at 100 subscribers (20 s of orders took 34 s to send), so those
cells are sender-saturated and their latencies are the sender's backlog: at 100 subscribers the largest, 13.42 s, is how late
the sender finished. With an order round trip of 1.64 ms at p50 one synchronous sender
tops out near 610 orders/s; it reached 598 to 608 orders/s at 100 subscribers and 136 to
269 orders/s at 1,000, never the rate offered. The figure the backlog does not touch, the
spread between the first and the last subscriber to receive the same update, already
misses the target at 100 subscribers: p99 2.9 to 3.1 ms. The runner was saturated: over
the last 20 s of each drive, in every repeat
at 1,000 subscribers 3.99 of 4 cores were busy (server 3.3, the subscriber process 0.8).
Both result files here took CPU over that tail window, not the whole drive; mdfanout now
averages over the drive itself, from start and end stamps md_fanout writes.
Result: `bench/results/mdfanout-gha-48081522418-20261208T142911Z.json`.

Before and after one change on one runner, base and change alternating, 3 repeats each,
at 10 orders/s, 100 orders/s, 300 orders/s
and 1,000 orders/s. The change is `MdLog`
(`src/exchange/md_log.h`): the engine appends each message's updates once to a shared
log instead of once per subscriber, and a stream that wakes late writes everything it
missed as one batch. No offered rate meets the target at 1,000 subscribers with either
server. At 10 orders/s, where nothing queues, p99 at 1,000 subscribers is 20.0 to 21.0 ms
before and 14.2 to 14.7 ms after: one update written to 1,000 streams on this runner
already takes longer than the target. Where the runner is overloaded the change keeps every
update flowing. Most of the seconds-long figures below come from sender-saturated cells, where the
order sender also fell behind the offered rate, so they are mostly its backlog. At 300 orders/s and 1,000 subscribers p99 fell from 30 to 77 s, with updates
still undelivered 1 s after the last order in two of the three repeats, to 2.3 to 3.1 s with every update delivered;
at 1,000 orders/s it fell from 42 to 133 s with 2,362 streams dropped to 14.5 to 15.1 s
with none dropped. At 100 subscribers the change meets the target at 100 and 300 orders/s
(p99 1.9 to 2.0 and 1.8 to 1.9 ms) and the base only at 300 orders/s, one histogram bucket
under it, and neither meets it at 10 orders/s (p99 2.4 to 2.9 ms). With 1 subscriber both
meet it at every rate (p99 at most 0.63 ms) and the sender keeps the offered 1,000 orders/s,
so its backlog in the rows above comes from the fan-out load on the shared runner.
Result: `bench/results/mdfanout-gha-48103898727-20261208T161833Z.json`.

The server's side of the fan-out, measured the same way on another runner (run `48473394482`; base `44cc668`, change `fc738e0`, alternating): `SubscribeMarketData` moved from one thread per stream to the gRPC callback API, with 2 sender threads that each encode an update once and write the shared bytes to their streams (`src/server/md_publisher.h`). At 1,000 subscribers p99 went from 11.5 to 13.6 ms to 4.5 to 6.6 ms at 10 orders/s, from 7.6 to 50.3 ms to 4.5 to 5.0 ms at 100 orders/s, from 2.4 to 4.2 s to 7.9 to 9.0 ms at 300 orders/s, and from 9.1 to 45.0 s to 31 to 38 ms at 1,000 orders/s. That still misses the target at every rate. The base's seconds-long figures come from sender-saturated cells: at 1,000 orders/s every repeat's sender fell behind the offered rate, so those are its backlog; at 300 orders/s two of three did, and in the third it kept the rate and p99 was still 2.56 s. The 1,000 orders/s figure holds only on a runner fast enough to keep that rate: on the slower runner of the next paragraph the same server, with 1,000 subscribers, let the order sender reach only 608 to 636 orders/s, and p99, counted from each order's intended send time, was that backlog, 11.3 to 12.4 s. Every repeat within each run agreed, so the cell is not bimodal on one machine; it sits at the edge of what a 4-vCPU runner can do, and which side it lands on depends on the runner type. Server CPU per delivered update at 1,000 subscribers fell 2.8 to 4.7 times at 10 and 100 orders/s (repeats paired), short of the 4 times predicted. With 100 subscribers the change meets the target at all four rates; the base missed it at the highest. Every subscriber got every update in all 72 runs. A single subscriber pays for it: its p99 rose in most cells, by up to 3.1 times in one repeat, though never past 0.89 ms, and its server CPU per delivery rose by 8 to 48% from 100 orders/s up, likely because both senders encode every update. Predicted before the run, with what the prediction got wrong: `bench/predictions/2026-12-10-md-fanout-callback.md`. Result: `bench/results/mdfanout-gha-48473394482-20261210T043839Z.json`.

One encoder for the senders, the same A/B on a slower runner (run `48492233500`; base `0c9a6a3`, change `9557f6e`, alternating): one sender thread alone reads the log and encodes each update once, and the others write its bytes. At one subscriber it took back less than predicted: server CPU per delivery fell 2 to 8% at 1,000 orders/s, not the 15% predicted, because at one subscriber that figure is mostly the order's own handling. Where the runner saturates it mattered: at 1,000 subscribers and 1,000 orders/s p99 fell from 11.2 to 12.3 s to 1.7 to 5.7 s, mostly the order sender's backlog: sender-saturated with both servers, which kept 780 to 921 orders/s with the change against 609 to 637 with the base. Elsewhere it was neutral within the noise, and every subscriber got every update in all 72 runs. Predicted before the run, with what it got wrong: `bench/predictions/2026-12-10-md-fanout-encode-once.md`. Result: `bench/results/mdfanout-gha-48492233500-20261210T070326Z.json`.

Where the remaining time goes, from a timing trace on both sides on the same clock (`scripts/md_trace_profile.sh`, offload run `48491078010`, the publisher above at 1,000 subscribers and 10 orders/s, 2 repeats, medians over 200 orders): the order takes 0.56 to 0.60 ms from its intended send to the market-data log, which every subscriber pays; waking the senders takes 36 to 42 µs and encoding 11 µs; the largest stage is the write pass, 4.8 to 4.9 ms for each sender to start the writes to its 500 streams; and the last subscriber has the update 6.8 to 7.1 ms after the intended send. The burst is CPU-bound, and the benchmark's clients are the larger half of it: they use 7.3 to 7.7 µs of CPU per delivery, so one update to 1,000 of them takes 1.8 to 1.9 ms of the whole 4-core runner. With the order path that is about 2.4 ms before the server does anything. That is an estimate, not a bound: the average includes a fixed part, and the client's marginal cost between 100 and 1,000 subscribers is 6.5 to 6.9 µs per delivery, still 1.6 to 1.7 ms of the runner per update; and it assumes the client's work spreads perfectly over the cores and all comes before the last receipt. By that estimate the 2 ms target is unlikely to be met with the clients on the server's runner, whatever the server does. Four senders halve the write pass (2.7 to 2.9 ms) but move the last receipt only to 6.5 ms, because the clients then get the CPU later; pinning the server and the clients to 2 cores each makes it worse (p99 12.9 to 13.2 ms). Showing the target needs a much cheaper client, or clients on other machines. Study and reasoning: `bench/predictions/2026-12-10-md-fanout-encode-once.md`. Result: `bench/results/mdtrace-gha-48491078010-20261210.json`.

A cheaper client, tested (offload run `48526312120`, the runner type of the trace above, 1,000 subscribers at 10 and 100 orders/s, 3 repeats, three clients alternating against one server): `md_fanout --client cq` reads the streams through completion queues on its own threads instead of the callback API's. With one thread it costs 4.2 to 4.3 µs of CPU per delivery at 10 orders/s against 6.5 to 6.9 µs for the callback client, and 2.2 to 2.3 µs against 4.6 to 5.0 µs at 100 orders/s; the server, sharing the runner, also spends less (4.3 to 4.4 µs per delivery against 5.3 to 5.8 µs at 100 orders/s). At 100 orders/s that lowered p99 from 5.0 to 5.3 ms to 4.1 to 4.2 ms. At 10 orders/s one thread reading every stream in turn makes the last receipt later instead (p99 7.1 ms against 6.3 to 6.9 ms), and two threads gave 5.8 to 6.1 ms. So at 100 orders/s a client at about half the cost buys about a millisecond, which is about what halving the estimate's client share predicts (an inference), and the best p99 is still twice the target. In the 10 orders/s trace with the callback client, the write pass (4.8 to 4.9 ms) was the largest stage; the cq client and 100 orders/s are not traced. The default client stays the callback one, so earlier results stay comparable. Prediction (written first; the cost cut was larger than predicted) and outcome: `bench/predictions/2026-12-10-md-fanout-cq-client.md`. Result: `bench/results/mdfanout-cq-gha-48526312120-20261210T104124Z.json`.

The same trace with both clients at both rates, on the code that is on main (offload run `48548253102`, the same runner type, 1,000 subscribers, 3 repeats, medians per order): with the cq client at 100 orders/s the last subscriber has an update 3.40 to 3.51 ms after its intended send, and the write pass is still the largest stage at 1.67 to 2.10 ms, 0.49 to 0.61 of the whole. After it come the client's reads (0.58 to 0.69 ms), gRPC completing the writes (0.29 to 0.51 ms) and the order path (0.30 to 0.33 ms). The cheaper client shortened the write pass itself: the callback client's runs took 3.16 to 3.41 ms at 100 orders/s and 3.58 to 3.81 ms at 10 orders/s, the cq client's 1.67 to 2.10 and 1.93 to 2.57 ms. That points to the server sharing the runner's cores with the client, but the server also used less CPU per delivery beside the cq client (the A/B above), and how the shortening divides between waiting for a core and doing less work was not measured. This trace's callback runs are faster than the trace above (a last receipt of 5.30 to 5.55 ms at 10 orders/s) for a reason not isolated: the code differs (one encoder for every sender instead of one per sender, which saves a few microseconds of encoding per update) and so does the runner instance. At 100 orders/s with the cq client the write pass alone is about the 2 ms target. Prediction (written first; 4 of 7 held) and outcome: `bench/predictions/2026-12-10-md-trace-cq100.md`. Result: `bench/results/mdtrace-clientrate-gha-48548253102-20261210.json`.

The write pass is mostly the server's own work. The trace now also records each sender thread's CPU over its pass (offload runs `48551364404` and `48553597656`, the same runner type, 1,000 subscribers at 100 orders/s, 3 repeats each). With the cq client the thread is on a CPU for 1.22 to 1.58 ms of a 1.71 to 2.27 ms pass, 2.5 to 3.2 µs per stream written; with the callback client for 2.42 to 2.85 ms, 4.9 to 5.7 µs per stream written, for the same 500 writes. Pinning the server and the client to separate physical cores narrowed that difference on the medians, but the three repeats split, so whether sharing a core explains it is not settled. Pinned by core, the sender thread was still off a CPU for about a third of the pass. Predictions (written first; 2 of 5 held, then 2 of 3 for the core-pinned arm, one of them on the median only) and outcome: `bench/predictions/2026-12-10-md-write-pass-baseline.md`. Results: `bench/results/mdtrace-pinned-gha-48551364404-20261210.json`, `bench/results/mdtrace-corepinned-gha-48553597656-20261210.json`.

**Where the fan-out stands.** At 1,000 gRPC streams the 2 ms target is not met. The largest stage, the write pass, is now mostly gRPC's per-stream send path plus the loopback TCP path, both run on the sender thread. A profile of the sender threads (`scripts/md_write_profile.sh`, offload run `48556839080`) counted 0.21 to 0.82 sendmsg calls per stream written. Every write goes through gRPC's per-call send path, and writes share a sendmsg only when the transport is already busy. Loopback also charges each receive to the sending thread. This sender loop cannot batch writes across streams through gRPC 1.51's public API, by its source: the write-buffer hint neither marks a stream writable nor gets flushed by another stream's write. The one change left inside the sender loop, a per-sender copy of the ring so a pass takes the shared lock once instead of once per stream, missed the 20% bar set before its run (offload run `48560713462`, 5 repeats per configuration alternating; `bench/predictions/2026-12-10-md-ring-copy.md`). CPU per stream written was 13.8% lower with the cq client and 9.8% lower with the callback client at the median, all of it in the two repeats with the run order reversed. In the other three the new build was not lower, so this A/B cannot separate the change from run order. The profile ran on an AMD EPYC runner and the A/B on a Xeon one; each figure is that machine's. Untested here: issuing writes from gRPC's own threads, where writes in one transport pass can be batched; a newer gRPC; and a rig where the subscribers do not share the server's runner. The bench also flatters batching: it carries 1,000 subscribers on 10 channels, while 1,000 real subscribers are 1,000 connections, and TCP needs at least one send per connection per update. Feeds this wide are built another way: one UDP multicast packet per update reaches every subscriber, sequence numbers expose gaps, and a TCP recovery service replays a missed range or sends a snapshot. The `--md-udp` feed above is the first half, framed with gap detection. The recovery service and a multicast network are a separate project.

**Over UDP multicast, on one runner.** The shard's `--md-udp` feed read by 1,000
sockets in one process (`md_fanout --client udp`, 3 reader threads on epoll;
each socket joins the group, so the kernel hands each its own copy), at 100
orders/s for 20 s, 3 repeats, alternating with the gRPC `cq` client on the same
runner. The target is met on two of three CPU models: p99 1.44 to 1.64 ms on an
Intel Xeon Platinum 8573C and 1.44 to 1.64 ms on an AMD EPYC 9V74, every update
delivered, no gaps. On an AMD EPYC 9V45 p99 was 2.49 to 2.75 ms: complete, but
over. The gRPC client on the same runners: 6.55 to 8.13 ms. The order path pays
for the copies: on loopback the kernel makes all 1,000 inside the shard's
`sendto`, under the engine mutex, and the order RTT p50 rose from 0.28 to 0.29 ms
beside gRPC to 1.11 to 2.23 ms. At 1,000 orders/s one reader thread fell behind
on every runner. Limits: one runner's loopback with no network hop; in a cluster
the network makes the copies and each host receives one per group, so the
shard's cost here is an upper bound. There is no recovery yet: a gap drops the
subscriber. The first dispatch of this measurement is on record as flawed by
the server's Submit stall, fixed by PR 101. Prediction (5 of 5 held on two
runners, 4 of 5 on the EPYC 9V45), addendum and outcome:
`bench/predictions/2026-12-10-udp-fanout.md`. Results:
`bench/results/udpfanout-gha-48723746380-20261211.json`,
`bench/results/udpfanout-first-flawed-gha-48667722230-20261210.json`.

**The UDP target on 8 runners, pre-registered: met on every runner, on loopback.** The
same cell with the shard's default UDP feed: 1,000 sockets in one process, 3
reader threads on epoll, 100 orders/s for 20 s, 3 repeats. It ran on 8 runners of
four CPU models, dispatched together, and every runner counted. The rule was
written before the run: the row is met only if every runner's p99 is under 2 ms.
A runner's p99 is the worst of its 3 repeats, computed exactly over every delivery,
not from histogram buckets. All 8 were under: runner p99 was 0.70 to 1.66 ms, the
slowest on an AMD EPYC 9V74. In all 24 runs every subscriber received all 3,000
updates, and the sender kept the offered rate. The tail past p99 is not under 2 ms
everywhere: p99.9 reached 3.18 ms on the slowest runner. This is a sample, not a
guarantee for every host. Earlier the same day, 2 of 12 unscored probes missed,
at up to 2.36 ms on an AMD EPYC 7763. On loopback the shard's `sendto` makes all
1,000 copies, where on a network the switch would make them, so the shard's side
here is an upper bound. The subscribers also share the shard's 4-vCPU runner.
Spinning reader threads were tried first and were a negative result. Prediction
(4 of 4 claims held), exploration and outcome:
`bench/predictions/2026-12-21-udp-target.md`. Result:
`bench/results/udp-target-score-20261221.json`.

**Where the UDP order path's time goes, on eight runners.** A trace of each
order's publish (the shard's `sendto` calls, wall and thread CPU) joined with
every subscriber's receipt, at 1,000 subscribers and 100 orders/s
(`scripts/udp_cost_profile.sh`), on eight runners of four CPU models; each
figure is the range over all of them. The `sendto` median was 0.43 to 1.07 ms
per order, 67 to 84% of the order RTT, and nearly all of it CPU time on the
shard's thread. The first subscriber had the update before `sendto` returned in every
order, and the last had it at most 0.21 ms (median) after. The copies are the
cost, not the readers. Moving publish off the order path would take that time
out of the order RTT but not out of the fan-out, because one thread still makes
every copy. No EPYC 9V45 was drawn, so why that runner was slower is still not
measured. Prediction (four of five held on every scored runner, the scaling one
on three of four) and outcome: `bench/predictions/2026-12-11-udp-cost.md`.
Results: `bench/results/udpcost-gha-48729214030-20261211.json`.

**Taking the UDP copies off the order path, on eight runners.** With
`--md-udp-publisher thread` the order path hands each publish to its own thread
through an SPSC ring and returns, so the order RTT no longer includes the copies.
The A/B ran at 1,000 subscribers and 100 orders/s, one binary inline and with the
thread, alternating (`CONFIGS=pub scripts/udp_cost_profile.sh`), on eight runners
of two CPU models; each figure is thread over inline on the same runner, as a
range over a round's runners. Order RTT p50 fell to 0.18 to 0.43 of inline in the
scored round, and to 0.20 to 0.55 in a confirmation round after a fix. The
fan-out got slower: its p99 rose to 1.10 to 1.25 times inline (1.11 to 1.31 in the
confirmation round), and two runners that met p99 under 2 ms inline missed it
with the thread. Waking the publisher thread took a median 20 to 34 µs per
update, and the order stage before the hand-over also grew, by 3 to 154 µs (difference of
the p50s per pair), which these runs do not explain.

Inline stays the default, against the prediction's own plan, for two reasons.
Fan-out p99 is the target. And on a real network the switch or NIC replicates
multicast, so `sendto` makes one copy: the per-subscriber copies measured here
are a loopback artifact and an upper bound. Prediction (five of six held on every
scored runner, the RTT p99 one on two of four), outcome and the departure:
`bench/predictions/2026-12-11-udp-publisher.md`. Results:
`bench/results/udppub-gha-48824014187-20261211.json`.

**Over the websocket gateway, on three runners of three CPU models.** The external
leg, `md_ws_gateway` (one gRPC stream from the shard, one poll() thread that writes
every connection), read by 1,000 websocket connections in one process
(`md_fanout --client ws`, 3 reader threads on epoll), at 100 orders/s for 20 s,
3 repeats, alternating with the gRPC `cq` client and the UDP client on the same
runner. The target is not met over websocket: p99 4.46 ms on an Intel Xeon
6975P-C, 23.07 to 24.12 ms on an AMD EPYC 7763 and 10.49 to 15.20 ms on an AMD
EPYC 9V74, every update delivered. That is above the gRPC client on the same
runners (4.06 to 7.08 ms) and far above UDP (0.98 to 1.38 ms). The gateway's one
writer thread is the limit: the gateway process used 0.95 to 1.01 cores on the
EPYCs (0.44 on the Xeon), and the spread from the first subscriber to the last
grew about tenfold from 100 to 1,000 connections. The order path does not pay:
order RTT p50 was 0.14 to 0.23 ms, against 0.66 to 1.05 ms beside UDP. Limits:
one runner's loopback with no network hop, and the clients' reader threads share
the runner's 4 vCPUs with the gateway. Several writer threads in the gateway:
the next paragraph. Prediction (6 of 7 held on every runner; websocket beating gRPC
streams missed on every runner) and outcome:
`bench/predictions/2026-12-11-ws-fanout.md`. Results:
`bench/results/wsfanout-gha-48857920382-20261211.json`.

**More writer threads in the websocket gateway, on three runners of two CPU models.**
`md_ws_gateway --writers K` splits the connections over K writer threads; the gRPC
reader frames each update once and queues it to every writer. Same bench as above:
1,000 connections at 100 orders/s for 20 s, six variants (1, 2 or 4 writers, 1 or 3
client reader threads), 4 repeats, with the variant order reversed on every other
repeat. With 3 client reader threads, two writers cut p99 from 23.07 to 24.12 ms to
6.03 to 6.29 ms on an AMD EPYC 7763 (0.255 to 0.261× in the two run orders), and
from 4.19 to 4.72 ms to 2.88 to 3.41 ms on two Intel Xeon 6975P-C runners (0.69 to
0.72×). Four writers were 0.94 to 1.00× two writers' p99 on every runner: the curve
flattens at two. The target is still not met: the lowest p99 in any repeat was
2.75 ms on a Xeon and 5.51 ms on the EPYC 7763, with every update delivered and the order
sender never saturated. The gateway did not do less work (its CPU with four writers
was 0.89 to 0.97× one writer's); what shrank was the spread from the first
subscriber to the last (skew p50 0.43 to 0.60×). With one client reader thread, more
writers changed little (3.67 to 4.46 ms on the Xeons, 7.86 to 9.44 ms on the EPYC 7763):
the client was the limit there. At 1,000 orders/s every variant missed, the gateway
used up to 2.86 cores with four writers, and the runner reached 3.99 busy cores of
its 4 vCPUs. So the single writer was one limit on this bench, not the only one; the
next is the clients and the gateway sharing one runner. Prediction (7 of 7 held on
the EPYC 7763, 6 of 7 on each Xeon: two writers missed the predicted 0.7× in at least one
run order there) and outcome: `bench/predictions/2026-12-12-ws-writers.md`. Results:
`bench/results/wswriters-gha-48936715255-20261212.json`.

**Websocket fan-out on 8 runners, pre-registered (2026-12-25): MISSED.** The claim that every
runner is under 2 ms was not held: under 2 ms on 0 of 8 runners (forecast 0.02). The best
runner was a Xeon 6973P-C at 2.604 ms and the worst an EPYC 7763 at 6.101 ms. The bench is
the one above (1,000 connections at 100 orders/s for 20 s, 3 client reader threads) with 4
gateway writers, and two writer paths alternating, 3 repeats each per runner: the original
(poll, a copy of each frame per connection) and the opt-in path added on 2026-12-25 (epoll,
one writev per connection per batch from the shared frames). A runner's p99 is the worst of
its 3 exact p99s on the new path. The 8 jobs ran one at a time at one commit, on 8 runners of
five CPU models, and every job counted. The other four claims held. No runner was under 2 ms,
with all 8 whole (forecast 0.70). The new path's p99 was no worse than the original's, at a
median paired ratio of 0.976 and 0.967 in the two run orders (forecast 0.35). Its gateway CPU
per delivery was at least 0.90× the original's, at a median paired ratio of 0.960 and 0.964
(forecast 0.80). Every runner returned 3 whole runs of each path (forecast 0.85).

| Dispatch | CPU (8 runners of five CPU models) | New path p99 | Original p99 |
| -------- | ---------------------------------- | ------------ | ------------ |
| 1        | Xeon Platinum 8573C                | 4.321 ms     | 4.359 ms     |
| 2        | Xeon 6975P-C                       | 3.297 ms     | 3.444 ms     |
| 3        | Xeon 6973P-C                       | 2.604 ms     | 2.889 ms     |
| 4        | EPYC 7763                          | 6.101 ms     | 5.751 ms     |
| 5        | EPYC 9V45                          | 4.697 ms     | 4.793 ms     |
| 6        | EPYC 9V45                          | 4.249 ms     | 4.193 ms     |
| 7        | Xeon Platinum 8573C                | 3.614 ms     | 3.741 ms     |
| 8        | EPYC 9V45                          | 4.546 ms     | 4.127 ms     |

Expected figures (not scored): the prediction's bands held where it gave them, 2.8 to 3.6
ms on the Xeon 6975P-C and 5.5 to 6.9 ms on the EPYC 7763. Also seen, not scored, on the 8
runners of five CPU models: the new path's p99 was higher than the original's on 3 of them,
and 2 of the 24 paired CPU ratios were below 0.90 (0.889 and 0.897); claim 4 is scored on
the median of each run order.
No cause is claimed for any difference between runners. Limits, as the prediction lists
them: loopback, one runner (the shard, the gateway, the order sender and the 1,000
subscribers share one runner's 4 vCPUs, with no network hop); one process of subscribers
with 3 reader threads; not the 12-12 image (those runs were on `ubuntu-24.04`, these on
`ubuntu-latest`, Ubuntu 26.04, with a newer kernel); the 8 runners are a sample of the
runners drawn on one day, not a guarantee for any host.
Prediction, the readings recorded before the run, and outcome:
`bench/predictions/2026-12-25-ws-target.md`. Result:
`bench/results/ws-target-score-20261225.json`.

FIX 4.4 gateway (session layer in `src/fix/`, acceptor in `src/server/fix_gateway_main.cpp`):

```bash
./build/src/server/fix_gateway --port 9878 --targets 127.0.0.1:50051 --symbols 4
cd tools && uv run pytest -q tests/test_fix_cert.py    # certification against the simplefix reference client
```

The certification suite runs in CI on every push and covers 26 scenarios:
logon with ResetSeqNumFlag, heartbeat and TestRequest both ways, sequence gap
(ResendRequest, GapFill, PossDup resend), too-low sequence (Logout), ResendRequest
replaying ExecutionReports with PossDupFlag and OrigSendingTime, logout
handshake; limit and market acks, fills reported to both sides with
CumQty/LeavesQty/AvgPx, partial fills, IOC remainder, cancel, replace that keeps
CumQty, replace that crosses, cancel/replace rejects with reasons, six
NewOrderSingle reject reasons, duplicate ClOrdID, BusinessMessageReject for
unsupported types, self-trade prevention, CompID `A<n>` trading as account n, and
a fill report for a resting FIX order hit by a gRPC client. The shard log written during the
suite replays byte-identically.

SDKs and bots ([sdk/python/README.md](sdk/python/README.md), [sdk/cpp](sdk/cpp/include/exchange_sdk/client.h)):

```bash
cd sdk/python && uv sync
uv run compete --build ../../build --shards 2 --symbols 4 --bots 12 --seconds 30 --html leaderboard.html
```

`compete` starts the shards, runs a deterministic population of market makers,
noise traders and momentum bots (one account each, one thread each, drop-copy
stream for resting fills), stops, and ranks accounts by PnL computed from the
shard logs alone. It then replays every shard log and fails if the event log is
not reproduced byte for byte, and cross-checks each bot's own PnL accounting
against the log-derived number, and each bot's fill count against the log
exactly (the first version of the bot runner lost fills; DESIGN.md section 8).
A short version runs in CI on every push and fails on any disagreement.

Simulated competition week ([DESIGN.md section 8](DESIGN.md#8-drop-copy-sdks-and-the-competition-harness-as-built)):

```bash
cd sdk/python && uv run compete-week --build ../../build --bots 200 --days 7 --out week.json
```

`compete-week` runs every participant as its own process against the real front
ends: gRPC traders (market makers, noise, momentum, mean reversion, cross-symbol
arbitrage), FIX traders through the FIX gateway, websocket feed readers, and
adversarial clients (an order flooder, clients that vanish mid-session, malformed
FIX, websocket consumers that never read). After each day it replays every shard
log, reconciles each bot's own count of accepted orders and fills with the log,
and counts any difference, crash or straggler as an incident. The number of
processes is sized to free memory and the result says how. The full week runs on
GitHub Actions (workflow `compete-week`, one job per simulated day, merged by
`compete-merge`); a short day with one participant of every kind runs in CI on
every push. The harness has already found one gateway defect: fills on resting
FIX orders hit by gRPC clients were never reported to the FIX session (fixed with
a drop-copy reader in the gateway; DESIGN.md section 7).

Capacity ladder on GitHub Actions (one day per rung, 600 s, 4 vCPU runner, strategy
bots in compiled hosts, `compete-week --host-impl cpp`;
`bench/results/ladder-cpphost-47611799804.json`): 50 and 100 bots run with no
incidents; 200 bots run, 40 incidents, all FIX-side (the Python FIX participants
and the FIX gateway), while all 144 bots in compiled hosts reconciled with the log.
On the runner a compiled host of 8 bots peaked at 44.3 MiB RSS, against 46.3 MiB for one
Python bot process (the 200 rung's sizing probes). Both are peak RSS from 3 s
start-up probes, not steady state. The full 7-day week is below.

Load sizing (one 600 s day of 200 bots on a 4 vCPU runner, run `48120332314`,
`bench/results/week-day-48120332314.json`): with think times tripled and the load recorded through the
day, the day had no incidents and no unanswered malformed-FIX case, and it
carried 301,205 messages, 499 messages/s. The cost is the week's size: at 499
messages/s, seven days of the workflow's 18,000 s make about 63M messages,
short of the 100M target, which needs about 794 messages/s. At those think
times the target was not met. The runner was still over the load limit too: the
one-minute load average had a median of 8.53 against a limit of 8 (twice the
CPU count), so the day is recorded as `over_limit`.

On main (`ed46244`, run `48157683130`, `bench/results/week-day-48157683130.json`)
the same day carried 302,853 messages, 502 messages/s, with no incidents, and its
one-minute load median was 10.36, over the limit again. Server-side market-data
fan-out is not where the CPU goes: the 3 shards used 0.32 cores between them for all
their work, out of the 1.24 cores the harness measured per process. At a fixed 300
orders/s on one shard (run `48158018505`,
`bench/results/mdfanout-gha-48158018505-20261208T204917Z.json`), server CPU grew in
proportion to subscribers, from 0.28 cores at 25 to 1.62 at 200, about 18 µs per
delivered update, while a compete day has 17 to 24 market-data streams per shard.
Nor does fan-out explain the load. In that run the load stayed near its starting
2.08 at 25 and 50 subscribers (11,250 and 22,501 updates/s). A compete day delivers
an estimated 8,500 to 24,000 updates/s, inside that range. The load reached 19 to 27
at 200 subscribers with 2 cores busy. The one-minute load counts runnable threads,
not busy CPU, so splitting the population across runners comes before cutting
fan-out (prediction, results and limits:
`bench/predictions/2026-12-08-compete-fanout-load.md`).

The 100M-new-order week (run `51413915693` at `5fc7751`, prediction and outcome in
`bench/predictions/2026-12-23-compete-100m-orders.md`, score
`bench/results/week100m-score-gha-51413915693.json`): the same 200 bots and mix, with
each day split into two chained parts on two runners; the second part replays the first
part's shard logs before serving, and its bots adopt their resting orders. It carried
100,003,237 new orders in 157,814,829 order messages with no incident, and 12 of 12
pre-registered claims held. Every part ended by its new-order target at 568.3 to 598.9
new orders/s, with a busy-CPU median of 1.51 to 2.79 of 4. Every second part resumed
its first part's logs in 1.5 to 2.8 s and adopted every carried order. Every shard log
replayed identically, and
2,520 account-days reconciled. The 14 parts ran on six CPU models, four of them not used
by any full-size exploration part, so the rate and CPU ranges span runners.

Before the two-part days, the full week (run `48311845440` on main `5b51cfc`,
`bench/results/week-48311845440.json`): 7 days of 200 bots, one 4 vCPU runner
per day, think times of 150 ms (market makers, noise, vanishing clients), 225 ms
(FIX traders) and 300 ms (flooders), and the malformed-FIX cases 300 s into each day. It carried 100,050,995 order messages with no incident, of which 63,402,397 were
new orders; the rest were cancels, replaces and other order messages. The roadmap's
target counts new orders (100M), so the week is partly met: the message count passed
100M, the new-order count did not. Every day ended
by its message target in 15,201 to 15,926 s, at 897 to 940 messages/s, with a
busy-CPU median of 1.99 to 3.07 of 4. Every shard log replayed identically, and
1,288 account-days reconciled. All 56 malformed-FIX health checks got a clean
session's order answered, in 0 to 82 ms against a 1.5 s deadline. The first
full week (run `48212054141`, `bench/results/week-48212054141.json`) also
carried 100,053,282 messages, but had incidents, all on day 5. Its cases ran at
the launch of 200 bots on a slow runner, and a clean session took 1,874 to 2,089 ms.
The rerun's configuration differs only in that 300 s delay; between the two runs
main also gained a FIX BodyLength guard (PR 78) and a fix to the merged week's day
labels. Prediction and both outcomes:
`bench/predictions/2026-12-09-compete-week-full.md`.

Replicated shard (Raft, 3 local processes, [DESIGN.md section 9](DESIGN.md#9-replicated-sequencer-as-built)):

```bash
cd sdk/python && uv run chaos --build ../../build --kills 20 --out ../../bench/results/chaos.json
```

The chaos harness starts 3 replicas of one shard, keeps a client submitting
through the SDK (which follows leader hints), SIGKILLs the leader repeatedly,
restarts it each time, and then checks the logs. The block below is generated
from the latest committed chaos JSON by `uv run readme-check --update`:

<!-- chaos:start -->
Run `chaos-20261204T153020Z.json`: 3 replicas, 1000 leader kills, tick 5 ms (elections after 50 to 100 ms of silence), fsync off, load average 7.0 before and 6.3 after.

| metric | value |
|---|---:|
| client-observed failover, SIGKILL to next accepted order: median / p90 / max over 1000 kills | 95.6 / 135.7 / 268.9 ms |
| orders acknowledged to the client | 4,068,021 |
| acknowledged orders missing from the final log | 0 |
| orders accepted twice | 0 |
| retried orders rejected as duplicates (retry after a deadline) | 271 |
| replicas with byte-identical input and event logs | all |
| logs reproduced by `replay` | yes |
| elections between kills (restarted replicas) | 0 |
| extra elections inside a failover (kills affected) | 20 (19) |
| failovers under 100 ms | 567 of 1,000 |
| failovers over 150 ms / over 200 ms | 26 / 4 |
| kills with no failover within 10 s | 0 |
| restarted replica back to the leader's commit index: median / p90 / max (first kill, last kill) | 425.3 / 576.4 / 2392.9 ms (325.0, 272.5) |
| follower catch-up after the last kill | 0.024 s |

Terms went from 1 to 1021 over 1000 kills: 0 elections between kills and 20 extra elections inside 19 failovers.
<!-- chaos:end -->

The roadmap asks for failover under 100 ms across 1,000 induced failures. That
target is not met. The run above is the 1,000-failure run: the median is 95.6 ms,
but the p90 is 135.7 ms and the maximum 268.9 ms, and the table counts the kills
under 100 ms and over 150 and 200 ms. The randomised election timeout plus the
client's retry set the tail, and 20 extra elections after split votes made some
failovers longer (the table gives how many kills they hit). The run has the
host-loop fix (a follower descheduled past its election timeout no longer grants
a pre-vote; a late leader still heartbeats on time) and fsync off. Two 50-kill
runs with fsync on, on the commit that fix landed in (`49730c9`), had medians of
90.8 ms (`bench/results/chaos-20261204T145025Z-fsync.json`: maximum 152.8 ms, 26
of 50 under 100 ms) and 103.3 ms
(`bench/results/chaos-20261204T150204Z-fsync.json`: maximum 139.6 ms, 24 of 50
under 100 ms), with no extra elections in either. The 1,000-kill run was gated
before it started, but it started with 7.0 GB (6.5 GiB) of swap in use, probably left over from the aborted run below,
and iCloud sync (`cloudd`) reached 77% CPU right after the gate passed; the JSON
records both.

### Failover tail

Three changes shortened the tail on GitHub's runners, each predicted before it
ran (`bench/predictions/2026-12-06-failover-tail.md`; DESIGN.md, "Failover
tail"). Every row is 3 runs of 1,000 leader kills with fsync off, one run per
4-core runner, ranges over the three runs. The commits are the runs' heads on
measurement branches; their Raft and retry code is this repository's at each
step:

| code | failover median (ms) | max (ms) | under 100 ms, of each 1,000 | extra elections during a failover, of each 1,000 |
|---|---|---|---|---|
| before, `0e0aaa3` | 96.6 to 97.7 | 219.7 to 474.9 | 678 to 702 | 11 to 26 |
| SDK retry without the ladder, `fe81f94` | 70.4 to 72.1 | 194.0 to 271.7 | 942 to 953 | 8 to 23 |
| plus pre-vote yield and an 85 ms maximum, `45c320a` | 65.8 to 67.0 | 95.2 to 145.9 | 998 to 1,000 | none |
| plus election tracing, `48ec449` | 65.5 to 65.9 | 101.7 to 322.6 | 997 to 999 | 0 to 2 |

No run lost an acknowledged order or accepted one twice. The last row's runs
record, per kill, what each surviving replica did (`kill_detail`). In the 2,986 kills
where neither survivor's loop ran late, every failover was under 100 ms (the
slowest 96.6 ms). The 5 kills in which a survivor's loop fell 6 or more ticks
(30 ms) behind were all over 100 ms, up to 322.6 ms; the sixth slow one, at
100.2 ms, had a pre-vote refused because the other survivor still counted the old
leader alive. The stalls are most likely the runner's: three replicas, the
client and the checker share 4 cores. After a stall the adaptive timeout
stretches the election timeout on purpose, so that a follower that was
descheduled does not depose a live leader; removing it would trade this tail
for false elections.

The rows above have fsync off. With fsync on the Raft loop (`--raft-fsync`,
each log on the runner's disk), 3 more runs of 1,000 kills on the last row's
Raft code (`e40da1f`) put all 3,000 failovers under 100 ms: medians 64.9 to
67.4 ms, maxima 95.9 to 97.5 ms, no extra election, no order lost or accepted
twice (`bench/results/soaks-kills1000-48072445941.json`). The prediction for
them guessed that more than 6 of the 3,000 would exceed 100 ms
(`bench/predictions/2026-12-08-fsync-off-loop.md`); none did. No survivor's
loop fell 6 ticks behind in any of these kills, where the last row's runs
had 5 such kills, its 5 slowest. So the two sets differ in how often the
runners stalled, and these runs give no sign that fsync lengthens a failover.
They ran on three runners whose fsync times were not measured (the kills job
has no disk probe), so they say nothing about a slow disk.

**Every failover under 100 ms, pre-registered on the current code: not met.** Three
more runs of 1,000 kills with fsync on, at `bfb5d50` on 2026-12-21, on three runners of
three CPU models (`bench/predictions/2026-12-21-failover.md`, scored in
`bench/results/failover-row-score-50874261080.json`), put 2,526 of 3,000 failovers
under 100 ms: 842 in the first run, 822 in the second and 862 in the third, medians 79.7 to 82.5 ms, maxima 172.4 to
448.5 ms. No acknowledged order of 3,534,247 was lost, accepted twice or reordered,
and every run's logs matched across replicas and replayed. The latest fsync-off
figure, for comparison, is still 2,994 of 3,000 (2026-12-07, `48ec449`, the last row
of the table above). The slow kills are slow in the election, not the client
(`bench/results/failover-prevote-50874261080.json`): 469 of the 474 over 100 ms had a
survivor start a second pre-vote round, which waits out another election timeout,
and 1,380 of the 3,000 kills took one, where the 12-08 fsync-on runs had 215 of 3,000
and the 12-07 fsync-off runs 206. That points at a change between `e40da1f` and
`bfb5d50` (pipelined replication and Raft over TCP landed in between) or at the
runners, not at fsync; which one is not established. The cause, found since, is in the
next paragraph.

**The cause and the rerun: the election regression is gone, the row is still not met.**
The Raft TCP sender (Raft over TCP is the default since 2026-12-16) never reads its
connection to a peer and never sends a frame twice. After a peer is killed and restarted,
the sender's next write still succeeds into the connection the peer's kernel had closed,
and is lost; followers write to each other only in elections, so the first pre-vote after
a restart was often lost and the election waited out a second timeout. It now checks the
connection before a send and sends a failed batch once more on a new one (`raft_tcp.h`,
`bench/predictions/2026-12-21-failover-stale-tcp.md`). This was latency, not safety: Raft
tolerates lost messages, and no run lost an acknowledged order. The pre-registered rerun,
three runs of 1,000 kills with fsync on and v1 Raft files at `3d87352` on 2026-12-22 (three runners, two CPU
models; `bench/results/failover-row-score-50984031518.json`), put 2,986 of 3,000 failovers
under 100 ms: 998, 991 and 997, medians 65.8 to 68.3 ms. No acknowledged order of
3,503,372 was lost, accepted twice or reordered, and every run's logs matched and
replayed. 213 of the 3,000 kills took a second pre-vote round
(`bench/results/failover-prevote-50984031518.json`), against 1,380 in the run before the
fix (the two runs drew five CPU models across six runners). The row misses on another
tail, the one the prediction named: 12 of the 14 kills over 100 ms had a surviving
replica's loop fall behind, which with fsync on the Raft loop delays its ticks. This run
drew no AMD EPYC 9V74, where such stalls were far more common in the exploration, so it
may be the better side of the runner draw. The worst
was 1,065.6 ms, early in a run, with the two survivors 51 and 108 ticks behind. The other
2 (104.5 and 105.2 ms, both on the Xeon) had no stall and one pre-vote round: an election
timeout near its top plus the client's next call, a tail the prediction did not name.

The pre-registered A/B of 2026-12-24 (`85233c1`, v2 Raft files, fsync on the Raft loop
against `--raft-fsync-async`; [outcome](bench/predictions/2026-12-24-failover-fsync-loop-ab.md#outcome-2026-12-24-run-51657856929-at-85233c1)) put 3,000 of 3,000
sync failovers and 2,999 of 3,000 async ones under 100 ms. Its three runners (two AWS
Xeon 6975P-C, one Azure EPYC 7763) had no MSFT NVMe Accelerator disk, and its fsync probe
saw 2, 0 and 7 syncs of 20 ms or more in 66 to 68 minutes of probing each. In the Raft files A/B
(predicted 2026-12-23, run 2026-12-24) all 13 slow kills were on one of its three runners,
an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that disk, had none in
200 kills each, and none of the three had the probe.
By inference, this run did not draw a runner like the one behind those 13 slow kills, so it
is no test of moving fsync off the loop.

**Shared-disk floor, pre-registered (2026-12-25, `8ca9afd`): F held; the row is still not met in
all three arms.** The prediction ([text and outcome](bench/predictions/2026-12-25-failover-shared-disk-floor.md#outcome-2026-12-25-three-scored-dispatches-at-8ca9afd))
derives from each runner's own disk probe a floor of slow kills that moving fsync off the Raft
loop cannot remove when three replicas share one disk, and it scores only runners whose probe
sees stalls under load. Three scored dispatches drew nine runners of four CPU models. Three were
informative: two Xeon 6973P-C with the MSFT NVMe Accelerator disk and one Xeon Platinum 8573C
(Virtual Disk), with 66, 68 and 61 syncs of 20 ms or more in the gate's 135 s, where the other
six saw 0. F, the floor (async arm, pooled): held, 8 slow kills against μ_lo / 1.5 of 5.77. The
README row is still NOT MET in all three arms: sync 1, async 8 and short 6 slow kills of 100 ms
or more among 3,055, 3,058 and 3,054 scored kills, with 28.0, 0.0 and 16.0 spurious elections
an hour in 15 kill-free minutes per arm. Sync against async: no difference shown. Async against
the short tick (`--raft-tick-ms 2`): no difference shown. The short tick's spurious elections:
not shown unusable. Not scored: async had 8 slow kills against sync's 1, and no cause is
claimed. Each informative runner's async μ_lo was 2.64 to 3.08, against the prediction's
working figure of about 55 for an Accelerator-like runner, a gap unexplained by any recorded
field.

Two earlier 1,000-kill attempts did not finish, and both used an order flow with
a harness bug: it took both the symbol and the side from the same counter, so one
symbol only ever got buys and the other only sells, nothing crossed, and every
order rested. The first (`bench/results/aborted-chaos-20261204T022430Z.json`) ran
before the server took snapshots and was stopped by hand about a third of the way
in with the machine close to swapping; the growing Raft log and the growing book
both drove that, and its JSON names only the log. The second
(`bench/results/aborted-chaos-20261204T151603Z.json`) had snapshots and stopped
itself at kill 221 when no leader was elected in time: the resting book had
grown to millions of orders per replica, the highest recorded resident memory sample was 2.3 to 3.2 GB (2.1 to 3.0 GiB)
per replica, swap 8.2 GB (7.6 GiB) and the 1-minute load 47. Snapshots bound the
Raft log, not state the workload keeps adding. The passing run uses a corrected
flow (the `flow` field in its JSON): orders on both sides of both symbols at
nearby prices, each cancelled 64 acknowledgements later, so the book stays
bounded.

On that flow, after 8,136,531 applied messages, the highest resident memory per replica
in the samples taken at kills was 70.3, 71.6 and 70.5 MiB, and the live log segment on disk ended at 6.9 to
54.9 MB per replica. By default the server drops a log segment once a snapshot
replaces it. Chaos runs pass `--keep-history` so the checker can see every
message: those older segments came to 731.5 to 815.5 MB per replica. Each
replica's history starts after the beginning of the log (the checker records
all three as partial), so no replica holds the whole log; the checker stitches
the history from all replicas' segments (15 on one replica, 13 and 9 on the
others), found no gaps, and the stitched log replays to identical events.
A CI-sized version (3 kills) runs on every push.

Chaos soaks on GitHub Actions (workflow `soaks`): leader and follower SIGKILLs,
SIGSTOP pauses, network partitions and disk stalls against 3 replicas, with the
checks above. The segments run on separate runners, so hours of fault injection
add up across runners rather than one cluster's wall time. Status:

| soak | status |
|---|---|
| `chaos48`: 48 h of faults as 10 segments of 4.8 h, on commit `c27cddb` | FAILED: segment 8 made about 2.56M client calls and 1 order was accepted twice. `c27cddb` predates the order id history (#13): a retried New whose first copy had already filled was accepted again. `History.ANewReusingAFilledCancelledIocOrReplacedAwayIdIsDuplicate` and `test_duplicate_resend.py` show current code rejects it. The segment's own order id was not recorded. Result: `bench/results/soaks-chaos48-47559915624.json` (from the job logs). |
| `soak24`: 24 h of steady load at 2,000 orders/s, on commit `94f502b` | correctness passed, memory grows: shard resident memory rose roughly linearly in every segment, from about 140 MiB to 917 to 929 MiB (largest shard) per 4.8 h segment. That is consistent with the resting book, not a leak (the resting counts come from replaying the flow through the reference book, since the engine does not report its own, and a local heap diff tracks resting orders): each pass of the looped flow sends fresh ids and never cancels what earlier passes left resting, so the book gains 0.316 resting orders per message, and each costs about 223 bytes (Linux RSS growth per message over resting orders per message; a heap diff shows one node in each of two per-order maps per resting order; the write-up's own 212 bytes took MiB as MB). The order id history stays within its bound (at most 1,519,663 of 1,572,864 entries). Write-up: `bench/results/soak24-memory-attribution-20261207.md`. Correctness, as 5 segments of 4.8 h (configured; the job printed 4.9 h): 174,000,000 orders sent and answered and 174,000,000 in the shards' input logs, 0 client errors, all 15 shard logs reproduced by replay, 1,973 to 1,983 orders/s achieved. Limit: the check compares totals, so a dropped and a duplicated order in one segment would cancel; an order logged twice is named by id only after a mismatch, and a dropped one is only counted (loadgen records how many sends were answered, not which). Result: `bench/results/soaks-soak24-47667912661.json` (from the job logs). |
| `soak1h-flatten`: 1 h of steady load at 2,000 orders/s on a bounded book, on commit `28d46de` (configured; the job printed 1.1 h, with samples to 3,600 s) | passed; memory grows about 118 times slower than in `soak24`, and a slow residual growth is not excluded. The flow now ends with a cancel for every order still resting (`gen-flow --flatten`, 793,681 messages per pass), so each of the 10 passes starts from an empty book. Largest-shard resident memory went from 139.9 MiB to 165.1 MiB, nearly all of it in the first half hour. From 1,800 s to 3,600 s the 3 shards grew by 1.0, 0.2 and 0.9 MiB: 0.60 bytes per message summed over the shards, against 70.2 for `soak24` (the result files' own per-message fields, 0.56 and 67.0, took MiB as MB). Two of the three grew by more than the largest spread between the shards at one sample in that window (0.6 MiB), so the run does not show memory flat; the 24 h run on this flow, not run yet, will settle it. 7,936,810 orders sent and answered and 7,936,810 in the shards' input logs, 0 client errors, all 3 shard logs reproduced by replay, 1,962 orders/s achieved. Result: `bench/results/soaks-soak1h-flatten-47890088050.json` (from the job logs). |
| `chaos48` again, on commit `0e0aaa3` (with the order id history and the anomaly printer) | passed: 48.02 h of faults summed over 10 parallel segments, 26,701 faults (5,320 of them leader kills); 0 acknowledged orders lost, 0 accepted twice, replica logs identical and replaying; availability 0.999809, longest outage 6.552 s. Result: `bench/results/soaks-chaos48-47665219474.json` (from the job logs). |
| `kills1000`: the 1,000-kill run, repeated on Actions, on commit `0e0aaa3` | done, fsync off: over the 3 runs, 0 acknowledged orders lost and 0 accepted twice; failover median 96.6 to 97.7 ms, maximum 219.7 to 474.9 ms, 678 to 702 of each 1,000 under 100 ms. Results: `bench/results/soaks-kills1000-47665221722.json` (summary) and its three runs `-0` to `-2`, rebuilt from the job logs. |
| `chaos-ab`: fsync on the Raft loop against fsync off it (`--raft-fsync-async`), on commit `58303b5`: 10 runners, each with 0.4 h of faults each way in one job | with fsync on the loop, 758 elections that no fault caused, on 5 of the 10 runners, and 2 down windows in 14,430; with fsync off the loop, on the same runners, 0 such elections and 0 down windows in 14,441. One runner had 701 of the 758. Its disk probe took over 50 ms for 622 fsyncs in that half and for 683 in its other half, which had no election, so the disk was as slow both times. 0 acknowledged orders lost and 0 accepted twice in the 20 halves; the two halves of a runner acknowledged at most 1.24% apart. Predicted before the run (`bench/predictions/2026-12-08-fsync-off-loop.md`, with what the prediction got wrong). Limits: light load, 71 to 98 acknowledged orders/s with fsync off the loop, so it does not cover a loaded shard: in [the etcd head-to-head](#replicated-order-entry-against-etcd-fsync-on-both-2026-12-31), with the same flag and no fault injected, the rule's leader check failed in 22 of 185 gRPC attempts over its three CPU models: 18 had an election, and in 4 one follower lost the leader and found the same one again; cause not established. One runner carries most of the effect. 14,441 windows with none down would bound availability above 99.979% at 95% if windows were independent; they are not (down windows cluster by runner), so the real bound is lower, and the windows alone do not separate the two modes: the result rests on the elections. The long soak was re-run with fsync off the loop afterwards (next row). Result: `bench/results/soaks-chaos-ab-48079182533.json`. |
| `chaos48` with fsync off the Raft loop (`--raft-fsync-async`), on commit `31e6ecb`: 10 segments of 4.8 h, run in two waves of 5 because of Actions concurrency | passed: 48.01 h of faults over the segments, 27,003 faults (5,399 of them leader kills); availability 1.0, with 0 down windows in 172,823 and a single outage (1.012 s, during a partition). Durability beside it: 0 of 16,805,802 acknowledged orders lost, 0 accepted twice, replica logs identical and replaying, so no replica holds orders in a different order. Those checks cannot see a power loss: no injected fault can lose an unsynced write, and power loss is tested only in the simulator. Elections with no fault did not stop entirely: 13 over the run, at most 5 in a segment, none costing a down window. Predicted before the run (`bench/predictions/2026-12-09-chaos48-async.md`); every prediction held. Limits: 92 to 98 acknowledged orders/s in each segment; one run, and it is 46 commits after `0e0aaa3`, so the flag is not the only change from the run above; 0 down windows in 172,823 would bound availability above 99.998% at 95% only if windows were independent, and they are not. Result: `bench/results/soaks-chaos48-48359006636.json`. |
| `chaos-tcp`: `chaos48` shortened to 2 segments of 0.5 h, with Raft over plain TCP (now the default) and fsync off the Raft loop, on commit `eb37110` | passed: 1.0 h of faults over the segments, 581 faults (105 of them leader kills, 129 partitions); availability 1.0, with 0 down windows in 3,611; 0 of 354,036 acknowledged orders lost, 0 accepted twice, replica logs identical and replaying. Each partition is now checked to cut Raft off: the cut-off replica's Info is read on an address only the soak uses, and in all 129 its commit index stayed where it was while the others' moved (0 leaks). Negative control (short partition-only runs on two runners, an EPYC 7763 and a Xeon 6975P-C, counted together): with only the gRPC port dropped, so Raft over TCP goes through, the check flagged all 29 partitions it could check, and both runs failed; the rules used before TCP became the default leaked in 0 of 78: they drop every packet the replica sends, acknowledgements included, so TCP carries at most what was already in flight. Limits: an hour of faults, not two days; both segments ran on EPYC 7763 runners. Results: `bench/results/soaks-chaos-tcp-49763333273.json` and `bench/results/partition-negctl-gha-49763250114-20261216.json`. |


### Binary order entry on a replicated shard

The load generator's RTT and response-time percentiles in this section are histogram bucket lower edges: the true value can be up to 6.25% above the printed one.

**Failover with a pipelined binary client, on 4 runners of 3 CPU models.** Each run
was 3-replica Raft: local processes, fsync off, a 5 ms tick. A client offered 5,000
calls/s (new orders and their cancels, about half each) with up to 256 in flight.
There were 1,000 induced failures on two EPYC 7763 runners, one Xeon 6975P-C and one
EPYC 9V45. Of these, 508 were isolate-then-kill (the followers paused 100 to 300 ms
first); the rest were plain leader kills. Failover median 72.5 ms, p99 115.7 ms,
max 165.2 ms; 5,157,090 acknowledged orders: 0 lost, 0 accepted twice; every run's
logs were identical across replicas and replayed.

Failover is timed from the kill to the first success of a call sent after it. It was
measured with the chaos harness's leader-following binary client
(`sdk/python/exchange_sdk/chaos_binary.py`); the SDK ships no binary client that
follows a leader. Result: `bench/results/redirect-campaign-gha-49082075045-20261213.json`.

For comparison, the SDK's gRPC client recovered in a median of 65.5 to 65.9 ms in the
Failover tail runs above: plain kills only, a lighter load, other runners. Binary
failover is not faster than gRPC's.

**The fix.** The first campaign on this setup, on 4 runners of 4 CPU models, was as safe (7 of 7 held), but
its failover p90 was 553.8 ms, and 300 of 1,000 failovers took over 300 ms. A follower
that knew no leader yet answered every request in flight with NotLeader. The client
slept 2 ms per answer, for up to 256 answers, before moving on. It now redirects once
per batch of answers (6 of 6 held). Predictions and outcomes:
`bench/predictions/2026-12-12-binary-replicated.md` and
`bench/predictions/2026-12-13-binary-client-redirect.md`. Result:
`bench/results/binrepl-campaign-gha-49056414081-20261213.json`.

**Latency, replicated, on one 4-vCPU runner (each range is from one runner).** At
25,000 orders/s with a 50 ms Raft tick, binary RTT p50 was:
- 0.56 to 0.66 ms on an EPYC 9V45;
- 1.32 to 1.38 ms on an EPYC 7763, which was CPU-starved (3.62 of 4 cores busy).

Every p99 missed the 1 ms target: 72 to 420 ms on the EPYC 7763, 93 to 336 ms on the EPYC 9V45. The leader serialized a snapshot image on its
loop every 100,000 entries, and a lagging follower installed it; that set the tail.
Replicated gRPC SubmitStream carried only 2,145 orders/s (EPYC 7763) to 8,353 (EPYC
9V45) of the 25,000 offered. So the per-order CPU ratios against gRPC (binary 0.17 to 0.18x
on the EPYC 7763, 0.36 to 0.39x on the EPYC 9V45) compare against an arm that fell behind.

**The snapshot tail, removed (each range is one runner's 6 runs).** State images now
come off the Raft loop. An image thread keeps a second copy of the state machine,
serializes it, and stores the image file itself. Replicas take their
images at different indexes, so a commit waits only on the leader's own image. Against
the old path in the same runs, at 25,000 orders/s on three 4-vCPU runners, binary RTT
p99 went:
- from 62.9 to 142.6 ms down to 1.25 to 1.44 ms on a Xeon 6975P-C;
- from 75.5 to 142.6 ms down to 1.31 to 1.51 ms on a second Xeon 6975P-C;
- from 109.0 to 209.7 ms down to 2.03 to 2.36 ms on a Xeon Platinum 8370C.

Over the three runners (each ratio is within one runner), the Raft loop's longest stop
for one image fell from 84.1 to 123.8 ms to 3.6 to 8.6 ms. The costs: p50 rose by 1.033 to 1.103 times, the replicas' CPU per order by 1.013 to
1.027 times, and each replica holds its state twice. No p99 reaches the 1 ms target
yet.

Three more runners, run after the outcome and not scored against it, show the limit.
Two more Xeon 6975P-C runners gave a p99 of 1.25 to 1.57 ms over their twelve runs
each of the new path. A Xeon Platinum 8573C
with a slow disk gave 2.3 to 369.1 ms over its twelve runs of the new path: 2.3 to
37.8 ms in the main A/B and 3.15 to 369.1 ms in the stagger A/B's staggered arm, which
is the same configuration run again (old path, its sound runs: 318.8 to 536.9 ms).
There the loop's own log rewrite still took up to 93.2 ms and its log appends up to
93.6 ms, waiting on the disk.

Review then found one fault, fixed before the merge: the image was stored before the
server's own logs were flushed, so a replica killed in between lost its input and
event history before the image (DESIGN.md 17.3; replicated state was not affected).
The same command ran again on the fixed commit, unscored, twelve runs of the new path
per runner: a Xeon 6975P-C gave 1.31 to 1.57 ms, an EPYC 7763 3.41 to 4.19 ms (old
path: 104.8 to 268.4 ms) and an EPYC 9V74 2.36 to 48.3 ms (old path, its sound runs:
209.7 to 486.5 ms). A fourth runner, an EPYC 9V45, ended early, after
four pairs: its log shows 2.1, 58.7, 92.3 and 100.7 ms on the new path beside 130.0 to
453.0 ms on the old one. So a tail of tens of milliseconds remained on some machines.
Where the step times exist it is the loop's log rewrite or its appends.

**The slow-disk tail, removed (each range is one runner's 6 runs).** That tail came
from two things the image path did to files. It synced each image, which on a slow
disk stalls the appends of every other file. And it renamed new files over the old
ones, which on ext4 is slow for the caller. A probe that runs no server showed both.
With fsync off the store now does neither: the old file is renamed aside and the new
one into the free name. Against the previous path in the same runs, at 25,000 orders/s
on three 4-vCPU runners, binary RTT p99 went:
- from 2.23 to 536.87 ms down to 1.70 to 2.49 ms on an EPYC 9V45 with a slow disk;
- from 2.23 to 167.77 ms down to 2.23 to 3.67 ms on a Xeon Platinum 8573C with a slow
  disk;
- from 1.25 to 1.51 ms to 1.18 to 1.44 ms on a Xeon 6975P-C, whose disk is fast.

The Raft loop's longest log rewrite fell from 4.84 to 418.67 ms to 1.16 to 3.65 ms on
the slow-disk EPYC 9V45, and from 6.89 to 64.88 ms to 1.41 to 7.56 ms on the slow-disk
Xeon Platinum 8573C. 21 of 23 claims held over the three runners. Both misses are one
run on the Xeon Platinum 8573C: a follower's log rewrite took 7.56 ms against a bound of 5 ms, which put that
loop's time on the image at 8.14 ms against a bound of 8 ms. The cost: with fsync off,
a machine crash can now leave an image file that fails its checksum, and that replica
refuses to start until it is restored from a peer. The rewritten log is not synced
either: after such a crash it can be short or empty, and the replica then starts from
its image without the entries the file lost.
Prediction and outcome: `bench/predictions/2026-12-14-files-without-replace.md`.
Result: `bench/results/noreplace-ab-gha-49200383330-20261214.json`. Probe:
`bench/results/disk-stall-gha-49193824789-20261214.json`. Design: DESIGN.md 17.4.

**Pipelined replication (each range is one runner's 6 runs).** After the disk work
above, an order's commit time was replication, not the log. Each follower got one unary
call at a time, and the leader copied every unanswered entry again for each order.
Now each follower gets one stream, which the leader writes without waiting for
answers, and each entry is copied and sent once per follower. Against the previous path
in the same runs, at 25,000 orders/s on 4-vCPU runners, binary RTT p99 went:
- from 1.245 to 1.573 ms down to 0.254 to 0.279 ms on a Xeon 6975P-C, and down to 0.262
  to 0.328 ms on three more Xeon 6975P-C runners;
- from 2.49 to 7.078 ms down to 0.655 to 2.228 ms on an EPYC 9V45;
- from 2.621 to 3.67 ms down to 0.754 to 1.016 ms on a Xeon Platinum 8370C.

Each ratio here is a median within one runner, over its pairs that ran the same arm
first; the ranges are over the six runners, of three CPU models. The leader's mean commit time fell to 0.200 to 0.307 of the previous
path's, and the replicas' CPU per order to 0.588 to 0.826: the copies and repeated
sends had cost CPU on machines that three replicas and the client share. All 9 claims
held on each runner. The prediction also named a Xeon Platinum 8573C, the runner the
last change missed on; none of the eight runners that ran the A/B (six scored,
one lost, one single-pair smoke run) was one, so that case is open.
At 50,000 orders/s the new path kept 99.2% of the offered rate in every run, with an
RTT p99 of 0.688 to 2.753 ms, where the previous path fell to as little as 32.0% of
it. The cost: a message lost with a broken stream is noticed from the rejection of the
next one rather than from a failed call, and the consensus path has a second mode
(`--raft-stop-and-wait` keeps the first). Prediction and outcome:
`bench/predictions/2026-12-14-pipelined-appends.md`. Result:
`bench/results/pipeline-ab-gha-49334040036-20261214.json`. Design: DESIGN.md 17.5.

**Raft over plain TCP (each range spans every run of that CPU model).** A per-order
trace and a perf profile of the path above showed the gRPC transport between replicas
taking about half the machine's CPU per order. With `--raft-tcp` the replicas send each
other length-prefixed protobuf frames, one TCP connection per peer. This is now the
default (`--raft-transport grpc` keeps the stream), after capping the frame length and
adding keepalive, a send timeout and a bounded name lookup (see the design notes below).
Upgrading a running group from an older build needs `--raft-transport grpc` on the new
replicas until all of them run it: older builds have no TCP listener. Against the gRPC
stream in the same runs, at 25,000 orders/s on 4-vCPU runners, binary RTT p99 went:
- from 0.254 to 0.311 ms down to 0.172 to 0.197 ms on six Xeon 6975P-C runners;
- from 0.376 to 1.015 ms down to 0.230 to 0.279 ms on two Xeon Platinum 8573C runners;
- from 0.655 to 0.852 ms down to 0.263 to 0.312 ms on two EPYC 9V74 runners;
- from 1.310 to 1.572 ms down to 0.689 to 0.852 ms on an EPYC 7763;
- from 0.720 to 1.114 ms to 0.328 to 1.049 ms on an EPYC 9V45.

So the 0.5 ms p99 target now holds in every run on three of the five CPU models, and
not on the EPYC 7763 or the 9V45. Across all twelve runners, of five CPU models, the
replicas' CPU per order fell to 0.558 to 0.736 of the stream's, and RTT p50 to 0.474 to
0.704, in both run orders. The EPYC 9V45 is the miss: in its pairs that ran the TCP
arm first, the p99 ratio was 1.00, with the machine only 1.665 to 1.937 cores busy. Its
tail is not CPU queueing. A measurement-only study (DESIGN.md 17.8) ruled out steal
time (none counted) and hypervisor pauses (on the 9V45, the longest gap a pinned probe
thread saw without a context switch was 157.9 µs). The tail sits in a few 100 ms
intervals. With images on, the largest part of the slowest orders' time is waiting for
the leader's Raft loop to propose them; with images off, it is a follower's loop
waking. Turning images off did not lower p99: the window p99 ran 260.7 to 636.9 µs
with images off and 208.6 to 968.7 µs with them on, on the same runners. On three
other CPU models (no 9V45 was drawn), moving the replicas' logs to tmpfs made no
consistent difference to stalls or p99 either. One cause was found: the loop's
in-memory log is a `std::vector`. With images off, every replica's loop paused 4 ms or
more two or three times a run as that vector doubled past 262,144 and 524,288
entries, and in 14 of 16 runs the slowest order of the fixed stall arrived as it
doubled past 131,072. The rest is not explained. Prediction and
outcome: `bench/predictions/2026-12-16-raft-over-tcp.md`. Result:
`bench/results/rafttcp-ab-gha-49711686121-20261216.json`. Design: DESIGN.md 17.6
(the trace and the profile) and 17.7.

It took two predictions. The first change, the image thread alone, missed: the loop
still renamed the image file and rewrote its log, and on one runner its p99 was worse
than the old path's. The second moved the file work off the loop and staggered the
images. It held 20 of 21 claims; the miss is the p50 bound of 1.10 times, at 1.103 on
one runner. In a separate A/B of the staggering alone, the staggered p99 was 0.112 to
0.292 times the unstaggered one (per runner, over the same three). Its staggered arm
is the new path run again: 1.25 to 1.51 ms on the two Xeon 6975P-C runners and 2.1 to
6.55 ms on the Xeon Platinum 8370C.
Predictions and outcomes: `bench/predictions/2026-12-13-image-off-loop.md` and
`bench/predictions/2026-12-13-image-publish-off-loop.md`. Result:
`bench/results/snapoff2-ab-gha-49147481590-20261213.json`. Design: DESIGN.md 17.3.
Result: `bench/results/binrepl-ab-gha-49056379841-20261213.json`.

Kubernetes on kind: see [k8s/README.md](k8s/README.md).

## Limits

The replay benchmark's, the load generator's and md_fanout's latency percentiles are histogram bucket lower edges: the true value can be up to 6.25% above the printed one. A section that prints a bucket's edge, or says a percentile is exact, says so where it does.

- Fill estimators: one day of one venue (Nasdaq BX, 2019-12-30) and one run. 15 of the
  50 stocks have under 10 truth fills and 5 have none. QV's interval reaches 0: no
  estimator's error is stated in units of QV. BX's mid, not the NBBO; a 60 s markout is
  noisy.
- Fill estimators, Nasdaq follow-up: one day of one venue (Nasdaq's main exchange,
  2019-12-30, a holiday-week Monday) and one scored run. QV's interval lies below 0: no
  estimator's error is stated in units of QV. Nasdaq's own mid, not the NBBO; a 60 s
  markout is noisy.
- Fill estimators, held out: five days Nasdaq chose to publish (March 2019 to January 2020),
  one scored job, not held net of Nasdaq's base add credit. The stock group and the net
  measure were chosen after two seen days, and these five are now seen too. One base credit
  per listing market, no volume tier; Nasdaq's own mid, not the NBBO.
- Replicated order entry against etcd: one series of 6 jobs on 3 CPU models, 4 of them
  on one model; everything on one 4-vCPU GitHub-hosted VM, one shared virtual disk
  mounted `nobarrier,data=writeback` and loopback, so durability against power loss is
  not shown. The one job to reach 1.5x through gRPC was on a different cloud platform
  from the other five as well as a different CPU model. Neither side held its rate for
  60 s. The rule's leader check failed in 22 of our 185 gRPC attempts and in none of
  etcd's 198: 18 had an election, and in 4 one follower lost the leader and found the
  same one again; no cause is established. The binary order entry figure is through a
  different client protocol from etcd's gRPC.
- Tick to trade: loopback UDP on a shared GitHub-hosted VM, no NIC and no kernel
  bypass; one scored run on one CPU model. The p99 figures cover the scheduled-rate
  load (one packet every 20 µs) plus stalls up to 1 ms, not longer bursts, and the
  re-timing cap bounds packets and messages, not orders. The toy strategy watches one
  stock. The ring arm's tail cause is not established.
- The order flow is synthetic (Poisson arrivals, random-walk mid, shadow-book
  cancels). Real L3 flow (LOBSTER sample or a crypto capture) is the next input
  and will have burstier arrivals and deeper books.
- One matching thread per shard behind a mutex, not the planned lock-free ring;
  gRPC handler threads serialize on it. Measured in process (Handoff: ring vs
  mutex, above), the ring beats the mutex only where several producers contend
  for the engine, at loads far beyond what gRPC feeds one shard; at 100,000
  orders/s the mutex's response p99 stays
  in single-digit microseconds with up to 8 producers. The ring waits until the
  gRPC layer stops dominating end-to-end latency.
- Replication, market data (UDP, gRPC stream, websocket gateway), FIX, drop
  copy and pre-trade risk limits exist (see the sections above); the server snapshots its book and drops replaced log segments, risk limits are per process
  rather than per account over the wire, and a non-replicated pod restart starts
  with an empty book.
- Raft runs with fsync off unless `--raft-fsync`. With it off, a replica's log
  reaches the OS page cache but not the disk before the replica acknowledges, so
  a machine crash or power loss (not a process kill: the page cache survives
  that) can lose entries it acknowledged, and on restart it can still vote. A
  committed entry can then be lost. The state image is not synced either with fsync
  off, so after a machine crash a replica can find an image that fails its checksum;
  it then refuses to start and has to be restored from a peer. The 1,000-kill runs (the one in this README
  and the `kills1000` runs on Actions) had fsync off; the 50-kill runs had it on. The `chaos48`
  fault-injection soak (10 segments of 4.8 h on separate 3-replica runners,
  not one 48-hour cluster) ran with fsync on the loop until the run on `31e6ecb`;
  its runs are in the soak table above. Its first run, on an older commit
  before the order id history, found 1 duplicate accept in segment 8 over
  48 hours of summed load. The run did not record that order's id, so the
  cause is inferred from the code history, not observed: most likely a
  retried order whose first copy had already filled, which current code
  rejects (`test_duplicate_resend.py`). The run on `0e0aaa3`, with the order
  id history, passed: 0 acknowledged orders lost and 0 accepted twice over
  48.02 hours of faults. Its availability was 0.999809, short of four nines:
  two of its ten runners elected new leaders thousands of times with no fault
  (`bench/results/chaos48-election-churn-47665219474.json`). An A/B on 10
  runners reproduced such elections, most of them (701 of 758) on a runner
  with a slow disk, and none happened with `--raft-fsync-async`, which takes the
  leader's fsync off the Raft loop (soak table), at 71 to 98 acknowledged orders/s. That does
  not carry to a loaded shard: in [the etcd head-to-head](#replicated-order-entry-against-etcd-fsync-on-both-2026-12-31), with the
  same flag and no fault injected, the rule's leader check failed in 22 of 185 gRPC
  attempts over its three CPU models: 18 had an election, and in 4 one follower lost the
  leader and found the same one again; cause not established. The long soak repeated with
  that flag had 0 down windows in 172,823 and 13 elections with no fault.
- Raft's files have a v2 format, the default since #173, after the pre-registered NVMe
  A/B scored v2 a net win (the table at the top; DESIGN.md, "Raft files, v2").
  `--raft-files v1` still runs the v1 files, and a v1 server refuses a directory with v2
  files, with the same exit code as below. In v2, `raft.meta` is two
  checksummed slots overwritten in place, `raft.log` a checksummed header and then
  records in a file kept preallocated with written zeros, so an append is a write and
  an fdatasync that leave the file size alone. A background thread writes most of
  those zeros: a log rewrite fills a spare file of zeros that thread made, so the
  loop pays for the data, one fdatasync, the rename and a directory fsync. The loop
  still writes zeros on a rewrite with no spare ready, one whose data outgrows the
  spare, an append that does not fit, and at load. An append that meets
  the thread growing the live file waits for one small chunk (an extension stall,
  counted in Info and in the slow-pass line). A rewrite with `--raft-fsync` cost the
  loop more than v1's until the replaced file's close moved to the background thread;
  DESIGN.md has the split and the times against v1, and a diagnostic in which v2's
  append syncs were slower than v1's; the scored A/B on NVMe runners found them faster.
  A replica started on v2 (the default, or `--raft-files v2`) converts v1 files on its
  first start and logs that, so an upgraded v1 data dir keeps its state; nothing
  converts back. A build from before v2 refuses a
  v2 `raft.log` with its own message ("raft.log fails its checksum after ... and more
  records follow; refusing to start") and exit code 3: going back means restoring
  each replica from a peer (delete its log dir). Whether this removes the ext4 journal
  commits behind the survivor loop stalls has not been measured yet; on macOS
  fdatasync is fsync.
- The default switch to v2 rests on 3 scored runners, two of them AMD EPYC 9V74. The
  one scored runner that was not an AMD EPYC 9V74, an Intel Xeon Platinum 8573C, gained
  less: 1.25 and 1.21 times v1's orders in the rewrite phase, and its v2-first
  rewrite-phase count of append-dominated slow passes (19 against v1's 10) would fail
  the count rule alone (limit 15). These figures are descriptions (`by_cpu` in the score),
  not verdicts. One runner is that runner's figures, not a finding about its CPU model, and
  nothing was scored per CPU.
- Failover is not under 100 ms every time. The code of 2026-12-22 (`3d87352`, fsync on, v1 Raft files,
  three runners, two CPU models) put 2,986 of 3,000 kills under 100 ms; 12 of
  the 14 over it had a surviving replica's loop fall behind with fsync on the Raft loop
  (see Failover tail). That run drew no AMD EPYC 9V74, where these stalls were most
  common, so a run that did would likely do worse. With v2 Raft files (`85233c1`,
  2026-12-24) a run on three other runners (two AWS Xeon 6975P-C, one Azure EPYC 7763),
  none with the MSFT NVMe Accelerator disk, put 3,000 of
  3,000 under 100 ms, while the same server, store and fsync flags had 13 of 600 kills of
  100 ms or more on 2026-12-24 in the Raft files A/B (predicted 2026-12-23), all on one of
  its three runners, an EPYC 9V74; a second EPYC 9V74 and a Xeon 8573C, all three with that
  disk, had none in 200 kills each. That A/B used jittered kill gaps and 50-kill groups
  where this run had fixed gaps and 500-kill groups (see the headline row). On 2026-12-07, with fsync off, an earlier commit (`48ec449`) put
  2,994 of 3,000 under 100 ms. Fsync off the loop (`--raft-fsync-async`) is a separate
  experiment, not run for this row. A pre-registered run on three stalling runners (2026-12-25) did not meet
  the row in any arm, fsync off the loop included (see Failover tail).
- The extra pre-vote rounds of 2026-12-21 had a cause in the code, now fixed: the Raft
  TCP sender lost the first message after a peer restarted, which cost an election a
  whole timeout. That was latency, not safety: Raft tolerates the loss, and no
  acknowledged order was lost. In the pre-registered rerun 213 of 3,000 kills took a
  second pre-vote round, against 1,380 before the fix (the two runs drew five CPU
  models across six runners). The gRPC transport may lose messages the same way, more
  mildly (two short exploratory runs suggest it, nothing more); the fix does
  not cover it.
- Each resting order now costs 76.0 bytes of shard memory, down from 208.8 (63%
  less). The server's per-order ownership map and the market-data builder's
  per-order map copied fields the book already holds; both now read the book's
  per-event owner data instead (DESIGN.md, "Per-order copies folded into the
  book"). Memory is the slope of resident memory over resting orders, up to
  953,088 of them, on one Actions runner (`AMD EPYC 9V45`), base against change
  in 6 repeats each, in random and balanced order. The same change took the
  in-process path (risk, matching and the market-data builder, `replay --md` at
  322,142 resting) from 4.60M to 8.15M msgs/s, with identical events and feed
  updates. End-to-end RTT p99 did not move, but that guard reached under a fifth
  of its offered rate on that runner, so it says nothing at the README's rate.
  Snapshot images changed format with it: old images are converted after a
  check against the books or refused, never misread. Prediction and outcome:
  `bench/predictions/2026-12-10-own-live-fold.md`; result:
  `bench/results/fold-ab-gha-48586851049-20261210.json`.
- The market-data fan-out keeps one log for every gRPC subscriber (`MdLog`), so
  a subscriber's drop window (`--md-queue-max` entries) counts every symbol's
  updates: a slow subscriber of one quiet symbol is dropped by traffic on symbols
  it did not ask for, and its stream wakes on every append. Before the change
  only a subscriber of every symbol behaved that way. Every message with updates
  also copies them into the log and wakes the stream threads under the engine
  lock, even with no subscriber; that cost is not measured on its own (the rows
  with one subscriber above are the nearest evidence).
- Duplicate protection covers retries that arrive within the retry window (6 s,
  sized for 2,000 New/s per symbol). A New re-sent later than that, or after a
  flood beyond the declared rate, can be accepted as a new order.
- Pacing is probabilistic admission, so an advertiser whose daily budget is
  worth only a handful of impressions cannot be paced to 1%; bid shading is not
  implemented.
- macOS has no core isolation; the per-message maximum is scheduler
  preemption, and all numbers carry the load average at the time of the run.
- `steady_clock` on Apple Silicon ticks every 41 ns (24 MHz), so the in-process
  p50 of 42 ns is one clock tick and cannot be resolved below it.

## History: the first targets

Quarter 1 (Dec 2026 to Feb 2027) targets, on one Apple M4 shard:

| Metric | Target |
|---|---|
| In-process throughput | 1M orders/s |
| In-process latency | median < 1 µs, p99 < 10 µs |
| gRPC end to end, 3 shards | p99 < 1 ms at 50k orders/s per shard |
| Replay | byte-identical trade log |
| 24-hour soak | zero dropped or duplicated orders |
| Pod kill | recovers under 5 s |

The plan the project started from, kept for the record: the measured numbers
are in [Results](#results).


## License

MIT.
