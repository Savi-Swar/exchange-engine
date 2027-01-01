# exchange-engine: design

Status: v0.2, 2026-12-03. Sections 1 to 6 are the original plan (2026-12-02);
sections 7 onward describe what is built.

## 1. Problem

Build a matching engine and an ad-auction service that behave like production
venues: deterministic, replayable, measured, and deployable as a sharded cloud
service. The quarter-1 question is narrow: **how fast and how correct can a
single-shard C++20 limit order book be, and what does it cost to put gRPC and
Kubernetes in front of it?**

The numbers that matter are the ones a reader can reproduce. Every result in
the README names the machine, the input file, the reference it is compared
against, and the noise floor from repeated runs.

## 2. Architecture

```
                 +-------------------+        +-------------------+
 load generator  |  gateway (gRPC)   |  --->  |  shard 0 (AAPL..) |  --> trade log
 (Python/C++) -> |  routes by symbol |  --->  |  shard 1 (MSFT..) |  --> trade log
                 |  hash(symbol)%N   |  --->  |  shard 2 (...)    |  --> trade log
                 +-------------------+        +-------------------+
                       (optional; clients may also hit shards directly)
```

### 2.1 Matching core (`libexchange`, C++20, no exceptions on the hot path)

- One `OrderBook` per symbol. Price-time priority (FIFO within a price level).
- Price levels: a sorted container keyed by integer price ticks. Two
  implementations are planned and benchmarked against each other:
  1. `std::map<Price, Level>` baseline (simple, O(log n) per level lookup).
  2. A dense array of levels indexed by price offset from a reference price,
     with a bitmap for best-bid/ask discovery (O(1) in the common case).
  The README reports both; the second is the one that targets 1M orders/s.
- Orders live in a pool indexed by `OrderId`; a level holds an intrusive
  doubly-linked list of resting orders so cancel is O(1) after the id lookup.
- The id lookup is `IdMap`: open addressing, linear probing, backward-shift
  deletion, doubled when an insert would pass half full, never shrunk. Since
  2026-12-30 it starts at 1,024 orders per book (`BookConfig::initial_ids`, 2,048
  slots, 32 KiB) while the pool keeps its 65,536-order reserve
  (`initial_orders`). The value is the attribution's A7 arm's, not tuned. A
  shallow book (the BX day's 24 stocks hold at most 1,277 live orders between
  them) probes a small table; a deep book doubles up to the size it had before and gains
  nothing. The map has no iteration, so its size reaches no event, image or log.
  `exchange_server --initial-orders N` sets both sizes.
- Quantities and prices are `int64_t` ticks. No floating point anywhere in the
  matching path.
- The core is single-threaded per shard. Concurrency is at the shard level
  (one book set per thread or process), never inside a book.

### 2.2 Auction core (`libauction`)

- Second-price (Vickrey) auction per request: highest bid wins, pays
  max(second-highest bid, reserve). No winner if the highest bid is below the
  reserve.
- Budget pacing: each advertiser has a daily budget and a pacing multiplier in
  [0, 1]. A bid is admitted with probability equal to the multiplier; the
  multiplier is recomputed every pacing interval so the remaining budget is
  spent evenly over the remaining auctions of the day (section 10). Bids are
  capped at the remaining budget, so spend never exceeds it, and are deducted
  at the clearing price.
- Same determinism rule as the book: given an input file of auction requests
  and bids and a fixed RNG seed, the output log is byte-identical.
- The core ships with its tests; the auction *service* (OpenRTB-style
  requests over gRPC) is built on top of it, section 11.

### 2.3 gRPC front end (`exchange_server`)

- Proto: `SubmitOrder`, `CancelOrder`, `ReplaceOrder`, unary; plus a
  client-streaming `SubmitStream` for the load generator (one stream, many
  orders, acks returned on a server stream). Unary is the end-to-end latency
  measurement; the stream is the throughput measurement.
- One process per shard. The process owns the books for its symbols
  (`symbol % shards == shard`) and matching is single-threaded.
  **As built in December:** gRPC handler threads serialize on one mutex around
  the engine; the admitted input sequence and the event log are appended to
  files, and `replay input.bin` must reproduce `events.bin` byte for byte (the
  e2e runner checks this after every run). That holds under the shard layout
  and id history N the log was written with: the server records them in
  `<log-dir>/shard.meta` and `replay` reads them from there (section 4). The planned single-producer rings
  between completion-queue threads and a dedicated matching thread were measured
  against the mutex in process on 2026-12-08 (`src/exchange/handoff.h`,
  `handoff_bench`; README "Handoff: ring vs mutex",
  `bench/results/handoff-20261208T173550Z-48118228291.json`, one 4-vCPU Actions
  runner). With one producer the mutex is faster (2.89 against 0.84 million
  orders/s); the ring wins only where several producers contend for the engine,
  at loads gRPC does not deliver (closed loop: 1.89 against 1.21 million orders/s
  at 8 producers, spin then yield; 1,000,000 orders/s with 2 producers: response
  p99 11.3 against 16.4 µs); at 100,000 orders/s the mutex's response p99 is 4.9 to 6.4 µs with 1
  to 8 producers, against a gRPC p99 of 442 µs. The mutex is not the latency
  floor, so the ring stays out of the server until the front end can deliver
  orders fast enough to saturate it.
- A small gateway process routes by `hash(symbol) % shards`. In quarter 1 the
  load generator can also address shards directly, which is what the
  per-shard numbers use.

### 2.4 Sharding and deployment

- Shard = a set of symbols, statically assigned by a config map. No cross-shard
  orders exist (one symbol lives on one shard), so there is no cross-shard
  coordination in quarter 1.
- Deployment unit: a `StatefulSet` of shard pods plus a `Deployment` for the
  gateway and a `Service` per shard. Quarter 1 delivers a Dockerfile and
  manifests that run on Docker Desktop's Kubernetes or `kind`. GKE is quarter 1
  stretch, quarter 2 baseline.
- Persistence: the trade log and the sequenced input log are appended to a
  file per shard. Replication (Raft) is built on top of that log, section 9.

### 2.5 Replicated sequencer (Raft)

Started early (roadmap quarter 3) because the deterministic core makes it
cheap to test. `src/raft/` is a pure Raft state machine: no threads, clocks or
sockets. The host calls `tick()` per time unit, feeds inbound messages to
`handle()`, drains outbound messages and committed entries. All randomness
(election timeouts) comes from a seeded generator, so a simulated cluster is
fully deterministic and every failure reproduces from its seed.

Implemented: leader election, log replication with conflict truncation and a
next-index hint for fast catch-up, commit by quorum with the term-start no-op,
persistent state (term, vote, log) as a value the host stores when dirty and
restores on restart, pre-vote (thesis section 9.6), and snapshots with log
compaction (paper section 7), which the server uses with a serialized shard
state (section 9). Not yet: membership changes, leadership transfer. The gRPC
transport between shard replicas is section 9's `RaftHost`.

**Pre-vote.** A follower whose election timer fires does not bump its term. It
sends `PreVote` carrying the term it would campaign in plus its last log
position, and nothing is persisted on either side. A peer grants only if that
term is ahead of its own, the log is at least as up to date, and it has not
heard from a leader within the minimum election timeout (a leader always
refuses). With a quorum of grants the node becomes a real candidate. A refusal
carries the responder's term, which the sender adopts if it is behind. So a
node that was partitioned, or a replica that restarts and times out before its
channels connect, cannot depose a healthy leader by arriving with an inflated
term. `Config::pre_vote` (default on) switches it off; the simulator tests run
the same isolate-and-heal scenario both ways over 20 seeds: with pre-vote the
isolated node's term and the leader never change, without it the isolated
node's term climbs by more than 10 and the leader is deposed on heal.

**Snapshots.** The host calls `compact(upto, data)` with a serialized state
machine covering everything applied up to `upto`; the node drops those entries
and keeps the index and term of the last one, so the consistency check and the
election comparison still work on an empty log. A leader whose follower needs
an entry that was compacted away sends `InstallSnapshot` (the snapshot plus its
index and term, answered with an ordinary `AppendEntriesResp`). The follower
keeps any entries after the snapshot only if its log has the snapshot's last
entry with the same term, otherwise it discards the whole log; either way its
commit and applied indexes jump to the snapshot and no further, and the host
collects the snapshot with `take_snapshot()` before any further committed
entries. The kept entries are not committed by the snapshot message, even when
the leader's commit index is past them: they agree with the leader at the
snapshot's last entry only, and can be an old term's entries that reached no
one. The next `AppendEntries` checks them and moves the commit index. (Until
2026-12-08 the snapshot message committed them up to the leader's commit
index, so a restarted node could apply entries no quorum ever held; a directed
test now holds that history.) After a
restart `restore()` hands the host its own snapshot the same way and replays
only the entries after it. The simulator snapshots its toy state machine (the
applied list) and checks that a snapshot reproduces exactly what the node had
applied at those indexes. The chaos test runs its 12 seeds a second time with
every node compacting every 40 applied entries, and asserts that snapshots are
actually installed (300 over the 12 seeds). Three mutants were checked against
the tests: zeroing the snapshot term, not handing the snapshot to the host, and
keeping a follower's tail without the term check; each fails at least one test.

Testing is Jepsen-style but in-process (`tests/raft_sim.h`): a simulated
network with per-message delay and loss, partitions, crashes with
persistent-state restore. Invariants checked every tick: election safety (one
leader per term), state-machine safety (every node's applied sequence is a
prefix of the longest), leader completeness (nothing applied is ever lost;
a restarted node re-applies identical entries). Scenarios: leader crash,
minority-partitioned leader whose uncommitted entries are overwritten, 20%
message loss, and a 12-seed random chaos run (crashes, restarts, partitions,
loss) that must converge afterwards. In the exchange, the Raft log is the
sequenced input log already written by each shard: every replica applies the
same `Message` sequence to the same engine and produces the same event log,
which the replay tool already verifies.

## 3. Data model

### 3.1 Types

| Type | Representation | Notes |
|---|---|---|
| `Price` | `int64_t` ticks | tick size is per-symbol config; 0 means "market" |
| `Qty` | `int64_t` | lots |
| `OrderId` | `uint64_t` | client-assigned, unique per symbol, 0 reserved; the engine rejects duplicates (from PR 1, any id it remembers, not only resting ones: section 14). This keeps the input file self-contained (a cancel names the id its client chose) and matches FIX ClOrdID / LOBSTER order ids. |
| `SymbolId` | `uint32_t` | dense index into the shard's book table |
| `Side` | `enum : uint8_t { Buy, Sell }` | |
| `TimeInForce` | `enum : uint8_t { GTC, IOC }` | FOK is quarter 2 |
| `SeqNo` | `uint64_t` | position in the shard's input sequence |

### 3.2 Order types (inbound messages)

| Message | Fields | Semantics |
|---|---|---|
| `NewOrder` (limit) | symbol, side, price, qty, tif, client_id | Match against the opposite side at prices at or better than `price`; rest the remainder if GTC, cancel the remainder if IOC. |
| `NewOrder` (market) | price = 0 | Match against the opposite side at any price until filled or the book is empty; the remainder is always cancelled (market orders never rest). |
| `Cancel` | order_id | Remove the resting order. Reject if unknown or already done. |
| `Replace` | order_id (new), orig_order_id, new_price, new_qty | Cancel-replace with a fresh client id (FIX ClOrdID/OrigClOrdID). If `new_qty <= filled` reject. Same price and qty decrease keeps queue position; any price change or qty increase re-enters as a new aggressive order. Either way the order continues under the new id. |

### 3.3 Events (outbound, the deterministic log)

| Event | Fields |
|---|---|
| `Accepted` | seq, order_id, client_id |
| `Rejected` | seq, client_id, reason |
| `Trade` | seq, maker_order_id, taker_order_id, price, qty, aggressor_side |
| `Cancelled` | seq, order_id, remaining_qty, reason (user, ioc, market_remainder, self_trade) |
| `Replaced` | seq, old_order_id, new_order_id |

Trades print at the **maker's** price (price improvement goes to the taker).

### 3.4 Self-trade prevention

Orders carry an `account` id. If an incoming order would match a resting order
from the same account, the resting order is cancelled (cancel-oldest policy)
and matching continues. This is the policy most venues call "cancel resting";
other policies are out of scope.

## 4. Correctness strategy: determinism and replay

The engine is a pure function from an ordered input sequence to an ordered
output sequence. That gives one test that catches most bugs:

1. **Replay equality.** `replay <input.bin>` writes `trades.bin`. Running it
   twice, or on two machines, or on two builds with different optimisation
   levels, produces byte-identical output. A shard server's log reproduces its
   `events.bin` only under the configuration it was written with: the shard,
   the shard count, the symbol count and the id history N. The server writes
   them to `shard.meta` beside the log, and `replay` takes them from there,
   refusing flags that contradict it and a bare server log with no meta. CI runs this on every push with a
   checked-in 20,000-message fixture (`fixtures/flow_20k.bin`, both level
   containers) and compares SHA-256 against a committed
   value.
2. **Differential testing.** A 200-line Python reference order book
   (`tools/exchange_tools/refbook.py`) is run on the same input; its trade log must match the
   C++ log exactly. The Python book is slow and obviously correct; the C++ book
   is fast and must agree with it. Property-based random inputs (Hypothesis)
   feed both.
3. **Invariants** checked in debug builds after every message: bid < ask when
   both sides exist; every level's total equals the sum of its orders; no
   order with zero remaining quantity rests; order id lookup and level lists
   agree.
4. **Unit tests** for each order type and edge case (section 6 of the task:
   partial fills, self-trade, empty book, price improvement, IOC with no
   liquidity, replace that loses or keeps priority, cancel of a filled order).

Rules that make determinism hold: no wall-clock reads in the matching path
(timestamps come from the input sequence), no unordered containers whose
iteration order leaks into output, no floating point, fixed RNG seed in the
auction pacer.

## 5. Benchmark methodology

### 5.1 Machine

All quarter-1 numbers are measured on: Apple M4 (4 performance + 6 efficiency
cores), 16 GB, macOS 27.2.1, Apple clang 21, `-O3 -DNDEBUG`, release build.
The benchmark pins nothing (macOS has no public affinity API); instead each
measurement is repeated and the spread is reported.

### 5.2 Input

- **First number (this turn): synthetic Poisson order flow.** A generator
  (`tools/gen_flow.py`, seeded) emits a stream for K symbols where orders
  arrive as a Poisson process. The generator runs the Python reference book as
  a shadow book, so cancels and replaces target orders that are really resting
  and passive prices sit a geometric distance behind the live touch. Mix: 22%
  cancels, 5% replaces, 2% market orders, the rest limit orders of which 8%
  price through the spread and 5% are IOC; about 11% of orders trade. This is
  flagged in the README as synthetic.
- **Real order flow (landed 2026-12-03):** the LOBSTER AMZN 2012-06-21 level-10
  sample (NASDAQ ITCH reconstruction, 269,748 messages, one trading day),
  converted by `tools/exchange_tools/lobster.py`: new limit orders map 1:1;
  partial cancels become same-price qty-down replaces (queue position kept);
  deletes become cancels; visible executions become IOC takers from the
  opposite side at the execution price, so price-time priority decides which
  resting order fills; hidden executions are skipped. The book is seeded from
  the first snapshot row. Cancels of pre-09:30 orders (2.3%) are dropped at
  conversion and 1.9% of the remaining cancels hit orders the engine already
  filled where its queue diverged from NASDAQ's; both are reported. The
  replay tool reads the same binary format as the synthetic flow, so one
  converter per source is the only per-source code. See `data/README.md`.
- **Full-day ITCH 5.0 (converter landed 2026-12-16):** every stock of one venue,
  order by order, from Nasdaq's own file. Mapping and limits are in 5.6.

### 5.3 Measurements

| Measurement | Method | Reported as |
|---|---|---|
| In-process throughput | Replay the whole file through one book in one thread, time the loop with `steady_clock`, divide. | orders/s, median of N runs, with min and max |
| In-process latency | Per message, `steady_clock` before and after `book.apply()`; store nanoseconds in an HDR-style histogram (log-linear buckets). The timer overhead is measured separately with an empty apply and subtracted from nothing, only reported. | p50, p90, p99, p99.9, max in ns |
| gRPC end to end | Load generator sends unary `SubmitOrder` at a fixed rate from a separate process on the same machine, records client-observed round trip per request into the same histogram. | p50, p99 in µs at a stated offered rate, per shard count |
| Noise floor | The in-process benchmark is run 10 times back to back with the same input, in each of 11 separate processes (`bench --invocations 11`, since 2026-12-05: on the M4 a single process of either build sometimes ran about 20% slow for all its runs); the headline is the median of the process medians and the noise floor their spread (max minus min). Every timed run records the share of its CPU time on performance cores (macOS `proc_pid_rusage`). Any improvement smaller than the noise floor is reported as "no measurable change". | spread in orders/s and in ns at p99 |

Every table in the README includes: the commit hash, the input file and its
size, the machine line above, the number of repetitions, and the noise floor.
Results are also written as JSON under `bench/results/` by the benchmark
script so the README table is generated, not typed.

### 5.4 Reference

There is no single open-source reference exchange with published numbers on
this hardware, so the in-process reference is the `std::map` baseline book in
this repo (same tests, same input), and for gRPC the reference is a gRPC echo
server on the same machine (what the transport costs with no matching at all).
Both are stated in the table.

### 5.5 The load generator's two gRPC stream clients (as built, 2026-12-17)

`loadgen --mode stream` opens one `SubmitStream` per symbol. How those streams are
driven is the client's choice, and it decides what the end-to-end figure measures.

- **`--stream-client sync`** (the default, and every stream result before
  2026-12-17): per symbol, a sender thread blocked in `Write` and a reader thread
  blocked in `Read`, each stream on its own connection. 24 symbols are 62 threads.
  On one machine with the shards that client used 5.4 to 5.6 of the M4's 10 cores
  at 150,000 orders/s, and the RTT p99 it reported (184.5 to 209.7 ms) was mostly
  its own threads waiting for a core.
- **`--stream-client callback`**: one `grpc::ClientBidiReactor` per stream.
  Pacer threads (`--stream-pacers`, default one per target) call `due(i)` at each
  order's intended time. A stream has one write in flight; an order that comes due
  meanwhile is written from `OnWriteDone`, and its send time is stamped when its
  write starts, so RTT never includes the wait in the client (response time does:
  it runs from the intended time). gRPC's own threads read the answers.
  `--stream-channels per-target` puts a target's streams on one connection.
  `--wait sleep` makes the pacers sleep until the next send instead of spinning.

Both clients send the same messages in the same order per symbol and count the
same things (`errors`, `streams_failed`, warm-up answers counted and not timed);
`tools/tests/test_loadgen_stream.py` runs each test against both, with a real
two-shard venue for delivery and order, and a Python venue for stalls, late
sends, connection counts and a stream the venue ends. loadgen's JSON records
`stream_client`, `stream_pacers` and `stream_channels` on every run.

Measured on the M4 (`bench/predictions/2026-12-17-grpc-stream-client-m4.md`): the
callback client with one connection per shard had an engine RTT p99 of 1.05 to
1.25 ms where the sync client had 184.5 to 209.7 ms in the same blocks. The
shards used more CPU per message under every callback client (25.9 to 30.4 µs
against 16.9 to 18.3 µs); that is not explained. The server handles one message
in flight per stream, so a stream's orders are still served one at a time.

### 5.6 Full-day ITCH 5.0 input (converter, 2026-12-16)

`tools/exchange_tools/itch.py` (`uv run itch`) converts a Nasdaq TotalView-ITCH
5.0 file, one day of one venue with every stock order by order, to the same
`Message` records as 5.2. It is written for the Nasdaq BX file of 2019-12-30
(`data/README.md`); the layouts are those of "Nasdaq BX TotalView-ITCH 5.0"
section 4. It reads the file as a stream (gzip or plain, a 2-byte big-endian
length before each message), keeps state for live orders of the chosen stocks
only, and writes the md5 and sha256 of the input and its counts to a stats JSON
(`--verify-sha256` or `--verify-md5` fails the run on another file). Stocks are
chosen by ticker (`--symbols`, engine symbols in the order given) or as the N
with the most add orders (`--top N`, one counting pass first, or none with a
saved count file).

| ITCH message | Record | Notes |
|---|---|---|
| `A`, `F` add order | New GTC limit, price / tick | account = 1 + reference % 1000; the MPID of `F` is not used |
| `E` order executed | New IOC from the opposite side at the resting order's price, for the executed shares | account 0; price-time priority picks the maker, which is the ITCH order while the books agree (as in 5.2) |
| `C` executed with price | the same IOC, at the resting order's price | the engine prints at the maker's price, so the message's execution price is not kept; non-printable ones are converted too, because the shares leave the book either way |
| `X` partial cancel | Replace to the remaining size at the same price, new id | the engine keeps the queue position, as Nasdaq does; qty is the engine's total (remaining + executed) |
| `D` delete | Cancel | |
| `U` replace | Replace with a new id, the new price and size | a replaced order goes to the back of the queue at Nasdaq; the engine's Replace keeps the position for a smaller size at the same price, so that one case is written as Cancel + New |
| `P`, `Q`, `B` and all administrative types | none | counted per type |

Engine ids come from one counter starting at 1 (New, Replace and taker each
take the next), because ITCH references are 64-bit and the engine's duplicate
check is free only for increasing ids; the converter keeps a map from the live
ITCH reference to the order's current engine id and drops an entry when the
order is fully executed, cancelled, deleted or replaced. Prices outside the
engine's 1 to 65,536 ticks, or off the tick, are skipped and counted, not
clamped (5.2's converter clamps); such an order is tracked without an engine id
so its later messages are counted as its own and not as unknown references.

What the conversion loses:

- **Hidden liquidity.** Non-displayed orders never appear as adds; their
  matches (`P`) are skipped, so the engine trades less than the venue did.
- **Crosses.** `Q` is skipped. Shares a resting order gives up in a cross arrive
  as `C` at the cross price and become one taker per resting order at that
  order's own price: two one-sided trades where the venue printed one cross.
- **The true aggressor.** ITCH shows the resting side of a match only. One
  incoming order that swept five resting orders becomes five IOC takers on
  account 0, and its price and size are not known.
- **Execution price** where it differs from the display price (`C`).
- **Time.** A `Message` has no timestamp; only the order of messages is kept
  (the stats hold the first and last timestamp of the file).
- **Who.** Accounts are a function of the reference number, so unrelated orders
  share one and self-trade prevention is not meaningful; MPIDs are dropped.
- **Trading state.** Halts, Reg SHO and LULD messages are skipped; a broken
  trade (`B`) is not undone.
- **Stocks not chosen, and orders priced outside the engine's range** (above
  $655.36 at a one-cent tick; sub-penny prices), with their executions.
- **Agreement with the venue's queue is assumed by the conversion, and measured
  after it.** Where the engine's queue differs from Nasdaq's (an execution that did
  not take the first displayed order at the best price), the taker fills another
  order. `--takers FILE` writes each taker's engine id with the engine id of the
  order its execution named, and `python -I -m exchange_tools.itch_agreement TAKERS
  EVENTS` joins that with the replay's event log: how many takers filled exactly
  that order, only others, partly or not at all, and how many trades had no IOC
  taker at all (a converted New or Replace crossing where the venue did not
  trade), and what each rejected cancel's order went through. The reject count is
  a smaller, later sign of the same disagreement: a cancel is rejected only when
  an order filled where the venue did not fill it is later cancelled.
  An exploratory study of the same day (19.1, 2026-12-24) classes all 1,594
  disagreements: in 663, Nasdaq's book had the named order behind others at its
  displayed price (direct); the other 931 are classed as knock-on (each named or
  filled an order an earlier disagreement had touched).

The data is Nasdaq's. Neither the file nor anything converted from it is
committed or redistributed here: the `.bin`, the count file and the stats JSON
stay under the gitignored `data/`, and the tests build every message by hand.
The whole day has been converted (2026-12-17, `data/README.md`): 29,156,757
messages read with the framing, every length and every type as the specification
says; 4,811,565 records for the 24 stocks with the most adds. Replayed:
- 109,281 of the 110,875 takers (98.56%) filled exactly the order their execution
  named, for all its shares; 1,594 (1.44%) did not: 1,259 filled only other orders,
  303 split or filled partly, 32 filled nothing.
- 462 trades (37,083 shares) had no IOC taker: the engine crossed a converted New
  or Replace where Nasdaq did not trade.
- 415 rejects, all `UnknownOrder` (0.018% of the cancels and replaces), all
  cancels: 227 of orders IOC takers had filled (226 by a taker whose execution
  named another order) and 188 of orders that crossed on entry and filled. An
  order filled as a maker is classed by that, even if it had crossed on entry
  first: 192 of the rejected orders crossed on entry, 4 of them among the 227.

## 6. Targets (Dec 2026 to Feb 2027, from the roadmap)

| Target | Value |
|---|---|
| Single-shard in-process throughput | 1M orders/s |
| In-process latency | median < 1 µs, p99 < 10 µs |
| End to end over gRPC | p99 < 1 ms at 50k orders/s per shard, 3 shards |
| Determinism | byte-identical trade log on replay (CI gate) |
| Soak | 24 hours, zero dropped or duplicated orders |
| Resilience | pod kill recovers in < 5 s |
| Input | replay of real order flow (LOBSTER or crypto L3) |

### 6.1 Risks

- **Synthetic flow flatters the engine.** Poisson flow with a random-walk mid
  produces shallower, less bursty books than real flow. Mitigation: label the
  number as synthetic, land real data before the end of January.
- **macOS timing noise.** No core pinning, a shared machine, efficiency cores.
  Mitigation: repetitions and a reported noise floor; a Linux rerun in CI or
  on a GCP VM before the numbers go on a resume.
- **gRPC overhead dominates end to end.** Unary gRPC on localhost is typically
  50 to 150 µs; 1 ms p99 is reachable but the p99 is at the mercy of the
  completion-queue thread scheduling. Mitigation: measure the echo-server
  reference first so the matching cost is separable.
- **Scope creep toward the end state.** Raft, FIX, market data are not this
  quarter. The design leaves seams (the sequenced input log is the Raft log
  later; the event stream is the market data feed later) and stops there.

### 6.2 Not built yet

Raft membership changes and leadership
transfer; FOK and stop orders; authentication; server-side per-account rate
limits; GKE as the measured environment (local Kubernetes only); multiple
matching threads per shard; bid shading in the auction. Everything else the
plan listed as later (Raft replication and failover, pre-vote, market data, FIX
gateway, pre-trade risk, the auction service) is built and described below.

## 7. FIX 4.4 gateway (as built)

The gateway is a separate process in front of the shards, like any client. It
owns TCP sessions in one `poll()` loop and forwards each application message as
one synchronous gRPC `Submit`, so per-session ordering is preserved and the
engine stays unaware of FIX. The session layer (`src/fix/fix_session.h`) is a
pure state machine with an injected clock: bytes in, bytes out, application
messages up. That is what makes the 18 session unit tests deterministic.

Decisions:

- **Identity.** SenderCompID is the account: `A<n>` (n in 1..65279, the SDK's
  account range) trades as account n, so FIX and gRPC clients of one harness
  share an account space; any other CompID gets an `AccountId` from 0xFF01 up on
  first logon. No passwords on the paper venue. ClOrdID is unique per session
  and mapped to an engine id `((0xFF00 | gateway_id) << 48) | n` (gateway_id
  0..255), so ids never collide across gateways, with SDK clients, or with the
  load generator. Before 2026-12-04 the prefix was `gateway_id` alone, and
  gateway 1's ids overlapped SDK account 1's.
- **Fills to the resting side.** Trade events name maker and taker ids. A trade
  that one of our orders aggressed comes back in that order's `Submit` response
  and is reported to both sides if both are ours. A trade on our resting order
  whose aggressor is someone else (a gRPC client, another gateway) never passes
  through our `Submit` calls, so the gateway holds one `SubscribeExecutions`
  stream per shard (all accounts). A reader thread per stream queues trades whose
  maker is ours and whose taker is not, and wakes the poll loop through a pipe.
  The two paths split trades on who the aggressor was, so neither reports a fill
  twice. The gateway waits (up to 5 s) for every stream's first batch or heartbeat
  before it listens. A stream that drops is resubscribed and counted
  (`drop_copy_reconnects` in the exit stats); fills during the gap are not
  reported. The simulated-competition harness found this gap: 122 fills on
  resting FIX orders in a 12-bot smoke run were never reported, and
  `tests/test_fix_cert.py` now covers it.
- **Fill before cancel.** The two paths are not ordered with each other. When a
  resting order of ours is hit by someone else and then cancelled or replaced by
  us, the `Cancelled`/`Replaced` event comes back in our `Submit` response, which
  can overtake the fill still in flight on the drop copy; the gateway used to
  forget the order at that point and drop the fill (one lost fill in the CI
  compete-week smoke). The drop copy carries every event of its shard in seq
  order, including our cancel, so before handling such an event the gateway
  waits until that shard's reader has delivered its seq (bounded at 500 ms,
  counted as `drop_copy_sync_timeouts`), then drains the fills. With a healthy
  stream the wait costs a cancel of a resting order one drop-copy hop; a slow
  stream stalls the single poll thread (every session) for up to the 500 ms
  bound; a stream that is down is not waited on (its gap loses fills anyway).
  The high-water seq resets on resubscribe, since a shard restarted on a fresh
  log numbers from 1 again. A new order's own IOC remainder never waits. `tests/test_fix_gateway_fill_order.py` delays the drop copy with a
  test hook and fails without the wait.
- **Fairness.** The poll loop gives each ready connection one read of at most
  8 KB per pass (about 40 orders), then moves on; poll() is level-triggered, so
  the rest is read next pass. It used to read until a short read, and every
  message is a synchronous `Submit`, so a client that kept its socket full
  (pipelined orders) held the single poll thread and starved every other
  session: in a 50-bot competition day one pass lasted the whole 600 s.
  `tests/test_fix_gateway_fairness.py` pipelines 60,000 orders on one session
  and requires a second session's logon answered within 1 s. That bound is in
  messages, not time: N busy sessions cost up to N x 40 Submits per pass.
- **Ambiguous outcomes.** A `Submit` that runs out of its deadline
  (`--submit-deadline-ms`, default 2 s) may still be applied: a slow shard
  applies it late, and a replicated leader answers DEADLINE_EXCEEDED for an
  entry that commits afterwards. The gateway used to answer the client with a
  reject ("shard unavailable"); a client that then re-sent held two orders and
  knew of one. For a new order the gateway now answers PendingNew (150=A,
  39=A) and reports the real outcome from the shard's drop copy: before each
  `Submit` the order's id is added to a watch set under the reader's lock, so
  the reader keeps that order's own events (its Accepted or Rejected, its
  trades as the aggressor, its IOC or market remainder cancelled); if the
  response arrives they are dropped, and if the deadline passed they go
  through the same ExecutionReport code as a response would. Later events of
  a resting order (fills as maker, a user cancel) never match, so nothing is
  reported twice. A ClOrdID is a duplicate for the life of the session, not
  only while its order is live, so a re-send after PendingNew is rejected
  (103=6). Limits: the gateway does not retry, because the engine's
  duplicate-id check covers only resting orders, so a retry of an order that
  had filled or was an IOC would enter a second one; while an order is
  PendingNew and unresolved, a cancel or replace of it is refused with
  OrderCancelReject 39=A without reaching the shard (sent on, it could arrive
  before the order, come back UnknownOrder and be reported as filled while the
  order then went live; `pending_refusals`), and the client retries once the
  outcome arrives; a ClOrdID stays used after any reject, including "shard
  unavailable", so re-sending one gets 103=6 (clients must take a new ClOrdID,
  as FIX expects), and the per-session set of used ClOrdIDs grows for the life
  of the session (one string per order sent; the throttle bounds the rate, the
  slow-consumer cap does not cover it); each new order now takes the reader
  lock twice (watch set insert and erase), at no cost visible against this
  machine's run-to-run spread (`tools/tests/evidence/fix_gateway_ambiguous.md`;
  not a quiet-machine number); an order the shard never
  receives stays PendingNew (exit stats `pending_unresolved`) until a status
  query exists. `tests/test_fix_gateway_ambiguous.py` delays one
  order on the shard past the deadline (test hook
  `EXCHANGE_TEST_SUBMIT_DELAY_MS`/`_QTY`) and requires one PendingNew, exactly
  one outcome, one order in the shard's event log, and a duplicate reject for
  the re-send; a second case has the late order aggress and checks that each
  side hears of the fill once.
  Cancels and replaces follow the same rule. A timed-out cancel is
  PendingCancel (150=6, 39=6), a timed-out replace PendingReplace (150=E,
  39=E). The order they act on goes into a second watch set before the
  `Submit` (its Cancelled or Replaced; a replace's new id joins the first
  set for its Rejected and its trades as the aggressor on re-entry), and the
  gateway keeps a copy of the request, so the late outcome goes through the
  code a response would have used, with the request's ClOrdID. If the order
  fills completely first, the cancel or replace can no longer apply: the
  client gets OrderCancelReject 102=0 ("too late"). While one is pending, a
  second cancel or replace of that order, or of the replacement a pending replace
  would create, is refused with 102=3 (FIX: already pending cancel or replace). Limits: a cancel or replace the shard never
  receives stays pending (`pending_x_unresolved`) and blocks further cancels
  of that order until a status query exists; the engine does not route a
  cancel's UnknownOrder reject to the drop copy (the order has no owner by
  then), so an order that went away by a venue cancel (self-trade) answers
  the pending request with a "too late" (39=4) rather than the exact reason.
- **Throttle and slow consumers.** The gateway, not the client, caps each
  session with two token buckets. New orders, replaces and any other
  application message share one (`--max-msg-rate`, default 1,000/s,
  `--msg-burst` 200). Cancels get their own, larger one (`--max-cancel-rate`,
  default 5,000/s, `--cancel-burst` 1,000): a cancel only takes risk off, so a
  session that has used up its order tokens can still pull its orders. A
  message that finds its bucket empty gets a BusinessMessageReject (35=j,
  380=0, 58="throttle limit exceeded", 379=its ClOrdID) and never reaches a
  shard, so a flooding session costs the poll thread a parse and a reject
  instead of a `Submit`; the bucket is charged before validation, so malformed
  messages spend tokens too. A rate of 0 turns a bucket off; a limit flag that
  is not a whole number >= 0 (`abc`, `1000x`, `nan`) stops the gateway at
  startup instead of turning the limit off. A session whose unread replies pass
  `--max-out-bytes` (16 MiB) is disconnected. A message whose BodyLength passes
  `--max-msg-bytes` (64 KiB) ends its session as soon as the header is read, before
  any of the body is buffered (`parse()`'s `max_body`). Before that limit, a peer
  could declare any length and the session buffered it at 8 KB per pass: the
  compete badfix's 1 MB order took about 128 passes to arrive, so its answer came
  later as the passes grew under load (runs 48200101661 and 48200116824 left it
  unanswered within the 1.5 s wait at 776 and 936 messages/s).
  `tests/test_fix_gateway_throttle.py` runs four flooding sessions (5,000
  orders each, rate 200/s) beside a quiet one and requires the flooders
  rejected and the quiet session's median latency within 10 ms of its median
  alone. Three runs each way (raw latencies in
  `tools/tests/evidence/throttle/*.json`): see
  `tools/tests/evidence/fix_gateway_throttle.md` for the medians with the
  throttle on and off. Other tests there cover a session that never reads
  (disconnected while others are served), cancels after the order bucket is
  empty, and bad limit flags.
- **Resend.** Application messages are stored per session for ResendRequest and
  go out with PossDupFlag and OrigSendingTime; admin messages are not stored and
  are gap-filled with SequenceReset. Inbound gaps produce one ResendRequest and
  drop the out-of-order message rather than queueing it.
- **Rejects.** Gateway-side validation rejects before touching the engine
  (unknown symbol, bad side/qty/price/TIF, duplicate ClOrdID); engine rejects
  map to OrdRejReason 1/3/6/99 with the engine's reason in Text. Cancel and
  replace failures are OrderCancelReject with CxlRejResponseTo set.
- **Integers only.** Price and quantity are the engine's integer ticks and lots.
  A symbol table with tick sizes is a later addition.

## 8. Drop copy, SDKs and the competition harness (as built)

**Drop copy.** `SubscribeExecutions(accounts)` streams every event that touches
an order owned by one of the accounts, in engine sequence order, including fills
on resting orders. The server learns ownership from the stream it already has:
`Accepted` binds `order_id` to the message's account, `Replaced` moves the
binding, `Cancelled` and a full fill drop it. Nothing changes in the engine or
the event layout; the bookkeeping is one hash-map operation per event in the
server, outside the matching core. Clients dedupe against their own `Submit`
responses by `(symbol, seq)`: sequence numbers are per shard, so `seq` alone
collides across shards (the first version did that and dropped 14 to 21% of a
bot's fills in a 2-shard competition). The response path can also run ahead of
the drop copy, so a fill can arrive for an order the client already saw
replaced or cancelled; it still counts, and moves to the replacing order.

**Barriers instead of sleeps.** The server sends an empty batch on a drop-copy
stream only when that subscriber's queue is empty, and registers the subscriber
before the first one. So one empty batch proves a subscription is live, and two
received after every bot's last `Submit` returned prove every event already
reached the client (events are queued under the engine mutex before `Submit`
replies). The runner waits on those instead of fixed sleeps, and `compete`
reports `fill_mismatches` (each bot's own fill count against the log), which CI
requires to be empty.

**Id namespaces.** Order ids are 64-bit and client-assigned. The top 16 bits
name the issuer: SDK clients use their account (1..65279), FIX gateways use
`0xFF00 | gateway_id`. This keeps ids unique per symbol without a central
allocator and lets a drop-copy consumer tell at a glance whose order a trade
names.

**Bot framework.** A bot implements `on_tick(ctx)` (and optionally `on_fill`);
the runner owns the threads: one market data thread per shard feeding shared
`L2Book`s, one drop-copy thread per bot, one tick thread per bot. `Context` is
the only API a bot touches, so bots are unit-tested against a fake client. The
rate limit (orders per second per bot) is enforced client-side here and will be
enforced server-side by account before the public competition.

**Leaderboard.** Ranking is computed from the shard's `input.bin` and
`events.bin` only. Every trade moves `qty` lots at the trade price between the
maker's and the taker's accounts; positions are marked to the last trade of the
symbol. This makes the ranking reproducible by any participant with the logs
and independent of what bots report; the `compete` harness cross-checks the two.

**Simulated competition week (`compete-week`, roadmap revision 2026-12-04).**
Each participant is its own OS process (`exchange_sdk.botproc`), so 200 of them
are 200 independent clients with their own connections, threads and memory, not
200 objects sharing one interpreter. The population (`compete_week.MIX`) is market
makers 20%, noise 20%, momentum 10%, mean reversion 12%, cross-symbol arbitrage
10%, FIX traders 14% (simplefix over the FIX gateway, CompID `A<account>`), and
four adversarial kinds at 2 to 4% each: a flooder that ignores the courtesy rate
limit and runs into the venue's open-order limit, clients that vanish mid-session
(`os._exit`, no logout), malformed FIX (garbage before logon, bad checksum, a
missing symbol, a sequence number too low, a 1 MB message, then a healthy session
from the same process), and websocket consumers that never read until the
gateway closes them. A third of the gRPC traders read the websocket feed instead
of the gRPC stream. Accounts start at 1000; the seed fixes kinds and strategy
parameters.

The orchestrator starts the shards (with the open-order risk limit), the FIX and
websocket gateways, then runs days. A day ends when the shards have logged its
message target (SIGTERM to every bot, 60 s grace, a straggler is killed and is an
incident) or at a wall-time cap. Order ids carry the day (`day << 40` below the
account bits, FIX ClOrdIDs prefixed `d<day>f`) so days never reuse ids. After the
last day it stops the gateways, replays every shard log with the same risk flags,
and reconciles every bot's own counts (accepted orders, fills) with the log;
vanished bots only have to be at or below the log, since they die before
reporting. An incident is any of: a replay difference, a reconciliation
mismatch, a bot or shard crash, a straggler, a FIX gateway RPC error, a
malformed-FIX case left without an answer within its wait (a close is the answer
to garbage and to a bad checksum; `check.badfix_unanswered` counts the rest), a
clean FIX session not served within 1.5 s after the malformed ones. The
leaderboard is the log-derived one above, plus a top 10 per day from log
prefixes (`Info` marks the log position at each day boundary).

The process count is sized to the machine, not assumed: a probe bot's peak RSS
sets `running = min(requested, (free% - floor%) x total / (1.25 x probe RSS))`,
and the result records the rule, the inputs, and memory and load before and
after. The week (100M messages) runs on GitHub Actions
(`.github/workflows/compete-week.yml`): one job per simulated day on a fresh
venue (books start empty each day, as at a real exchange's open; the same
population returns), all days in parallel under the 6 h job cap, then
`compete-merge` sums the days into the week: a weekly leaderboard summing each
account's P&L, each day's winner, every incident, and the runner each day ran on.
CI runs one short 12-process day of the same harness on every push.

**Resuming a shard from its own logs (`exchange_server --resume`, 2026-12-22).** A
simulated day of 100M new orders a week (14.3M a day) takes longer at the competition's
rate than one Actions job may run, so a day is to run as consecutive jobs on different
runners that hand each shard's log directory to the next. `--resume` (unreplicated
shards only, with `--log-dir`) rebuilds the state by applying every message of
`input.bin` from an empty state through the same `apply_state` the server runs live,
and compares each produced event with `events.bin` byte for byte
(`src/exchange/shard_resume.h`). If every event matches and neither file has anything
left over (no partial record, no message without its events, no extra events, no
`logs.base` marking a later segment), the server adopts that state (books, risk
counts, id history, event sequence, market-data builder) and appends to the same
files. Otherwise it exits 3 with the first difference and leaves the files untouched.
The risk flags must be the ones the log was written with, as for `replay`. So the log
a day leaves is one history: `replay input.bin` from empty reproduces `events.bin`
across every job that wrote it, which is the same end-of-day check as before.
Tests: `tests/shard_resume_test.cpp` (the check and the carried state, against a shard
that never stopped) and `tools/tests/test_shard_resume.py` (the binary: a resting
order trades after the restart, the open-order limit and the id history carry over,
sequence numbers continue, the whole log replays; a changed, missing or extra event,
other risk flags or a partial record refuse with exit 3 and leave the files as they were).

**A day in parts (`compete-week --parts 2`, 2026-12-22).** The workflow runs such a day
as two chained jobs: part 0 (`day-N`) uploads its shard logs and `carry.json`, and
part 1 (`day-N-part1`, after every part 0) resumes the shards on them. The day stays
one continuous session. At the end of part 0 the gRPC bots stop without cancelling,
so their orders keep resting. In part 1 each gRPC bot (compiled hosts and the Python
singles) adopts the orders, position and cash that the logs give its account (`sdk/python/exchange_sdk/compete_carry.py`
`day_state`; a test checks it against the reference book on the fixture flow,
replaces included). FIX traders cancel and log out at the boundary, as at a day's
end, and adopt nothing: their part 1 starts flat in their own view (the log, and so
the day's leaderboard, still carries their position). Each part's FIX gateway numbers orders in its own id range (`--gateway-id
1+part`), and SDK ids carry the part in bits 38-39. Vanishers leave in part 0 and are
not restarted.

A barrier keeps the bots' own counts exact. No process trades until every process
has its drop copy subscribed (`ready.<pid>`, then `go`). After the close, no process
drains until every process has stopped sending (`stopped.<pid>`, then `drain`).
Without it, a fill on a carried order could land before its owner subscribed, or
after it stopped listening. A process that exits without its `ready` or `stopped`
line is an incident, not a process that is done.

Each part reconciles its own segment: the log's counts minus what `carry.json`
carried. At every part's end each gRPC account's own open orders and position must
equal what the logs give it (`part_end_mismatches`): at part 0's end that is the carry,
at part 1's end it checks what was adopted.
The last part carries the day's leaderboard. `compete-merge` requires every part of
every day; a missing part is a missing day. `--day-orders` (workflow input
`unit=new_orders`) closes the day on New orders, counted in `input.bin` as the
shards write it, instead of messages. Tests: `sdk/python/tests/test_compete_carry.py`
and `tools/tests/test_compete_parts.py`. The second runs a short two-part day on real
shards: part 0's orders trade in part 1 and their fills reconcile, the day replays
end to end, and a carry that does not replay, another config or no carry refuses.
The scored full-size week (run 51413915693, 2026-12-24) ran 7 days of 2 parts each and
reached 100,003,237 New orders, with 12 of 12 pre-registered claims held
(`bench/predictions/2026-12-23-compete-100m-orders.md`, Outcome).

A known limit: a split day differs from an uninterrupted one at the boundary for the
market makers. Adoption carries an account's orders, position and cash, not a
strategy's own state. A market maker re-quotes when its mid has moved since it last
quoted, and that last mid starts empty, so its first tick in part 1 cancels every
adopted quote and quotes afresh. An uninterrupted day would keep the quotes while the
mid holds. An adopted quote trades only if an order hits it before that tick. So the
test (`tools/tests/test_compete_parts.py`) asserts that each strategy bot acted on its
adopted orders (cancelled or replaced one by its id), not that one traded: in 6 of 226
two-part test days (offload runs 51619103156 and 51628053684) no strategy bot's carried
order traded. Seeding the last mid from the adopted quotes (`bot_core.h` and its port
in `bots.py`) would close the gap. It was not done: it changes a strategy, and the
project was in maintenance.

At the sizing that leaves no unanswered clients (think times tripled, the
load recorded through each day), the week does not reach 100M. One 600 s day
of 200 bots on a 4 vCPU runner (run 48120332314, `bench/results/week-day-48120332314.json`)
carried 499 messages/s; seven 18,000 s days at that rate make about 63M
messages, and 100M needs about 794/s. That day was still `over_limit`: the
1-minute load average had a median of 8.53 on 4 CPUs, against a limit of 8.
The target stays 100M; recovering the rate means cutting the per-message work
(market-data fan-out) or splitting the population across runners. The same day
on main (run 48157683130) was over the limit again (median 10.36). Server-side
fan-out is the smaller lever. The three shards used 0.32 cores in all. Fan-out
costs about 18 µs of server CPU per delivered update, and a shard serves 17 to
24 streams in a compete day (run 48158018505). At the update rates a compete
day produces, that run's load did not rise off its baseline. Splitting comes
first. The load average counts runnable threads, not busy CPU, so the gate's
2 x CPU limit is not a CPU measure
(`bench/predictions/2026-12-08-compete-fanout-load.md`).

## 9. Replicated sequencer (as built)

A shard can run as a group of N `exchange_server` processes (`--replicas
a,b,c --replica-id i`). The leader proposes each client message as one Raft
entry; every replica applies the committed sequence to its own engine, so the
input and event logs of all replicas are byte-identical and any replica's log
replays to the same events. Market data and drop copy are published by every
replica, so feeds can be read from followers.

- **Host, not core.** `src/server/replica.h` wraps the pure `raft::Node`
  (section 2.5) with threads and I/O: one loop thread owns the node (ticks every
  `--raft-tick-ms`, default 5 ms, so elections fire after 50 to 85 ms of
  silence), one sender thread per peer makes unary `Raft.Step` calls with a
  100 ms deadline, and the gRPC handler threads only enqueue. The core is still
  tested only in the deterministic simulator; the host is tested by the chaos
  harness against real processes.
- **AppendEntries coalescing.** The core sends an AppendEntries to every peer on
  every proposal. At thousands of proposals per second a synchronous unary
  sender cannot keep up, and a follower that is catching up starves. Between two
  responses from a peer the leader's `next_index` for it does not move, so
  consecutive AppendEntries carry nested windows from the same start; the sender
  drains its queue and keeps only the newest AppendEntries (plus every vote and
  response). Before this a restarted replica stayed 4,000 entries behind for
  seconds; after it, replicas converge within the harness's post-run wait.
  (Since 2026-12-14 this is the `--raft-stop-and-wait` path. By default the core
  sends each entry once and the sender writes to a stream: section 17.5.)
- **Failover tail** (2026-12-06; prediction and data in
  `bench/predictions/2026-12-06-failover-tail.md`). Three 1,000-kill runs on
  Actions put the client-observed failover on a ladder (62, 79, 97, 118,
  140 ms ...) with a median of 97 ms while the election itself took 67. Three
  causes, three changes:
  1. *Client retries.* The SDK slept 2 ms x attempt, so retry k came after
     k(k+1) ms; survivors keep naming the dead leader until they hear from the
     new one, and the client followed that hint back. Now retries start 1 ms
     apart and grow 5% each (cap 50 ms), and a replica that failed without
     answering (no `leader` metadata) is skipped for 250 ms.
  2. *Split votes.* Two survivors whose timers fire within a message round
     trip both pass pre-vote, both stand in the same term and split, and the
     next round waits a whole timeout (12 to 26 kills in 1,000; all the
     longest failovers). With `pre_vote_yield` a node that is still pre-voting
     and is asked by a peer campaigning for the same term lets exactly one go
     on, ordered by (last log term, last log index, id): the other grants and
     drops its own round, or refuses and asks again at once (its own round may
     be one the peer refused while it still counted the leader alive).
     Pre-vote changes no term, vote or log, so real votes are decided as
     before. Asking again restarts the node's own round, so with 5 replicas it
     would drop grants already collected and cost a round trip; only 3
     replicas are measured. Over a one-way link (A's messages reach B, B's
     never reach A) the yield adds no way to block an election: it only
     refuses a peer that is behind, every refusal comes with a fresh round of
     the refuser's own, and the outcome rests on the third replica's answers,
     as it does without the yield. `Raft.APreVotingNode*`,
     `Raft.AMoreUpToDateLogGoesOnWhateverTheIds`,
     `Raft.YieldAppliesOnlyToAPreVoteForTheNextTerm` and
     `Raft.PreVoteYieldRemovesSplitVotesAfterALeaderCrash` (with the
     simulator's invariant checks) cover it.
  3. *The timeout's maximum.* A clean election ends near the smaller of the two
     survivors' timeouts, so the maximum bounds it: 100 ms became 85 ms. The
     minimum, which also sets how long a silent leader counts as alive, stays
     at 50 ms, so a slow heartbeat is no more likely to cause an election.

  `raft_zone_study --server-timing` (5 ms node ticks at their own phases, 0.5
  to 2 ms one-way delay, 5 seeds x 1,000 crashes, crash to first commit with a
  client that knows the leader at once): without yield 333 extra elections,
  p99 168 ms, max 322 ms; with yield 0, p99 101 ms, max 108 ms; with yield and
  the 85 ms maximum 0, p99 87 ms, max 95 ms. Process kills on Actions are the
  test of record; their results are in the README.
- **Client semantics.** Submit on the leader blocks until the entry commits and
  is applied; the reply is the events. Followers answer `UNAVAILABLE` with
  trailing metadata `leader`; the SDK follows the hint. A leadership change does
  not fail a pending proposal: if the entry still commits under the new leader
  the client gets its events; if a different entry lands at that index it is told
  to retry. Only a client deadline leaves the outcome unknown, and a retried New
  then comes back as a `DuplicateOrder` reject, which the harness counts
  separately from a duplicate acceptance (which has never occurred). The bot
  SDK (`Context.send`) keeps an order whose Submit failed with a gRPC error
  open as pending; the drop copy's Accepted or Rejected settles it, a
  `DuplicateOrder` for an id it holds open rejects the retry and not the order,
  a cancel or replace of a pending order is not sent until it is settled
  (one that beat the late New would come back `UnknownOrder` and close it),
  and a pending order nothing settles within 3x the client timeout is closed
  (`pending_unresolved` in the bot report; a fill that still arrives counts).
- **Persistence.** `raft.log` is append-only (term, length, CRC32C, payload per entry)
  and `raft.meta` holds the term and vote; a conflict-truncation rewrites the
  log file. `fsync` is off unless `--raft-fsync`, which is stated next to every
  number. With `--raft-fsync` the loop syncs before anything leaves the node,
  so a leader is silent for as long as its fsync takes. `--raft-fsync-async`
  (`raft::Config::durable_acks`) keeps the write on the loop and moves the
  fsync of appended entries to a second thread: a follower acknowledges only
  what its disk holds (and names what it has merely written, so the leader
  keeps sending), a leader counts itself toward a commit only up to its own
  durable index, and heartbeats no longer wait for a disk (measured on
  Actions runners with slow disks at 71 to 98 acknowledged orders/s: README, soak table,
  `chaos-ab`). That is not a claim about a loaded shard: with the same flag and no fault
  injected, the rule's leader check failed in 22 of 185 gRPC attempts of the etcd
  head-to-head: 18 had an election, and in 4 one follower lost the leader and found the same
  one again; cause not established (README, "Replicated order entry against etcd"). An entry is still
  committed only once a majority of disks hold it, the leader's among them or
  not. The term, the vote, a snapshot and a rewritten log are synced by the
  loop as before. A snapshot and a rewritten log are each a temporary file renamed into place (the
  term and vote were too until the v2 files below), and
  with fsync on the directory is synced after the rename (it was not before
  2026-12-08, so a power loss could have brought back the old file, or an
  un-made vote). A failed write or fsync of any of them aborts the replica,
  and so does a failed append: the stream's error flag is checked after the
  flush (`raft::flush_ok`), because a failed `fwrite` followed by a flush with
  nothing left to write looks like success, and the fsync after it would then
  be acknowledged over a file that lacks the entries (unchecked before
  2026-12-08). The second thread is `raft::LogSyncer` (`raft/log_syncer.h`)
  and its bookkeeping `raft::SyncLedger` (`raft/sync_ledger.h`): which file
  the log is, how far it is written, how far a returned fsync covers. When the
  loop replaces the file it starts a new generation and forgets both marks,
  and an fsync that began on the old file counts for nothing if it succeeds.
  If it fails the replica aborts all the same: the syncer may have opened the
  path after the new file was renamed into place, so the failure can belong to
  the current file, and the kernel reports a lost write only once. Opening
  `raft.log` for append is checked too, at start and after a rewrite: without
  the file `persist()` used to return early and the replica went on
  acknowledging entries it had not written (both fixed 2026-12-08, after the
  first version of this mode). Neither class
  touches a file or gRPC (the fsync is passed in as a hook), so both
  have unit tests in the plain build, and CI runs the loop and the syncer
  against each other under ThreadSanitizer. The gRPC host is not built under
  ThreadSanitizer: the uninstrumented gRPC library produced thousands of
  reports in generated protobuf code and nothing readable.
  The files themselves sit behind `raft::LogStore` (`raft/log_store.h`):
  `RaftHost::persist()` works out what changed since its last pass (term or
  vote, a new snapshot, a log that no longer continues what is stored, new
  entries) and calls one method for each, and `raft::FileLogStore`
  (`raft/file_log_store.h`) is the three files, the syncer and every abort
  above. The split exists so that a replica can keep the same state somewhere
  else (an rkv cluster, storage-engine's replicated key-value server) and so
  that the store has tests without
  gRPC: `tests/log_store_test.cpp` checks that what was handed to one store is
  what the next one loads (meta, a replaced log, a snapshot with its tail, a
  crash between the snapshot and the log), and, with the fsync replaced by one
  that waits, that an fsync of the old file returning after `replace_log()`
  leaves the durable index at what a sync of the new file covered. Before the
  split that last rule had no test: a host that did not tell the syncer about
  a rewrite passed every replication test (verify-mutants runs 48088962395 and
  48090688944). Those tests still cannot show an entry lost to the missed
  call, since that takes a power cut; the unit test shows the wrong durable
  index that would cause it.
  No test cuts the power: the simulator models a power loss, and the real
  replicas have only been stopped with SIGKILL, which loses nothing the
  kernel already holds. On macOS `fsync` does not flush the
  drive's cache (`F_FULLFSYNC` is not used), so the power-loss claim is for
  Linux. `RaftDurable.*` and the chaos simulator with lagging disks
  cover the rule. The chaos passes do not reach every history the rule exists
  for (seven mutants of it survived them), so what a follower may acknowledge
  after a change of leader, after an installed snapshot, after a truncation
  and after a restart is also scripted message by message. The simulator
  keeps its own model of the host's syncs and does not share the host's code; `test_replication.py` slows one replica's fsync while the
  group runs (`EXCHANGE_TEST_FSYNC_DELAY_FILE`). A crash mid-append leaves a torn last record; recovery
  (`src/raft/raft_log.h`) drops it and, in a v1 file, truncates the file to the last complete
  record before appending again (a v2 file is zeroed instead: next bullet). The first version dropped it without
  truncating, so later records landed behind the torn bytes and the next
  restart misread them; `RaftLog.*` and `test_replication.py` cover both
  restarts. Each record carries a CRC32C over term, length and payload. A bad
  checksum on the last record is a torn write (truncated like a short one); a
  bad checksum with records after it is corruption, and the replica exits with
  code 3 instead of dropping entries a quorum may have counted (restore it from
  a healthy peer by deleting its log directory). On restart the replica restores its log, re-applies everything from
  index 1 (there are no snapshots yet), and fetches the rest from the leader.
  Pre-vote keeps that restart from costing an election: `test_replication.py`
  restarts a follower three times and asserts the leader and term never move
  (with pre-vote forced off, the first restart moves the leader).
- **Raft files, v2 (2026-12-23; the default since 2026-12-24, #173).** The
  pre-registered NVMe A/B scored v2 a net win on 2026-12-24
  (`bench/predictions/2026-12-23-raft-files-ab.md`, Outcome), so `exchange_server`
  runs v2 with no flag since #173 (`ReplicaConfig::raft_files = 2`). `--raft-files v1`
  still runs the files as before
  (`src/raft/files_v1/`, main's store and formats frozen as they were), and the tests
  keep running v1 by that flag (`FILES` in `test_replication.py`, `log_store_v1_test.cpp`).
  A v2 replica that finds v1 files converts them on start and logs it, so a data dir
  from before the switch keeps its state: `test_a_v1_data_dir_restarted_on_the_default_converts_and_keeps_every_entry`
  restarts a v1 replica on the default and checks its log's base, base term and every
  entry, its term and vote, and then a mixed group (one v2 replica, two v1). A lone v1
  replica rejoins a running v2 group, with an image install when the group compacted
  past it, and a running group upgrades one replica at a time
  (`test_a_lone_v1_replica_rejoins_a_running_v2_group`,
  `test_a_rolling_upgrade_one_replica_at_a_time_under_load`); a kill at each
  conversion step, with and without fsync, a base and a snapshot, is in
  `raft_files_v2_test.cpp` (`RaftFilesV2Convert`). Reproduce
  paths stay on the arm their committed results had: chaos and chaos-soak always pass
  `--raft-files` and default to v1, soaks.yml takes `raft_files` (default v1),
  `e2e_profile.py` gives a replicated arm with no `--raft-files` v1, and
  `submit_stall_probe.py`, `pause_rejoin.py` and `k8s/replicated.yaml` pass v1; CI's
  chaos smoke passes v1, so v1 keeps an end-to-end run, and its binary chaos smoke v2.
  `test_raft_files_pins.py` reads each of these pins. The switch rests on 3 scored
  runners; the one that was not an AMD EPYC 9V74, an Intel Xeon Platinum 8573C, gained
  less in the rewrite phase and its v2-first rewrite-phase append-dominated slow-pass
  count would fail the count rule alone (README, Limits). The addendum below has v2's rewrite against v1's (more
  loop time until the replaced file's close moved off the loop, less after) and a
  diagnostic in which v2's append syncs were slower than v1's. A v1 server that finds v2 files
  (the `EXRLOG02` header, or a two-slot `raft.meta`) refuses to start, exit 3,
  naming the file and the flag; it does not convert back. chaos, chaos-soak and
  e2e_profile arms take the flag, so one binary serves both arms.
  The survivor loop stalls behind the failover
  tail were fsyncs that waited for an ext4 journal commit: v1 appended to
  `raft.log` (the size grows, so every fsync carries metadata) and wrote `raft.meta`
  as a temp file renamed over the old one plus a directory fsync. v2 changes only
  the files, so that an append or a term save is a write into blocks that already
  exist at an unchanged size, followed by `fdatasync` (fsync on macOS), which on
  ext4 needs no journal commit for such blocks.
  `raft.meta` (`raft/raft_meta.h`) is 8192 bytes: two 4096-byte slots, each
  `EXRMETA2` | version 2 | seq | term | votedFor+1 | CRC32C of the 32 bytes before it.
  A save writes seq+1 into the slot that does not hold the newest seq (pwrite,
  then fdatasync), so a torn slot leaves the other one intact. Load takes the valid
  slot with the higher seq; neither valid, both with the same seq, a slot whose
  checksum holds over another version (a newer build), or a file of any size but
  12 (v1) or 8192, exits 3. Load takes the newest slot as the current one, so the
  first save after a restart goes to the other. (The note said slot = seq mod 2;
  conversion writes seq 1 into slot 0, so the rule is "never the newest slot".)
  `raft.log` (`raft/raft_log.h`) starts with a 4096-byte header: `EXRLOG02` | 16 |
  the v1 record checksum of those bytes inverted | version 2 | base index | base
  term | CRC32C of bytes 0..36, then zeros. Records (term | len | crc32c | payload,
  as in v1) start at byte 4096; a 16-byte record header of zeros ends the data, and
  a record of term 0 is bad. The file is kept preallocated with written zeros
  (never `fallocate`, whose unwritten extents would need a journal commit on first
  write). The goal after a rewrite is the data plus twice the larger of the step
  and the bytes appended in the last snapshot interval. The step is the log step
  (4 MiB, `EXCHANGE_TEST_LOG_STEP_BYTES` in tests) until the first rewrite; each
  rewrite then sets it to the interval just ended, at least 256 KiB and at most the
  log step, and the extender keeps a step of headroom. With a fixed 4 MiB step a
  rewrite every few kilobytes asked for 8 MiB of written, synced zeros per rewrite,
  and v2 ran the rewrite phase of PR 163's A/B at 0.36 to 0.40 of v1's orders; a
  fixed 256 KiB step at 9e3384c ran it at 1.25 to 1.30 (offload 51438831487; there the
  same as this rule, as every interval of that phase is a few KiB). An extender thread writes most of those zeros; the loop
  writes zeros only on a rewrite with no spare ready (the data and one 256 KiB
  chunk), a rewrite whose data outgrows the spare (the rest of its size), an append
  that does not fit the headroom (one extension, inline), and at load (a new or
  converted file, zeroing a torn tail). While less than a step is left past the data, or the file is short
  of the goal, the extender adds 256 KiB of zeros at a time (written, then fully
  synced), each under the append lock held exclusively (`std::shared_mutex`:
  appends and the syncer's fdatasync take it shared), so no append's write or sync
  overlaps one, and every append writes below the synced end of the zeros
  (`durable_end`). The extender never queues for that lock (try, sleep 200 us,
  try again), so a waiting writer never holds appends back behind the syncer. An
  append that finds the lock taken, or does not fit, waits or extends itself and
  counts an extension stall; so does a rewrite that waits for an extension in
  flight (the slow-pass line puts that wait in `extend_us`). When the live file has
  its room, the extender writes `raft.log.spare`: zeros to the next goal plus
  256 KiB, synced with `--raft-fsync`, under no lock the loop takes; it stops
  between chunks when the loop asks for live room. A rewrite with a spare ready
  writes the header and entries into it, fdatasyncs (its blocks and size were
  synced when it was made) and renames it into place. The spare has four states
  under one lock (none, building, ready, taken): the extender builds one only from
  none, under `raft.log.spare.tmp`, a name the loop never opens, and renames it to
  `raft.log.spare` once whole; the loop takes only a ready one and sets none after
  its rename into `raft.log`. (468b903 had a flag the loop cleared on taking, which
  the extender read as "no spare" and truncated the file the loop was filling:
  `raft.log` 0 bytes or zeros, Verifier 2, offload 51343619765. A v2 `raft.meta`
  beside a `raft.log` that is not v2 now exits 3 rather than converting.) The loop
  closes no replaced `raft.log` either: the extender does, after the rename. With none ready (the first
  rewrite after a start, or rewrites closer together than a spare takes) it writes
  the data and one 256 KiB chunk of zeros and leaves the rest to the extender.
  Load removes a spare a stop left. `--raft-rename-over` without `--raft-fsync`
  makes no spare: that rewrite renames the new file over raft.log, and on ext4
  (auto_da_alloc) a rename over an existing name starts writeback of the new file
  inside rename(), so the spare's unsynced zeros would be flushed on the loop. That
  path writes the data and one chunk instead, and the extender grows the live file.
  This rests on the documented ext4 behaviour alone: the leader that moved in
  `test_info_times_each_part_of_every_log_rewrite[rename-over]` (offload
  51296333496) was the flake main has too (the same assertion on `ec4f3d8`, no v2
  files, offload 51274567535), and the spare on that path was never measured. The
  loop still pays per rewrite for the data, one fdatasync, the rename and the
  directory fsync, as v1 did, and more than v1 did: the measured times are in the
  addendum below. Scan rule: a bad record (short,
  bad checksum, term 0) is a torn write when every byte after its header and
  promised payload is zero (a record cut by the file's end counts too) and no
  valid record starts anywhere after it; else corruption (exit 3, as v1). The
  bytes of a torn record and any other non-zero bytes past the data end are
  zeroed (and synced with `--raft-fsync`) at load, before the first append, so a
  later append never lands in front of stale bytes; load logs it when there was
  no torn record. A v2 header that fails its checks, version 3 with a valid
  checksum included, exits 3.
  The directory is still synced, and files still renamed, only on create,
  conversion and rewrite; `--raft-fsync` off still syncs nothing.
  Conversion is forward only and logged once: a v1 `raft.log` is read by the v1
  rules and written through the rewrite path as v2 (`raft.log.tmp`, renamed),
  then a v1 `raft.meta` becomes slot 0 with seq 1 (`raft.meta.v2tmp`, renamed);
  a stop between the two leaves a v2 log and a v1 meta, which the next start
  converts. A new replica also creates `raft.log` before `raft.meta`, so no build
  of this one leaves a v2 `raft.meta` without a v2 `raft.log` (a v2 meta with no
  log, from a log deleted by hand, loads its term and vote and gets a new empty
  log). A build from before v2 reads the v2 header as a record with a huge
  term, length 16 and a wrong checksum, with more bytes after it, and exits 3 with
  its own message ("raft.log fails its checksum after 0 good entries (byte 0) and
  more records follow; refusing to start"); it reads `raft.meta` first and gets a
  garbage term, but exits before it writes any Raft state (before that it only
  removes leftover temp files and mends a stopped swap of `raft.snap` or
  `raft.log`, as at any start). That holds in every directory this build leaves,
  because each has a v2 `raft.log`: a new replica's log comes before its meta,
  and a conversion writes the log first. `tests/legacy/raft_log_v1.h` is a
  frozen copy of that reader, and tests pin the refusal and the order.
  Info `raft_stages` adds `fdatasyncs`, `extensions` and `extension_stalls` (count,
  time, histogram), and the slow-pass line an `extend_us` part, taken out of
  `append_us`. Test hooks: `EXCHANGE_TEST_KILL_POINT=name[:n]` makes the store call
  `abort()` at the n-th time it reaches a write point (`meta-before-write`,
  `meta-half-slot`, `meta-before-sync`, `log-header-only`, `log-half-payload`,
  `log-before-sync`, `extend-mid`, `convert-log-before-rename`, `convert-between`,
  `convert-meta-before-rename`, `create-between`); `EXCHANGE_TEST_EXTEND_DELAY_MS`
  sleeps inside each extension, under the lock; `EXCHANGE_TEST_LOG_STEP_BYTES` sets
  the step. `tests/raft_files_v2_test.cpp` covers a torn slot at all 4,095 byte
  counts (the meta reader at each, a whole load at 12 of them), torn tails at every
  truncation point, zero padding, golden bytes, the sync counters, extensions
  against appends by timestamps, the spare file, each kill point and conversion;
  `test_replication.py`
  kills one replica of three at each write point while the group runs and checks
  that every acknowledged order is there once and the logs match and replay.
  Not covered: a power cut, and whether the journal commits are gone on a real
  NVMe ext4 disk (that needs a kernel probe, not part of this change). A power cut
  that loses a middle page of a batch spanning several pages (the pages after it
  written) leaves a bad record with valid records after it: corrupt by the scan
  rule, so that replica exits 3 and is restored from a peer, where a tear would
  have let it start.
  **Addendum 2026-12-23: as built.** Where the build reads the design note a
  particular way, why, and what pins it (tests in `raft_files_v2_test.cpp`; the
  hand mutants are in the PR 163 body):
  1. Slot choice: "never the slot holding the newest seq", not seq mod 2
     (conversion writes seq 1 into slot 0, so seq 2 by parity would overwrite the
     only valid slot). Load takes the newest slot as the current one, so the first
     save after a restart goes to the other. Pinned by
     `EachSaveGoesToTheOtherSlotAndTheHighestSeqIsLoaded` and
     `TheFirstSaveAfterARestartLeavesTheNewestSlotIntact` (newest in slot 0 and in
     slot 1, and a kill halfway through that save); mutants slot-always-0,
     slot-current, slot-lowest-seq, slot-after-restart-inverted and -constant.
  2. Preallocation: a rewrite's goal is the data plus twice the larger of the step
     (from the last interval, 256 KiB to the log step) and the last interval's bytes, so a steady stream of small intervals does not
     extend right after every rewrite. Most zeros are off the Raft loop: the loop
     fills a spare file the extender made, or with none ready writes the data and
     one 256 KiB chunk, and the extender writes the rest in 256 KiB chunks. The loop
     writes zeros itself in four cases only: a rewrite with no spare ready (that one
     chunk), a rewrite whose data outgrows its spare (the rest of its size), an
     append past the headroom (it extends the file itself, an extension stall), and
     at load (the conversion, and zeroing a torn tail).
     `ARewritesPreallocationCoversTheNextIntervalWithNoStall` pins that the loop
     wrote no zeros into a spare, that the extender then catches up with no stall,
     and that the next interval of the same size has 0 extensions and 0 stalls (in
     the same store and in one started on that file); it does not pin how soon the
     extender catches up while appends keep coming. `ARewriteFillsTheSpareFile...`
     pins the spare (one fdatasync and the rename's directory fsync, removed at
     load after a stop) and `ARewriteThatWaitsForAnExtensionInFlightIsAStall` the
     path with no spare; `RenameOverWithoutFsyncMakesNoSpare` the exception above.
     Mutants loop-zeroing, spare-ignored, spare-left-at-load, spare-on-rename-over.
  3. "The same append lock" for the LogSyncer is a `std::shared_mutex`: appends and
     syncs shared, extensions exclusive, so async appends never wait behind the
     syncer's sync; `fd_mu_` keeps the extender and a rewrite apart. Pinned by
     `AppendsNeverOverlapAnExtensionAndEveryWaitIsAStall` (timestamps) and
     `TheSyncerRunsBesideExtensions` (under TSan in CI); mutants drop-the-lock,
     write-past-durable-end, stall-not-counted-append and -rewrite.
  4. Scan rule, revised: the region is start + 16 + min(len, bytes left), so a
     record cut by the end of the file is torn, and a bad record is corruption if
     any valid record starts anywhere after it (term at least the last good term,
     len within the file, checksum right), whatever its len says. The note's
     "len, else 0" would refuse a len past the file but still read a len that fits
     and swallows later records into the zero headroom as a tear, dropping entries a
     quorum may have counted; the frame search refuses both. It costs nothing on a
     clean log and gives up as a find (refuse) after 64 MiB of checksums. Pinned by
     `EveryTruncationPointInsideTheLastRecordIsTorn`,
     `ARecordCutShortAtTheEndOfTheFileIsTornAndZeroed` (after a real kill at
     log-header-only and log-half-payload, the file cut mid-header and
     mid-payload: torn, zeroed, appends go on) and
     `ADamagedLenInAMiddleRecordIsCorruption` (a huge len, a high bit flipped, a
     swallowing len, a header of term 0, len 0 and crc 1: exit 3; the same damage in
     the last record is torn); mutants scan-corrupt-as-torn,
     scan-end-ignores-crc-field, continue-past-bad, torn-corrupt-inverted. Limits:
     damage to the last record's len cannot be told from a tear (nothing follows to
     find), and 16 zeroed bytes in the middle end the data like the zero header of
     a lost page (the note's step 4), so the records after them are zeroed as
     stale: both drop entries silently, as v1 did for the first.
  Also: start-up with `--raft-fsync` is a full fsync of the log and an fdatasync
  of the meta, no directory fsync; a meta of any size but 12 or 8192 and a slot or
  header with a valid checksum over another version exit 3
  (`AMetaOfAnyOtherSizeRefusesToStart`, `AnotherVersionWithAValidChecksumRefusesToStart`;
  mutants meta-size-unchecked, meta-version-unchecked, log-version-unchecked); a new
  replica writes the log before the meta (`ANewReplicaCreatesTheLogBeforeTheMeta`,
  kill point `create-between`; mutant meta-before-log). `GoldenBytes` fixes one
  slot, one header and one record against an independent CRC32C, and
  `ExtensionsWriteEveryByteOfThePreallocation` checks that the blocks cover the
  file (st_blocks; SEEK_HOLE and FIEMAP unwritten extents on Linux ext4/xfs; skipped
  on filesystems that may compress zeros), which kills the ftruncate mutant.
  What the loop pays per rewrite, measured by `test_a_log_rewrite_leaves_the_zeros_to_the_extender`
  (3 replicas on one runner disk, `--raft-fsync`, `--snapshot-every 40`, 800
  orders, about 20 rewrites per replica, slow passes logged from 5 ms; offload run
  51293105389, AMD EPYC 9V74, NVMe ext4, 5 runs per arm in rotated order). This
  build: rewrite mean 1.1 to 10.4 ms per replica, longest 1.8 to 99.5 ms; 0 to 5
  passes of 5 ms or more dominated by the rewrite (counted over every pass), and
  0 to 3 per replica with a rewrite of 20 ms or more (from the five longest
  rewrites; an earlier "0 or 1" was read from a pass list cut at 60 entries);
  0 to 15 extension stalls per replica, about as many as the mutant arm has (2 to
  17), whose rewrites leave the extender nothing to grow: the start-up growth of
  the live file, before the first spare. The mutant that writes the whole
  preallocation on the loop again: mean 32.5 to 51.0 ms, longest 61 to 153 ms,
  20 or 21 rewrite-dominated passes of 5 ms or more per replica, its five longest
  rewrites 30 ms or more in every replica-run. Chunks without the spare (the
  build before this one, as an arm): mean 2.9 to 21.5 ms, longest 6.4 to 242 ms, and
  185 to 481 extension stalls per replica (a 256 KiB chunk's write and sync,
  mean 1.6 to 6.8 ms each), which is why the spare exists: on run 51290167255
  (Intel Xeon 6975P-C) chunks alone cut the rewrite mean from 17.7 to 27.4 ms to
  1.6 to 4.0 ms but added 398 to 523 stalls of 0.5 to 1.4 ms mean per replica, about
  the same loop time per rewrite. The longest passes on the fix arm (up to 99.5 ms
  rewrite, 166 ms extend) are that runner disk, which also stalls a single fsync
  for 90 to 150 ms; the test therefore bounds the count of rewrite-dominated
  passes of 20 ms or more per replica (at most 3) and the median rewrite (bucket at
  most 8.2 ms), not the longest.
  Against v1 (main's build `1faecb7` beside this one on one runner, rotated, offload
  51328950257, 12 runs each, 3 replicas): in the same `--raft-fsync` configuration the
  rewrite's mean per replica was 0.46 to 1.62 ms (v1: 0.27 to 0.37 ms) and its longest
  0.64 to 11.39 ms (v1: 0.31 to 0.79 ms), with no extension stall. So v2 added loop
  time per rewrite. The split (strace -T on each replica's raft-loop thread; both
  arms from one binary through `--raft-files`, rotated, 8 runs per arm with the trace
  and 8 without; offload 51345566808, Intel Xeon 6975P-C, ext4 on device-mapper) put
  it in the rename into `raft.log`: 500 us a rewrite (v1: 42 us), against 49 us for
  the new file's fdatasync (v1: 155 us), 94 us for the directory fsync (v1: 77 us)
  and 14 us for the data writes (v1: 22 us). The loop closed the old file before the
  rename, so the rename dropped its last reference and ext4 freed its megabytes of
  preallocated blocks inside the call. The old descriptor now stays open across the
  rename and the extender closes it (`close_later`). After that (offload
  51347881386, Intel Xeon 6973P-C, NVMe ext4): the rename 44 us (v1: 339 us), the
  untraced rewrite mean per replica 382 to 961 us, median 407 us (v1: 975 to 2,580
  us, median 1,074 us), the longest 11.4 ms (v1: 20.1 ms), with 39 extension stalls
  in v2's 24 replica-runs. Not fixed, and for the A/B to settle: in this
  configuration (a rewrite every 40 orders, so an 8 MiB spare written and fsynced
  each time) v2's append fdatasync took 327 us per call traced on the first runner
  (v1's append fsync: 91 us) and 1.23 ms on the second (v1: 0.39 ms). Without fsync, the median per
  rewrite was 39 us on the default path (v1: 59 us) and 752 us with
  `--raft-rename-over` (v1: 106 us; the chunk of zeros written on the loop, then
  extension stalls in every run). With 4 busy loops on the runner (offload
  51329998778) those were 61 vs 88 us and 2.9 vs 0.76 ms. Under that load, main's own
  build failed `test_info_times_each_part_of_every_log_rewrite[swap]`'s lower bound
  (the parts at least a quarter of the step) in 8 of 48 replica-runs, and v2 in 11 of 48,
  with no extension stall in any: preemption outside the timed parts of a 60 to 90 us
  rewrite. That is the failure in PR CI 51325868704 (parts 0.27 ms of a 1.13 ms step).
  The test is unchanged here; the flake is a follow-up. Start-up still grows the live file from one chunk
  past the data to the goal in chunks, and appends in the first seconds after a
  start can wait for them.
- **Snapshots in the server.** Every `--snapshot-every` applied entries (default
  100,000; 0 turns it off) the Raft loop asks the shard for a state image and
  compacts the log up to the last applied entry. The image is the whole state
  machine, written by `Service::snapshot()` under the engine mutex: each book's
  resting orders in queue order (`OrderBook::resting()`), the risk engine's
  positions and live-order table, the market-data builder's last sequence
  number (its L2 totals are rebuilt from the restored books), the sequence counter, and how many messages and events the logs
  hold. `restore()` builds a fresh engine from an image and swaps it in only if
  every byte parses; `tests/state_image_test.cpp` cuts random and fixture flows
  at several points, restores into fresh objects, and requires the rest of the
  flow to produce byte-identical events and market data on both, with risk
  limits on, for both book types. On disk, `raft.snap` (index, term, length,
  CRC32C, image) is written to a temp file and renamed; then `raft.log` is
  rewritten to start with a header record (term 0: base index and term) and
  the entries after the snapshot. A crash between the two leaves a log whose
  base is at or below the snapshot, which the loader trims. On restart the
  replica restores its own image before applying anything, truncates
  `input.bin`/`events.bin` to the lengths the image records, and replays only
  the entries after it, so its logs stay byte-identical to before. A follower
  whose next entry was compacted away on the leader receives the image in an
  InstallSnapshot message (at most one in flight per peer every 200 ms; gRPC
  message limit raised to 1 GiB) and restores it the same way, but it never saw
  the history before the image: it starts a new log segment and records the
  segment's base in `logs.base`. By default the segment it replaces is
  dropped, so disk is bounded the way memory is; with `--keep-history` (audit
  and chaos runs) it is kept as `input.<base>.bin`/`events.<base>.bin`. The
  chaos harness passes the flag, stitches the whole history from every
  replica's segments, checks each segment against it at its offset, fails the
  run on any record no replica holds, and runs `replay` on the stitched input.
  (A 1,000-kill run without this could not be checked: by the end every
  replica had installed an image and none held the log from message 0.) Open market-data and drop-copy streams on a replica that
  installs an image are ended with the dropped flag, so clients resubscribe.
- **Timing: wall time, not loop passes** (design for this change). Until now
  `raft/host_clock.h` ran one tick per loop pass and dropped missed ticks, so
  that a stall of this node's own loop would not count as silence from the
  leader. Measured limit of that rule (2026-12-05): under macOS background QoS
  (`taskpolicy -b`, which every local test step uses) a 5 ms sleep woke after a
  median of 73 ms (p90 103 ms, max 184 ms; 209 of 296 wakes over 50 ms), so
  the loop ran about 14 passes a second. An election timeout of 10 to 20 ticks
  then took 0.7 to 1.5 s of wall time to fire, failovers in
  `test_replication.py` took 2.2 and 2.5 s against a 2 s bound, and coalesced
  wakeups lined the replicas up so a fresh cluster could go 5 s without a
  single leader. The 50 to 100 ms failover holds only while the loop wakes on
  time.

  The change keeps the core pure (it still counts ticks) and makes the host
  feed it wall time:
  1. **Arrival stamps.** The handler threads stamp each inbound message with
     its arrival time. A pass advances the node to each message's arrival
     time, hands it the message, and then advances to now. Ticks between two
     heartbeats are real silence and count; a stall of the loop while
     heartbeats were queued counts only up to the last heartbeat. A paused
     node (SIGSTOP) whose queue held nothing from the leader does time out on
     waking, but pre-vote still keeps it from deposing a leader the others hear.
  2. **Timeouts that follow the node's own loop.** With wall-time timeouts and
     every loop on a host waking every 100 ms, followers with a 50 to 100 ms
     timeout would depose a live leader between two of its heartbeats. So a
     node tracks g, in ticks: the width of its current pass, or the
     second-widest of its last 32, whichever is larger. (A pass here is one
     advance of the node: the clock feeds the ticks up to each queued message,
     then up to now, so a stall with heartbeats queued is several short
     advances, and only a stall with nothing queued is one wide one.) It scales
     its drawn election timeout by max(1, 2g / min) (capped at 200 ticks, 1 s),
     and counts a leader alive for max(min, 2g). The current pass counts in
     full because while a stall is being fed it is the only evidence of a late
     host; afterwards one outlier is dropped, so a single stall does not stretch
     the next 32 passes. While every pass is at most
     half the minimum timeout nothing changes, so a host that wakes on time
     and the simulator behave exactly as before. On a coalescing host the
     timeout becomes 2 to 4 wakeups instead of 10 to 20 passes, and the drawn
     spread scales with it, so replicas woken at the same instants still
     spread their candidacies. (An earlier draft also adapted to the gaps
     between the leader's heartbeats; in the simulator that stretched timeouts
     on ordinary network delay and drops, and it served only a leader slower
     than its followers, which is out of scope below.)
  3. The leader keeps heartbeating at once after a late pass (unchanged).

  Costs, both liveness only (no timer decides a vote or a term; there is no
  lease, read index or check-quorum):
  - Two or more wide passes within 32 keep the timeout scaled, up to the
    200-tick cap, and pre-vote refuses other candidates for as long (the alive
    window grows to the same cap). A leader that dies in that window is
    replaced after up to 1 s. It decays once the wide passes leave the last 32.
  - A node that was paused with nothing queued (SIGSTOP) wakes, feeds the whole
    pause, and may time out before it handles the heartbeats stamped at its
    wake. It then asks for pre-votes, the peers refuse, and no term moves. The
    cost is one refused pre-vote round. Handing over messages stamped within a
    tick of `now` before advancing would avoid it, but that is a heuristic, so
    it is not done.

  Tests (`tests/raft_host_clock_test.cpp`), all on simulated wall time:
  - A follower whose loop runs every 200 ms, with a dead leader, campaigns
    within 1 s (the old clock needed 2 to 4 s).
  - A node paused for 2 s (simulated: its queue is stamped at its wake, as
    after SIGSTOP) may ask for pre-votes on waking; both peers refuse, and no
    term or leader moves.
  - One 150 ms stall with nothing queued does not stretch later timeouts: a
    leader that dies after it is replaced on the drawn timeout (with the widest
    of 32 it took 31 ticks against at most 21). Two such stalls keep the
    timeout scaled.
  - Three replicas woken only at the same instants, k ticks apart (k = 15 is
    the measured 75 ms median; 30 and 40 cover the tail): across 20 seeds they
    elect one leader and keep it with no campaign against it.
  - Failover on that schedule, against the old clock emulated in the same
    test: medians are printed and the new one must be lower and within about
    12 wakeups.
  - Unchanged: a leader alone whose loop wakes up to 6 ticks late, with
    followers on time, keeps its seat. A leader that alone is much later than
    its followers' timeout is still replaced; adapting to the leader's own
    lateness would need it to advertise its cadence, which is not done.
  On Actions (Linux runners, which wake on time), chaos with 30 kills per side
  gave failover medians of 99.1 ms before and 79.0 ms after, a difference that
  is not significant; no extra elections on either side
  (`tools/tests/evidence/raft_wall_time_failover_ab.md`).
- **Known gaps.** Membership is fixed at start; the transport is unary gRPC
  rather than a stream (a stream since 17.5); a snapshot serializes under the engine mutex, so a very
  large book pauses matching for the time it takes to copy it (measured per
  run in the chaos output). These are the next pieces of the Jun to Aug column.

## 10. Budget pacing (as built)

The roadmap asks for pacing within 1% of the daily target over a 7-day run.
The first controller (bang-bang: nudge the multiplier by 500 bp per interval
toward the linear spend line) missed it badly: an advertiser whose demand in
the paced market is 20x its budget spends the whole budget before the
multiplier has slewed from 100% to 0%. `src/auction/pacing_sim` reproduces
that (27% of advertiser-days within 1%, 38% mean deviation).

- **Rate controller.** Every `pacing_interval` auctions the controller sets
  `multiplier = desired / demand`, where `desired` is the remaining budget
  spread evenly over the remaining auctions of the day and `demand` is the
  advertiser's estimated unthrottled spend per interval. One step lands within
  a few percent of the right multiplier; the remaining-budget numerator is the
  integral term, so past under- or overspend is corrected automatically.
- **Measured demand, not inferred.** Dividing observed spend by the multiplier
  it ran at is unbiased but useless at low multipliers (a 0.5% multiplier admits
  five bids per thousand; most intervals observe nothing and the estimate
  drifts). Instead the auctioneer, which sees every bid, charges each
  held-back bid its counterfactual clearing price: it would have won if it beat
  the admitted best under the same tie-break (higher, or equal and earlier),
  paying max(admitted best, reserve). Actual spend plus counterfactual spend
  is the demand for the interval, exact at any multiplier including zero, one
  comparison per held-back bid. It ignores competition between two held-back
  bids, which overstates demand slightly and makes the controller err toward
  underspend; the integral term absorbs it. The estimate is smoothed by a 1/2
  EMA; heavier smoothing (1/4, 1/8) was measured and is worse, because the
  intraday value curve moves demand faster than the filter follows.
- **Capped bids.** A bid above the remaining budget is bid at the remaining
  budget rather than rejected: it can still win at a second price it can
  afford, so the last few percent of a budget are spendable and spend can
  never exceed the budget by construction.
- **Day rollover.** `start_day()` resets spend and the day counter; the
  multiplier and the demand estimate carry over, so day 2 starts informed.
- **Limits.** Pacing is probabilistic admission, so the daily result is only
  as fine as one impression: an advertiser whose budget is worth 14 impressions
  misses by up to 7% and no controller can fix that (bid shading would). The
  controller needs at least 200 steps per day; at 20 steps per day the mean
  deviation is 1.3%. Both are shown by `pacing_sim` and stated in the README.

## 11. Auction service (as built)

`auction_server` is the real-time-bidding exchange the roadmap's last column
asks for: OpenRTB-shaped requests (`proto/auction.proto`: an impression with a
placement, a floor and a size; a `tmax`), demand-side bidders behind a `Bidder`
gRPC service, second-price clearing with budget pacing (section 10).

- **Fan-out under one deadline.** Each auction issues one `Bid` call per
  registered bidder through the gRPC callback API with the deadline set to
  `tmax`, then waits on a condition variable until every call completed or the
  deadline passed. gRPC fails the late calls with `DEADLINE_EXCEEDED` itself;
  anything still in flight at collection time is cancelled and counted as a
  timeout; a late answer finds its memory alive (the fan-out state is shared)
  and is discarded. A publisher therefore always gets an answer within `tmax`
  plus the auction itself, whatever the slowest bidder does.
- **Circuit breaker.** `--breaker-failures` consecutive timeouts or errors
  open a bidder's breaker for `--breaker-ms`; while open the bidder is skipped
  (counted as `skipped_open`), and when the window ends one probe call goes
  through: success closes the breaker, failure reopens it. A bidder with a dead
  backend costs the exchange one `tmax` per breaker window instead of one per
  auction. A bidder's TCP connection setup counts against its first `tmax`, so
  the exchange starts connecting at registration.
- **Deterministic core, non-deterministic edge.** Arrival order of bids is not
  reproducible, so the bids that arrived in time are sorted by advertiser (then
  price) before the auction, which runs under one mutex together with the local
  synthetic bidders' draws, the day rollover and the log append. The log holds,
  per auction, exactly the bids the auction saw and its outcome; `auction_loadgen
  --verify-log` replays it through a fresh `Auctioneer` and reports `identical`
  or `DIFFERENT`. The network layer decides *which* bids compete; the auction
  itself is a pure function of them. Same split as the matching engine's
  input log and event log.
- **Three throughput numbers, kept apart.** `auction_loadgen --inproc K` is the
  core alone (the roadmap's 1M auctions/s is a core and sharding number: one
  `Auctioneer` per shard, no shared state between shards); `--local-bidders N`
  on the server is the exchange with the gRPC front end but no bidder round
  trip; real `bidder_sim` processes add the round trip and `tmax`. Only the
  first two are bounded by this machine; the third is bounded by the bidders'
  latency and the loadgen's thread count (a synchronous loadgen thread blocks
  for `tmax` whenever a bidder times out, so `--threads` must exceed rate x
  `tmax`). All three are measured on a quiet machine only; the smoke numbers in
  the README are labelled as such.
- **Not built.** No OpenRTB JSON over HTTP (the protobuf schema mirrors the
  fields the auction needs), no creative or user-matching logic, no
  multi-slot requests, no exchange-side bid shading, fixed bidder set per
  process apart from `RegisterBidder`.

### 11.1 Throughput ceiling by layer (2026-12-15)

Measured with `scripts/auction_ceiling.py` on nine 4-CPU GitHub runners
(Xeon 6975P-C on six, EPYC 7763, EPYC 9V74 and EPYC 9V45 on one each). The
result is `bench/results/ceiling-auction-gha-49431811810-20261215.json`, and
`scripts/auction_ceiling_report.py check` recomputes its summaries. The server
had 20 local bidders. The load generator ran on the same runner, over one
channel, and its CPU is counted separately.

- **In process, the core** (on four of the nine runners, the sweep runners: Xeon 6975P-C
  on two, EPYC 7763 and EPYC 9V74). One process ran 1,356,080 to 1,831,483 auctions/s
  at 0.54 to 0.73 µs of CPU per auction. Four processes ran 3,659,834 to
  5,119,711/s together (the four sweep runners). The roadmap's 1M/s is met on
  one CPU.
- **Over gRPC.** The ceiling, the best round without errors, was 21,994 to
  35,579/s, and all 122 rounds had no errors. For each load-generator thread
  count, offering more than 40,000/s raised the rate by at most 8%. At the
  ceiling:
  - the server used 1.85 to 2.01 cores and the load generator 1.08 to 1.30;
  - the machine was 3.1 to 3.4 of 4 CPUs busy;
  - each auction cost 52 to 86 µs of server CPU plus 31 to 59 µs of
    load-generator CPU, 82.8 to 145.0 µs in all.

  No round's server went past 2.03 cores.
- **Where the limit sits: the gRPC layer, not the engine.** On each sweep runner
  the core's CPU per auction is under 1% of the server's. In perf samples of the
  server at 10,000 and 80,000/s offered (3 runners), `auction_server`'s own code
  is under perf's 0.5% cut every time. Of the samples:
  - the kernel takes 35.6 to 41.5%;
  - gRPC (libgrpc, libgpr) takes 35.2 to 42.8%;
  - Abseil takes 12.6 to 15.9%, of which 2.6 to 4.4% is `GraphCycles::GetId`
    (Abseil's mutex deadlock detection).
- **By construction.** At the cheapest server-plus-client cost measured
  (82.8 µs), all 4 CPUs carry at most about 48,000 auctions/s. The server alone,
  at 52 µs, would carry about 76,600/s. 1M/s over one unary call per auction
  needs 52 to 86 server cores plus the clients' cores.
- **Thread churn.** The service is the last sync gRPC server in the repository
  (the exchange moved off sync in `bench/predictions/2026-12-11-no-sync-grpc.md`).
  It runs with gRPC's default of 1 to 2 polling threads per completion queue.
  - Threads still alive at a round's end used 15 to 24% of the server's CPU, so
    the rest went to threads that started and ended within the round.
  - The machine created 0.24 to 0.44 processes and threads per auction (two
    runners, /proc/stat `processes`), in step with the auctions served.
  - That fits the sync server spawning a thread when its pollers are busy and
    ending it after, and the kernel's share (scheduler and futex symbols on top).
    It is not confirmed inside gRPC. It may also be why the server stops near 2
    cores with 0.6 to 0.9 of a CPU idle.
- **Not measured.** A load generator with several channels, clients on another
  machine, and batched calls (many auctions per RPC).
- **Target, restated (accepted 2026-12-15 by the control session that runs this
  work; Savi, who owns the roadmap, has not confirmed it yet).** The roadmap's original target,
  1M auctions/s through the service, is not reachable over unary gRPC on a
  4-CPU runner: at most about 48,000/s by the measured CPU cost. It is restated
  in two parts. In process, the target is 1M/s per core, and it is met at
  1,356,080 to 1,831,483/s. For the service, the report is its throughput per
  runner with its server CPU per auction, and no 1M/s target applies. The career
  roadmap file is not changed here.
- **Next.** `bench/predictions/2026-12-15-auction-callback.md`: the service on
  the callback API, with its predicted change in CPU per auction and ceiling,
  and the restatement of the 1M/s target. Done: section 11.2.

### 11.2 The service on the callback API (2026-12-15)

`auction_server` registers `Auction::CallbackService`, so no gRPC method is
sync. The generated class makes every method of the service a callback method,
including one added to the proto later, so the start-up check
(`has_synchronous_methods()`, exit 1) cannot fire for it; it would only if the
service moved to a sync or mixed base class. The checks that matter are the
Linux test for a `grpcpp_sync_ser` thread and the thread churn measured below.
The reflection plugin is gone with it, as in the exchange.

- **One auction.** `RunAuction` returns a `ServerUnaryReactor`. Shared state
  (`PendingAuction`) holds the request, the response, one call per bidder and a
  count of calls still out. The count starts at 1 for the handler itself.
- **Settling once.** `settle` runs exactly once, from whichever comes first:
  - the last bidder's callback;
  - a `DeadlineTimer` thread at the deadline plus 5 ms, which holds only a
    weak pointer;
  - the handler, when no call was started or all came back while it fanned out.

  `claim()` under the auction's mutex decides which. `settle` judges each call
  under that mutex, then runs `TryCancel` on the late ones with no lock held,
  then runs the auction and logs it as before and calls `Finish`. Cancelling
  outside the lock is a precaution: if a cancel ran that call's callback
  inline, the callback would take the same mutex. That gRPC does so is not
  confirmed (see Limits below).
- **Tests.** `tools/tests/test_auction_service.py` passes unchanged (timeouts,
  breaker, pacing cap, log replay). On Linux a new check finds no
  `grpcpp_sync_ser` thread after every method has run.
  `tools/tests/test_auction_deadline_timer.py` covers the timer path. There,
  `AUCTION_TEST_RPC_DEADLINE_EXTRA_MS` (test only) gives each bidder RPC a
  deadline 2 s after the auction's, so only the timer can settle an auction on
  time while a 600 ms bidder's call is still open. The test checks each reply
  comes within tmax + 250 ms, the first 5 auctions time that bidder out, its
  breaker opens, later auctions answer, and the log replays identically.
  `bidder_sim` counts calls cancelled under it, and every call to the slow
  bidder must be cancelled before its answer. The server must also report that
  the timer settled every auction that asked the slow bidder, and a 5 ms
  bidder that answers in time must report no cancel. Server mutants that arm
  no timer, fire it 2 s late, never cancel, or judge an open call as answered
  fail it. One that cancels under the auction's lock passes: in the builds
  tried (macOS, gRPC 1.85.4) it did not hang. Whether some gRPC build runs the
  callback inline is not known. Without the hook, `test_auction_service.py`
  checks the other side: each bidder RPC carries the auction's own deadline,
  so gRPC fails late calls first and the timer settles at most half of the
  auctions with a timeout (1 to 2 of 13 in three macOS runs). A server that
  gave the calls a later deadline left them to the timer (14 timer settles in
  the module's run, against 13 auctions with a timeout among the first 80) and
  failed it.

**Measured**. The A/B measured the server built at fd4ba88 (the result
records the built commit). The merged server differs from it in the
test-only deadline term (0 unless `AUCTION_TEST_RPC_DEADLINE_EXTRA_MS` is
set), a count of timer-settled auctions printed at exit, and comments.
`bidder_sim` differs too (it returns early on a cancel and counts it), but the
A/B never ran it: its bidders were in-process
(`bench/results/callback-auction-ab-gha-49619212732-20261215.json`;
`scripts/auction_callback_ab_report.py check` recomputes it). Three offload
runners each ran 3 pairs of the sync server (base) and this one (change), with
the first arm alternating. The runners were an EPYC 7763 and two Xeon 6975P-C.
`auction_ceiling.py` ran at 20,000, 40,000 and 80,000/s offered, with 64
load-generator threads.

- **Prediction score.** Six of seven held on every scored runner. Prediction 5
  (the server passing 2.10 cores) missed. Prediction 4 (a ceiling under
  50,000/s) held on the scored runners; the unscored EPYC 9V45 run below
  contradicts it.
- **Server CPU per auction at 20,000/s.** 0.5473 to 0.6504 of the base's, over
  all 9 pairs: 40.4 to 65.3 µs against 73.5 to 100.6 µs.
- **Ceiling.** 1.4376 to 1.6624 times the base's: 34,029 to 48,885/s against
  20,610 to 33,684/s.
- **RTT p99 at 20,000/s.** 0.3749 to 0.6759 of the base's (median over pairs).
- **Thread churn.** Gone: at most 0.001 processes and threads created per
  auction, against 0.2553 to 0.4258.
- **Answers.** No errors, and all 18 log replays identical.

**What limits it now.**

- **Not the server's CPU.** At the change's ceiling the server used 1.188 to
  1.217 cores, and gRPC's two callback threads (`nexting_thread`) 0.853 to 0.928
  cores together. The machine was 2.96 to 3.11 of 4 CPUs busy.
- **All calls in flight.** The rate was 0.95 to 0.99 of 64 ÷ RTT p50, so every
  load-generator call was in flight.
- **More client threads do not lift it.** An unscored cell (runs 49620505896,
  Xeon 6975P-C, and 49620531214, EPYC 9V45) ran 64, 128 and 256 threads at
  80,000 and 160,000/s offered.
  - The change's best rate rose at most 7.4% (Xeon: 50,321 → 54,053/s).
  - RTT p50 grew 3.6 to 4.4 times.
  - So a stage that uses no more CPU saturates. The candidates are the two
    callback threads (one of them may carry most of the 0.9 cores) and the
    load generator's one channel. They are not told apart yet: that needs a
    per-thread CPU split and a load generator with several channels.
- **Runner type matters.** The EPYC 9V45 runner reached 68,916/s at 64 threads
  and 72,044/s at 128, over the 50,000/s the prediction expected as a ceiling
  (pinned on the scored runners, where it held).
- **The 1M/s target.** The cheapest server plus load-generator CPU per auction
  measured was 39.0 µs (38.935, rounded up), in the unscored EPYC 9V45 run (49620531214), so 4 CPUs
  carry about 100,000/s at most. On the 3 scored runners the whole machine's
  CPU per auction at the change's ceiling was at least 62.0 µs, about
  64,000/s on 4 CPUs. The restatement in section 11.1 stands.

**Limits.**

- **An unexplained hang.** An early build of this server, which ran
  `TryCancel` under the auction's lock, once failed
  `test_auction_service.py` with 7 DEADLINE_EXCEEDED at the client. The build
  with the cancel outside the lock then passed it 42 runs in a row, and the
  sync base 30 of 30. The cause is not confirmed: a build with the cancel moved
  back under the lock passed it 12 of 12, the verifier's probe (timer at the
  auction's start plus `TryCancel` under the lock, gRPC 1.85.4 on macOS, one
  run) answered every call, and the lock mutant passes the timer test.
- **Bidders.** The A/B used in-process bidders only (`--local-bidders`), so no
  auction called a remote bidder. It measures the sync server's per-call
  threads going away, not the fan-out under load.
- **Not run.** The server under TSan or ASan with remote bidders.

### 11.3 Binary auction entry and shards on one runner (2026-12-17)

The roadmap asks for 1M auctions/s aggregate. The core does that in one process
(1,356,080 to 1,831,483/s on the 4 sweep runners of 11.1, 0.545 to 0.735 µs of CPU per
auction). The service over unary gRPC does not: the callback server topped out at
34,029 to 48,885/s on the 3 A/B runners of 11.2, with 24.4 to 35.1 µs of server CPU per
auction at the ceiling. 1M/s is 20.5 to 29.4 times that. A 4-vCPU runner has 4.0 µs of
CPU per auction at 1M/s for the core, the log, both ends of the transport and the
kernel, so the front end has to cost about a tenth of gRPC's.

**What was built.**

- **EBA1** (`src/auction/auction_entry.h`): EBO1's 16-byte header (type 4 request, 5
  response, `client_tag` echoed), a 32-byte request body (floor, tmax, integer
  placement, site and user, w, h) and a 40-byte response body (seq, clearing price,
  winning bid, winner, asked, received, timed out, admitted, sold). Fixed sizes; a
  frame of the wrong length or type, nonzero flags or reserved bytes, or a negative
  floor ends the connection.
- **One loop for both wires.** `binary_server.h` is `BasicBinaryServer<Codec>`; a
  codec gives the request type, a parser and the order trace's symbol.
  `BinaryServer` is `BasicBinaryServer<binentry::Codec>`, so order entry is unchanged.
- **The server.** `auction_server --binary-port P [--binary-threads K]` serves EBA1
  beside gRPC. The deterministic part of `settle` (local draws, sort by advertiser,
  `Auctioneer::run`, seq, log, counters, day rollover) is `run_locked`; gRPC auctions
  and binary batches both call it. A binary read batch takes the locks once and runs
  each request in order, so a connection's answers carry consecutive seqs when it is
  the only client. With `--binary-port` the server takes in-process bidders only: it
  refuses `--bidders` and fails `RegisterBidder`. At exit it writes
  `counters.json` (auctions, binary requests, settled, responses) to the log dir.
- **The log** (`src/auction/auction_log.h`) moved out of the server and writes each
  record with one call through a 1 MiB buffer; the bytes are the same.
  `auction_loadgen --inproc K --log F` writes it from the core loop.
- **The client.** `auction_loadgen --mode binary --targets ...` drives S shards from one
  process, auction i to shard i mod S, open loop: a sender wakes every `--tick-us`
  (50) and sends what is due, one send per connection; a poll() reader checks each
  connection's answers come back in request order with seqs 1, 2, 3, ..., and writes
  them to `responses-<i>.bin`. `--verify-log LOG --responses F` replays the log and
  checks every answer against it at its seq. The aggregate rate is the answers over
  the time from the first intended send to the last answer, one window for all shards.

**Why this and not batched gRPC.** A `RunAuctions` call with 256 auctions would keep the
proto, but its per-item protobuf cost (four strings and a nested message each) was not
measured, and a guess puts it near the whole budget. EBA1 reuses a loop that is already
tested for backpressure, in-order release and malformed frames, and EBO1 cost the
exchange server 0.27 to 0.37 of gRPC's CPU per order at 50,000 orders/s (section 17). A
batch would also answer only when its slowest auction settles: up to `tmax` for every
auction in it once remote bidders are back.

**Limits, by design.** Bidders are in process at these rates: 20 remote bidders would
mean 20M bid calls/s, a fleet. EBA1 carries integer ids where the proto has strings.
Each shard paces its own budget share (daily budget ÷ S); if each paces its share
within 1%, the total is within 1%. Client and shards share one runner over loopback.
The prediction and its outcome are `bench/predictions/2026-12-17-auction-1m.md`.

**Result (2026-12-18).** 7 of 7 claims held on 3 runners (one EPYC 7763, two Xeon
6975P-C; `bench/results/eba1-auction-1m-gha-50266799034-50266822357-50266846485-20261218.json`).
Two shards answered 1,049,960 to 1,049,980/s at 1.05M/s offered, with response p99 0.377 to
1.049 ms. All 375,750,000 answers of the 63 binary rounds matched their shard's log.
Server CPU was 1.061 to 1.789 µs per auction, 0.045 to 0.057 of the gRPC front end's. Two
things the claims do not show:
- **The EPYC 7763 is the narrow one.** Its server cost is 1.6 to 1.7x the Xeon's, and
  at 1.5M/s it kept the rate but not the latency (p99 60.8 to 121.6 ms, against 0.72 to
  1.70 ms on the Xeons). At 2.0M/s it fell to 1.12 to 1.14M/s with fewer busy cores than at
  1.5M/s, not explained.
- **Shards set the ceiling.** One shard (one worker thread) kept up to 750k/s (EPYC) and
  1.05M/s (Xeon), 0.51 to 0.53 of two shards' ceiling, while the core alone runs 1.36M
  (EPYC) to 1.85M/s (Xeon) on one CPU. Whether `--binary-threads` lifts a shard's ceiling
  was not measured.

## 12. Pre-trade risk (as built)

`RiskEngine<Eng>` (`src/exchange/risk.h`) wraps the matching engine: before a
New or Replace reaches the book it checks order quantity, notional at the limit
price (or the touch, for market orders), the worst-case position (current
position plus same-side resting quantity plus this order) and the open-order
count against the account's limits; a breach is a `Rejected` event with reason
8 to 11 and nothing reaches the book. After the engine runs it tracks fills,
cancels and replaces to keep position and open quantity current. The server
and `replay` both run the wrapper (flags `--max-order-qty`, `--max-notional`,
`--max-position`, `--max-open-orders`, 0 = off), so a risk-enabled shard's
event log replays byte-identically when `replay` is given the same flags; with
every limit at 0 the wrapper only tracks and the determinism fixture is
unchanged. Limits are process-wide today (`set_limits` per account exists in
the class but has no RPC); a per-account limits API and kill switch are the
next step.

State is per account only: signed position and open buy and sell quantity per
symbol, and the open-order count. The wrapper keeps nothing per order. Before a
replace it reads the original order (account, side, remaining, filled) from the
book with `book().find()`; after the engine runs it reads, for each event, the
order's owner as the book saw it when it emitted the event (`EventSink::owners`,
an opt-in vector of `Owner` parallel to the events and outside the 48-byte log:
the maker of a trade, the cancelled order, the original of a replace). The
book builds an `Owner` only behind `out.tracking()`, so the bare engine pays
one predictable branch per event. Accounts are a pointer table indexed by
account id up to 2^17 (SDK ids, gateway ids and FIX CompID numbers all fall
there) with a hash map above it.

The first version kept its own per-order index (two `unordered_map`s keyed by
`(symbol << 48) ^ id`). On the bench flow, about 320k resting orders by the
end, that second random-access index pushed the engine's own id-map lookups out
of cache: an interleaved A/B against the commit before risk measured about
6M msgs/s against 28M, byte-identical output
(`bench/results/ab-risk-20261204T030300Z.json`). Its key also collided across
symbols because SDK order ids carry the account in bits 48 and up. The rewrite
runs at about 21.6M msgs/s with the wrapper in the path. Tests: the collision
case, and a differential test of the account totals against a per-order
reference over random flows with cancels, replaces, IOC and market orders,
checked after every message (three mutants of the tracking code all fail it).

## 13. Websocket market data (as built)

The roadmap's feed has two legs: multicast-style UDP in-cluster (section on
`md_udp.h`) and websocket externally. `md_ws_gateway` is the external leg, a
separate process like the FIX gateway so the shard never holds a slow public
client. It subscribes to each shard's gRPC `SubscribeMarketData` stream (one
reader thread per shard), maintains an L2 book per symbol from the snapshot
levels and deltas, and owns every websocket connection on one poll() thread:
handshake (SHA-1 and base64 implemented in place; the RFC 6455 sample key
produces the RFC's sample accept value), text frames out, ping/close frames
in. A new client gets a snapshot of each subscribed symbol from the gateway's
own books (`snapshot_begin`, `snap` levels, `snapshot_end`) on the poll thread,
then the live stream, so no update is missed or duplicated between the two. A
client whose outbound buffer exceeds `--max-buffer-bytes` gets a close frame
(1009) and is dropped: the same slow-subscriber policy as the gRPC stream and
the UDP feed's gap detection, chosen over unbounded buffering. A closing
connection (that cut, the echo of a client's close frame, a socket error) is
flushed like any other and closed once its close frame is out, or
`--close-timeout-ms` (default 5,000) after it started closing, with whatever is
still unsent, so a client that never reads again does not keep its socket; 0
waits for the close frame however long (the behaviour before 2026-12-25).

Test: two websocket clients and the shard's own gRPC stream see the same
(seq, type, side, price, qty) sequence for a symbol; snapshot carries the
resting levels; an unsubscribed symbol never appears. Fan-out to 1,000
subscribers at p99 under 2 ms is the roadmap metric and waits for a quiet
machine; the design choice that matters for it is one writer thread with
non-blocking sockets and a shared pre-framed byte string per update (one
`frame_text` per update, appended to every subscriber's buffer).

### 13.1 Measuring the websocket leg (design, 2026-12-11)

**Question.** Does the external leg meet the roadmap's fan-out target, 1,000
subscribers at p99 under 2 ms, measured the same way as the gRPC and UDP legs?
The UDP leg met it on two of three CPU models (README); gRPC streams missed it.

**Client.** `md_fanout --client ws --ws HOST:PORT --ws-threads T`. Each of N
subscribers opens one TCP connection to `md_ws_gateway`, sends the upgrade, and
is ready once it holds every symbol's `snapshot_end`. After the upgrade the
sockets are non-blocking. Connection i is read by thread i mod T, through the
same epoll loop as the UDP client (`reader_loop<Sub>`). Each thread reads until
EAGAIN and parses every complete frame, keeping a partial one for the next read.
Each frame is stamped with the time of the read that completed it. An `l2` or
`trade` frame's `seq` is matched to the order that caused it, exactly as a gRPC
update or UDP packet is. A close frame (the gateway's slow-consumer cut-off), EOF
or a malformed frame marks that subscriber dropped, so the run is INCOMPLETE.
`mdfanout` starts the gateway on the variant's port for each run, subscribed to
that run's shard, and samples its CPU next to the shard's and the client's.

**Where the time should go.** An order's update goes from the shard to the
gateway over one gRPC stream. The reader thread updates the book, writes the
JSON and wakes the poll thread. The poll thread frames each update once, appends
the frame to every subscriber's buffer, and then calls `write()` once per
connection. At N = 1,000 that is 1,000 loopback TCP sends per drain, one after
another on one thread. Each send runs the TCP stack, the loopback delivery and
the reader's wakeup. The UDP cost study measured the kernel's multicast copies at
0.43 to 1.07 ms per 1,000, all made inside one `sendto`. A separate TCP send per
connection should cost a few times that per copy. The expected bottleneck is
therefore the gateway's serial write pass, and the spread from the first
subscriber to the last should grow about linearly with N.

**What one runner changes.** The shard, the gateway and 1,000 clients share one
4-vCPU runner. There is no network hop, so a real external client would see more
latency. The clients' CPU competes with the gateway's, which can make the
gateway look slower than it would be alone. The README labels the number with
both conditions.

**Levers if it misses (noted, not built):** K writer threads in the gateway, each
owning N/K connections and taking every frame; or one `writev` per connection
when a drain holds several frames (it already makes one `write` per connection
per drain).

## 14. Order id history and the status query (design; PR 1)

### 14.1 Problem

1. The engine's `DuplicateOrder` check looks only at resting ids (`ids_`). An id
   whose order filled, was cancelled, was replaced away or was an IOC can be
   entered again. So no client can safely retry a timed-out New with the same
   id: if the first attempt filled, the retry is a second order.
2. A FIX gateway with a PendingNew the drop copy never settled
   (`pending_unresolved`) cannot learn whether the shard ever saw the order. The
   same holds for a cancel or replace stuck pending (`pending_x_unresolved`).
   "The shard does not know this id" is not a final answer while the original
   message can still arrive.

### 14.2 Id history in the book

Every `OrderBook` remembers the ids it has accepted (a New that is Accepted, a
Replace's new id) and the ids fenced by a status query (14.3), each with the
shard sequence number at which it was remembered.

**Which sequence number.** It is the seq of the event that remembered the id
(the Accepted, Replaced or Status event). That is the engine's one per-shard
event counter, the same seq every event carries on the drop copy. So the seq a
gateway records from its drop copy and the seq in the history are the same
counter. It is state-machine state: every replica applies the same entries and
gets the same seqs. A snapshot image stores it (`state_io.h` already writes the
event seq), so an installed snapshot continues it, and a leader change does not
touch it. An unreplicated shard restarted without its state starts the counter
and an empty history together. A gateway that sees its drop copy's seq go
backwards treats that as such a restart: for orders sent before it, `Fenced`
proves nothing and the outcome stays unknown.

- **Store, as built** (`src/exchange/id_history.h`). Two generations, each an
  append-only ring of N (id, seq) slots (16 bytes), a fence bitset (one bit
  per slot; ids are `(account << 48) | n`, so no bit of the id itself is free)
  and an open-addressing index of at least 2N slots (a power of two, 8 bytes
  each: ring position plus one, 0 = empty, and 32 bits of the id's hash, so a
  probe compares the hash before it reads the ring). Ids append to the current
  generation; when it is full the older one is dropped whole (count reset, its
  index and fence bits cleared with one `memset` each) and becomes the current
  one. Nothing is ever deleted from an index.
- **The common case does no hash work.** A first design (one FIFO ring, one
  index probed and updated on every New and Replace) cost 25 to 37% of replay
  throughput on Actions, and still 25% at N = 1,024, so the cost was the fixed
  per-message work, not cache misses. Clients issue ids in increasing order per
  prefix (`id >> 48`: an SDK account, a FIX gateway, gen-flow's 0), so the
  store keeps a watermark per prefix (1,024 slots, linear probe, at most 16
  probes, plus a cache of the last slot hit): an id above its prefix's
  watermark was never remembered, and the check is one compare. Only an id at
  or below the watermark, or a Status, needs an exact answer; then each
  generation's index is built from its ring up to the current count (with
  prefetch) and probed. A prefix that finds no watermark slot sets an overflow
  flag, after which every lookup goes to the index: slower, never wrong.
- Id 0 is reserved (`types.h`), and New and Replace reject it
  (`DuplicateOrder`), so it never enters the history. A Status on id 0
  answers `Fenced` without inserting anything.
- **Default N = 2^15 = 32,768, sized from correctness, not throughput.** A
  retried New, or a gateway's Status for an order whose Submit timed out, must
  reach the book while its id is still remembered. The window is a contract
  with the gateway, not a measurement: 14.4's Status sender (the next PR; the
  gateway at this point ignores Status events) asks 2 x `--submit-deadline-ms`
  (2 s) after the order went pending, and the Status itself may take one more
  deadline, so 6 s (`kRetryWindowMs`); that PR checks its deadline against it.
  The rate is the competition ladder's busiest rung
  (`bench/results/ladder-rates-47419440161.json`: 50 bots, 1,746 messages/s of
  which 1,000 were News, over all 8 symbols, a 10-minute average), doubled and
  taken as if it all hit one symbol: 2,000 New/s (`kPeakNewRatePerSymbol`). An
  id is kept for at least N newer ids, so N must be at least 2,000 x 6 = 12,000;
  the default doubles that and rounds up to a power of two. `types.h` holds the
  arithmetic and a `static_assert` that the default covers it twice;
  `tools/tests/test_refbook.py` pins the C++ default to `wire.ID_HISTORY`.
- **Startup refuses a history that is too short.** `exchange_server` takes
  `--retry-window-ms` (default 6,000) and `--peak-new-rate` (per symbol,
  default 2,000) and refuses, with the size that would do, any `--id-history`
  below rate x window. A deployment with faster clients or a longer gateway
  deadline states them, and the server sizes against them; the server cannot
  measure the rate itself without a clock in the state machine.
- **Memory at the default:** two rings of 512 KiB, two indexes of 512 KiB, 8 KiB
  of fence bits and 16 KiB of watermarks per symbol (about 2 MiB), all from
  `calloc`, so pages a book never touches cost nothing: the rings commit as ids
  arrive, an index only if a lookup ever needs it. `BookConfig::id_history`
  sets N; `exchange_server --id-history N` and `replay --id-history N` pass it
  (every replica of a shard, and the replay of its log, must use the same N).
- **Retention rule.** An id is remembered until at least N and at most 2N - 1
  newer ids have been remembered on its symbol (its generation is dropped when
  the generation after the next one starts). At the design rate that is at
  least 16 s; at the average of the ladder rung that requested 200 bots (it ran
  169: the memory cap; about 175 messages per symbol per second) about 3 minutes. Flooding sessions faster than the declared rate
  can cut it below the retry window; 14.3 makes that cost an "unknown" answer,
  never a wrong one.
- **Per symbol.** The shard has no sessions, and ids are unique per symbol.
  Per account would let memory grow with the number of accounts.
- **Measured cost.** On x86 Actions runners (AMD EPYC, one CPU, 12 shuffled
  rounds, paired against main built in the same job, with main against a
  second build of itself as the noise floor) the history at the default N
  runs at 0.79 to 0.82 of main on the fast book and 0.88 to 0.91 on the map
  book with ids in order, and 0.68 to 0.71 / 0.79 to 0.80 with 8% of ids late
  (`bench/results/idhist-ab-actions-20261205.json`, run 47563810271). On the
  M4 README slot it costs about 4% on the fast book and 3% on the map book
  (0.961 and 0.966 over 20 interleaved rounds, main against itself 1.000;
  `bench/results/ab-idhist-m4-20261205T2117Z.json`). Diagnostic builds put
  about 5 points in the ring append and about 10 in the per-New bookkeeping
  (watermark compare and raise, counters); the runners expose no perf
  counters, so that split comes from the variants, not instruction counts.
  `OrderBook::status` is `[[gnu::cold, gnu::noinline]]`: inlined into
  `apply()` it cost about 7 points on the order path.
- **Negative results.** Ten variants meant to make it cheaper, each paired
  against main on two runners; none closed the gap, so none is here:
  prefaulted rings, `mmap` rings and 2 MiB huge-page rings (within noise of
  `calloc` and of each other); a ring without seqs (8-byte slots), alone and
  prefaulted (no better); non-temporal stores for the ring (worse in order and
  with late ids); an inline fast path with the slow paths out of line (noise);
  letting the watermark also skip the resting-id lookup (proven correct first,
  by a load fuzz with probes around every mark and a mutant that does not
  raise marks on load, caught on both books, but no faster); a smaller N
  (2^16, 2^14, 2^12: no change outside noise, and N is sized by the retry
  window anyway); and a per-prefix window of the last 4,096 late ids (late ids
  cheaper, 8% late on the fast book 0.72 to 0.82 against 0.62 to 0.69, but 3
  to 4 points worse in order; late ids are rare in every flow we generate, so
  it is measured and parked on `claude/idhist-window`).

**Duplicate check.** A New or Replace whose id is in the history is
`Rejected(DuplicateOrder)`, as a resting duplicate is today. This changes a
matching rule, so `tools/exchange_tools/refbook.py` changes the same way.
`fixtures/flow_20k.bin` reuses none of its 15,642 New and Replace ids (checked
by me and by the verifier), so the duplicate rule cannot move its event hash.
Other tests reuse an id after a fill or cancel on purpose; the full ctest,
the determinism gate and the refbook differential run before any claim that
nothing else moved, and each test that changes is named in the PR.

**State image.** `save_book` writes N, then the history oldest first (the
older and current generation counts, a dropped flag, then id, seq and fence bit per id;
at most 17 bytes x (2N - 1), about 1.1 MiB per symbol at the default), keeping generation boundaries so a
restored book evicts at the same points; `load_book` checks the shape (one
partial generation and nothing dropped, or a full older one and a non-empty
current one), strictly increasing seqs and unique non-zero ids, and refuses a
history saved with any other N (it would evict at other points: a silent
divergence between replicas). N is 1 to 2^30 (index slots hold ring positions
as uint32); `replay` and `exchange_server` refuse anything else. Indexes are rebuilt lazily, so a snapshot install does
not carry them. The image magic moves to `EEXIMAG2`: an image without the
history is refused, never read as an empty one. `tests/state_image_test.cpp`
gets a case. The history enters the determinism hash through the events it
changes.

### 14.3 Status query

`MsgKind::Status = 3` (proto `OrderRequest.Kind.STATUS = 3`, appended). A
`Message{kind=Status, symbol, order_id, account}` goes through the same path as
orders: logged in `input.bin` and, on a replicated shard, committed through
Raft before it is applied. The answer is the event its application produces,
never a leader-local read, so it is ordered against the original Submit.
**Status is a write:** it can insert into the history.

The engine answers `EventType::Status = 5` (appended after `Replaced = 4`):
id1 = the id, aux = state, qty = remaining, price = limit price, id2 = the
oldest retained seq (below).

| State | Meaning |
|---|---|
| `Resting` | on the book; qty and price are its remaining and limit |
| `Done` | in the history as accepted, no longer resting: filled, cancelled, replaced away or IOC. The history does not keep which (14.6). |
| `Fenced` | not in the history. The query inserts the id as fenced, so the original, if it ever arrives, is `DuplicateOrder`. |

**What `Fenced` proves.** "Not in the history" means either "never accepted"
or "accepted and evicted". The answer carries in id2 the seq of the oldest
id still remembered once a generation has been dropped (0 before that: nothing
has been evicted). Every id remembered at or after that seq is still there,
because a drop removes the oldest generation whole. The gateway records
the shard's seq when it sends an order (the last seq its drop copy has seen
from that shard). An order accepted after that send has a larger seq. So if
the oldest retained seq is at or before the send seq, nothing that order could
have produced was evicted, and `Fenced` means "no accepted order for this id". That is either an order
that never reached the shard, or one the shard rejected (risk, validation,
bad quantity): only an Accepted New or a Replace's new id enters the history.
Either way the order is not live and never will be. If it is after, the gateway
reports the outcome as unknown, not as a reject.

A second query of a fenced id answers `Fenced` again (the bit is kept), so
queries are idempotent and safe to retry. Each Status that fences uses a
history slot, so a Status flood evicts like a New flood; the oldest-retained-seq
rule above ("What `Fenced` proves") turns that into "unknown" answers, not wrong
ones. The Status event is in the event log
(replay reproduces it) and in the caller's Submit response. `route_executions`
gives it no owner, so it is not on the drop copy; market data ignores it.

**Trust model.** Ids are predictable, and the shard does not authenticate, so
any gRPC client can pre-fence another account's next ids and turn its New into
a `DuplicateOrder`. That is the trust model the shard already has (any client
can cancel any order today): the gateways are the trust boundary, and the
shard's gRPC port is not for untrusted clients. The FIX gateway only queries
ids it allocated itself.

### 14.4 Gateway use

- **PendingNew unresolved after 2x `--submit-deadline-ms`** (a sweep in the poll
  loop): Status on its id.
  - `Fenced`, and the oldest retained seq is at or before the send seq:
    ExecutionReport Rejected (150=8, 39=8), Text "no accepted order for this
    id". The ClOrdID stays used. (If the shard did reject it and the drop copy
    lost the reject, Rejected is still the right outcome; only the reason is
    lost.)
  - `Fenced` otherwise: the order stays pending; the exit stats count it
    under `pending_unknown`.
  - `Resting`: ExecutionReport New with LeavesQty from the answer. If part of
    it filled, Text says fills were missed (14.6).
  - `Done`: the drop copy lost the order's events (a stream gap). The gateway
    reports from the events it does hold. Without them it says "closed, reason
    unknown" in Text (status 39=4 is not claimed) and counts `pending_lost`.
- **Pending replace**: Status on the new id. A sound `Fenced` means no
  accepted replacement under that id (never arrived, or the engine rejected the
  replace), and the replace can never apply: OrderCancelReject 102=0, drop the replacement. `Resting` or
  `Done` means it applied; with a drop-copy gap the gateway reports Replaced
  without the trades.
- **Pending cancel**: a cancel carries no id of its own, so it cannot be fenced.
  The gateway re-sends the cancel (a second cancel of a gone order is an
  UnknownOrder reject, kept internal and never forwarded as 35=9), then queries
  the target.
  - `Resting`: re-send the cancel and query again, one `--submit-deadline-ms`
    apart, up to 3 tries in all. The tries start after the 2x deadline sweep
    fires and are not counted inside it, so a cancel is unresolved for at most
    about 5x the deadline before the reject below.
  - `Done`: if the gateway holds the order's Cancelled, Cancelled. If it holds
    a fill that closed the order, too late (102=0). Otherwise "closed, reason
    unknown" in Text: a filled order is never reported Cancelled.
  - After 3 tries: OrderCancelReject whose Text says the outcome is unknown,
    since the order may yet be cancelled.
- **OrderStatusRequest (35=H)** from a client: ExecutionReport 150=I with the
  gateway's own record. If the order is pending, the gateway first runs the
  query above, so a client can force the resolution.

### 14.5 Tests and readers to update

- **Engine, both level containers.** A New reusing a filled, cancelled, IOC or
  replaced-away id is `DuplicateOrder`; an id evicted after N newer ids is
  accepted again (small N). Status returns `Resting`, `Done` and `Fenced`; a
  fenced id's late New is `DuplicateOrder`; the oldest-retained seq is 0 until
  a generation is dropped and moves with each drop after.
- **Refbook differential.** The same rules across random flows with id reuse.
- **State image.** The history round-trips with its generation boundaries, and
  a restored replica rejects the same duplicates.
- **Gateway.** The shard test hook drops (not delays) a New: after the sweep
  the client gets one Rejected and the shard log has no Accepted. A hook that
  delays past the sweep: `Fenced` first, then the late original is
  `DuplicateOrder` in the log, and the client saw exactly one outcome. A tiny
  N with a flood between send and query: the answer is unknown, not Rejected.
  A pending cancel whose order filled during a drop-copy gap is never reported
  Cancelled. 35=H on a pending order resolves it.
- **Full runs.** ctest, the determinism gate and the refbook differential, with
  any changed expectation named.
- **Readers of the new kind and event type.** Each must pass a Status message or
  event through or ignore it, never fail on it: `src/exchange/event_sink.h`,
  `market_data.h` (and the UDP encoder), `risk.h`, `src/replay/main.cpp`,
  `src/server/server_main.cpp` (`route_executions`), `fix_gateway_main.cpp`,
  `loadgen_main.cpp`, `sdk/cpp/examples/mm_bot.cpp`,
  `sdk/python/exchange_sdk/wire.py`, `chaos.py`, `leaderboard.py`,
  `tools/exchange_tools/wire.py`, `refbook.py`, and the tests that decode
  events (`test_exec_stream.py`, `test_refbook.py`, `test_risk.py`).

### 14.6 Limits

- **Retention is a count.** Past N to 2N - 1 newer ids on its symbol, an old id
  can be reused, and a query about it answers "unknown" rather than a verdict.
- **Ids out of order cost a lookup.** A client that issues ids below its own
  watermark (reusing old ids, or counting down) pays an index build and probe
  per message; more than 1,024 prefixes on one symbol makes every client pay
  it. The answers stay exact.
- **`Done` does not say how.** Keeping a terminal reason would cost a probe of
  the history on every fill, cancel and replace on the hot path. Without
  it the gateway relies on the drop-copy events it holds and otherwise says
  "reason unknown". If that proves too vague in practice, the reason bits are
  the next change, measured first.
- **Fills missed in a drop-copy gap.** `Resting` and `Done` tell the gateway
  that fills were missed, not which ones; Text says so. Not replaying the gap is
  an existing limit (`drop_copy_reconnects`).
- **No authentication on the shard** (14.3, trust model).

## 15. rkv client (as built; step one of the LogStore seam)

The LogStore seam will let a replicated shard keep its Raft log in an rkv
cluster (Savi-Swar/storage-engine) instead of local `raft.log` files. Step one,
here, is only the client: `src/rkv/` speaks rkv's client wire protocol
(storage-engine `docs/protocol.md`) and nothing in the server uses it yet.

What it covers:

- **Codec** (`codec.h`): unsigned LEB128 varints (a tenth byte above 1 is
  refused rather than wrapped), byte strings, frames (`u32 LE len | tag |
  payload`, a length of 0 or above 256 MiB refused), Hello, the requests Put,
  Delete, Get and Scan with the optional session trailer, and response bodies 0
  to 7 and 9. Decoding is total: truncated or malformed input is an error, a
  count larger than the bytes left is refused, a count reserves at most 1,024
  elements up front (an empty `Kvs` pair is 2 bytes on the wire and 48 in
  memory), and trailing bytes are an error.
- **Client** (`client.h`): blocking, one shard, one connection, one request in
  flight. Optional Hello with the expected cluster id. `NotLeader` with a hint:
  move there at once. After more hints in a row than the configured list holds
  it backs off, counted against the configured list (hints never grow it), so
  stale nodes cannot ping-pong and a node naming new addresses cannot hold it in
  a connect loop; at most 8 hinted addresses are remembered, oldest forgotten
  first. No hint, a connection error, or `Timeout`: next replica after a backoff
  of 10 ms doubling to 200 ms. Every socket wait and backoff is clipped to the
  caller's deadline (name resolution is not; see below). Every Put and
  Delete carries the session trailer (random 64-bit session, seq 1, 2, 3, ...),
  and a retry keeps its seq, so a write whose reply was lost is applied once.
  `Error` is returned as rejected at once. `WrongShard` and `Frozen` are decoded
  and returned as their own error kinds, not followed. A request whose frame
  would exceed 256 MiB is refused before anything is sent (`TooLarge`) and
  takes no seq.
- **Driver** (`rkv_client_driver`): the conformance kit's JSON-lines contract,
  including `RKV_DRIVER_BREAK=no-session` for the negative control.

What it does not cover: sharded routing (no shard map; a split cluster answers
`WrongShard`), transactions, admin requests (split, membership, merge, Status),
non-blocking or pipelined I/O, and use from several threads at once.

Pending and known limits: on a `Timeout` reply the client moves to the next
replica, as the pinned doc (storage-engine 410babf) says; the reference client
asks the same replica again and storage-engine PR 64 corrects the doc, so the
rule changes with the re-pin to it. The deadline is checked when a socket wait
times out, so a peer that keeps sending frames with other request ids can hold
a call past it. `getaddrinfo` blocks and is not clipped to the deadline: a host
name that resolves slowly can overrun it (numeric addresses never wait on it). A
reply's body buffer is sized from its 4-byte header (up to 256 MiB) before the
body arrives, as in storage's reference transport, so a peer can make the
client allocate that much. `connect_timeout` has no test: it needs an address
that swallows SYNs, which a test cannot count on. The live runs used storage-engine 410babf, whose request decoder
allocates from a count read off the wire (fix in progress there), so they show
conformance, not robustness of the cluster against malformed input.

Tests: `tests/rkv_codec_test.cpp` encodes every golden frame vendored in
`fixtures/rkv/` to the same bytes and decodes it to the same fields (a field the
codec does not model fails the test), refuses every truncation of each, and
decodes random and corrupted frames (meaningful under ASan).
`tests/rkv_client_test.cpp` runs the retry rules against in-process fake
servers: seq kept across a lost reply and across `Timeout`, hint following,
backoff sequence and cap, deadline with a dead address and with a silent server,
`Error`/`WrongShard`/`Frozen` not retried, stale replies skipped, Hello,
`rpc_timeout` per attempt, a `Timeout` reply moving to the next replica, a
backoff clipped to the deadline, a non-response frame dropping the connection,
new hints on every reply, and an oversized request taking no seq.
The live half is `.github/workflows/rkv.yml` (label `rkv` on a PR, or dispatch):
storage-engine's kit runs its seven cases against a real three-node cluster
through the C++ driver, then the negative control must fail `retry`. The
storage-engine commit is pinned in the workflow and in `fixtures/rkv/SOURCE`;
`tools/tests/test_rkv_pin.py` keeps the two equal.

### 15.1 RkvLogStore: a replica's Raft state in rkv (as built)

`rkv::RkvLogStore` (`src/rkv/rkv_log_store.h`) is a `raft::LogStore` that keeps
the term and vote, the snapshot and the log in an rkv cluster through the client
above: `exchange_server ... --store rkv://h:p,h:p/<ns>[?cluster=N]`. The log dir
still holds input.bin and events.bin; raft.log, raft.meta and raft.snap are not
written. Keys are ASCII under `x/<ns>/<shard>/r<replica>/`: `meta`,
`log/<index, 16 hex>`, `snap` (manifest: index, term, length, chunk count,
crc32c) and `snapc/<index>/<part, 8 hex>` (chunks of at most 512 KiB).

Crash safety comes from request order, since each rkv request is atomic but a
method sends several: appends ascend; a replaced log first loses its stale tail
top down, then the entry at the snapshot index if its term is not the
snapshot's, then gets the new entries ascending (never an overwrite in place);
a snapshot is chunks, then the manifest; the covered entries and the old chunks
are deleted afterwards, as garbage (below). `tests/rkv_log_store_test.cpp` loads a
fresh store after every prefix of the requests of an append, a conflict replace,
a compaction and a conflicting installed snapshot, and checks the state is one
the node had. `load()` repairs what a crash explains (chunks of no snapshot,
covered entries, with gaps or without, and a log that a saved installed snapshot
replaces at its own index with another term, dropped as Raft's InstallSnapshot
drops it) and exits 3 on damage (a gap above the snapshot, a missing chunk, a
bad crc, a malformed value).

Writer thread (2026-12-26). From the host's `start()` one writer thread sends
every request, in the order the host called the methods. `append()` queues its
Puts and returns, so the loop sends the entries at once: `trailing_durability()`
is true, `durable_index()` is the last entry whose Put rkv acknowledged, and the
host runs `raft::Config::durable_acks`, the rule `--raft-fsync-async` uses for
files (Ongaro's thesis, 10.2.1). A replica acknowledges entries, and a leader
counts itself toward a commit, only up to its durable index, so whatever crashes
between a send and a Put, a committed entry is in rkv for a majority.
`save_meta()`, `save_snapshot()` and `replace_log()` still return only once rkv
acknowledged their requests, and they run behind every append queued before
them, so a truncation never lands ahead of the Puts it replaces. Before this, the
loop waited for every Put before anything left the node. In the CI-matched
offload rounds 12 to 21 at 123edb8 (runs 51885471563 and 51888220698), the 13
leader passes of 35 ms or more spent mostly on appends (one Put per entry) took
38.1 to 106.9 ms, against election timeouts of 50 to 85 ms, and main's
replication-on-rkv run 51875164541 failed twice on leader moves.

Image and compaction off the loop (2026-12-26, issue 213). Before this, the
leader's own compaction cost its loop the whole image (one Put per 512 KiB chunk,
the manifest, the old chunks' Deletes) and one Delete per covered entry (100000 at
the default `--snapshot-every`), waited, behind every queued append. In the
replication tests' snapshot and install tests, the leader passes of 35 ms or more
spent mostly on a snapshot or a rewrite took 35.8 to 143.3 ms in rounds 12 to 21
before the writer thread and 39.6 to 168.6 ms in rounds 101 to 110 after it
(a68a175, runs 51891165327 and 51893886667), against the 50 ms minimum election
timeout less the 15 ms heartbeat interval. The writer now has two queues. High
holds every method's job, in call order. Low holds single requests that nothing
on the loop waits for, FIFO among themselves: the host's own image and garbage.
After each high job the writer sends one low request, and low ones freely while
high is empty, so an append waits for at most one low request (a test queues
100000 covered Deletes on a slow store and times the append with its own clock)
and low work is not starved. The image thread's `publish_snapshot()` puts the
chunks and the manifest on the low queue and returns once the manifest is in rkv;
the loop's `save_snapshot()` of that snapshot then sends nothing. The new
`LogStore::compact(base)` replaces `replace_log()` when a pass's change is a
compaction and nothing else (the node's entry at the last persisted index still
has the persisted term). The rkv store refuses it unless a manifest at or past
`base` is acknowledged, so a compaction never overtakes its snapshot. Its high
job sends nothing: the covered entries leave what the store remembers and their
Deletes go on the low queue, ascending, after the manifest that covers them. A
crash before them leaves covered entries that `load()` deletes; a test crashes
right after the job, and at every later Delete. A publish that finds, at its
manifest step, a snapshot at or past its index already stored (an install meanwhile)
writes no manifest and deletes the chunks it wrote on the low queue; a new
manifest's predecessor's chunks go the same way; `load()` deletes what a crash
leaves of either. A conflict replace keeps one Delete covered by the snapshot in
its waited job: the entry at the snapshot index when its term is not the
snapshot's, `load()`'s mark of an install whose log was not yet replaced. It goes
before the replacement's Puts, so no acknowledged entry above the snapshot ever
sits beside that mark; the other covered entries go to the low queue. Because
covered entries are now deleted in the background, `load()` accepts gaps among
them. That costs one detection: a mark lost to damage (not a crash) while the
log it marks as replaced is still there. Before, a covered entry below it made
that a reported gap; now that log is kept. `stop()` runs every queued high job
and drops queued low requests. The file store is unchanged: its `compact()`
returns false and the host calls `replace_log()` as before. In the CI-matched
rounds of the replication tests (on rkv, then the same tests on files; main at
74087d3 and this change at 986834f, interleaved, 10 rounds each, offload runs
51936441156 and 51946342271; the store code at 986834f is this change's, and its
`replica.h` lacks only issue 214's six seed lines), the leader passes of 35 ms
or more went from 15 (36.0 to 140.2 ms, all in the snapshot-compact-install and
installed-image tests; the largest part a rewrite or a snapshot in 8) to 0,
counted outside the stopped-leader, store-back and rides-out store-outage tests.
The passes of 15 ms or more went from 241 to 14 (75 and 166 in the two runs at
main, 1 and 13 with this change). Those counts include every store-outage test:
the harness kept only the count of a pass under 35 ms, with no test or range, so
they cannot be split, and the 14 have no recorded range beyond "under 35 ms".
The store-outage tests ran and passed in every round of both arms. Leader
changes above the file store's in the same test and round went from 4 to 0. In
each run both arms share one runner and alternate within each round, the first
arm swapped every round. Every run passed in both arms.
`test_the_leaders_own_compactions_cost_its_loop_no_rkv_request` pins the
mechanism in the rkv job: over the leader's own compactions its loop waits for
no snapshot and no replace request.

Limits. The loop still waits, behind queued appends, for five things: a term or
vote change (`save_meta`); a follower's installed image (`save_snapshot`, every
chunk), where a slow pass costs no seat; a conflict replace (its stale tail, the
mark and its Puts); with `--image-on-loop` (not the default) its own image;
and at a restart, `load()` deletes leftover covered entries one request each, up
to `--snapshot-every` of them, a slow restart rather than a lost seat. Low work adds up to one rkv
request (a 512 KiB chunk Put is the largest) to an append's wait, and a
compaction's Deletes finish at the writer's spare rate. The writer's queues have no bound: while the leader's own Puts lag (a
slow store, or an outage in which it keeps its seat and still takes orders),
every queued append holds a copy of its entries, and memory grows until the store
catches up or the replica stops. Unavailable is retried forever while
the replica runs (a hung disk); an append retried on the writer does not hold the
loop, so a leader with the store down keeps its seat and commits nothing until
the store is back. After a stop request (SIGTERM or SIGINT: exchange_server calls
`RaftHost::request_stop()` first, before the gRPC server's shutdown, which waits
for the orders only the Raft loop answers) it is retried for a 2 s grace
(`stop_grace`) from the first attempt that fails after the request, then the
write is abandoned as after a crash and the process exits with code 4
(`kExitStopAbandonedWrite`; a clean stop exits 0). A write the loop waits for
ends the loop there. A queued append ends the writer: every later store call
throws, and the host's stop reads the abandon after its join. Entries of an
abandoned append may have left the node, but no acknowledgement or count rested
on them. Since issue 213 the write in flight at the stop can also be a low
request (an image chunk, its manifest, a garbage Delete), abandoned the same way
with the same exit 4; the image thread waiting in `publish_snapshot()` then
returns, so the host's stop, which joins that thread before the store's, does not
wait on it (`RaftHostRkv.AStopWithTheImagesManifestPutUnansweredReturnsWithinTheBoundAsAbandoned`).

A follower now gets entries before the leader's Put of them returns, so a stop
during an outage abandons a follower's write too, not only the leader's. Before
the writer, a leader with the store down never sent the entry on, and its
followers stopped clean. The follower exits 4 because that is what happened: it
stopped holding an entry it could not store, the state a crash leaves, and on
restart `load()` and the leader bring it back. A clean exit would say nothing
held in memory was lost. The replicas share one rkv cluster, so one outage covers
all three. An outage with no stop signal ends no replica: Unavailable is retried
forever while one runs, so the leader keeps its seat and commits nothing, and the
followers keep retrying their Puts. A stop of every replica during that outage
makes each one holding an unstored entry exit 4. No acknowledged order is lost:
an order is answered only once its entry commits, and an entry counts toward a
commit only once a replica's Put of it returned (the leader's own included,
`raft.cpp` `advance_commit`). So an acknowledged order is in a majority's store
before the outage starts. An abandoned write may hold an acknowledged entry (a
follower whose Put of it was still queued after a majority's returned), but an
abandoned copy is never one an acknowledgement or a commit count rested on.
`test_a_running_leader_rides_out_a_store_outage_longer_than_the_grace`
holds the first half for all three replicas.
`test_every_replica_stopped_in_a_store_outage_exits_as_a_crash_and_keeps_its_acks`
holds the second: all three exit 4, then the order acknowledged before the
outage is accepted exactly once after the restart.
`test_no_order_is_acknowledged_on_one_put_of_three_or_lost_with_the_leader`
holds the counting rule, and a leader counted before its Put fails it. A store that answers never
sees the grace, so a write late in a stop completes and the stop is clean, and
so does a write whose store is back within the grace. The bound with the store
down: a write can start as late as the gRPC shutdown's 2 s (`kShutdownDeadline`;
open order and market data streams run until then, and the loop with them), its
first failing attempt runs to its own 5 s deadline, then the grace: about 9 s.
No retry after that first failure runs past the grace, and the abandon line
gives the measured time from it to the abandon.
`tools/tests/test_replication.py` checks it in the rkv job: a leader with the
store down, SIGTERM against a SIGKILL control (both restart and converge), and
the follower it sent the entry to abandoning its own write the same way; a
store back within the grace; a stop with the store up and order streams open
across it, which exits 0; and an outage longer than the grace with no stop,
which the leader rides out. Every other
error, including a request over the 256 MiB frame limit, aborts. No fencing: two
processes with the same shard and replica id write the same keys, and the same
hole is open across a plain restart: a Put or Delete from the previous process
has another session id, so one still held by a stalled rkv node can apply after
the new process's `load()` and its writes (an old-term Put over a new entry, or
a Delete of one). That needs a request to outlive the restart, so it is rare,
but then a crash no longer leaves only states this node had. A stop that
abandons a write opens the same window a SIGKILL does: the abandoned request
may still be held by an rkv node. One rkv shard
only (no WrongShard routing). The live job (`replication-on-rkv` in
`.github/workflows/rkv.yml`, script `scripts/rkv-replication-live.sh`) runs
`tools/tests/test_replication.py` against a 3-node rkv cluster at the pinned
storage-engine commit; tests about the file format skip themselves there.

## 16. Per-order copies folded into the book (as built, 2026-12-10)

**Problem.** Each resting order cost about 223 bytes of shard memory, 128 to 144
of them in two per-order hash maps that copied what the book's `Order` already
holds: the server's `own_` (account, total, filled; routes the drop copy) and
the market-data builder's `live_` (side, price, remaining, total; keeps the L2
totals). Section 12 had already measured what a second per-order index costs
the matching thread at a few hundred thousand resting orders.

**Design.** The book already reports, behind `out.tracking()`, an `Owner` per
event for the risk layer (section 12). It now carries the order's price and a
`known` flag, and a Rejected for a Cancel or Replace of a resting order carries
that order's owner. `RiskEngine::owners()` exposes the last message's owners as
an `OwnerSpan` (first event index, count); `apply_locked` clears it before each
message so a message the shard or the risk layer rejects leaves none.

- `route_executions`: Accepted and a New's reject go to the sender; every other
  event goes to its owner; a Cancel or Replace of an id that is not resting goes
  to nobody (as before); a risk reject of a Replace is outside the span, so the
  original's owner comes from `book.find()`. The taker of a trade is the
  Accepted or Replaced order of the same message.
- `MarketDataBuilder::on_events(m, ev, n, owners, out)`: a trade takes the
  maker's level from its owner (side, trade price); a cancel the owner's side
  and price (a taker remainder that never rested is checked first); a replace
  removes the owner's remaining at its old price and makes the new order the
  pending taker. The L2 maps stay; they are per level.

**State images.** The magic is the version. `EEXIMAG3` holds the engine, the
feed's last sequence number and the counters; the L2 levels are rebuilt from
the books. An `EEXIMAG2` image (per-order market-data and ownership records)
is migrated, not trusted: its live records must biject with the resting orders
(same side, price, remaining and filled), its ownership records likewise (same
account and filled, total − filled = remaining), and anything else is refused
with a reason, which stops a replica (exit 3) instead of misreading it. Any
other magic is refused. `--image-version 2` keeps a v2 writer (records derived
from the books) for rolling upgrades; an old build refuses a v3 image, so
followers are upgraded first.

**Tests.** `tests/legacy/` freezes the old builder and the old writer with the
old `own_` bookkeeping. The market-data tests and the state-image tests run the
old builder beside the new one and require byte-identical updates on every
message; v2 images the old code wrote every 50 messages along random, id-reuse
and fixture flows must migrate and then continue identically; tampered records
(account, filled, a missing or extra order, a level off by one, another price)
and an unknown version are refused. Hand mutants (no pending check on cancel,
the old level at the new price, no account check, no bijection count) each
fail a test. `tools/tests/test_exec_routing_cross_account.py` pins the routing
on both builds: cross-account cancels and replaces, rejects of replaces of
another account's order, ids not resting, and risk rejects.

**Result** (offload run 48586851049, one AMD EPYC runner, 6 repeats in random,
balanced order; `bench/predictions/2026-12-10-own-live-fold.md`).

| measure | before | after |
|---|---|---|
| memory per resting order | 208.9 B | 75.9 B (−63.7%) |
| `replay --md` at 322k resting | 4.60M msgs/s | 8.15M msgs/s (+77%) |

- Every repeat favoured the change, in both run orders.
- End-to-end RTT did not move at the roughly 27,600 msgs/s that runner reached.
- Old and new replicas were run together (`tools/tests/test_mixed_versions.py`, both directions), and so was a chaos smoke with snapshots every 500 entries.

## 17. Binary order entry (as built, 2026-12-12)

**Why.** On the EPYC 7763 at 50,000 orders/s one shard missed p99 under 1 ms, and
perf split the server's CPU per order as 18.5 µs kernel, 13.7 µs gRPC and protobuf,
and 2.1 µs ours (`bench/predictions/2026-12-10-server-cpu-7763.md`). The lever is
the transport. Venues run a binary order-entry protocol beside FIX for the same
reason; this is the venue's.

**Wire (EBO1, `src/server/binary_entry.h`).**
- Little-endian, fixed layouts, length-prefixed so a reader never scans.
- Header (16 bytes): u32 length (bytes after it), u16 type (1 request, 2 response,
  3 status), u16 flags (0), u64 client_tag (echoed).
- Request body: the engine's 48-byte `Message` layout, so a request is 64 bytes and
  needs no translation beyond range checks.
- Response body: n 48-byte `Event`s in the event log's own layout; n follows from the
  length. Concatenated, a connection's response bodies are the shard's `events.bin`
  for those messages (a test checks the bytes).
- Status body (replicated shards, section 17.2): u32 code and i32 leader. Code 1
  NotLeader carries the leader's replica index (order in `--replicas`, or -1);
  code 2 Timeout means not committed before the server's deadline, outcome unknown.
- One response or status per request, in order per connection; a client may pipeline.
- A request with a wrong length, type or flags, or a kind/side/tif out of range,
  closes the connection after the requests before it in the same read are answered.

**Server (`src/server/binary_server.h`, `exchange_server --binary-port P
--binary-threads K`).**
- An acceptor thread (`bin-accept`) hands connection i to worker i mod K
  (`bin-work-<i>`), each a poll() loop over its own connections.
- Per readable connection and pass: one recv of at most 64 KiB, every complete
  request in it, then one handler call. The handler holds the engine mutex once for
  the batch and runs the same `apply_locked` as gRPC (log, feed, drop copy), then the
  worker sends what it can. Never draining a socket to EAGAIN keeps one pipelining
  client from starving the rest (the FIX gateway's rule).
- Backpressure: a connection with more than 1 MiB unsent is not read until it
  drains (counted as paused passes).
- `--echo` answers with no events and no lock, the transport reference, as for gRPC.
- Replicated shards: section 17.2 (built 2026-12-12; before that `--binary-port`
  with `--replicas` exited 2).
- The gRPC test hooks (`EXCHANGE_TEST_SUBMIT_DELAY_*`) do not apply here.

**Client.** `loadgen --mode binary --targets <binary ports>`: one connection per
symbol worker, a sender and a reader thread, the tag = the request's index (a
response out of order ends the connection as errors). `exchange_sdk/binentry.py`
(re-exported as `tools/exchange_tools/binentry.py`) is the Python reference client.

**Limits.** No authentication or session layer (the FIX gateway has those); poll()
rather than epoll, fine for the tens of connections the venue's front ends open; no
per-connection rate limit beyond backpressure.

### 17.1 Measuring the client's share of the tail (design, 2026-12-12)

**Why.** In the binary order-entry A/B (`bench/predictions/2026-12-12-binary-entry.md`)
the EPYC 7763 had binary RTT p99 under 1 ms in five 50,000/s runs of six and 1,114 µs
in the sixth. In the binary runs the client's threads spent 2.0 to 2.3 cores waiting
in the run queue. The websocket fan-out results also pointed at the client sharing
the runner. This step measures how much of the tail is the client's own threads
queueing for the CPUs left to them.

**How the e2e cells are pinned (facts, so nobody re-derives them).**
- `scripts/e2e_profile.py` pins `-pinned` cells with `taskset`: the server gets
  cpu 0 and its SMT siblings (`/sys/devices/system/cpu/cpu0/topology/thread_siblings_list`),
  and loadgen gets the rest. Each process has one physical core of the 4-vCPU runner.
- The vCPU numbers depend on the CPU model, because sibling numbering differs:
  - AMD EPYC 7763 and Intel Xeon Platinum 8573C: server `0-1`, client `2,3`.
  - Intel Xeon 6975P-C: server `0,2`, client `1,3`.
  - The 7763 and 6975P-C splits are from the binary-entry result files. The
    8573C split is from the siblings list printed in offload run 49008071109.
- Every e2e_profile result records the split once per runner (`cpus_split`).
- The binary-entry 7763 runs already had the server and the client on disjoint
  physical cores. Pinning is not what differs between their good and bad runs.
- Unpinned cells (no `-pinned` suffix) run both processes with no affinity.
- The only unpinned 50,000/s figure in earlier results is not comparable with
  the pinned ones: one Xeon 8573C runner with a *spinning* client
  (`--wait spin`), RTT p99 9.96 ms, in PR 95, cited in
  `bench/predictions/2026-12-10-confirm-50k.md`. It differs in CPU model, client
  wait mode and runner, so it says nothing about pinning.

**The client under test (`loadgen --binary-client shared`).**
- `per-symbol`, the default until this step and the client every earlier binary
  result used: one connection per symbol, each with a sender thread and a reader
  thread. 8 symbols
  make 16 client threads on the client's 2 vCPUs.
- `shared`: the same connections, driven by one sender thread and one reader
  thread that poll()s all of them.
- **What stays identical:**
  - Message i of a symbol's connection is intended at `start + i / per-symbol
    rate`, as before. At each step the sender sends that message on every
    connection, in symbol order, so the offered rate and each message's intended
    time are unchanged.
  - `sent_at` is taken just before the send and the receive time just after the
    recv, the same points as `per-symbol`.
  - Each symbol keeps its messages in file order, so each symbol's events are the
    same. A test checks this per symbol, without the global seq.
- **What could hide a "better" tail:** a single sender may fall behind its schedule.
  It shows up three ways, and each is recorded on every row:
  - response time, from the intended send;
  - `max_behind_schedule_ns`;
  - the achieved rate.
  The client's run-queue wait comes from `/proc` thread schedstat, also per row.
- **`--pace file` (2026-12-17, shared client only):** message n of the input file
  is intended at `start + n / rate`, whatever its symbol, and goes out on its
  symbol's connection. The default above gives every symbol `rate / symbols`, which
  suits synthetic flow (every symbol about the same count) but not a real day: the
  BX day's 24 stocks have 94,172 to 614,578 records each, so under the default the
  small ones finish early and the offered rate falls through the run. File pacing
  keeps one total rate and the day's own interleaving of symbols. Each symbol still
  keeps its messages in file order, and `--trace` records the same fields.

**Cells.**
- `sleep-engine-50000-pinned`: the cell that missed.
- `sleep-engine-50000`: the same cell unpinned.
- `sleep-echo-50000-pinned`: added for this step, the client-alone baseline. Echo
  answers with no engine work and no lock, so its tail is the transport plus the
  client.
- Both arms use binary mode against the same server binary. Base is
  `per-symbol`, change is `shared`. 6 pairs per cell, half base first.

**Outcome and default.** `shared` cut the client's run-queue wait about 400× at an
identical offered rate and lowered RTT p99 on all three runners, so it is
loadgen's default in binary mode from 2026-12-12. `--binary-client per-symbol`
reproduces the earlier results. loadgen's JSON records `binary_client` on every
run (`none` outside binary mode). Result files from before the change have no
such field, and all of them used `per-symbol`.

### 17.2 Binary order entry on a replicated shard (as built, 2026-12-12)

**Why.** The roadmap's replicated target is p99 end to end under 500 µs with the
Raft sequencer ordering every input. A replicated gRPC SubmitStream carries one
order in flight per stream, so each stream's rate is bounded by the commit round
trip, and every order still pays gRPC's server cost. Binary entry pipelines, and
costs the leader 0.27 to 0.37x gRPC's CPU per order unreplicated (section 17).

**Server.**
- `BinaryServer` gets an async mode (`AsyncHandler`). A worker hands a
  connection's whole read to `RaftHost::submit_batch` (one lock and one wake for the
  batch) and returns to its poll loop. Each proposal's completion runs on the Raft
  loop and calls `BinaryServer::finish(conn, seq, frame)`.
- Answers are released in request order per connection: one that finishes early
  waits in `Ordered::early`. Released frames go to the worker through its wake pipe,
  at most one wake per batch of releases.
- Answers: on commit, the committed events (the same bytes every replica logs); on a
  follower, NotLeader with the leader's index, at once, on the worker thread; past
  `--binary-commit-timeout-ms` (default 2000, 1..60000), Timeout. A Timeout is not a
  failure: the entry may still commit. A client resends the same order id, and the
  engine's id history deduplicates it within its retry window (6 s), answering
  Rejected DuplicateOrder if the original committed.
- At most 4,096 requests started and not yet released per connection; a connection
  at that limit is not read.
- A half-closed connection (the client shut down its sending side) is kept until
  every started request is answered and sent. loadgen half-closes after its last
  send; the first version closed on EOF and dropped answers still waiting to commit.
- When a connection closes, its requests in flight run on with no one to answer.

**Chaos client (`chaos --client binary`, `exchange_sdk/chaos_binary.py`).**
- Pipelined: up to `--binary-window` requests in flight at `--binary-rate` new
  calls per second, to the replica it believes leads; cancels each acknowledged
  order 64 acknowledgements later, as the gRPC client does.
- An acknowledgement is a New answered with events: Accepted, or Rejected
  DuplicateOrder for a resent id (already in the log). NotLeader, Timeout and a
  request in flight on a dropped connection are counted apart and resent with the
  same id. An id unanswered 5 s after its first send is abandoned (outcome
  unknown) and never counted as acknowledged. 5 s is inside the 6 s retry window.
- `chaos.verify` checks every acknowledged id against the stitched committed
  history of every replica, as for the gRPC client.

**Faults (`chaos --faults mixed`).** A plain SIGKILL of the leader almost never
lands between an early acknowledgement and replication on loopback: the leader
sends each entry in the same pass it appends it. A hand mutant that acknowledged on
append, before commit, lost no acknowledged order in 8 plain kills. `--faults
mixed` makes half the failures (seeded) isolate-then-kill: SIGSTOP every follower,
let the leader take orders it cannot commit for 100 to 300 ms, SIGKILL it, SIGCONT
the followers. The same mutant lost 1,412 acknowledged orders in 8 mixed failures;
the real build lost none.

**Measurement harness.** `scripts/e2e_profile.py --replicas 3` starts a Raft group
per run, finds the leader, and points loadgen at it. Every row records CPU and
run-queue wait per replica and for the client, the machine's busy cores, the leader
before and after the run, convergence, and that every replica's log replays and the
logs are identical. Three replicas and a client on one 4-vCPU runner is CPU-starved
by construction; results are labelled with the busy cores they ran at.
`scripts/chaos_campaign.py` runs chaos over a list of seeds and prints each result
into the offload log.

**Ticks, elections and a starved runner (found 2026-12-12).** On a 4-vCPU runner
with three replicas and a client, every 25,000/s run lost its leader mid-run
(diagnostic run 49035962738). Late Raft loop passes climbed before each election,
and runs on a 10-core Mac kept their leader. The default tick (5 ms; elections
after 10 to 17 ticks without a heartbeat) is shorter than the scheduling delay
there. Three things follow:
- **The tick drives heartbeats and election timers only.** `Node::propose` sends
  AppendEntries at once, an AppendEntriesResp advances commit and sends the next
  window, and the host's loop wakes on proposals and inbound messages.
  `Raft.CommitNeedsNoTickAfterTheLeaderIsElected` commits 50 proposals with no tick
  between. So `--raft-tick-ms 50` (elections after 500 to 850 ms) changes failure
  detection, not commit latency. For scale, etcd defaults to a 100 ms heartbeat and
  a 1,000 ms election timeout.
- **Diagnostics.** Info reports leader changes, AppendEntries received, the longest
  gap between two AppendEntries of one term, and the longest delay from the leader's
  loop producing one to the follower receiving it. That delay is taken from a
  steady-clock stamp in each RaftMessage (`sent_steady_ns`) and is meaningful only
  when sender and receiver share a host. `e2e_profile --replicas` records these per
  replica before and after each run, and a term change marks the run
  (`elections_during_run`).
- **loadgen counting.** `errors` is every request sent and never answered with
  events, `status_frames` (binary NotLeader or Timeout) are counted apart, and
  `streams_failed` counts gRPC streams ended with a non-OK status. Before this, a
  stream the server ended (its redirect when leadership moves: UNAVAILABLE plus the
  leader's address) counted as one error however many orders it left unanswered.
  No committed result was affected: none had a stream-mode error.

### 17.3 The state image off the Raft loop (as built, 2026-12-13)

**Problem.** Every `--snapshot-every` applied entries (100,000 by default) each
replica's Raft loop serialized its whole state machine under the engine mutex,
compacted its log, and on the next pass wrote the image file and rewrote the log.
The loop handles no Raft message meanwhile, and all three replicas reach the same
index together, so nothing commits until all are done. On a 4-vCPU runner at
25,000 orders/s that was a 37 to 65 ms serialization of a 12.6 MB image every 4 s,
and it was the replicated binary p99 (71 to 419 ms against 3.4 to 4.2 ms with
images off; `bench/predictions/2026-12-12-binary-replicated.md`).

**Design.** A second copy of the state machine on its own thread (`raft-image`,
`RaftHost::ImageCopy` in `src/server/replica.h`):

- `apply_state` (`src/exchange/shard_state.h`) is the part of the server's apply
  that changes state: risk engine and books, event sequence, market-data builder.
  `Service::apply_locked` calls it and then does its side effects (logs, feeds,
  drop copy). `ShardCopy` calls the same function with no side effects, so a copy
  fed the same committed messages holds the same state, and its image at an index
  is the image `Service::snapshot()` would write there.
- The loop hands the image thread every committed entry after applying it (one
  locked push per pass), and any image it restores or installs, in log order.
- **Schedule.** Replica `i` of `n` takes its images at the indexes congruent to
  `i * snapshot_every / n` modulo `--snapshot-every` (`src/raft/image_schedule.h`;
  `--image-phase N` sets the phase by hand). The replicas of a group therefore work
  on an image one at a time. A follower's pause does not delay a commit, because the
  leader and the other follower are a quorum, so a commit waits only on the leader's
  own image.
- **The thread publishes the file.** At a scheduled index it serializes the copy at
  exactly that index, has the server flush `input.bin` and `events.bin`, and hands
  the image to the store (`LogStore::publish_snapshot`). The file store writes `raft.snap.<index>.staged`,
  syncs it whatever `--raft-fsync` says, and renames it over `raft.snap`. Then the
  thread posts the image to the loop.
  - The sync comes before the rename because, on ext4, a rename over an existing
    file starts the new file's write-out inside the call. With three replicas
    publishing at once that call took up to 153 ms on the loop.
  - The store drops an image at or below the snapshot it already holds, so an image
    installed from the leader meanwhile is never replaced by an older one.
  - `raft.snap` is then ahead of the log's base until the loop rewrites the log.
    `FileLogStore::load` accepts that and drops the entries the image covers, so a
    stop in between loses nothing.
  - The flush comes before the publish because a restart from an image keeps the
    prefix of `input.bin` and `events.bin` the image covers, and starts a new
    segment if the files are shorter than that. The loop applied every message
    before the copy did, so one flush puts the image's prefix in the files. The
    first version flushed on the loop, after the rename: a replica killed in
    between restarted from the image with its history up to it gone (found in
    review, reproduced 8 of 8 kills at that point; replicated state was not
    affected).
- **The loop's share.** Its next pass compacts the Raft log to that index. The erased entries (about `--snapshot-every` heap blocks)
  go back to the image thread to be freed. On the pass after, `persist()` finds the
  snapshot already stored and rewrites the log. An image whose index the log has
  already passed (an image installed meanwhile) is dropped.
- `--image-on-loop` keeps the old path, every `--snapshot-every` entries on every
  replica. With `--snapshot-every 0` there is no copy.

**Costs.** Every replica applies each entry twice and holds its state twice. The
image's index trails the applied index by the queue, the serialization and the
file's sync, so compaction keeps that many more entries. Every image is synced to
disk even with fsync off. Replicas hold different image indexes; a follower that
needs an install gets the leader's own image. Installing an image (a follower whose
next entry was compacted away) still restores it on that follower's loop.

**Checks.** `EXCHANGE_TEST_IMAGE_VERIFY=1` (tests only) makes the loop check each
image the thread hands over: the image restored into a scratch copy, plus the
committed messages after it, must give the live state's image byte for byte, or the
replica stops with exit code 3. `tools/tests/test_replication.py` runs the snapshot
tests on both paths with it on; a hand mutant that dropped the copy's message count
stopped both replicas at the first image. The store's publish rules, the schedule
and compaction's hand-back have unit tests (`tests/log_store_test.cpp`,
`tests/raft_test.cpp`), and a replicated test checks each replica's phase; 11 hand
mutants of them were killed. `Info` reports `image_loop_max_us` (the loop's longest
time on one image it took), the loop's longest single steps
(`image_compact_max_us`, `snapshot_save_max_us`, `log_rewrite_max_us`,
`log_append_max_us`), `image_lag_max`, `image_phase` and `image_on_loop`.

**Result.** It took two predictions.

- `bench/predictions/2026-12-13-image-off-loop.md`: the image thread alone, with the
  loop still renaming a staged file. Missed: the loop still spent 14.4 to 504.9 ms
  on one image, and on one of three runners the p99 was worse than the old path's.
- `bench/predictions/2026-12-13-image-publish-off-loop.md`: the design above. 20 of
  21 claims held on three 4-vCPU runners at 25,000 orders/s. Binary RTT p99 went from
  62.9 to 209.7 ms on the old path to 1.25 to 2.36 ms, and the loop's time on one
  image from 84.2 to 123.9 ms to 3.5 to 8.6 ms. The miss: p50 rose by up to 1.103
  times against a bound of 1.10. Staggering alone accounts for a 3.4 to 8.9 times
  lower p99; the rest is the file work leaving the loop.

**What is left on the loop.** The log rewrite after each image (3.2 to 7.5 ms in
those runs) is now the largest step. On a slow disk it is the tail: a fourth runner,
run after the outcome, had rewrites of up to 118.8 ms and log appends of up to
93.5 ms, and a p99 of 2.2 to 369.1 ms over its twelve runs of this path. In the
reruns at the merged commit an EPYC 9V74 had rewrites of up to 110.9 ms and one run
with a p99 of 48.2 ms. The image file's sync is the
likely cause (it commits the filesystem's journal, and the loop's writes wait behind
it); that is not tested. Moving the rewrite off needs a new log file per image, with
the old one removed off the loop. (17.4 tested the cause and removed it.)

### 17.4 Files without a sync or a rename over the old one (as built, 2026-12-14)

**Problem.** With the image off the loop (17.3), runners with a slow disk kept a
tail. On an EPYC 9V74 and a Xeon Platinum 8573C the loop's own log rewrite took up
to 110.9 ms and its appends up to 93.5 ms, on all three replicas at the same moment
(they share the runner's disk), so a commit waited.

**Cause, measured first.** `scripts/disk_stall_probe.py` runs no server: three
processes append to their own files 5,000 times a second and time each `write()`,
and a fourth stores a 12.6 MB image every 1.3 s in one of several ways. On the three
slow-disk runners of six (`bench/results/disk-stall-gha-49193824789-20261214.json`):

| How the image is stored                          | Storing it took               | Slots with an append over 10 ms |
| ------------------------------------------------ | ----------------------------- | ------------------------------- |
| fsync, then rename over the old one (17.3)       | fsync 62.3 to 248.1 ms        | 3 of 6 (longest 136.6 ms)       |
| Rename over the old one, no fsync                | rename 7.3 to 69.0 ms         | 0 of 6                          |
| Old one renamed away, new one into the free name | both renames at most 0.064 ms | 0 of 6                          |

So the image's fsync stalls the appends of every file on the filesystem, and a
rename over an existing file is slow for its caller (ext4 starts the new file's
write-out inside the call). 17.3 chose the fsync to make the image's rename short;
the loop's log rewrite is a rename of the same kind, over a 6.5 MB `raft.log`.

**Design.** Without `--raft-fsync` the file store (`src/raft/file_log_store.h`)
syncs nothing and renames nothing over an existing file:

- **The image** (image thread). The staged file is written and not synced.
  `raft.snap` is renamed to `raft.snap.old`, the staged file to `raft.snap`, and the
  old one is unlinked, all under the store's snapshot lock.
- **The log rewrite** (Raft loop). `raft.log.tmp` is written, `raft.log` renamed to
  `raft.log.old.<n>`, and the new file to `raft.log`. The image thread unlinks the
  old file (`LogStore::drop_replaced`; the loop wakes it with an empty batch of
  garbage). With `--image-on-loop` the loop unlinks it itself.
  - Each old log has a name of its own. With one shared name, the unlink of an
    earlier old log could arrive after a later rewrite had moved the current log to
    that name, and a stop before the second rename would then leave no log at all.
- **Restart.** A stop between the two renames leaves an old file and nothing at the
  name. `load()` takes the old file back (of several old logs the highest number),
  and removes old files that sit beside a present one.
- `--raft-rename-over` keeps the path of 17.3 (the image synced, both files renamed
  over the old ones). `--raft-fsync` always runs it, with its syncs. `Info` reports
  `raft_rename_over`.

**Costs.**

- After a machine crash with fsync off, `raft.snap` may be a file the kernel had not
  finished writing. It then fails its checksum and the replica refuses to start,
  where on the path of 17.3 it started from a whole image and a log that could be
  missing its newest entries. Neither is safe: fsync off promises nothing across a
  machine crash, and such a replica has to be restored from a peer. A killed process
  loses nothing, as before.
- The rewritten `raft.log` is not synced either, and it now takes a free name
  where it used to be renamed over the old file. After a machine crash it can be
  short or empty. `load()` does not refuse such a log: an empty file beside a whole
  image reads as no entries after the image, so the replica starts having lost
  entries it acknowledged. That is the loss fsync off already allowed for appended
  entries; here it can reach every entry after the image. Read from the code, not
  from a crash test: nothing here crashes a machine.
- An old log file stays in the directory until the image thread's next pass.

**Checks.** `tests/log_store_test.cpp`:

- A test hook runs between the two renames. There the directory holds the old file
  aside and nothing at the name, and a copy of the directory taken at that point
  loads the old image, or the newest of eleven old logs.
- `raft::fsyncs_asked()` counts the fsyncs the store asks for. Two images, a saved
  snapshot and a rewrite ask for none on the default path, 2 with
  `--raft-rename-over`, and 8 with fsync.
- Old logs are dropped from a second thread while the log is rewritten 295 times.

`tools/tests/test_replication.py`:

- The snapshot tests run with `--raft-rename-over` as a third mode, check
  `Info.raft_rename_over`, and wait for the old files to be gone.
- The stop right after a stored image (17.3) runs on both paths.
- One test ends the flow at the entry a replica's image is of, so that only the
  rewrite's own wake-up can get the old log unlinked.

32 hand mutants were killed: 25 of the store by its unit tests, 7 of the host and
the flag by the replicated tests (3 runs each).

**Result.** `bench/predictions/2026-12-14-files-without-replace.md`, written with the
probe's numbers and before the change: 21 of 23 claims held on three 4-vCPU runners at
25,000 orders/s, base `--raft-rename-over`. Two of the three were slow-disk runners by
the prediction's rule (a log rewrite or an append of 15 ms or more in at least 2 of 6
base runs; both had one in 6 of 6).

| Runner              | Disk | Base RTT p99      | Change RTT p99  | Log rewrite, base → change       |
| ------------------- | ---- | ----------------- | --------------- | -------------------------------- |
| Xeon 6975P-C        | fast | 1.25 to 1.51 ms   | 1.18 to 1.44 ms | 2.78 to 6.36 → 1.10 to 4.00 ms   |
| EPYC 9V45           | slow | 2.23 to 536.87 ms | 1.70 to 2.49 ms | 4.84 to 418.67 → 1.16 to 3.65 ms |
| Xeon Platinum 8573C | slow | 2.23 to 167.77 ms | 2.23 to 3.67 ms | 6.89 to 64.88 → 1.41 to 7.56 ms  |

The longest append in the 18 change runs was 3.93 ms (base: up to 217.11 ms). Both
misses are one run on the Xeon Platinum 8573C: a follower's log rewrite took 7.56 ms
against a bound of 5 ms, and the loop's time on that image was 8.14 ms against 8 ms.
On the fast-disk runner the p99 did not move, as predicted, and the p99.9 fell from
6.29 to 7.34 ms to 3.93 to 4.72 ms.

**What is left on the loop.** The rewrite still closes the log, writes every entry
after the image to a new file, and renames twice (1.10 to 7.56 ms here; 9 to 46 ms at
50,000 orders/s on the two runners that are out of CPU at that rate). Which part of
it is slow, and how much is the thread waiting for a CPU, is not measured. Taking it
off the loop needs a writer thread that owns the log file: pipelined appends, the
next change.

### 17.5 Pipelined replication (as built, 2026-12-14)

**What the loop's timings said.** 17.4 ended on a writer thread for the log. Before
building it, `Info.raft_stages` (`src/raft/stage_stats.h`) timed each step of the
Raft loop and of the peer senders on six runners at 25,000 orders/s
(`bench/results/raft-stages-gha-49303583637-20261214.json`):

- An order's commit time on the leader was 385.4 to 1,273.5 µs as a run's mean. The
  leader's own log append took 4.62 to 12.91 µs per call, 0.72% to 1.41% of it. A log
  rewrite happened 5 or 6 times a run. A writer thread would have bought about 1%.
- The commit time was replication. Each peer's sender made one unary `Step` call at
  a time, 165.7 to 465.7 µs each, and a follower's answer waited 140.5 to 591.5 µs on
  average for that follower's own call in flight.
- The node copied its whole unanswered window into a new AppendEntries for every
  proposal: 27.2 to 71.1 entries per order where 2 would do. The sender dropped all
  but the newest it found queued and still sent each entry 2.3 to 4.0 times.

**Design.** Two parts, on by default; `--raft-stop-and-wait` keeps the earlier path
and `Info.raft_pipeline` reports which one a replica runs.

- **The node** (`raft::Config::pipeline`, `src/raft/raft.cpp`). A proposal builds no
  message. `replicate()`, which `take_outbound()` calls once per loop pass, sends each
  peer the entries from its `next_index` on and moves `next_index` past them without
  waiting for the answer.
  - A peer of a new leader, and a peer that rejected, gets one message at a time
    until it answers one with success: the first message of a term, and the resend
    from a rejection's hint. A heartbeat repeats that message, in case it was lost.
  - A rejection that suggests an index at or past `next_index` answers a message
    sent before `next_index` last moved back. It is ignored: after one lost message
    every later one is rejected too, and each would otherwise trigger a resend.
  - At most `pipeline_window` entries (4,096, `--raft-pipeline-window`) are
    outstanding to one peer, counted from the last index it said it holds.
  - A heartbeat to a peer with nothing new names the entry before `next_index`. A
    follower that missed a message does not hold it and rejects, so a loss on an idle
    group is found within one heartbeat.
  - Followers are unchanged, and so is the simulator's default: the zone study's
    output is byte-identical with the switch off.
- **The transport** (`src/server/replica.h`). `Raft.Pipe` is a client-streaming RPC;
  each sender keeps one open to its peer and writes AppendEntries, their answers and
  votes to it in order. A write does not wait for an answer.
  - What a sender finds queued it merges first (`src/raft/outbox.h`): AppendEntries
    that follow one another become one message, successful answers of one term
    become one that states the largest match index among them, and of several
    rejections the newest is kept. Only neighbours merge.
  - A stream write can stop for good when the peer reads nothing. The loop cancels
    a write or an open that has not returned after 100 ms (the unary call's
    deadline), which counts as a failed send, and the sender opens a new stream with
    its next message. `stop()` cancels the streams too.
  - A state image still goes by a unary `Step` call, with its 5 s deadline: a
    large one could not be written inside the stream's 100 ms. So does everything
    to a peer that answers `Pipe` with UNIMPLEMENTED, a build from before it.
    `Info.step_calls` counts the unary calls.
  - The server ends its peers' inbound streams before it shuts down. A live peer
    never ends its own, and the shutdown would wait out its 2 s deadline for them.

**Costs.**

- A write that gRPC took is not a message the peer has. With unary calls a lost
  message was a failed call at once; now the leader learns of it from the rejection
  of the next message or heartbeat, and resends from the follower's hint.
- A stopped follower (SIGSTOP) used to be sent nothing it could keep. Now up to
  `pipeline_window` entries wait in its socket, and it reads them when it runs
  again. It needs the leader's image only if the leader compacted past what was
  sent.
- More code on the consensus path: a second way of sending per peer in the node,
  and a stream with a watchdog per peer in the host.

**Checks.**

- `tests/raft_pipeline_test.cpp` drives the node by hand: one message per peer per
  pass, each entry copied once, the window, a rejection and the stale ones after it,
  the heartbeat, a peer behind the image, a leader elected again.
- The simulator tests of `tests/raft_test.cpp` run a second time with the switch on
  (ctest `RaftSimPipelined`): elections, loss, partitions, restarts, snapshots,
  durable acknowledgements and the chaos run. The simulator delays each message on
  its own, so messages to one peer overtake each other.
- `tests/raft_outbox_test.cpp` covers the merge, and that a follower ends with the
  same log and the leader with the same match index from the merged messages.
- `tools/tests/test_replication.py`. The leader-kill, snapshot and
  stop-after-a-stored-image tests run on both paths. New ones:
  - the counts of both paths: pipelined, exactly 2 entries copied and 2 sent per
    order, one at a time and 50 at once, and no unary call (`Info.step_calls`);
  - a group with one replica on each path, across a leader kill;
  - a follower restarted as a build without `Pipe`, which the leader then sends
    Step calls;
  - a stopped follower whose stream fills: the write is cancelled, no send takes
    half a second, and the follower catches up when it runs again;
  - a peer address that takes connections and says nothing: the same;
  - the leader's stop while a write to a stopped follower is still stopped (a
    test hook sets the loop's cancel to ten minutes);
  - a replica's stop with its peers' streams open;
  - answers merged by a follower's sender, and an image sent by a unary call.
- 51 hand mutants of the node and the merge, and 24 of the host, server and flags,
  were run. All of the first are killed. 22 of the host's are killed; the two left
  drop the cancel in `pipe_close`, which `stop()` and the watchdog cover anyway.

**Result.** `bench/predictions/2026-12-14-pipelined-appends.md`, written before the
change: all 9 claims held on each of six 4-vCPU runners at 25,000 orders/s, base
`--raft-stop-and-wait` (`bench/results/pipeline-ab-gha-49334040036-20261214.json`).

| Runner              | Base RTT p99   | Change RTT p99 | Commit time | CPU per order |
| ------------------- | -------------- | -------------- | ----------- | ------------- |
| Xeon 6975P-C (four) | 1.245–2.097 ms | 0.254–0.328 ms | 0.287–0.307 | 0.588–0.630   |
| EPYC 9V45           | 2.49–7.078 ms  | 0.655–2.228 ms | 0.200–0.201 | 0.770–0.777   |
| Xeon Platinum 8370C | 2.621–3.67 ms  | 0.754–1.016 ms | 0.257–0.263 | 0.824–0.826   |

- The last two columns are ratios, change over base, within each runner: medians over
  the runner's pairs that ran the same arm first, not single pairs.
- The leader copied 2.0 entries per order and sent 2.0 in every change run. The base
  arm copied 28.4 to 59.6 and sent 4.8 to 7.8.
- At 50,000 orders/s the change arm kept 99.2% of the offered rate in every run. The
  base arm, like main's own path in the A/A before it, fell as low as 31.9%.
- The prediction expected the commit time at 0.5 to 0.6 times base and the CPU per
  order at 0.90 to 1.00 times. Both fell further. It had priced the waits for the
  sender, not the CPU of the copies and repeated sends.
- The Xeon Platinum 8573C that the prediction named was not among the eight runners
  that ran the A/B (six scored, one lost and replaced, one single-pair smoke run),
  so that case is open.

**What is left.**

- On the EPYC 9V45 one change run's RTT p99.9 was 46.1 ms. What caused it is not
  measured, and it has not come back. Main's path ran 132 runs with no election
  and no leader change: 72 in this A/B's change arm (36 at 25,000 orders/s, 36 at
  50,000) and 60 in the rewrite profile below (30 and 30). All of them used the binary
  protocol, `--raft-tick-ms 50` and no fsync, sent for about 24 s at the lower rate and 12 s
  at the higher, and measured a 6 s window; they say nothing of higher rates, longer runs or
  the gRPC path. The 46.1 ms run was the only one at 40 ms or more. The next
  highest p99.9 was 10.5 ms, and the median 3.0 ms. Listed, not pursued.
- The log rewrite after each image still runs on the Raft loop. Its parts are now
  timed (`raft/rewrite_profile.h`: Info's `rewrite_*` stages and counters). A
  profile on five runners
  (`bench/results/rewrite-profile-gha-49404714310-20261214.json`: an A/A of this
  path at `--raft-tick-ms 50`, 6 runs per cell per runner, 0 elections) covers
  1,020 rewrites in 180 replica-runs. Unless a range says otherwise, it spans
  the medians of 20 groups (runner by cell by role), each the median over that
  group's replica-runs:
  - **Writing the entries is most of it.** The `write` part (encoding each
    record, its CRC32C and four `fwrite`s, into stdio's buffer and the file) is
    69 to 88% of a rewrite's wall time in every group (median write over
    median wall). A rewrite's mean was 338 to 1,153 µs on the leader and 393
    to 1,759 µs on followers, for 976 to 3,099 entries (61 to 194 KiB).
  - **It does not wait for the disk.** No replica-run averaged more than 0.2
    voluntary context switches per rewrite (this one is the largest single
    replica-run). The leader's thread is on CPU for 90 to 99% of the rewrite
    (medians); single replica-runs span 84 to 100%.
  - **Followers lose the CPU in it.** Their CPU time is 61 to 95% of the wall
    time, with 0.8 to 6 involuntary switches per rewrite (medians). Single
    replica-runs span 37 to 100%, and up to 16 involuntary switches. The loop
    thread is runnable but another thread has the CPU.
  - The file operations are small beside the write: create 36 to 77 µs, aside
    14 to 33, rename 4 to 16, flush 4 to 24, close and open under 10 (medians).
  - The seven parts are 78 to 100% of the loop's own time for the step in every
    replica-run; the rest is the call around them.
  What this does not split is the write part's own CPU between the checksum,
  stdio's per-call cost and the `write` syscalls.
  **Not changed: too small to matter for orders.** The leader's rewrites take
  0.008% to 0.061% of each run's time. Only 46 to 368 of a run's 600,000 orders
  arrive while one is running (each run's rewrite time times its achieved rate).
  Identical arms of this A/A already differ by 0.88 to 1.24x in RTT p99 (ratio of
  the arms' medians, per runner and cell). Removing the rewrite whole could not show in p99, and
  could hardly show in p99.9.
  One change stays listed, unbuilt: copying the kept entries' bytes from the
  old file instead of encoding them again. They were written there before,
  encoded and checksummed, except any appended in the same pass.
- **Dropped: peer log retention** (keeping, on the leader, the entries a lagging
  follower still needs instead of compacting past them). It had been planned after
  this change. In this A/B
  (`bench/results/pipeline-ab-gha-49334040036-20261214.json`) the 72 runs of this
  path, six runners by two cells by six, had 0 image installs and 0 elections at
  25,000 and at 50,000 orders/s. On the previous path every install (1 to 4 in a
  run, at 50,000 orders/s only) came in a run that also had an election.
  Retention would matter only for a follower down long enough for the leader to
  compact past it. Its catch-up works today by installing the image; nothing
  measured here waits on it.
- A follower that starts after the election answers NotLeader with no leader (-1)
  until the leader's channel to it is out of reconnect backoff, on both paths. One
  hand measurement on an Apple M4 (gRPC 1.85, 10 clusters per path, script not
  committed) put it at 78 to 236 ms from its port accepting on this path and 0.08
  to 161 ms with `--raft-stop-and-wait`. The ranges overlap; ten clusters do not
  show that either path's window is longer. Not measured on a runner.

### 17.6 Where a replicated order's time goes (as built, 2026-12-16)

Diagnostics only, off by default. They answer where the 0.655 to 2.228 ms of replicated
RTT p99 goes on runners other than the Xeon 6975P-C, which met the 500 µs target
already.

- **The order trace.** `exchange_server --order-trace` (needs `--replicas` and
  `--log-dir`) records, per replica, 64-byte records into a fixed buffer
  (`src/server/order_trace.h`, 8M records; past that they are counted as dropped)
  and writes `<log-dir>/order-trace.bin` at exit. Times are `steady_clock` ns, the
  same clock in every process on one machine. Records: each applied entry on the
  leader (submitted, proposed, the committing pass, applied, with its connection's
  symbol and the request's sequence), each Raft message a sender wrote (produced,
  write start, write end), each one a replica received (sent, received) and the
  loop pass that handled it, and each flush of the binary worker. `loadgen --trace
  FILE` (binary shared client) writes each answered request's send and receive
  times. `scripts/order_trace_report.py` joins them into 14 hops per order that sum
  to its RTT exactly: to the leader, the worker's queue, the leader's hold before
  the append left, its write, to the follower, the follower's wake, hold and write
  of its answer, back to the leader, the leader's wake, apply, to the worker, the
  send, to the client. The follower's chain follows the first append that carried
  the entry; the committing answer is the earliest received with a match index at
  or past it among those the committing pass took. `e2e_profile.py` puts it in
  each row (`order_trace`) when the arm's args carry it (`{TRACE}` in loadgen's).
- **The CPU split.** `e2e_profile.py --perf CELL` with `--replicas` runs one more
  run of the cell under `perf record -a -g` and classifies every sample
  (`scripts/perf_kernel_split.py`): role, thread group, and user library, syscall
  (scheduler, network or other work under it), softirq or other kernel. The Raft
  loop and sender threads are named `raft-loop` and `raft-send-<peer>` for this.
- **Result.** `bench/results/ordertrace-gha-49702672507-20261216.json` (24 traced
  runs on four runners, every order attributed) and
  `bench/results/perfsplit-gha-49708441460-20261216.json` (four runners); read in
  `bench/predictions/2026-12-16-raft-over-tcp.md`. On the EPYC 7763 and 9V74 the
  median order already takes 540 to 631 µs and every thread hand-off costs 3 to 10
  times what it does on the 6975P-C: the machine is 3.3 to 3.6 of 4 cores busy. The
  gRPC Raft transport is 53% to 55% of all the machine's CPU per order. Tracing
  raised loadgen's p99 1.03 to 1.06 times.

### 17.7 Raft messages over plain TCP (as built, 2026-12-16; the default since the next PR)

A pipelined replica sends every Raft message but state images over one plain TCP
connection per peer instead of the `Raft.Pipe` stream (`src/server/raft_tcp.h`).
This is the default; `--raft-transport grpc` sends on the stream, as before.
`--raft-tcp ADDR,ADDR,...` (one per replica, in `--replicas` order) gives the
addresses; without it each is the replica's `--replicas` address with the port +
1000 (a port with no room is a startup error that says to give `--raft-tcp`).
Every replica listens on its own TCP address whichever way it sends, and serves
`Raft.Pipe` too, so replicas on either transport form one group (a rolling change
of the flag works; `test_replicas_on_both_transports_form_one_group`).
`--raft-stop-and-wait` sends by unary calls and still listens;
`--raft-transport tcp` with it is a usage error. In Kubernetes
(`k8s/replicated.yaml`) the pods also expose 51051.

- A frame is a 4-byte little-endian length and the same `RaftMessage` protobuf.
  The sender writes everything it took from its queue, after the merge, in one
  `send`. A reader thread per accepted connection (`raft-tcp-read`) parses frames
  and calls `RaftHost::step`, as the gRPC handler does; a frame over `kMaxFrame`
  (1 MiB) or one that does not parse ends the connection. The largest message
  that goes this way is an AppendEntries of `raft::kMaxMergedEntries` (1,024)
  merged entries of one 48-byte order each, about 75 KiB with every field at its
  widest; a test pins it under an eighth of the cap. A message over the cap is
  never framed (`append_frame` refuses it; a failed send).
- Both ends set `SO_KEEPALIVE` (first probe after 1 s idle, then every 1 s, 3
  unanswered drop it) and `TCP_USER_TIMEOUT` 2 s (`TCP_RXT_CONNDROPTIME` on macOS,
  whole seconds): a peer that goes silent without closing is dropped about 2 s
  after a send, or a few seconds into an idle read (on Linux the user timeout
  also caps the keepalive probes: about 2 to 3 s; up to about 4 s by the probe
  count), so the next message reconnects and a reader thread does not wait
  forever. On Linux the user timeout also
  covers zero-window probes: a peer that reads nothing for 2 s (a stopped
  process, a full reader) is dropped too, which the first CI-equivalent run
  showed by ending the stuck send the never-reads `[stop]` test holds open
  (`EXCHANGE_TEST_TCP_USER_TIMEOUT_MS` lengthens it there).
- A numeric host is parsed in place. A name is looked up (`getaddrinfo`) on a
  helper thread waited for at most the connect's bound; a late answer is kept for
  the next connect, and a slow or failed lookup falls back to the last answer
  that worked (an address that changed behind a slow resolver costs one failed
  connect). One lookup runs at a time per peer. Every connect looks the name up
  again, so a peer whose address moves is followed. A host-name connect can take
  up to twice the connect bound (the lookup wait, then the connect itself).
- The listening socket is non-blocking: a connection reset between `poll` and
  `accept` is an `EAGAIN`, not a wait for the next connection. This one has no
  test: the reset has to land between the two calls, which no test here can
  arrange (the verifier's mutant without it passed every test).
- Messages go one way on a connection, as on the stream: a replica's answers go on
  its own connection to the peer.
- Failure is handled as on the stream: a connect is bounded by `pipe_stuck_ms`,
  the loop's watchdog `shutdown`s a socket whose send has not returned after
  100 ms (a failed send), the next message connects again, and `stop()` refuses
  new connects. Loss is fine: the leader learns of it from the next rejection.
- Order holds per connection only. After an aborted send the old connection's
  reader can still be handing on frames it had buffered while the new connection
  delivers, so a message can arrive after a later one (the verifier's abort storm:
  4% to 24% of messages; none broken, none twice). Raft takes a reordered append
  (`raft::Node` checks every append against its log).
- State images still go by the unary `Step` call. Within one sender pass the
  frames are sent after an image found in the same batch; Raft takes messages out
  of order.
- `Info.raft_tcp_connects` and `raft_tcp_accepted` count the connections.
  `Info.raft_send_busy_ms` (either transport, added after the A/B) is the age of
  the oldest send still in progress, so a test can tell a send is stuck.
- `EXCHANGE_TEST_SMALL_WINDOWS=1` also sets 4 KiB
  socket buffers on this path. A stopped follower does not stop a write here: the
  pipeline window bounds the unanswered entries to a few KiB, which the sockets
  hold.

**Checks.** `tests/raft_tcp_test.cpp`: frames (whole, partial, too long, not
parsing), messages in order across a clean reconnect, a bad or too-long frame ending
its connection and only it, a connect bounded by its timeout and ended by `abort()`
or `stop()` (to an address where it hangs: a full accept queue on Linux, TEST-NET-1
on macOS), `abort()` and `stop()` ending a send into a socket nobody reads, no
connect after `stop()`, ended readers reaped, a listener stopping with a peer
connected. `tools/tests/test_replication.py` runs the leader-kill, path-count,
merge, stopped-follower, both stop tests and the two image-install tests over TCP
too (the image goes by Step), `--raft-tcp`'s usage errors, and a peer that never
reads: the watchdog ends its stopped sends, and with the watchdog off a send stays
stopped (`raft_send_busy_ms` over a second) until `stop()` ends it.
`test_binary_replicated.py` runs the binary loadgen over TCP. All check the logs
replay to the same events.

Hand mutants of `raft_tcp.h`, `replica.h` and `server_main.cpp`: my 16 and the
verifier's 24. The verifier's nine survivors (at 9d91c32) were rerun against the
tests above. Seven are now killed:
- `Sender::stop()` and `abort()` without the shutdown, an abort during connect
  ignored, a bad frame not ending its connection, readers never reaped: by
  `raft_tcp_test`;
- the host's `stop()` not stopping its TCP senders: by the never-reads `[stop]`
  test, 3 of 3 runs (it now waits for a send stuck a second first);
- images in TCP frames: by the TCP image tests (no `Step` call seen);
- the address count unchecked: by the usage test.

Two survive, and have no test. The connect bound replaced by 600 s: the loop's
watchdog ends a stuck connect at the same `pipe_stuck_ms`, so only `raft_tcp_test`
pins the bound, at the `Sender`. The host's `stop()` leaving the listener running:
`~Listener` stops it at exit, and "no `step()` after `stop()`" is untested. The
`[stop]` test alone can still pass with `Sender::stop()` not shutting the socket (1
of 3 runs): the stuck send sometimes ends by itself after SIGTERM. `tools/tests/test_raft_tcp_score.py` tests each bound of
the scorer at its edge and that the committed result is its output on the raw rows.

**Chaos over TCP.** Before the flip the chaos soak was rerun with TCP as the default
(soaks run 49763333273 at `eb37110`: the `chaos48` faults with fsync off the loop, 2
segments of 0.5 h on EPYC 7763 runners): 581 faults, 0 of 354,036 acknowledged orders
lost, 0 accepted twice, logs identical and replaying, 0 down windows. The soak's
partition now drops the Raft TCP port too and checks each partition: the cut-off
replica's Info, read on 127.0.0.2 (an address the rules let through and no peer
uses), must show no commit-index movement from 0.5 s in to the end while the others'
moves; 129 of 129 held. The rules from before already cut Raft over TCP in practice,
since they drop every packet the replica sends (ACKs and SYN-ACKs too): 0 leaks in 78
partitions. Rules that drop only the gRPC port, the negative control, leaked in all 29
partitions that could be checked (`bench/results/partition-negctl-gha-49763250114-20261216.json`).

**Limits.** The four listed while the flag was opt-in are closed above, before it
became the default: a 64 MiB frame (now 1 MiB), no keepalive or user timeout, an
unbounded name lookup, a blocking listening socket. Their checks, in
`raft_tcp_test`: the largest append under an eighth of the cap and an oversized
message refused; a frame of exactly the cap awaited, one byte more refused; a
lookup that takes 1.5 s bounded by a 150 ms connect, its answer used by a later
one, and one lookup at a time; a name whose address moves followed at the next
connect, and behind a slow lookup after one failed connect; a host name
connecting; and, on Linux with
passwordless sudo (CI's grpc-build job, where a skip fails), iptables dropping a
connection's packets until the sender's sends fail and the reader ends, each
within 10 s. What stays:

- The port has no authentication, as the gRPC Raft port has none; anyone who can
  reach it can make a replica hold 1 MiB per connection, and can send it Raft
  messages.
- The keepalive and timeout values are fixed (`raft_tcp::Options` defaults), not
  flags.
- **Upgrading a running group** from a build before this one: an older build has
  no Raft TCP listener and a new one does not fall back, so a new replica on the
  default sends its Raft messages (all but images) to a port nobody listens on.
  The verifier's probe: with two new replicas and one old, or one new and two
  old, the group commits while all three are up, but after one more replica is
  killed nothing commits with two of three up, and an old follower started
  behind two new ones gets the image by gRPC and then stays behind. Upgrade with
  `--raft-transport grpc` on every new replica until every replica runs the new
  build, then drop the flag one replica at a time (a mixed-transport group of new
  builds works: `test_replicas_on_both_transports_form_one_group`).
  `tools/tests/test_mixed_versions.py` passes the flag to the new build.
- Ordering holds per connection only (above).

**Result.** `bench/predictions/2026-12-16-raft-over-tcp.md`, written before the change:
twelve runners at 25,000 orders/s against the gRPC stream
(`bench/results/rafttcp-ab-gha-49711686121-20261216.json`).

| Runner model             | Runners | Base RTT p99, µs   | Change RTT p99, µs |
| ------------------------ | ------- | ------------------ | ------------------ |
| Xeon 6975P-C             | 6       | 254.0 to 311.3     | 172.0 to 196.6     |
| Xeon Platinum 8573C      | 2       | 376.8 to 1,015.8   | 229.4 to 278.5     |
| EPYC 9V74                | 2       | 655.4 to 852.0     | 262.1 to 311.3     |
| EPYC 7763                | 1       | 1,310.7 to 1,572.9 | 688.1 to 852.0     |
| EPYC 9V45                | 1       | 720.9 to 1,114.1   | 327.7 to 1,048.6   |

- The replicas' CPU per order fell to 0.558 to 0.736 of the stream's on every runner,
  in both run orders, and RTT p50 to 0.474 to 0.704.
- The 500 µs p99 target holds in every run on three models. The EPYC 7763 is still
  CPU-bound (2.815 to 2.861 cores busy in the change arm).
- On the EPYC 9V45 the p99 ratio was 1.00 in the pairs that ran TCP first, with the
  machine 1.665 to 1.937 cores busy. Its tail is not CPU queueing; not measured further.
- `--raft-tcp` stays opt-in for now: the default path is unchanged by this PR.

### 17.8 The EPYC 9V45 tail (measured, 2026-12-16; no change)

After 17.7, the EPYC 9V45 was the one model that missed 500 µs p99 while its machine
sat under two of four cores busy. Four measurement-only rounds on Actions runners
looked for the cause. Each ran the 17.7 group: 3 replicas, binary entry, 25,000
orders/s, 50 ms tick, a 6 s window. `scripts/e2e_profile.py` added per-100 ms
timelines from `/proc/stat` (busy and steal per CPU), an optional pinned clock-gap
probe (`scripts/clock_gap.c`), each replica's image events, and `/proc/meminfo`
Dirty and Writeback. A stall interval is a 100 ms interval whose slowest order
took 1 ms or more.
`scripts/tail_study_report.py build|check` computes every number below from the
four round files into `bench/results/tail-9v45-summary-20261216.json`.

| Round | Result file                                     | Question                              |
| ----- | ----------------------------------------------- | ------------------------------------- |
| 1     | `cputimeline-gha-49798002827-20261216.json`     | steal, per-CPU busy (A/A)             |
| 2     | `cputimeline-r2-gha-49801909372-20261216.json`  | clock-gap probe; images off           |
| 3     | `cputimeline-r3-gha-49806167192-20261216.json`  | images off, with the per-order trace  |
| 4     | `cputimeline-r4-gha-49807640469-20261216.json`  | replicas' logs on tmpfs against ext4  |

**What the tail is.** On the default path (images on, no probe: 30 runs on 9V45
runners), the machine was 1.61 to 1.90 cores busy, and the median 100 ms interval's
p99 was 188 to 251 µs. Each window had 5 to 17 stall intervals, and they held 26% to
100% of the window's slowest 1% of orders. One run's window p99 was 49,491.6 µs: a single stall
of about 105 ms (its slowest order took 105,095.2 µs) held all of that window's
slowest 1%. The per-order trace (round 3, 12 runs on one 9V45) splits
the tail's time by hop:
- Images on: `queue` (submit to the leader's Raft loop proposing the order) is the
  largest hop in all 6 runs, but at 0.88 of the tail's time in one and 0.18 to 0.23
  in the other five.
- Images off: `follower_wake` (a follower's loop waking to take the leader's
  message) is the largest hop in all 6 runs, at 0.40 to 0.50, and `queue` is 0.15
  to 0.17.

So the tail is Raft loops, the leader's or a follower's, not running for
milliseconds while orders wait on them.

**Ruled out.**
- Steal: the `/proc/stat` steal counter stayed 0 since boot on every 9V45, 9V74,
  8573C and 7763 runner. Only Xeon 6975P-C runners count it, at most 31 jiffies.
- Hypervisor pauses: on the 9V45 (6 runs) the probe thread saw no gap without its
  own context switch longer than 157.9 µs. Such gaps added up to at most 0.014% of
  the time, and no tail order overlapped one of 100 µs or more. Other models had
  longer ones (369.1 µs on a 6975P-C, 792.5 µs on the 8573C), and no tail order
  overlapped any of them either.
- CPU saturation: under two cores busy, with idle CPUs throughout.
- Images as the p99 driver: 68% of intervals with an image had a stall, against
  33% of all intervals. But only 38% of stalls had an image beside them (27% by
  chance). With images off, the window p99 ran 260.7 to 636.9 µs, against 208.6 to
  968.7 µs with them on, on the same runners. Paired by run, off / on was 0.39 to
  2.08, median 1.06, and off was lower in 6 of 12 pairs.
- File writes: round 4 put every replica's logs on tmpfs. No 9V45 was drawn;
  medians per model, tmpfs against ext4:
  - EPYC 7763 (6 runs each): 17.5 against 17.5 stall intervals, p99 716.9 against 695.0 µs.
  - Xeon Platinum 8573C (2 each): 11 against 11, p99 417.8 against 442.8 µs.
  - Xeon 6975P-C (4 each): 6 against 7.5, p99 199.7 against 185.8 µs.

  The loop's Step passes over 1 ms came to 7.42 per replica per run on tmpfs and
  7.39 on ext4. Writeback was under way in at most 58% of a run's stall intervals
  on ext4, and in up to 100% on tmpfs, where it can only be other files' (tmpfs
  pages are never written back).

**Found: the log vector's growth.** With images off (round 3), every runner had a
stall about 2.5 s into the window. In 14 of the 16 images-off rows, its slowest
order was the 16,384th order of a symbol (5.8 to 8.1 ms). With 8 symbols that is
about log entry 131,072 = 2^17. `raft::Node` keeps its log in a `std::vector<Entry>`,
and `propose` on the leader and AppendEntries on a follower append to it, inside the
loop's Step stage. Each doubling moves the whole log in one pass, and the Step
histograms show it as a ladder. In images-off runs, each power-of-two bucket from
256 µs to 16.384 ms holds a pass in 88% to 100% of replica-runs: one doubling per
bucket, each twice the last. (The histogram's buckets are powers of two in µs, so "1
ms" below is 1.024 ms and "4 ms" is 4.096 ms.) Passes of 4 ms or more were two or
three per images-off replica-run: the doublings past 2^18 and 2^19, by their size.
The doubling past 2^17 usually falls in the 2 to 4 ms bucket. The fixed stall's 5.8
to 8.1 ms fits the leader and then a follower doubling in turn (inference). With
images on, there was at most one 4 ms pass per replica-run on ext4; one tmpfs
replica-run had two.

With images on, compaction (17.3) keeps the log under 2^17. But it moves only the
kept tail into a new vector, whose capacity is that tail's size: the entries since
the image's index, a few hundred (reading, not measured). From there the vector
doubles again, seven or eight times before the next image, and the last of those
moves between half and all of the 100,000 entries between images. Step passes over 1 ms came to 6.5 to 7.4 per replica
per run with images on, about one per image cycle. That fits, but no timestamps tie
those passes to the doublings.

**What remains.** Most 9V45 stall intervals line up with neither an image nor a
doubling we can see, and nothing measured here explains them. Next candidate: a
log that does not move its entries when it grows (chunks or a deque). It is cheap,
and its prediction bounds the loop's Step time per image cycle and the 9V45 p99.

### 17.9 Room for the log, or a log that never moves (A/B, 2026-12-16; neither kept)

17.8 found that the Raft log's `std::vector` doubles in one loop pass. With images off it
doubles without bound; with images on it doubles again after every compaction. Two arms
went against today's vector (`bench/predictions/2026-12-16-raft-log-growth.md`, written
first; result `bench/results/loggrow-ab-gha-49815716716-20261216.json`, scored by
`scripts/loggrow_score.py`). Both were built at commit 065831e, and both were removed
afterwards (below):

- **Reserve** (`--raft-log-reserve N`, off by default): the node reserved room for N
  entries at the start, after a restore, after each compaction and after an image
  install. The run used N = 200,000, twice `--snapshot-every`. A log that stays under N
  never doubles.
- **Deque** (`-DEXCHANGE_RAFT_LOG_DEQUE=ON`): the log's type, everywhere it was held or
  passed, became a `std::deque<Entry>`, which never moves an entry. Compaction still
  moved the kept tail into a new deque and handed the old one to the image thread.

The scores, per claim, as runners held:

| Claim                                   | Reserve (12 runners) | Deque (3 runners) |
| --------------------------------------- | -------------------- | ----------------- |
| Step passes ≥ 1 ms at most 0.50x        | 11 of 12             | 1 of 3            |
| No harm: CPU ≤ 1.03x, p99 ≤ 1.10x       | 11 of 12             | 2 of 3            |
| 9V45: stall intervals ≤ 0.85x           | not tested (no 9V45) | 0 of 1 (0.857)    |
| 9V45: p99 ≤ 1.00x, every run ≤ 500 µs   | not tested           | 1 of 1            |
| Images off: no doublings, no 2^17 stall | (not run)            | 3 of 3            |

Reserve's two misses and the deque's no-harm miss were each one runner, decided by a
single pair in one run order. Every runner but the 9V45 ran one pair per order.
- Reserve, Step passes: a 6975P-C at 0.526x.
- Reserve, no harm: a 6973P-C's CPU at 1.047x.
- Deque, no harm: the 8573C, in its base-first pair, at p99 1.226x and CPU 1.046x.

The deque's Step-pass misses: on the 9V45 in the base-first order only (0.538x over 3
pairs; change-first 0.478x held), and on the 6975P-C in both orders (0.8x, 0.7x).

With reserve, the 1 ms Step passes fell from 17 to 26 per run to 2 to 10. So most of
them were the doublings. With the deque, 5 to 16 passes per run remained, and nothing
measured here says what they are.

Claim 1 was an every-runner claim and failed for both arms (reserve on 1 runner, the
deque on 2). The prediction's rule for that is that neither change is kept, and its
alternative to becoming the default is removal. So both arms were removed: the flag,
the build option, the log-type alias, the Info fields (55, 56) and their tests.
Whether reserve moves the EPYC 9V45's tail was not tested, because no 9V45 was drawn
in 12 runners. Bringing it back needs a new prediction that draws one, starting from
065831e (off main after the squash merge; reachable from `refs/pull/121/head` and the
branch `claude/raft-log-growth-precheck`).

## 18. Cost per million messages and new orders (estimate, 2026-12-16)

The roadmap asks for under $0.50 per million orders on GKE. Nothing has run on GKE, and the
project spends no money, so this is an estimate: the CPU and memory that committed runs used,
priced at GKE's published list prices. `scripts/cost_model.py build|check` writes and checks
`bench/results/cost-per-million-20261216.json`; the prices, with their source pages, are in
`bench/prices/gcp-us-central1-20261216.json` (us-central1, on-demand, read 2026-12-16).
The README's price table gives each price with its source page and retrieval date, and its
sizing assumptions list (node type, utilisation headroom, replicas, logs, clients excluded) states
what each number assumes; every figure there is a range over runs and over the two sizings.

**What is priced.** Three groups of committed runs, every run of each, no selection:
- one unreplicated shard with binary entry at 50,000 orders/s offered (the shared-client arm of
  `binclient-gha-49017094821`, 18 runs on 3 runners): one pod, the server process;
- one shard as 3 Raft replicas over TCP at 25,000/s offered (the TCP arm of
  `rafttcp-ab-gha-49711686121`, 72 runs on 12 runners): one pod per replica, each with its own
  CPU and peak memory (VmHWM);
- the competition week's venue, one row per day (`week-48311845440`, 7 days): one pod per process
  (3 shards, the FIX gateway, the websocket gateway), each from its own CPU over the day, at the
  day's message rate. The days' runner CPU model was not recorded.

**From a run to dollars.** Each process is one Autopilot Pod in the general-purpose class, sized
from its own CPU: CPU used times the sizing's headroom (1 for "CPU requested = used", 2 for "pods at
50% CPU"), at least 250m and rounded up to the next 0.25 vCPU (Autopilot without bursting). An even
split of a venue's CPU over its pods would hide that the FIX gateway sits on the 250m floor (the
verifier's PR 122 finding). Memory per pod is the largest of its measured peak, 1 GiB per requested
vCPU (the class's lowest ratio) and 512 MiB; ephemeral storage is Autopilot's default 1 GiB per pod.
Per hour on top:
- the cluster fee ($0.10) and one forwarding rule for client traffic ($0.025);
- in the binary runs, load-balancer data in and out ($0.008 per GiB each way) and internet data
  transfer out ($0.12 per GiB, Iowa to North America) at the binary protocol's sizes, 64 bytes per
  request and 16 + 48 per event back, with each run's own events per message;
- inter-zone transfer ($0.01 per GiB) for replication, 48 bytes of payload per message to each of
  2 followers;
- 24 hours of logs on balanced persistent disk: 48 bytes of input and 48 per event per message,
  and 48 more of `raft.log` payload on each replica (the venue's shards at one event per message).
Dollars per million messages = dollars per hour / (messages per hour / 10^6). Messages are orders,
cancels and replaces; dollars per million new orders multiply that by the input's messages per new
order (1.369 for `gen-flow -n 600000 -k 8 -s 1`, pinned by a test that regenerates it; 1.578 over the
competition week). The target is judged per new order, the larger figure.

**What it shows.** Every run is under $0.50 per million new orders in both sizings: the worst, a
competition day with pods at 50% CPU, is $0.129 ($0.082 per million messages). In the binary runs
most of the cost is data transfer, mainly the responses' internet transfer out; at the competition's
rate the fixed costs are 47 to 55% with pods at 50% CPU and 58 to 64% with pods 100% busy, and compute
most of the rest. A venue that is not busy pays for
the fixed costs: $0.125 per hour alone passes $0.50 per million messages below about 69 messages/s.

**What it does not cover.** It is not a bill: the CPU was measured on Actions runners, not on
Autopilot's machines. The competition venue's gRPC, FIX and websocket bytes were not recorded and are
not priced; its worst day would reach $0.50 per million new orders at about 1.97 kB of responses per
message. Replication and log bytes leave out framing. The shard runs recorded no memory (they get the
ratio and floor), and the 24-hour soak saw a shard grow to about 0.98 GB. Clients are not counted, nor
the free tier or the first free GiB of transfer. Committed-use and Spot prices would lower every
number; the Balanced class (in the price file) would raise compute by about 45%.

## 19. ITCH 5.0 feed handler (as built, 2026-12-24)

`src/itch/` reads a Nasdaq TotalView-ITCH 5.0 day and keeps an order-by-order (L3)
book for every stock in it. It replaces the Python converter (5.6) where a book is
what is wanted: the converter turns 24 stocks into engine orders, the handler keeps
Nasdaq's own book for all of them. Choices and their alternatives are in
`DECISIONS.md` (D1 to D11); this section is what was built and what it measured.

**Parser** (`itch.h`). Messages are read in place: a view is a pointer into the
buffer and each accessor loads its field big-endian at the specification's offset.
`parse()` walks the 2-byte length framing, checks the length against the type's
(every ITCH 5.0 type, 23 of them), and calls the visitor; an unknown type byte or a
wrong length is counted and skipped by the framing, never fatal. A partial last
frame is left for the caller, and a message limit stops the walk at an exact count
(the cross-check's checkpoints). The tool loads and gunzips the whole file into
memory first, so timed passes measure parsing and books, not zlib or the disk.

**Books** (`book.h`, `handler.h`). One book per stock locate (an array of 65,536).
- **Orders:** 24-byte records in a pool with a LIFO free list.
- **References:** an open-addressing table maps each reference to its order (linear
  probing, Fibonacci hashing, backward-shift deletion), 2^18 slots, doubled at half
  load. The BX day never doubles: at most 76,126 orders are live at once, against
  references up to 89,116,748.
- **Queues:** each price level is a FIFO linked through the orders in Nasdaq's time
  priority. An add or a replace joins the back; a partial execution or cancel keeps
  its place.
- **Queue position:** orders and shares ahead of any order come from a walk to the
  level's head (`queue_ahead`), the input project B needs.
- **Price index:** a template parameter. `SortedVecLevels` (sorted vector, best at
  the back, scan then bisect) is the default; `MapLevels` (`std::map`) is the
  reference arm. Both map a price to a level in one level pool, so they differ only
  in finding the price.
- **Other messages:** P, Q and B do not touch the displayed book and are counted.
  R names a locate, H sets its trading state.
- **Anomalies:** unknown and duplicate references, zero shares, executions over the
  shares left, and a locate that is not the order's are counted per type, with the
  converter's semantics (D7).

**Correctness.**
- `tests/itch_test.cpp` builds every message by hand at the specification's offsets,
  with 0xA5 in the fields that must not be read. It covers:
  - every message kind and every anomaly, on both containers;
  - framing faults and partial frames;
  - the reference table against `std::unordered_map` through growth and
    backward-shift deletion;
  - a differential run of 1,000,000 random book messages through both containers
    and a naive model (a map of price to a deque of references), compared in full
    every 5,000 messages, with growth forced on every pool and table.
  Eight types never occur on the BX day (B I J K O Q W h); they are tested only by
  these hand-built messages.
- `uv run itch-crosscheck` compares the handler with the converter's own state on a
  real day (D8). Every 1,000,000 messages and at the end it compares each of the 24
  stocks: live orders, shares and levels per side, best bid and ask, book messages,
  add orders, and a digest over each level's references, shares and queue order.
  The converter's side is rebuilt from its live-order dict, whose insertion order is
  Nasdaq's queue order. Whole-file per-type counts and timestamps are compared too.
  *Scope:* the per-stock fields and digests cover the orders the converter keeps,
  priced on the cent at 1 to 65,536 ticks ($0.01 to $655.36); the rest are compared
  only as a count per checkpoint (`unrepresented_orders`). The day has 78,279 orders
  off the penny (`bench/results/itch-facts-bx-20261224.json`), which the digests do
  not see.

**Results on the BX day of 2019-12-30** (Apple M4, 10 cores, macOS 27, AC power, lid
open; Release build, AppleClang 21; `bench/results/itch-handler-bx-20261224.json`,
run at fcea2d7 under the HARD bench lock, 09:16 to 09:43Z, harness at normal priority).
- *State:* 29,156,757 messages of 15 types; no unknown type, bad length, unknown or
  duplicate reference, or zero-share message; at most 76,126 orders live; every book
  empty at the end; no pool or table growth.
- *Cross-check:* the handler equals the converter at all 30 checkpoints for all 24
  stocks: 7,249 values, 0 differences, 27,563 live orders summed over the checkpoints
  (`bench/results/itch-crosscheck-bx-20261224.json`; per-stock detail stays in the
  gitignored `data/itch/`).
- *Speed:* one core, the day in memory (gunzip about 1 s, untimed). Each process
  makes one untimed warm-up pass (recorded as `warmup_runs`, not in the figures), then
  5 timed whole-day passes. Vector and map: medians of 12 processes, alternated per
  round in both orders; the top-N rows: 6 processes each, run after each round's pair;
  Python: the converter in a subprocess, the day in memory:

  | Configuration | ns/message | messages/s | process medians |
  |---|---:|---:|---|
  | all 7,380 stocks, sorted-vector levels | 23.2 | 43.1M | 22.4 to 24.0 |
  | all stocks, `std::map` levels | 41.2 | 24.3M | 40.2 to 41.9 |
  | top 24 stocks by adds (the converter's set size) | 5.9 | 169M | 5.8 to 6.0 |
  | top 10 stocks by adds | 4.54 | 220M | 4.49 to 4.59 |
  | Python converter, its 24 stocks | 269 | 3.7M | 268 to 270 (3 runs) |
  | Python converter, every stock | 612 | 1.6M | 1 run |

  `std::map` over the sorted vector, per round: each side is the median of all that
  round's timed passes of the arm (its 2 processes x 5 passes, 10 values), not the
  median of the two process medians. 1.79, 1.79, 1.76 with the vector first and
  1.80, 1.77, 1.81 with the map first (median 1.79); the vector was faster in every
  round of both orders. The converter takes 45 times as long as the handler on the
  same 24 stocks, and 26 times as long for every stock.
- *Reference c, cited, not compared:* poenitens-42/cpp-hft-project reports 99.0M
  messages/s, 10.1 ns per message, for "full replay into 10 books" of BX 2020-03-02
  (109.4M messages) on a Ryzen 7 7730U with an isolated core (README read 2026-12-24
  at bcaa121). Its repository has no license, so it was not built or run here and no
  same-hardware comparison exists; the top-10 row above is this handler on another
  day and another CPU. No ratio between the two is claimed.
- *Queue truth (a preview of step 2):* 580,281 of the 581,525 executions (E and C,
  99.79%) named the order at the front of its level, and every one of those levels
  was the best on its side; the 1,244 others are step 2's subject. Step 2 (19.1) classes them.

**Limits.**
- *Machine:* the lock held other sessions' guarded steps, not their other processes.
  Load before each process was 1.38 to 1.86 (gate: under 1.5 and at most 1.5 busy
  cores, 120 s cap); swap 5.8 to 5.9 GB (5.4 to 5.5 GiB) used throughout, 80% of memory free. 9 of the 38
  processes are flagged contended: 4 started after the 120 s cap with the load still
  at 1.5 or more, and 6 had a foreign process at half a core or more just before or
  after (category `other` for 5 of them, `system` for 1); one process is in both
  groups. Without them the medians move by 0.05 ns or less (vector 23.2 over 8
  processes, map 41.2 over 9, top 24 5.9 over 5, top 10 4.56 over 5).
- *Privacy:* the committed JSON records each sampled process as a category
  (claude/session, build/compile, browser, docker/vm, system, other; the table is
  `CATEGORIES` in `scripts/itch_bench.py`) with its CPU share, never its name; the
  same holds for the processes `pmset` lists as preventing sleep. Names stay in the
  gitignored raw file under `data/itch/`.
- *What is timed:* whole passes, so these are throughput figures. The M4's counter
  ticks every 41.67 ns, longer than a message, so per-message percentiles wait for
  the x86 runners in step 4. One day of one venue, and BX is a small one (29M messages).
- *Tracked rows:* `--top N` counts other stocks' book messages without decoding them
  (23,718,684 of the 29,156,757 messages, 81%, for N = 10), so those rows mostly measure
  a filter; poenitens-42's 10-book figure has the same shape (its README: 87% of
  messages untracked on its day).
- *An earlier run* on a busy machine (2026-12-24 06:00Z, load 2.1 to 3.9, no lock,
  a foreign full-core process at the start of 14 of its 36 processes and at the end of 20) gave 25.6 ns/message for the
  vector arm and 45.3 for the map; it is not committed and not used.
- *Not built:* no network input yet (step 4), no mmap or streaming path in the
  timed loop, no NOII or MWCB handling beyond counting, no persistence of books.

### 19.1 Queue truth check: exploratory (as built, 2026-12-24; Project A step 2)

**Question.** Does each execution name the order the handler's book has next, the first
order of the best level on its side? If not, why not, and how much of the engine's
replay disagreement (5.6: 1,594 of 110,875 takers) follows from it?

**Method.**
- `Handler` takes an observer as a second template parameter (`NoObserver` by default).
  Its hooks sit behind `if constexpr`, so the plain handlers compile to the same code:
  the disassembly of `feed()` for both `FastHandler` and `MapHandler` is identical
  before and after the change (Apple clang 21, `-O3`, arm64, checked 2026-12-24). A `static_assert` in the tests checks that the default is
  unobserved, and a test checks that the observer changes no counter.
- `TruthStudy` (`itch/truth.h`) sees each E and C before it applies. It places the
  execution as first in its queue or not, at the best level or not, and E, or C
  priced at, past or short of the display price ("past" means beyond it toward the
  other side of the book: higher for a bid, lower for an offer, as an order ranked
  at a more aggressive price than it displays would execute). For each execution not on
  the first order, it walks the queue ahead: orders and shares ahead, the level's
  rank, whether the book is locked or crossed, how the order joined (A, F or U), and
  the first later event on each order ahead (same nanosecond or later).
- `itch_handler --truth OUT` writes counts only. `--truth-detail` (a row per
  execution not on the first order) and `--truth-seq` (8 bytes per execution) are
  per order, so they go to the gitignored `data/itch/` only.
- `uv run itch-truth` runs the handler for every stock and for the converter's 24.
  It joins the 24-stock sequence one to one with the converter's takers (the
  converter writes one taker per E or C on a mapped order, in message order; the
  join refuses a count or share mismatch) and with the replay's event log. Each
  taker that did not fill exactly the order it named is then classed:
  - **direct:** the handler had that order behind others;
  - **knock-on:** the handler had it first, and the taker named or filled an order
    the engine's divergence had already touched, in event order. Touched means it
    was named or filled by an earlier disagreeing taker, it was in a trade with no
    IOC taker, or it was an engine Replace of such an order;
  - **other:** neither.
- The tool checks three things: its taker classes match `itch_agreement`'s; the taker
  count matches the handler's execution count; and the handler's C executions at a
  price other than the display price match the converter's `exec_price_differs`.

**Results, exploratory** (`bench/results/itch-truth-bx-20261224.json`, BX 2019-12-30,
all three checks pass; the classes were found on this same day, with no prediction):

| | every stock (7,380) | converter's 24 |
|---|---:|---:|
| executions (E and C) | 581,525 | 110,875 |
| on the first order of the best level | 580,281 (99.79%) | 110,165 (99.36%) |
| first order, not the best level | 0 | 0 |
| not the first order | 1,244 | 710 |
| E | 578,839, all on the first order | 110,064, all on the first order |
| C past the display price | 2,686 (1,442 first, 1,244 not) | 811 (101 first, 710 not) |
| C at, or short of, the display price | 0 | 0 |
| book locked or crossed at an execution | 0 | 0 |

- **One class.** Every execution not on the first order is a C, priced one cent
  past the display price (+100 in units of $0.0001), at the best level, between
  09:30 and 16:00. The orders it went to joined by A (1,143) or by a replace (101),
  with orders ahead of it (1: 359, 2: 182, 3 to 5: 584, 6 to 10: 103, 11 or more: 16).
  The first event on each of the 3,905 orders ahead, in the same nanosecond as the
  execution: executed 75, deleted 1; later: deleted 3,268 (84%), executed 506,
  cancelled 32, replaced 23; none before the end of the day: 0. For 45 executions,
  every order ahead was executed in that nanosecond.
  The C executions on the first order are the same one cent past the display price
  (1,408) or $0.0001 past it (34).
- **Engine, all 1,594 explained:** 663 direct and 931 knock-on, 0 other.

  | handler | exact | other only | split or partial | unfilled |
  |---|---:|---:|---:|---:|
  | first order | 109,234 | 623 | 276 | 32 |
  | not the first order | 47 | 636 | 27 | 0 |

  The 47 takers the engine filled exactly, though the handler had others ahead,
  are not traced further. Without Replace tracking, 2 knock-on takers had been
  "other".
- **How selective "touched" is** (Verifier 1's measure, reproduced with a local
  script on the same files; not in the committed JSON): of the 109,234 takers the
  handler had first and the engine filled exactly, 103 (0.09%) named an order
  already touched, against all 931 disagreeing takers the handler had first, which
  named or filled one. Of
  those 931, 207 named a touched order and 724 qualify only through an order the
  engine filled instead.

**Likely mechanism (an inference).** ITCH carries no order type, so the cause cannot
be read from the feed. A C one increment past the display price, at an order queued
behind displayed orders at that price, fits an order displayed one increment worse
than the price it ranks and executes at. BX Rule 4702(b)(1)(A) ("Price to Comply")
describes such an order: displayed one increment away from a locking price and
ranked at a non-displayed price. Post-Only orders that would lock another market's
quote behave the same way (4702(b)(4)(A)). Price priority (4757(a)(1)) puts such an
order ahead of the displayed orders at its display price. "Price to Display" (4702(b)(2)) ranks at its display price,
so it does not fit. BX's ITCH 5.0 specification (section 4.4.2) defines C as an
execution "at a price different from the initial display price". Sources:
SR-BX-2015-015 and SR-BX-2022-013 Exhibit 5 (sec.gov), the BX TotalView-ITCH 5.0
specification (nasdaqtrader.com). Caveat: the rule text in force on 2019-12-30 was
not read, only the versions filed in 2015 and 2022.

**Limits.**
- *Exploratory:* the class was found on the same day it is reported on, with no
  prediction made first. The counts are exact and have no pass/fail band. A
  confirmatory run on another day waits for a download OK (DECISIONS.md D11).
- *The engine's knock-on class* is a reachability argument (each taker touches an
  order the divergence reached first), not a replay with the hidden prices put
  back. That replay would need each order's ranked price, which ITCH does not carry.
- *One venue, one day.* BX is small (581,525 executions).
