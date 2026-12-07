# soak24 memory growth: the resting book, not a leak

Numbers are in `soak24-memory-attribution-20261207.json`, next to this file.

## What grew

In soak24 (Actions run 47667912661, commit `94f502b`), each 4.8 h segment's shard memory rose roughly linearly:

- from about 140 MB to 917 to 929 MB (largest shard);
- about 67 bytes per order sent, summed over the 3 shards (Linux RSS from the job logs).

## Why

The soak sends one 600,000-message flow over and over (`loadgen --loops`). Each pass adds `pass * id_span` to every order id, so every pass sends fresh orders. The flow's cancels and replaces target only the orders of their own pass, so whatever a pass leaves resting is never cancelled.

Applying the flow 10 times through the reference book (`exchange_tools.refbook`), with the same per-pass id shift:

| what           | result                                                                                          |
| -------------- | ----------------------------------------------------------------------------------------------- |
| resting orders | grow by about 190,000 per pass (0.316 per message), with no sign of levelling off               |
| price levels   | flat at 1,793                                                                                   |
| id history     | stays at or below 1,519,663 entries; its bound is 1,572,864 (24 books × 2 generations × 32,768) |

So 67 bytes per message ÷ 0.316 resting orders per message ≈ **212 bytes per resting order**.

## Where the bytes are

A heap diff of one shard of a short local soak (`heap -s` at 60 s and 230 s) shows the growth in two kinds of small allocation, one each per resting order:

- 48-byte nodes: +147,443;
- 64-byte nodes: +147,423.

They match the two hash maps that keep a per-order copy of state the book also holds. Both are erased when the order leaves the book.

| per resting order                                                           | bytes      |
| --------------------------------------------------------------------------- | ---------- |
| book order pool slot (`OrderBook::pool_`)                                   | 48         |
| book id map slot (`IdMap`, 16 B slots, at most half full)                   | 32 to 64   |
| `unordered_map<OrderId, Own>` node (`server_main.cpp`, `own_`), plus bucket | 56 to 64   |
| `unordered_map<OrderId, Live>` node (`market_data.h`, `live_`), plus bucket | 72 to 80   |
| total                                                                       | 208 to 256 |

## Consequences

- **Not a leak.** Memory follows the number of resting orders, and the soak's workload makes that number grow without bound. A soak meant to show steady-state memory needs a flow whose book stays bounded.
- **Not the order id history.** It is bounded by construction and allocated at startup.
- **Optimization candidate, not done.** `own_` and `live_` duplicate fields the book's `Order` already has: account, side, price, remaining, filled. Deriving them from the book would save about 128 to 144 of the 212 bytes. It touches the hot path, so it needs its own change with a benchmark.

## Limits

- The per-pass counts come from the Python reference book, not the C++ engine. The engine's event logs replay identically to the reference book in CI, so the counts carry over, but the engine's own resting count was not read: the server does not report it.
- The heap diff was taken on macOS with a single short local soak. The 212 B figure comes from Linux RSS on Actions; the per-structure budget is arithmetic from the type sizes.
