// Core wire types shared by the matching engine, the replay tool and the gRPC
// front end. Everything here is a POD with a fixed layout so that input files
// and event logs are byte-for-byte reproducible across runs and builds.
#pragma once

#include <cstddef>
#include <cstdint>

namespace exchange {

using Price = int64_t;      // integer ticks; 0 means "market" on a NewOrder
using Qty = int64_t;        // lots
using OrderId = uint64_t;   // client-assigned, unique per symbol; 0 is reserved
using SeqNo = uint64_t;     // position in the shard's output sequence
using SymbolId = uint32_t;  // dense index into a shard's book table

// The symbols shard `shard` of `shards` serves: symbol % shards == shard, below
// the configured count. exchange_server rejects any other symbol with
// UnknownSymbol before its engine sees it (and logs both), so `replay` of a
// shard's log must apply the same rule (--shard/--shards) to reproduce it.
constexpr bool shard_owns(SymbolId symbol, uint32_t shard, uint32_t shards, size_t symbols) {
  return symbol < symbols && symbol % shards == shard;
}
using AccountId = uint32_t; // used for self-trade prevention

enum class Side : uint8_t { Buy = 0, Sell = 1 };
constexpr Side opposite(Side s) { return s == Side::Buy ? Side::Sell : Side::Buy; }

enum class TimeInForce : uint8_t { GTC = 0, IOC = 1 };

// Status (DESIGN.md 14.3) asks the shard about order_id; it is ordered and
// replicated like an order, and it can fence an id the book never accepted.
enum class MsgKind : uint8_t { New = 0, Cancel = 1, Replace = 2, Status = 3 };

enum class RejectReason : uint8_t {
  None = 0,
  UnknownOrder = 1,    // cancel/replace of an id that is not resting
  DuplicateOrder = 2,  // new/replace with id 0 or an id in the book's id history
  BadQty = 3,          // qty <= 0
  BadPrice = 4,        // price < 0, or replace to a non-positive price
  PriceOutOfBand = 5,  // limit price outside the book's configured band
  BadReplaceQty = 6,   // replace qty <= already filled qty
  UnknownSymbol = 7,
};

enum class CancelReason : uint8_t {
  User = 0,             // explicit Cancel message
  Ioc = 1,              // IOC remainder
  MarketRemainder = 2,  // market order ran out of liquidity
  SelfTrade = 3,        // resting order cancelled by self-trade prevention
};

// Inbound message, 48 bytes. For Replace, order_id is the NEW id and
// orig_order_id is the resting order being replaced (FIX ClOrdID/OrigClOrdID).
struct Message {
  MsgKind kind;
  Side side;         // New only
  TimeInForce tif;   // New only
  uint8_t flags;     // reserved
  SymbolId symbol;
  OrderId order_id;
  OrderId orig_order_id;  // Replace only
  AccountId account;      // New only
  uint32_t reserved;
  Price price;  // New: limit price or 0 for market. Replace: new price.
  Qty qty;      // New: qty. Replace: new total qty (filled + remaining).
};
static_assert(sizeof(Message) == 48);

enum class EventType : uint8_t {
  Accepted = 0,   // id1 = order_id, price, qty
  Rejected = 1,   // id1 = order_id, aux = RejectReason
  Trade = 2,      // id1 = maker (resting) id, id2 = taker id, price, qty, aux = aggressor Side
  Cancelled = 3,  // id1 = order_id, qty = remaining cancelled, aux = CancelReason
  Replaced = 4,   // id1 = orig id, id2 = new id, price = new price, qty = new total qty
  Status = 5,     // id1 = order_id, aux = OrderState, qty = remaining, price = limit,
                  // id2 = oldest retained seq of the id history (0 before it is full)
};

// The answer to a Status message (DESIGN.md 14.3).
enum class OrderState : uint8_t {
  Resting = 0,  // on the book; qty and price are its remaining and limit
  Done = 1,     // accepted once, no longer resting
  Fenced = 2,   // never accepted while remembered; now fenced, so a late New is DuplicateOrder
};

// Outbound event, 48 bytes. The event log is the sequence of these.
struct Event {
  EventType type;
  uint8_t aux;
  uint16_t reserved;
  SymbolId symbol;
  SeqNo seq;
  OrderId id1;
  OrderId id2;
  Price price;
  Qty qty;
};
static_assert(sizeof(Event) == 48);

// Id history sizing (DESIGN.md 14.2). A client's retry of an id, or a gateway's
// Status for it, must reach the book while the id is still remembered.
// The window is a contract, not a measurement: the FIX gateway's Status sender
// (DESIGN.md 14.4, the next PR) is to ask 2 x its submit deadline (2 s) after an
// order went pending, and that Status may take one more deadline: 6 s. The gateway
// must keep its deadline within this window. The rate: the competition ladder's
// busiest rung (bench/results/ladder-rates-47419440161.json: 1,000 New/s over all
// 8 symbols, a 10-minute average) doubled and taken as if it hit one symbol:
// 2,000 New/s. An id is kept for at least N newer ids, so N must be at least
// 2,000 x 6 = 12,000; the default doubles that and rounds up to 2^15.
inline constexpr uint64_t kRetryWindowMs = 6000;
inline constexpr uint64_t kPeakNewRatePerSymbol = 2000;
// The smallest N that keeps an id for window_ms at `rate` new ids/s on one symbol.
constexpr size_t min_id_history(uint64_t rate, uint64_t window_ms) {
  return static_cast<size_t>((rate * window_ms + 999) / 1000);
}

// Per-book configuration. Limit prices must lie in [min_price, max_price].
struct BookConfig {
  Price min_price = 1;
  Price max_price = 1 << 16;
  size_t initial_orders = 1 << 16;  // the order pool's reserve
  // The id map's starting size, in orders (it starts at 2x this many slots, a power of
  // two, and doubles past half full). 1,024 is the value the 2026-12-30 attribution's
  // A7 arm used, not tuned. This is a default-sizing choice: a shallow book (the BX
  // day's 24 stocks hold at most 1,277 live orders between them) probes a 32 KiB table
  // instead of a 2 MiB one; a deep book doubles up to the same size it would have had,
  // so it gains nothing. The map's structure and hash are unchanged.
  size_t initial_ids = 1 << 10;
  size_t id_history = size_t{1} << 15;  // ids remembered per book (sizing above)
};
static_assert(BookConfig{}.id_history >= 2 * min_id_history(kPeakNewRatePerSymbol, kRetryWindowMs));

}  // namespace exchange
