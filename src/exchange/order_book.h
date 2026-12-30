// Single-symbol limit order book with price-time priority. Single-threaded.
// Templated on the price-level container (MapLevels or ArrayLevels).
//
// Semantics (see DESIGN.md section 3):
//   * Trades print at the resting (maker) order's price.
//   * Market orders (price 0) never rest; the remainder is cancelled.
//   * IOC remainders are cancelled.
//   * Self-trade prevention: an incoming order never trades with a resting
//     order of the same account; the resting order is cancelled instead and
//     matching continues (cancel-resting policy).
//   * Replace: new id always; same price and qty decrease keeps queue
//     position, anything else re-enters as a new aggressive order.
#pragma once

#include <algorithm>
#include <cstdint>
#include <vector>

#include "exchange/ablate.h"
#include "exchange/event_sink.h"
#include "exchange/id_history.h"
#include "exchange/id_map.h"
#include "exchange/levels.h"
#include "exchange/state_io.h"
#include "exchange/types.h"

#if H2H_ABLATE & 32
#include "h2h/direct_id_map.h"
#endif

namespace exchange {

struct Order {
  OrderId id = 0;
  Price price = 0;
  Qty remaining = 0;
  Qty filled = 0;
  AccountId account = 0;
  uint32_t prev = kNil;
  uint32_t next = kNil;
  Side side = Side::Buy;
};

template <class Levels>
class OrderBook {
 public:
  explicit OrderBook(SymbolId symbol, const BookConfig& cfg = BookConfig{})
      : symbol_(symbol),
        cfg_(cfg),
        bids_(Side::Buy, cfg),
        asks_(Side::Sell, cfg),
        ids_(cfg.initial_orders),
        history_(cfg.id_history) {
    pool_.reserve(cfg.initial_orders);
  }

  SymbolId symbol() const { return symbol_; }
  // What the book holds before it grows: the order pool's capacity and the id map's
  // slots (the map doubles past half full). Read from the containers, not the config.
  size_t pool_capacity() const { return pool_.capacity(); }
  size_t id_slots() const { return ids_.slots(); }
  // The order pool's size: the most orders it has held at once, since a freed slot is
  // reused before the pool takes a new one (`exchange_server --book-stats` prints it).
  size_t pool_size() const { return pool_.size(); }

  void apply(const Message& m, EventSink& out) {
    switch (m.kind) {
      case MsgKind::New:
        new_order(m, out);
        break;
      case MsgKind::Cancel:
        cancel(m, out);
        break;
      case MsgKind::Replace:
        replace(m, out);
        break;
      case MsgKind::Status:
        status(m, out);
        break;
    }
  }

  // ---- read-only inspection (tests, market data later) ----
  bool has_bid() const { return !bids_.empty(); }
  bool has_ask() const { return !asks_.empty(); }
  Price best_bid() const { return bids_.best_price(); }
  Price best_ask() const { return asks_.best_price(); }
  Qty best_bid_qty() { return bids_.best().total; }
  Qty best_ask_qty() { return asks_.best().total; }
  size_t open_orders() const { return ids_.size(); }

  const Order* find(OrderId id) const {
    uint32_t s = ids_.find(id);
    return s == IdMap::kNotFound ? nullptr : &pool_[s];
  }

#if H2H_ABLATE & 128
  void prefetch_id(OrderId id) const { ids_.prefetch(id); }  // ablation A8
#endif

  const IdHistory& history() const { return history_; }
  IdHistory& history() { return history_; }  // load_book

  // ---- state image (Raft snapshots) ----
  // Every resting order: bids then asks, by price, each level in queue order.
  // restore_resting() on an empty book rebuilds the same queues, so matching
  // after a restore is identical to matching on the original book.
  std::vector<Order> resting() {
    std::vector<std::pair<uint8_t, Price>> keys;
    for (size_t s = 0; s < pool_.size(); ++s)
      if (!is_free(static_cast<uint32_t>(s)))
        keys.emplace_back(static_cast<uint8_t>(pool_[s].side), pool_[s].price);
    std::sort(keys.begin(), keys.end());
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    std::vector<Order> out;
    out.reserve(ids_.size());
    for (auto [side, price] : keys) {
      Level& lvl = levels(static_cast<Side>(side)).get_or_create(price);
      for (uint32_t s = lvl.head; s != kNil; s = pool_[s].next) out.push_back(pool_[s]);
    }
    return out;
  }

  bool restore_resting(const std::vector<Order>& orders) {
    if (ids_.size() != 0) return false;
    EventSink unused;
    for (const Order& r : orders) {
      if (r.id == 0 || r.remaining <= 0 || r.filled < 0 || ids_.find(r.id) != IdMap::kNotFound ||
          r.price <= 0 || !levels(r.side).in_band(r.price))
        return false;
      uint32_t s = alloc();
      Order& o = pool_[s];
      o.id = r.id;
      o.price = r.price;
      o.remaining = r.remaining;
      o.filled = r.filled;
      o.account = r.account;
      o.side = r.side;
      rest(s, unused);
    }
    return check_invariants();
  }

  // Walks every level and order; returns false on any broken invariant.
  // Used by tests after each operation. O(n).
  bool check_invariants() const {
    if (has_bid() && has_ask() && best_bid() >= best_ask()) return false;
    size_t live = 0;
    for (size_t s = 0; s < pool_.size(); ++s) {
      if (!is_free(static_cast<uint32_t>(s))) {
        const Order& o = pool_[s];
        if (o.remaining <= 0) return false;
        if (ids_.find(o.id) != s) return false;
        ++live;
      }
    }
    return live == ids_.size();
  }

 private:
  Levels& levels(Side s) { return s == Side::Buy ? bids_ : asks_; }

  static bool crosses(Side taker, Price limit, Price resting) {
    return taker == Side::Buy ? limit >= resting : limit <= resting;
  }

  uint32_t alloc() {
    if (free_head_ != kNil) {
      uint32_t s = free_head_;
      free_head_ = pool_[s].next;
      pool_[s] = Order{};
      return s;
    }
    pool_.emplace_back();
    return static_cast<uint32_t>(pool_.size() - 1);
  }

  void release(uint32_t s) {
    pool_[s].remaining = 0;
    pool_[s].id = 0;
    pool_[s].next = free_head_;
    pool_[s].prev = kFreeMark;
    free_head_ = s;
  }

  bool is_free(uint32_t s) const { return pool_[s].id == 0; }

  void unlink(Level& lvl, uint32_t s) {
    Order& o = pool_[s];
    if (o.prev != kNil)
      pool_[o.prev].next = o.next;
    else
      lvl.head = o.next;
    if (o.next != kNil)
      pool_[o.next].prev = o.prev;
    else
      lvl.tail = o.prev;
    lvl.total -= o.remaining;
    --lvl.count;
  }

  void rest(uint32_t s, EventSink&) {
    Order& o = pool_[s];
    Levels& lv = levels(o.side);
    Level& lvl = lv.get_or_create(o.price);
    o.prev = lvl.tail;
    o.next = kNil;
    if (lvl.tail != kNil)
      pool_[lvl.tail].next = s;
    else
      lvl.head = s;
    lvl.tail = s;
    lvl.total += o.remaining;
    if (++lvl.count == 1) lv.on_level_nonempty(o.price);
    ids_.insert(o.id, s);
  }

  // Matches an incoming order against the opposite side. Returns the unfilled
  // quantity. `limit` 0 means market.
  Qty match(Side side, Price limit, Qty qty, AccountId account, OrderId taker, EventSink& out) {
    Levels& book = levels(opposite(side));
    while (qty > 0 && !book.empty()) {
      Price lp = book.best_price();
      if (limit != 0 && !crosses(side, limit, lp)) break;
      Level& lvl = book.best();
      uint32_t s = lvl.head;
      while (s != kNil && qty > 0) {
        Order& o = pool_[s];
        uint32_t next = o.next;
#if !(H2H_ABLATE & 8)  // ablation A4 drops the self-trade comparison
        if (o.account == account) {
          out.cancelled(symbol_, o.id, o.remaining, CancelReason::SelfTrade);
          if (out.tracking())
            out.own(Owner{o.account, o.side, o.remaining, o.filled, o.price, true});
          unlink(lvl, s);
          ids_.erase(o.id);
          release(s);
          s = next;
          continue;
        }
#else
        (void)account;
#endif
        Qty fill = std::min(qty, o.remaining);
        out.trade(symbol_, o.id, taker, lp, fill, side);
        if (out.tracking())
          out.own(Owner{o.account, o.side, o.remaining - fill, o.filled + fill, o.price, true});
        o.remaining -= fill;
        o.filled += fill;
        lvl.total -= fill;
        qty -= fill;
        if (o.remaining == 0) {
          unlink(lvl, s);
          ids_.erase(o.id);
          release(s);
        }
        s = next;
      }
      if (lvl.count == 0) book.on_level_empty(lp);
    }
    return qty;
  }

  // Id 0, a resting id, or any id the history remembers (DESIGN.md 14.2).
  bool duplicate(OrderId id) {
#if H2H_ABLATE & 1
    return id == 0 || history_.find(id) != IdHistory::Found::No;  // ablation A1
#else
    return id == 0 || ids_.find(id) != IdMap::kNotFound || history_.find(id) != IdHistory::Found::No;
#endif
  }

  void new_order(const Message& m, EventSink& out) {
    if (duplicate(m.order_id)) {
      out.rejected(symbol_, m.order_id, RejectReason::DuplicateOrder);
      return;
    }
    if (m.qty <= 0) {
      out.rejected(symbol_, m.order_id, RejectReason::BadQty);
      return;
    }
    if (m.price < 0) {
      out.rejected(symbol_, m.order_id, RejectReason::BadPrice);
      return;
    }
    if (m.price != 0 && !levels(m.side).in_band(m.price)) {
      out.rejected(symbol_, m.order_id, RejectReason::PriceOutOfBand);
      return;
    }
    history_.remember(m.order_id, out.next_seq(), false);
    out.accepted(symbol_, m.order_id, m.price, m.qty);
    if (out.tracking()) out.own(Owner{m.account, m.side, m.qty, 0, m.price, true});
    Qty remaining = match(m.side, m.price, m.qty, m.account, m.order_id, out);
    if (remaining == 0) return;
    if (m.price == 0) {
      out.cancelled(symbol_, m.order_id, remaining, CancelReason::MarketRemainder);
      if (out.tracking())
        out.own(Owner{m.account, m.side, remaining, m.qty - remaining, m.price, true});
    } else if (m.tif == TimeInForce::IOC) {
      out.cancelled(symbol_, m.order_id, remaining, CancelReason::Ioc);
      if (out.tracking())
        out.own(Owner{m.account, m.side, remaining, m.qty - remaining, m.price, true});
    } else {
      uint32_t s = alloc();
      Order& o = pool_[s];
      o.id = m.order_id;
      o.price = m.price;
      o.remaining = remaining;
      o.filled = m.qty - remaining;
      o.account = m.account;
      o.side = m.side;
      rest(s, out);
    }
  }

  void cancel(const Message& m, EventSink& out) {
    uint32_t s = ids_.find(m.order_id);
    if (s == IdMap::kNotFound) {
      out.rejected(symbol_, m.order_id, RejectReason::UnknownOrder);
      return;
    }
    Order& o = pool_[s];
    Levels& lv = levels(o.side);
    Level& lvl = lv.get_or_create(o.price);
    Qty remaining = o.remaining;
    OrderId id = o.id;
    Price price = o.price;
    const AccountId account = o.account;
    const Side side = o.side;
    const Qty filled = o.filled;
    unlink(lvl, s);
    if (lvl.count == 0) lv.on_level_empty(price);
    ids_.erase(id);
    release(s);
    out.cancelled(symbol_, id, remaining, CancelReason::User);
    if (out.tracking()) out.own(Owner{account, side, remaining, filled, price, true});
  }

  void replace(const Message& m, EventSink& out) {
    uint32_t s = ids_.find(m.orig_order_id);
    if (s == IdMap::kNotFound) {
      out.rejected(symbol_, m.order_id, RejectReason::UnknownOrder);
      return;
    }
    Order& o = pool_[s];
    // A reject of a Replace whose original rests reports that order's owner.
    auto reject = [&](RejectReason r) {
      out.rejected(symbol_, m.order_id, r);
      if (out.tracking()) out.own(Owner{o.account, o.side, o.remaining, o.filled, o.price, true});
    };
    if (duplicate(m.order_id)) return reject(RejectReason::DuplicateOrder);
    if (m.price <= 0) return reject(RejectReason::BadPrice);
    if (!levels(o.side).in_band(m.price)) return reject(RejectReason::PriceOutOfBand);
    if (m.qty <= o.filled) return reject(RejectReason::BadReplaceQty);
    Qty new_remaining = m.qty - o.filled;
    const Owner before{o.account, o.side, o.remaining, o.filled, o.price, true};  // for out.own()
    Levels& lv = levels(o.side);
    Level& lvl = lv.get_or_create(o.price);
    if (m.price == o.price && new_remaining < o.remaining) {
      // Quantity decrease at the same price keeps queue position.
      lvl.total -= o.remaining - new_remaining;
      o.remaining = new_remaining;
      ids_.erase(m.orig_order_id);
      o.id = m.order_id;
      ids_.insert(o.id, s);
      history_.remember(m.order_id, out.next_seq(), false);
      out.replaced(symbol_, m.orig_order_id, m.order_id, m.price, m.qty);
      if (out.tracking()) out.own(before);
      return;
    }
    // Everything else loses priority: pull the order and re-enter it.
    Side side = o.side;
    AccountId account = o.account;
    Qty filled = o.filled;
    Price old_price = o.price;
    unlink(lvl, s);
    if (lvl.count == 0) lv.on_level_empty(old_price);
    ids_.erase(m.orig_order_id);
    release(s);
    history_.remember(m.order_id, out.next_seq(), false);
    out.replaced(symbol_, m.orig_order_id, m.order_id, m.price, m.qty);
    if (out.tracking()) out.own(before);
    Qty remaining = match(side, m.price, new_remaining, account, m.order_id, out);
    if (remaining == 0) return;
    uint32_t ns = alloc();
    Order& n = pool_[ns];
    n.id = m.order_id;
    n.price = m.price;
    n.remaining = remaining;
    n.filled = filled + (new_remaining - remaining);
    n.account = account;
    n.side = side;
    rest(ns, out);
  }

  // A Status is a write: an id the book has never accepted (while remembered)
  // is fenced, so its original, if it ever arrives, is DuplicateOrder.
  // Cold and out of line: inlined into apply() it cost about 7% of replay
  // throughput on Actions with no Status in the flow (DESIGN.md 14.2).
  [[gnu::cold, gnu::noinline]] void status(const Message& m, EventSink& out) {
    const OrderId id = m.order_id;
    if (id == 0) {
      out.status(symbol_, id, OrderState::Fenced, 0, 0, history_.oldest_retained());
      return;
    }
    if (const uint32_t s = ids_.find(id); s != IdMap::kNotFound) {
      out.status(symbol_, id, OrderState::Resting, pool_[s].price, pool_[s].remaining,
                 history_.oldest_retained());
      return;
    }
    switch (history_.find(id)) {
      case IdHistory::Found::Accepted:
        out.status(symbol_, id, OrderState::Done, 0, 0, history_.oldest_retained());
        return;
      case IdHistory::Found::Fenced:
        out.status(symbol_, id, OrderState::Fenced, 0, 0, history_.oldest_retained());
        return;
      case IdHistory::Found::No:
        break;
    }
    history_.remember(id, out.next_seq(), true);
    out.status(symbol_, id, OrderState::Fenced, 0, 0, history_.oldest_retained());
  }

  static constexpr uint32_t kFreeMark = 0xFFFFFFFEu;

  SymbolId symbol_;
  BookConfig cfg_;
  Levels bids_;
  Levels asks_;
  std::vector<Order> pool_;
  uint32_t free_head_ = kNil;
#if H2H_ABLATE & 32
  h2h::DirectIdMap ids_;  // ablation A6
#else
  IdMap ids_;
#endif
  IdHistory history_;
};

using MapBook = OrderBook<MapLevels>;
using FastBook = OrderBook<ArrayLevels>;

template <class Book>
void save_book(Book& b, StateWriter& w) {
  const std::vector<Order> v = b.resting();
  w.put<uint64_t>(v.size());
  for (const Order& o : v) {
    w.put(o.id);
    w.put(o.side);
    w.put(o.price);
    w.put(o.remaining);
    w.put(o.filled);
    w.put(o.account);
  }
  b.history().save(w);
}

template <class Book>
bool load_book(Book& b, StateReader& r) {
  const uint64_t n = r.count(8 + 1 + 8 + 8 + 8 + 4);
  std::vector<Order> v(static_cast<size_t>(n));
  for (Order& o : v) {
    o.id = r.get<OrderId>();
    o.side = r.get<Side>();
    o.price = r.get<Price>();
    o.remaining = r.get<Qty>();
    o.filled = r.get<Qty>();
    o.account = r.get<AccountId>();
    if (static_cast<uint8_t>(o.side) > 1) return false;
  }
  return r.ok() && b.restore_resting(v) && b.history().load(r) && r.ok();
}

}  // namespace exchange
