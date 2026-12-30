// Liquibook as the other arm of the book head-to-head: liquibook::book::OrderBook (header
// only; price levels are std::multimap<ComparablePrice, OrderTracker>) at the commit the
// job fetches, one book per symbol, used through its public interface only.
//
// Liquibook keeps no ids: the caller hands it order pointers. This arm keeps orders in one
// vector reserved up front (no allocation per order) and maps engine id -> order through a
// vector indexed by id (no hashing), the cheapest lookup a caller can give it. The callbacks
// update each order's filled quantity, which is how the arm knows an order is gone.
//
// The ops' meaning, as the engine applies them (the streams went through rewrite_common()):
//   New     -> add(o, IOC if the op is IOC or a market order); a market order is price 0
//   Cancel  -> cancel(o); an id that is not resting is answered here as a reject, no call
//   Replace -> replace(o, new_total - total, new_price); refused here, no call, when the order
//              is not resting, new_total <= filled, or the price is outside the engine's
//              band (the engine rejects those three); the new id then names the order
// Liquibook always sends a replaced order to the back of its level, as the engine does for
// every replace that is left after rewrite_common().
//
// Compiled only when the job passes -DEXCHANGE_H2H_LIQUIBOOK_DIR (the runner's fetched
// copy) or, in the unit tests, against tests/h2h_fake (a stand-in with the same interface).
#pragma once

#include <book/order_book.h>

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "h2h/stream.h"

namespace h2h {

struct LbOrder {
  uint64_t id = 0;
  uint32_t symbol = 0;
  bool buy = false;
  bool ioc = false;
  liquibook::book::Price price_ = 0;
  liquibook::book::Quantity qty = 0;  // total, as the engine counts it after a replace
  liquibook::book::Quantity filled = 0;

  // Liquibook's order interface (duck typed: its book calls these through the pointer).
  bool is_buy() const { return buy; }
  bool is_limit() const { return price_ != 0; }
  liquibook::book::Price price() const { return price_; }
  liquibook::book::Quantity order_qty() const { return qty; }
  liquibook::book::Price stop_price() const { return 0; }
  bool all_or_none() const { return false; }
  bool immediate_or_cancel() const { return ioc; }
};

using LbBase = liquibook::book::OrderBook<LbOrder*>;

class LbBook : public LbBase {
 public:
  explicit LbBook(std::vector<LbOrder*>* by_id) : LbBase("h2h"), by_id_(by_id) {}

  // Set by the arm around one call: where the fills go (parity only) and what came back.
  std::vector<Fill>* fills = nullptr;
  uint32_t fill_count = 0;
  bool rejected = false;
  bool user_cancel = false;
  int64_t cancel_qty = -1;

  void on_fill(LbOrder* const& order, LbOrder* const& matched_order,
               liquibook::book::Quantity fill_qty, liquibook::book::Price fill_price,
               bool inbound_order_filled, bool matched_order_filled) override {
    (void)inbound_order_filled;
    order->filled += fill_qty;
    matched_order->filled += fill_qty;
    if (matched_order_filled) (*by_id_)[matched_order->id] = nullptr;
    ++fill_count;
    if (fills)
      fills->push_back(Fill{matched_order->id, order->id, static_cast<int64_t>(fill_price),
                            static_cast<int64_t>(fill_qty)});
  }
  void on_cancel(LbOrder* const& order, liquibook::book::Quantity quantity) override {
    (void)order;
    if (user_cancel) cancel_qty = static_cast<int64_t>(quantity);
  }
  void on_reject(LbOrder* const& order, const char* reason) override {
    (void)order, (void)reason;
    rejected = true;
  }
  void on_cancel_reject(LbOrder* const& order, const char* reason) override {
    (void)order, (void)reason;
    rejected = true;
  }
  void on_replace_reject(LbOrder* const& order, const char* reason) override {
    (void)order, (void)reason;
    rejected = true;
  }

 private:
  std::vector<LbOrder*>* by_id_;
};

class LiquibookArm {
 public:
  void reset(size_t symbols, uint64_t max_id, size_t news) {
    if (max_id > (uint64_t{1} << 31)) throw std::runtime_error("liquibook arm: ids above 2^31");
    books_.clear();
    pool_.clear();
    pool_.reserve(news);
    by_id_.assign(static_cast<size_t>(max_id) + 1, nullptr);
    for (size_t s = 0; s < symbols; ++s) books_.push_back(std::make_unique<LbBook>(&by_id_));
  }

  void apply(const Message& m) { (void)step(m); }

  OpResult apply_checked(const Message& m, std::vector<Fill>* fills) {
    LbBook& b = *books_[m.symbol];
    b.fills = fills;
    const OpResult r = step(m);
    b.fills = nullptr;
    return r;
  }

  std::vector<Resting> book() {
    std::vector<Resting> v;
    for (size_t s = 0; s < books_.size(); ++s) {
      const LbBook& b = *books_[s];
      // Liquibook iterates each side best price first; the engine lists ascending prices.
      // A multimap keeps equal keys in insertion order, so within a price this is queue order.
      std::vector<Resting> side;
      for (const auto& kv : b.bids()) side.push_back(row(s, kv.second.ptr(), kv.second.open_qty()));
      for (const auto& kv : b.asks()) side.push_back(row(s, kv.second.ptr(), kv.second.open_qty()));
      v.insert(v.end(), side.begin(), side.end());
    }
    sort_resting(v);
    return v;
  }

  // Queue-ahead at cancel, read from Liquibook's own containers before the call: the
  // orders its find walks past (from the first order at the price to this one) and the
  // size of the side it searches. Counters mode only; never timed.
  struct CancelScan {
    uint64_t walked = 0;
    uint64_t side_size = 0;
    bool found = false;
  };
  CancelScan scan_for(const Message& m) {
    CancelScan c;
    if (m.kind != MsgKind::Cancel && m.kind != MsgKind::Replace) return c;
    const uint64_t id = m.kind == MsgKind::Cancel ? m.order_id : m.orig_order_id;
    if (id >= by_id_.size() || by_id_[id] == nullptr) return c;
    LbOrder* o = by_id_[id];
    const LbBook& b = *books_[m.symbol];
    const auto& map = o->buy ? b.bids() : b.asks();
    c.side_size = map.size();
    for (auto it = map.lower_bound(liquibook::book::ComparablePrice(o->buy, o->price_));
         it != map.end() && it->first.price() == o->price_; ++it) {
      ++c.walked;
      if (it->second.ptr() == o) {
        c.found = true;
        return c;
      }
    }
    return c;
  }

 private:
  static Resting row(size_t s, const LbOrder* o, liquibook::book::Quantity open) {
    return Resting{static_cast<uint32_t>(s), static_cast<uint8_t>(o->buy ? 0 : 1),
                   static_cast<int64_t>(o->price_), o->id, static_cast<int64_t>(open)};
  }

  OpResult step(const Message& m) {
    LbBook& b = *books_[m.symbol];
    b.fill_count = 0;
    b.rejected = false;
    b.cancel_qty = -1;
    OpResult r;
    switch (m.kind) {
      case MsgKind::New: {
        if (pool_.size() == pool_.capacity())
          throw std::runtime_error("liquibook arm: more News than reset() was told");
        pool_.push_back(LbOrder{});
        LbOrder* o = &pool_.back();
        o->id = m.order_id;
        o->symbol = m.symbol;
        o->buy = m.side == Side::Buy;
        o->ioc = m.tif == TimeInForce::IOC || m.price == 0;
        o->price_ = static_cast<liquibook::book::Price>(m.price);
        o->qty = static_cast<liquibook::book::Quantity>(m.qty);
        by_id_[o->id] = o;
        b.add(o, o->ioc ? liquibook::book::oc_immediate_or_cancel : 0);
        if (o->ioc || o->filled >= o->qty) by_id_[o->id] = nullptr;
        break;
      }
      case MsgKind::Cancel: {
        LbOrder* o = m.order_id < by_id_.size() ? by_id_[m.order_id] : nullptr;
        if (o == nullptr) {
          r.rejected = true;
          return r;
        }
        b.user_cancel = true;
        b.cancel(o);
        b.user_cancel = false;
        if (!b.rejected) by_id_[o->id] = nullptr;
        break;
      }
      case MsgKind::Replace: {
        LbOrder* o = m.orig_order_id < by_id_.size() ? by_id_[m.orig_order_id] : nullptr;
        if (o == nullptr || m.qty <= 0 || static_cast<uint64_t>(m.qty) <= o->filled ||
            m.price <= 0 || m.price > (int64_t{1} << 16) || m.order_id >= by_id_.size() ||
            m.order_id == 0) {
          r.rejected = true;
          return r;
        }
        // The new id goes on before the call (fills of the requeued order name it, as the
        // engine's do); total and price after it (Liquibook finds the order by its old price).
        const int64_t delta = m.qty - static_cast<int64_t>(o->qty);
        const uint64_t old_id = o->id;
        by_id_[old_id] = nullptr;
        o->id = m.order_id;
        b.replace(o, delta, static_cast<liquibook::book::Price>(m.price));
        if (b.rejected) {
          o->id = old_id;
          by_id_[old_id] = o;
          break;
        }
        o->qty = static_cast<liquibook::book::Quantity>(m.qty);
        o->price_ = static_cast<liquibook::book::Price>(m.price);
        if (o->filled < o->qty) by_id_[o->id] = o;
        break;
      }
      case MsgKind::Status:
        r.rejected = true;
        return r;
    }
    r.rejected = b.rejected;
    r.fills = b.fill_count;
    r.cancel_qty = b.cancel_qty;
    return r;
  }

  std::vector<std::unique_ptr<LbBook>> books_;
  std::vector<LbOrder> pool_;
  std::vector<LbOrder*> by_id_;
};

}  // namespace h2h
