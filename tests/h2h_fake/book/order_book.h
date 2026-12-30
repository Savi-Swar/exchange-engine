// A stand-in for Liquibook's <book/order_book.h>, written here (no third-party code), so the
// head-to-head's adapter (src/h2h/liquibook_arm.h) compiles and runs in the unit tests on a
// machine that never holds Liquibook's source. It has the names and signatures the adapter
// uses and the behaviour the adapter relies on, as read from Liquibook at c2bc8e6:
//   * one std::multimap per side keyed by ComparablePrice (buys best = highest first), so
//     orders at one price keep arrival order;
//   * add() matches against the other side at each resting order's price, then rests the
//     remainder unless the order is immediate-or-cancel; a market order is price 0 and,
//     without immediate-or-cancel, rests (the adapter always sends it as IOC);
//   * cancel() and replace() find the order from the first entry at its price, then by
//     pointer; replace() changes the open quantity by size_delta, takes the order off the
//     book and adds it again at the new price (back of the queue, matching first);
//   * callbacks are queued during a call and delivered at its end; an IOC remainder's
//     cancel callback carries quantity 0.
// It is not Liquibook: stop orders, all-or-none, listeners and the market price are absent.
// The real library is compiled and tested only on offload runners (h2h_liquibook_tests).
#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace liquibook {
namespace book {

typedef uint64_t Price;
typedef uint64_t Quantity;
typedef uint32_t OrderConditions;
enum OrderCondition { oc_no_conditions = 0, oc_all_or_none = 1, oc_immediate_or_cancel = 2 };
const Price MARKET_ORDER_PRICE = 0;

class ComparablePrice {
 public:
  ComparablePrice(bool buy_side, Price price) : price_(price), buy_side_(buy_side) {}
  Price price() const { return price_; }
  bool matches(Price rhs) const {
    if (price_ == rhs || price_ == MARKET_ORDER_PRICE || rhs == MARKET_ORDER_PRICE) return true;
    return buy_side_ ? rhs < price_ : price_ < rhs;
  }
  bool operator<(const ComparablePrice& rhs) const {
    if (price_ == MARKET_ORDER_PRICE) return rhs.price_ != MARKET_ORDER_PRICE;
    if (rhs.price_ == MARKET_ORDER_PRICE) return false;
    return buy_side_ ? rhs.price_ < price_ : price_ < rhs.price_;
  }

 private:
  Price price_;
  bool buy_side_;
};

template <class OrderPtr>
class OrderTracker {
 public:
  OrderTracker(const OrderPtr& order, OrderConditions conditions)
      : order_(order), open_qty_(order->order_qty()), conditions_(conditions) {}
  const OrderPtr& ptr() const { return order_; }
  Quantity open_qty() const { return open_qty_; }
  void fill(Quantity q) { open_qty_ -= q; }
  void change_qty(int64_t delta) {
    open_qty_ = static_cast<Quantity>(static_cast<int64_t>(open_qty_) + delta);
  }
  bool immediate_or_cancel() const { return (conditions_ & oc_immediate_or_cancel) != 0; }
  bool filled() const { return open_qty_ == 0; }

 private:
  OrderPtr order_;
  Quantity open_qty_;
  OrderConditions conditions_;
};

template <class OrderPtr>
class OrderBook {
 public:
  typedef OrderTracker<OrderPtr> Tracker;
  typedef std::multimap<ComparablePrice, Tracker> TrackerMap;
  typedef TrackerMap Bids;
  typedef TrackerMap Asks;

  explicit OrderBook(const std::string& symbol = "unknown") : symbol_(symbol) {}
  virtual ~OrderBook() = default;

  virtual bool add(const OrderPtr& order, OrderConditions conditions = 0) {
    bool matched = false;
    if (order->order_qty() == 0) {
      queue_.push_back(Cb{Cb::Reject, order, nullptr, 0, 0, false, false});
    } else {
      queue_.push_back(Cb{Cb::Accept, order, nullptr, 0, 0, false, false});
      Tracker t(order, conditions);
      matched = add_order(t, order->price());
    }
    deliver();
    return matched;
  }

  virtual void cancel(const OrderPtr& order) {
    typename TrackerMap::iterator pos;
    TrackerMap& side = order->is_buy() ? bids_ : asks_;
    if (find(order, side, pos)) {
      const Quantity open = pos->second.open_qty();
      side.erase(pos);
      queue_.push_back(Cb{Cb::Cancel, order, nullptr, open, 0, false, false});
    } else {
      queue_.push_back(Cb{Cb::CancelReject, order, nullptr, 0, 0, false, false});
    }
    deliver();
  }

  virtual bool replace(const OrderPtr& order, int64_t size_delta = 0, Price new_price = 0) {
    bool matched = false;
    typename TrackerMap::iterator pos;
    TrackerMap& side = order->is_buy() ? bids_ : asks_;
    if (!find(order, side, pos)) {
      queue_.push_back(Cb{Cb::ReplaceReject, order, nullptr, 0, 0, false, false});
    } else if (size_delta < 0 && static_cast<int64_t>(pos->second.open_qty()) + size_delta <= 0) {
      queue_.push_back(Cb{Cb::ReplaceReject, order, nullptr, 0, 0, false, false});
    } else {
      const Price price = new_price == 0 ? order->price() : new_price;
      Tracker t = pos->second;
      side.erase(pos);
      t.change_qty(size_delta);
      matched = add_order(t, price);
    }
    deliver();
    return matched;
  }

  const Bids& bids() const { return bids_; }
  const Asks& asks() const { return asks_; }
  const std::string& symbol() const { return symbol_; }

 protected:
  virtual void on_accept(const OrderPtr& order, Quantity quantity) { (void)order, (void)quantity; }
  virtual void on_reject(const OrderPtr& order, const char* reason) { (void)order, (void)reason; }
  virtual void on_fill(const OrderPtr& order, const OrderPtr& matched_order, Quantity fill_qty,
                       Price fill_price, bool inbound_order_filled, bool matched_order_filled) {
    (void)order, (void)matched_order, (void)fill_qty, (void)fill_price;
    (void)inbound_order_filled, (void)matched_order_filled;
  }
  virtual void on_cancel(const OrderPtr& order, Quantity quantity) { (void)order, (void)quantity; }
  virtual void on_cancel_reject(const OrderPtr& order, const char* reason) {
    (void)order, (void)reason;
  }
  virtual void on_replace_reject(const OrderPtr& order, const char* reason) {
    (void)order, (void)reason;
  }

 private:
  struct Cb {
    enum Kind { Accept, Reject, Fill, Cancel, CancelReject, ReplaceReject } kind;
    OrderPtr order;
    OrderPtr matched;
    Quantity qty;
    Price price;
    bool inbound_filled;
    bool matched_filled;
  };

  bool find(const OrderPtr& order, TrackerMap& side, typename TrackerMap::iterator& pos) {
    for (pos = side.lower_bound(ComparablePrice(order->is_buy(), order->price()));
         pos != side.end() && pos->first.price() == order->price(); ++pos)
      if (pos->second.ptr() == order) return true;
    return false;
  }

  bool add_order(Tracker& in, Price price) {
    const bool buy = in.ptr()->is_buy();
    TrackerMap& other = buy ? asks_ : bids_;
    const ComparablePrice limit(buy, price);
    bool matched = false;
    while (!in.filled() && !other.empty()) {
      auto best = other.begin();
      if (!limit.matches(best->first.price())) break;
      Tracker& rest = best->second;
      const Quantity q = in.open_qty() < rest.open_qty() ? in.open_qty() : rest.open_qty();
      const Price cross = rest.ptr()->price();
      in.fill(q);
      rest.fill(q);
      matched = true;
      queue_.push_back(Cb{Cb::Fill, in.ptr(), rest.ptr(), q, cross, in.filled(), rest.filled()});
      if (rest.filled()) other.erase(best);
    }
    if (!in.filled()) {
      // As Liquibook: only immediate-or-cancel drops the remainder; a market order without
      // it rests at price 0, ahead of every limit order on its side.
      if (in.immediate_or_cancel()) {
        queue_.push_back(Cb{Cb::Cancel, in.ptr(), nullptr, 0, 0, false, false});
      } else {
        (buy ? bids_ : asks_).insert(std::make_pair(ComparablePrice(buy, price), in));
      }
    }
    return matched;
  }

  void deliver() {
    if (delivering_) return;
    delivering_ = true;
    for (size_t i = 0; i < queue_.size(); ++i) {
      const Cb c = queue_[i];
      switch (c.kind) {
        case Cb::Accept:
          on_accept(c.order, c.order->order_qty());
          break;
        case Cb::Reject:
          on_reject(c.order, "rejected");
          break;
        case Cb::Fill:
          on_fill(c.order, c.matched, c.qty, c.price, c.inbound_filled, c.matched_filled);
          break;
        case Cb::Cancel:
          on_cancel(c.order, c.qty);
          break;
        case Cb::CancelReject:
          on_cancel_reject(c.order, "not found");
          break;
        case Cb::ReplaceReject:
          on_replace_reject(c.order, "not found");
          break;
      }
    }
    queue_.clear();
    delivering_ = false;
  }

  std::string symbol_;
  Bids bids_;
  Asks asks_;
  std::vector<Cb> queue_;
  bool delivering_ = false;
};

}  // namespace book
}  // namespace liquibook
