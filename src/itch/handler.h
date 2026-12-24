// ITCH 5.0 feed handler: parse() + an L3 book for every stock locate (DESIGN.md 19).
//
// Book messages (Nasdaq TotalView-ITCH 5.0 section 1.3, 1.4):
//   A, F  add at the back of the price level's queue (F's attribution is not kept)
//   E, C  execute shares of the named order; it keeps its place, leaves at 0
//   X     cancel shares; keeps its place, leaves at 0
//   D     delete
//   U     replace: the original leaves, the new reference joins the back of the
//         queue at the new price with the original's side and stock
// P (non-displayed match), Q (cross) and B (broken trade) do not touch the
// displayed book and are counted. R names a locate's ticker, H sets its trading
// state; every other type is counted only.
//
// Anomalies never stop the run; each is counted by type, following the Python
// converter (tools/exchange_tools/itch.py) so the cross-check can compare them
// (differences: DECISIONS.md D7): unknown reference (E C X D U), duplicate reference (A F,
// and U's new reference), zero shares (A F E C X; U to 0 shares removes the order),
// an execution larger than the order (clamped), a message whose locate is not the
// order's. Unknown type bytes and wrong lengths are counted by parse().
#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include "itch/book.h"
#include "itch/itch.h"

namespace itch {

struct Config {
  uint32_t order_cap = 1u << 17;  // order pool reserved up front (BX day peak: 76,126)
  uint32_t level_cap = 1u << 16;  // level pool reserved up front
  uint32_t ref_log2 = 18;         // reference table slots = 2^ref_log2 (doubles at half load)
};

struct Counters {
  FrameStats frames;
  std::array<uint64_t, 256> by_type{};
  std::array<uint64_t, 256> unknown_type{};   // by type byte
  std::array<uint64_t, 256> bad_length{};     // by type byte
  std::array<uint64_t, 256> unknown_ref{};    // E C X D U
  std::array<uint64_t, 256> duplicate_ref{};  // A F U
  std::array<uint64_t, 256> zero_shares{};    // A F E C X
  uint64_t replace_to_zero = 0;               // U with 0 shares: the order is gone
  uint64_t cancel_to_zero = 0;                // X of every share left
  uint64_t exec_exceeds_remaining = 0;        // E/C over the shares left (clamped)
  uint64_t exec_nonprintable = 0;             // C with printable = 'N'
  uint64_t exec_price_differs = 0;            // C whose price is not the order's
  uint64_t exec_front = 0;                    // E/C on the first order of its level
  uint64_t exec_front_at_best = 0;            // ... and that level is the side's best
  uint64_t locate_mismatch = 0;               // E C X D U whose locate is not the order's
  uint64_t bad_side = 0;                      // A/F side byte not 'B' or 'S' (skipped)
  uint64_t add_without_directory = 0;         // A/F on a locate no R named
  uint64_t untracked = 0;                     // book messages of locates not tracked
  uint64_t first_ts = 0, last_ts = 0;
  uint32_t peak_live = 0;
  bool operator==(const Counters&) const = default;
};

struct QueuePos {
  uint32_t orders_ahead = 0;
  uint64_t shares_ahead = 0;
};

constexpr std::array<uint8_t, 256> make_book_types() {
  std::array<uint8_t, 256> b{};
  for (char c : {'A', 'F', 'E', 'C', 'X', 'D', 'U'}) b[static_cast<uint8_t>(c)] = 1;
  return b;
}
inline constexpr std::array<uint8_t, 256> kBookType = make_book_types();

// No observer: the hooks compile away.
struct NoObserver {};

// An observer (a study, such as the queue truth check in itch/truth.h) sees the book
// around each message; with NoObserver every hook is compiled out. Hooks, called only
// for tracked locates:
//   before(h, v)              each message, before it is applied
//   linked(h, i, ts, t)       order i joined the book (t: 'A', 'F' or 'U')
//   exec(h, i, shares, t, c)  E/C on order i, before the shares leave (c: C's fields)
template <template <bool> class L, class Obs = NoObserver>
class Handler {
 public:
  using BookT = Book<L>;
  static constexpr const char* kLevels = L<true>::kName;
  static constexpr bool kObserved = !std::is_same_v<Obs, NoObserver>;

  explicit Handler(const Config& cfg = {})
      : orders_(cfg.order_cap),
        levels_(cfg.level_cap),
        refs_(cfg.ref_log2),
        books_(std::make_unique<BookT[]>(65536)),
        tickers_(std::make_unique<std::array<char, 8>[]>(65536)) {
    order_ref_.reserve(cfg.order_cap);
  }

  // Parse buf[0, n) and apply it; returns the bytes consumed (whole frames).
  size_t feed(const uint8_t* buf, size_t n) { return parse(buf, n, *this, c_.frames); }
  // The same, stopping once `limit` messages have been walked in total.
  size_t feed(const uint8_t* buf, size_t n, uint64_t limit) {
    return parse(buf, n, *this, c_.frames, limit);
  }

  // parse() callbacks.
  void on(View v) {
    const uint8_t t = v.type();
    ++c_.by_type[t];
    c_.last_ts = v.timestamp();
    if (c_.first_ts == 0) [[unlikely]]
      c_.first_ts = c_.last_ts;
    if (filtered_ && !tracked_[v.locate()] && kBookType[t]) {
      ++c_.untracked;
      return;
    }
    if constexpr (kObserved) obs_.before(*this, v);
    switch (t) {
      case 'A':
      case 'F':
        on_add(AddOrder{v}, t);
        break;
      case 'E': {
        const OrderExecuted e{v};
        on_exec(v.locate(), e.ref(), e.shares(), t, nullptr);
        break;
      }
      case 'C': {
        const OrderExecutedWithPrice e{v};
        on_exec(v.locate(), e.ref(), e.shares(), t, &e);
        break;
      }
      case 'X':
        on_cancel(OrderCancel{v});
        break;
      case 'D':
        on_delete(OrderDelete{v});
        break;
      case 'U':
        on_replace(OrderReplace{v});
        break;
      case 'R':
        learn(v.locate(), StockDirectory{v}.stock());
        break;
      case 'H':
        books_[v.locate()].trading_state = TradingAction{v}.state();
        break;
      default:
        break;  // P, Q, B and administrative types: counted above
    }
  }
  void on_unknown(uint8_t t) { ++c_.unknown_type[t]; }

  // Keep books for these locates only (DECISIONS.md D5): book messages (A F E C X D U)
  // of any other locate are counted in `untracked` and not decoded. Default: every locate.
  void track_only(const std::vector<uint16_t>& locates) {
    filtered_ = true;
    tracked_.assign(65536, 0);
    for (uint16_t l : locates) tracked_[l] = 1;
  }
  void on_bad_length(uint8_t t) { ++c_.bad_length[t]; }

  // Read side.
  const Counters& counters() const { return c_; }
  Obs& observer() { return obs_; }
  const Obs& observer() const { return obs_; }
  const BookT& book(uint16_t locate) const { return books_[locate]; }
  const Order& order(uint32_t i) const { return orders_[i]; }
  const Level& level(uint32_t i) const { return levels_[i]; }
  uint32_t find(uint64_t ref) const { return refs_.find(ref); }
  uint64_t ref_of(uint32_t i) const { return order_ref_[i]; }  // the live order's reference
  uint32_t live_orders() const { return orders_.live(); }
  uint32_t live_levels() const { return levels_.live(); }
  uint32_t order_pool_growths() const { return orders_.growths(); }
  uint32_t level_pool_growths() const { return levels_.growths(); }
  uint32_t ref_table_growths() const { return refs_.growths(); }
  size_t ref_table_slots() const { return refs_.slots(); }
  uint64_t locate_messages(uint16_t loc) const { return books_[loc].messages; }  // A F E C X D U
  uint64_t locate_adds(uint16_t loc) const { return books_[loc].adds; }          // A F
  std::string ticker(uint16_t loc) const {
    const auto& t = tickers_[loc];
    size_t n = 8;
    while (n > 0 && (t[n - 1] == ' ' || t[n - 1] == 0)) --n;
    return std::string(t.data(), n);
  }
  // Orders and shares queued ahead of order i at its price (Nasdaq's time priority).
  QueuePos queue_ahead(uint32_t i) const {
    QueuePos q;
    for (uint32_t j = orders_[i].prev; j != kNil; j = orders_[j].prev) {
      ++q.orders_ahead;
      q.shares_ahead += orders_[j].shares;
    }
    return q;
  }
  // Orders of level l, front to back.
  template <class F>
  void for_each_order(uint32_t l, F&& f) const {
    for (uint32_t j = levels_[l].head; j != kNil; j = orders_[j].next) f(j, orders_[j]);
  }

 private:
  void learn(uint16_t loc, const uint8_t* stock) { std::memcpy(tickers_[loc].data(), stock, 8); }

  void on_add(AddOrder a, uint8_t t) {
    const uint16_t loc = a.locate();
    BookT& b = books_[loc];
    ++b.messages;
    ++b.adds;
    if (tickers_[loc][0] == 0) [[unlikely]] {
      learn(loc, a.stock());
      ++c_.add_without_directory;
    }
    const uint8_t sb = a.side();
    if (sb != 'B' && sb != 'S') [[unlikely]] {
      ++c_.bad_side;
      return;
    }
    const uint64_t ref = a.ref();
    const uint32_t shares = a.shares();
    if (shares == 0) [[unlikely]] {
      // The duplicate check comes first, as in the converter.
      ++(refs_.find(ref) != kNil || ref == 0 ? c_.duplicate_ref[t] : c_.zero_shares[t]);
      return;
    }
    uint32_t* slot = refs_.insert_slot(ref);
    if (slot == nullptr) [[unlikely]] {
      ++c_.duplicate_ref[t];
      return;
    }
    *slot = link(b, ref, loc, static_cast<uint8_t>(sb == 'S'), a.price(), shares);
    if constexpr (kObserved) obs_.linked(*this, *slot, c_.last_ts, t);
  }

  // A new order for ref whose table slot the caller fills; returns its index.
  uint32_t link(BookT& b, uint64_t ref, uint16_t loc, uint8_t side, uint32_t price,
                uint32_t shares) {
    const uint32_t i = orders_.alloc();
    auto make = [this](uint32_t px) {
      const uint32_t l = levels_.alloc();
      levels_[l] = Level{px, kNil, kNil, 0, 0};
      return l;
    };
    const uint32_t l = side ? b.asks.find_or_add(price, make) : b.bids.find_or_add(price, make);
    Level& lv = levels_[l];
    orders_[i] = Order{price, shares, l, lv.tail, kNil, loc, side, 0};
    if (lv.tail != kNil)
      orders_[lv.tail].next = i;
    else
      lv.head = i;
    lv.tail = i;
    ++lv.orders;
    lv.shares += shares;
    if (i >= order_ref_.size()) order_ref_.resize(size_t{i} + 1);
    order_ref_[i] = ref;  // read only by snapshots and queue studies
    if (orders_.live() > c_.peak_live) c_.peak_live = orders_.live();
    return i;
  }

  // Unlink order i (its ref already erased or about to be) and free it.
  void remove(uint32_t i) {
    Order& o = orders_[i];
    Level& lv = levels_[o.level];
    if (o.prev != kNil)
      orders_[o.prev].next = o.next;
    else
      lv.head = o.next;
    if (o.next != kNil)
      orders_[o.next].prev = o.prev;
    else
      lv.tail = o.prev;
    lv.shares -= o.shares;
    if (--lv.orders == 0) {
      BookT& b = books_[o.locate];
      if (o.side)
        b.asks.erase(o.price);
      else
        b.bids.erase(o.price);
      levels_.release(o.level);
    }
    orders_.release(i);
  }

  // The order named by ref for a message on locate loc, counting what went wrong.
  uint32_t lookup(uint64_t ref, uint16_t loc, uint8_t t) {
    ++books_[loc].messages;
    const uint32_t i = refs_.find(ref);
    if (i == kNil) [[unlikely]] {
      ++c_.unknown_ref[t];
      return kNil;
    }
    if (orders_[i].locate != loc) [[unlikely]]
      ++c_.locate_mismatch;
    return i;
  }

  // Take `shares` off order i (clamped to what is left); true if it left the book.
  bool reduce(uint64_t ref, uint32_t i, uint32_t shares) {
    Order& o = orders_[i];
    if (shares >= o.shares) {
      refs_.erase(ref);
      remove(i);
      return true;
    }
    o.shares -= shares;
    levels_[o.level].shares -= shares;
    return false;
  }

  void on_exec(uint16_t loc, uint64_t ref, uint32_t shares, uint8_t t,
               const OrderExecutedWithPrice* c) {
    const uint32_t i = lookup(ref, loc, t);
    if (i == kNil) return;
    if (shares == 0) [[unlikely]] {
      ++c_.zero_shares[t];
      return;
    }
    const Order& o = orders_[i];
    if (shares > o.shares) [[unlikely]]
      ++c_.exec_exceeds_remaining;
    if (o.prev == kNil) {
      ++c_.exec_front;
      const BookT& b = books_[o.locate];
      if ((o.side ? b.asks.best() : b.bids.best()) == o.level) ++c_.exec_front_at_best;
    }
    if (c) {
      if (c->printable() == 'N') ++c_.exec_nonprintable;
      if (c->price() != o.price) ++c_.exec_price_differs;
    }
    if constexpr (kObserved) obs_.exec(*this, i, shares, t, c);
    reduce(ref, i, shares);
  }

  void on_cancel(OrderCancel x) {
    const uint64_t ref = x.ref();
    const uint32_t i = lookup(ref, x.locate(), 'X');
    if (i == kNil) return;
    const uint32_t shares = x.shares();
    if (shares == 0) [[unlikely]] {
      ++c_.zero_shares['X'];
      return;
    }
    if (reduce(ref, i, shares)) ++c_.cancel_to_zero;
  }

  void on_delete(OrderDelete d) {
    const uint64_t ref = d.ref();
    const uint32_t i = lookup(ref, d.locate(), 'D');
    if (i == kNil) return;
    refs_.erase(ref);
    remove(i);
  }

  void on_replace(OrderReplace u) {
    const uint64_t orig = u.orig_ref();
    const uint32_t i = lookup(orig, u.locate(), 'U');
    if (i == kNil) return;
    const uint64_t nref = u.new_ref();
    if (nref == 0 || (nref != orig && refs_.find(nref) != kNil)) [[unlikely]] {
      ++c_.duplicate_ref['U'];
      return;
    }
    const uint16_t loc = orders_[i].locate;
    const uint8_t side = orders_[i].side;
    refs_.erase(orig);
    remove(i);
    const uint32_t shares = u.shares();
    if (shares == 0) [[unlikely]] {
      ++c_.replace_to_zero;
      return;
    }
    const uint32_t j = link(books_[loc], nref, loc, side, u.price(), shares);
    refs_.insert(nref, j);  // free: checked above, and orig's slot is gone
    if constexpr (kObserved) obs_.linked(*this, j, c_.last_ts, uint8_t{'U'});
  }

  Pool<Order> orders_;
  Pool<Level> levels_;
  RefTable refs_;
  std::unique_ptr<BookT[]> books_;
  std::unique_ptr<std::array<char, 8>[]> tickers_;
  std::vector<uint64_t> order_ref_;  // order index -> reference
  Counters c_;
  bool filtered_ = false;
  std::vector<uint8_t> tracked_;
  [[no_unique_address]] Obs obs_;
};

using FastHandler = Handler<SortedVecLevels>;
using MapHandler = Handler<MapLevels>;

}  // namespace itch
