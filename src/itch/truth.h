// The queue truth check (DECISIONS.md D12, DESIGN.md 19): does each execution (E, C)
// name the order the handler's book says is next, the first order of the best level?
//
// TruthStudy is a Handler observer (itch/handler.h). At every execution it reads the
// book before the shares leave: is the order first in its level, is the level the
// side's best, how many orders and shares are ahead, is the book locked or crossed.
// For an execution that is not on the first order it then watches the orders that
// were ahead, recording the first thing that happens to each (executed, cancelled,
// deleted, replaced) and whether it happened in the same nanosecond. summarize()
// turns those rows into counts and classes; the rows themselves (and `seq`, every
// execution in message order) are for local study only and are never committed.
#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <unordered_map>
#include <vector>

#include "itch/book.h"
#include "itch/itch.h"

namespace itch {

// What first happened to an order that was ahead of an executed one.
enum class Fate : uint8_t { kNone, kExecuted, kCancelled, kDeleted, kReplaced };

struct TruthRow {
  uint64_t ts = 0;  // ns since midnight
  uint16_t locate = 0;
  uint8_t side = 0;       // 0 buy, 1 sell
  uint8_t type = 0;       // 'E' or 'C'
  uint8_t printable = 1;  // C's printable flag ('N' -> 0); E is printable
  uint8_t price_differs = 0;
  uint8_t via = 0;            // how the executed order joined: 'A', 'F' or 'U'
  uint8_t crossed = 0;        // best bid >= best ask on the stock at that moment
  int64_t price_delta = 0;    // C's price minus the displayed price, toward the other side
                              // (positive: a buy paid more, a sell got less); 1/10000 $
  uint32_t shares = 0;        // executed
  uint32_t order_shares = 0;  // the order's displayed shares before
  uint32_t ahead = 0;         // orders ahead at its price
  uint64_t ahead_shares = 0;
  uint32_t level_rank = 0;  // levels better than its own on its side (0: the best)
  uint64_t age_ns = 0;      // since the executed order joined the book
  uint64_t ahead_min_age_ns = 0;
  uint32_t ahead_joined_same_ns = 0;  // ahead orders that joined in the same ns as it
  // First fate of each ahead order, in the same ns as the execution or later.
  std::array<uint32_t, 5> fate_same_ns{};
  std::array<uint32_t, 5> fate_later{};
};

// How an execution was priced: E (at the displayed price), C at the displayed price,
// C past it toward the other side (the order ranked at a better, non-displayed
// price), C short of it.
enum class Priced : uint8_t { kE, kCSame, kCBetter, kCWorse };
inline constexpr size_t kPriced = 4;

struct TruthCounts {
  std::array<std::array<uint64_t, kPriced>, 2> by_priced{};  // [first order?][Priced]
  uint64_t executions = 0;
  uint64_t front = 0;          // first order of its level
  uint64_t front_at_best = 0;  // ... and the level is the side's best
  uint64_t front_not_best = 0;
  uint64_t not_front = 0;
  uint64_t crossed_at_exec = 0;  // all executions seen with a locked or crossed book
  // Every C: its price minus the displayed price toward the other side (1/10000 $)
  // -> executions [not on the first order, on it].
  std::map<int64_t, std::array<uint64_t, 2>> c_delta;
};

// The executions not on the first order, in counts (summarize()).
struct TruthSummary {
  // Classes, exhaustive: executed past the displayed price toward the other side (the
  // order ranked at a better, non-displayed price, which outranks the displayed
  // queue: DESIGN.md 19), and everything else.
  uint64_t class_better_hidden_price = 0;
  uint64_t class_other = 0;
  std::array<uint64_t, 5> orders_ahead{};  // 1, 2, 3-5, 6-10, 11+
  uint64_t level_not_best = 0;
  uint64_t crossed = 0;
  std::array<uint64_t, 3> session{};       // before 09:30, 09:30-16:00, after
  std::array<uint64_t, 4> via{};           // A, F, U, unknown
  uint64_t fully_executed = 0;             // the execution took every displayed share
  uint64_t ahead_orders = 0;               // summed over the executions
  std::array<uint64_t, 5> fate_same_ns{};  // by Fate, first event in the same ns
  std::array<uint64_t, 5> fate_later{};
  uint64_t all_ahead_executed_same_ns = 0;  // the aggressor reached them in that instant
};

// One execution, in message order (`--truth-seq`, local only): joined one to one
// with the converter's takers to explain the engine's agreement figure.
struct TruthExec {
  uint8_t front = 0;   // the first order of its level
  uint8_t priced = 0;  // Priced
  uint16_t locate = 0;
  uint32_t shares = 0;
};
static_assert(sizeof(TruthExec) == 8);

class TruthStudy {
 public:
  template <class H>
  void before(const H&, View v) {
    const uint8_t t = v.type();
    uint64_t ref;
    Fate f;
    switch (t) {
      case 'E':
        ref = OrderExecuted{v}.ref();
        f = Fate::kExecuted;
        break;
      case 'C':
        ref = OrderExecutedWithPrice{v}.ref();
        f = Fate::kExecuted;
        break;
      case 'X':
        ref = OrderCancel{v}.ref();
        f = Fate::kCancelled;
        break;
      case 'D':
        ref = OrderDelete{v}.ref();
        f = Fate::kDeleted;
        break;
      case 'U':
        ref = OrderReplace{v}.orig_ref();
        f = Fate::kReplaced;
        break;
      default:
        return;
    }
    if (watch_.empty()) return;
    auto it = watch_.find(ref);
    if (it == watch_.end()) return;
    const uint64_t ts = v.timestamp();
    for (uint32_t r : it->second) {
      TruthRow& row = rows[r];
      (ts == row.ts ? row.fate_same_ns : row.fate_later)[static_cast<size_t>(f)]++;
    }
    watch_.erase(it);
  }

  template <class H>
  void linked(const H&, uint32_t i, uint64_t ts, uint8_t t) {
    if (i >= joined_.size()) joined_.resize(size_t{i} + 1, Joined{});
    joined_[i] = Joined{ts, t};
  }

  template <class H>
  void exec(const H& h, uint32_t i, uint32_t shares, uint8_t t, const OrderExecutedWithPrice* c) {
    const Order& o = h.order(i);
    const auto& b = h.book(o.locate);
    ++n.executions;
    const uint32_t bb = b.bids.best(), ba = b.asks.best();
    const bool crossed = bb != kNil && ba != kNil && h.level(bb).price >= h.level(ba).price;
    n.crossed_at_exec += crossed;
    const uint32_t best = o.side ? ba : bb;
    int64_t delta = 0;
    if (c) {
      delta = static_cast<int64_t>(c->price()) - static_cast<int64_t>(o.price);
      if (o.side) delta = -delta;
    }
    const Priced pr = !c           ? Priced::kE
                      : delta == 0 ? Priced::kCSame
                      : delta > 0  ? Priced::kCBetter
                                   : Priced::kCWorse;
    ++n.by_priced[o.prev == kNil][static_cast<size_t>(pr)];
    if (c) ++n.c_delta[delta][o.prev == kNil];
    if (keep_seq)
      seq.push_back(TruthExec{static_cast<uint8_t>(o.prev == kNil), static_cast<uint8_t>(pr),
                              o.locate, shares});
    if (o.prev == kNil) {
      ++n.front;
      ++(best == o.level ? n.front_at_best : n.front_not_best);
      return;
    }
    ++n.not_front;
    TruthRow row;
    row.ts = h.counters().last_ts;
    row.locate = o.locate;
    row.side = o.side;
    row.type = t;
    if (c) {
      row.printable = c->printable() == 'N' ? 0 : 1;
      row.price_differs = c->price() != o.price;
    }
    const Joined me = i < joined_.size() ? joined_[i] : Joined{};
    row.via = me.via;
    row.price_delta = delta;
    row.crossed = crossed;
    row.shares = shares;
    row.order_shares = o.shares;
    row.age_ns = row.ts - me.ts;
    row.ahead_min_age_ns = ~uint64_t{0};
    const uint32_t id = static_cast<uint32_t>(rows.size());
    for (uint32_t j = o.prev; j != kNil; j = h.order(j).prev) {
      ++row.ahead;
      row.ahead_shares += h.order(j).shares;
      const Joined aj = j < joined_.size() ? joined_[j] : Joined{};
      if (row.ts - aj.ts < row.ahead_min_age_ns) row.ahead_min_age_ns = row.ts - aj.ts;
      if (aj.ts == me.ts) ++row.ahead_joined_same_ns;
      watch_[h.ref_of(j)].push_back(id);
    }
    bool found = false;
    auto rank = [&](uint32_t l) {
      if (l == o.level) found = true;
      if (!found) ++row.level_rank;
    };
    if (o.side)
      b.asks.for_each(rank);
    else
      b.bids.for_each(rank);
    rows.push_back(row);
  }

  // Ahead orders with no event after the execution (the day ended first).
  void finish() {
    for (const auto& [ref, ids] : watch_)
      for (uint32_t r : ids) rows[r].fate_later[static_cast<size_t>(Fate::kNone)]++;
    watch_.clear();
  }

  TruthSummary summarize() const {
    TruthSummary s;
    for (const TruthRow& r : rows) {
      const bool better = r.type == 'C' && r.price_delta > 0;
      ++(better ? s.class_better_hidden_price : s.class_other);
      const uint32_t a = r.ahead;
      ++s.orders_ahead[a <= 2 ? a - 1 : a <= 5 ? 2 : a <= 10 ? 3 : 4];
      s.level_not_best += r.level_rank > 0;
      s.crossed += r.crossed;
      constexpr uint64_t kOpen = 34'200'000'000'000ull, kClose = 57'600'000'000'000ull;
      ++s.session[r.ts < kOpen ? 0 : r.ts < kClose ? 1 : 2];
      ++s.via[r.via == 'A' ? 0 : r.via == 'F' ? 1 : r.via == 'U' ? 2 : 3];
      s.fully_executed += r.shares >= r.order_shares;
      s.ahead_orders += a;
      for (size_t k = 0; k < 5; ++k) {
        s.fate_same_ns[k] += r.fate_same_ns[k];
        s.fate_later[k] += r.fate_later[k];
      }
      s.all_ahead_executed_same_ns += r.fate_same_ns[static_cast<size_t>(Fate::kExecuted)] == a;
    }
    return s;
  }

  TruthCounts n;
  std::vector<TruthRow> rows;  // one per execution not on the first order
  bool keep_seq = false;
  std::vector<TruthExec> seq;  // every execution, if keep_seq

 private:
  struct Joined {
    uint64_t ts = 0;
    uint8_t via = 0;
  };
  std::vector<Joined> joined_;                                 // by order index
  std::unordered_map<uint64_t, std::vector<uint32_t>> watch_;  // ahead ref -> rows
};

}  // namespace itch
