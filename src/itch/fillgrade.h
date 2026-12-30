// Project B: grade backtest fill estimators against the handler's exact queue
// (DECISIONS.md D23-D29).
//
// FillGrade is a Handler observer (itch/handler.h), like TruthStudy (itch/truth.h). It
// sees every message before it is applied and the join of every order (`linked`), so it
// knows, for any order, whether it joined a level before or after a given moment. On
// that it runs, for each hypothetical order (D24, D26):
//   truth        the regular order's true fill (D24 rules a-c), at the back of the level
//   front        the same order at the front of the level (Moallemi and Yuan's touch
//                order), for the yardstick only (D28)
//   truth_no_c,  the same two with rule (c) (a P at or through p) turned off, reported
//   front_no_c   only if (c) fired first while displayed orders were present (D24)
//   on_touch, on_through, queue_none, queue_prorata, queue_all, queue_power2, l3_fifo
//                the seven estimators (D25), each fed only its own data
// All arms share the placement and the withdrawal rules (D24). Every decision stamped t
// reads only messages stamped t or earlier: the one look-ahead is the withdrawal of an
// order whose level emptied, which waits for the end of that nanosecond (D24).
//
// The stock set is chosen at 10:00 from the 09:30-10:00 window only (D26), and the
// placement times come from a seeded generator fixed before the run. Results are
// per-order rows (`orders`), for local reduction only: they are per-stock and per-order
// data and never leave the machine (D11, D29).
#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <functional>
#include <queue>
#include <vector>

#include "itch/book.h"
#include "itch/itch.h"

namespace itch::fg {

// Clock times, ns since midnight (Eastern, as ITCH stamps them).
inline constexpr uint64_t kSec = 1'000'000'000ull;
inline constexpr uint64_t kMin = 60 * kSec;
inline constexpr uint64_t hm(uint64_t h, uint64_t m) {
  return (h * 60 + m) * kMin;
}

// Prices are 1/10000 dollar; a tick is one cent.
inline constexpr uint32_t kTick = 100;

enum Arm : uint8_t {
  kTruth,
  kFront,
  kTruthNoC,
  kFrontNoC,
  kOnTouch,
  kOnThrough,
  kQueueNone,
  kQueueProrata,
  kQueueAll,
  kQueuePower2,
  kL3Fifo,
  kArms
};
inline constexpr const char* kArmName[kArms] = {
    "truth",      "front",         "truth_no_c", "front_no_c",   "on_touch", "on_through",
    "queue_none", "queue_prorata", "queue_all",  "queue_power2", "l3_fifo"};
inline constexpr bool is_queue(int a) {
  return a >= kQueueNone && a <= kQueuePower2;
}
inline constexpr int kQueueArms = 4;  // kQueueNone .. kQueuePower2

enum State : uint8_t { kLive = 0, kFilled = 1, kWithdrawn = 2 };

// Why an arm ended.
enum Why : uint8_t {
  kNone = 0,
  // fills
  kBehindExec,    // truth (a), front: an execution at p (truth: on an order behind)
  kThroughExec,   // truth (b), front, l3_fifo: an execution priced past p
  kHiddenTrade,   // truth (c), front: a P at or past p
  kL3Behind,      // l3_fifo: an order displayed at p that joined after it executed
  kPrintAt,       // on_touch: a print at p
  kPrintThrough,  // on_touch, on_through, queue family: a print past p
  kQueuePrint,    // queue family: a print at p larger than the shares ahead
  kOppAdd,        // every arm: an opposite add at or through p after the level emptied
  // withdrawals
  kBetterPrice,  // a better price on the order's side
  kEmptied,      // its level emptied and no fill followed in that nanosecond
  kHalt,         // the stock's trading state left T
  kCutoff,       // 15:59:00
  kEndOfData     // the input ended (truncated inputs only; never on a whole day)
};
inline constexpr const char* kWhyName[] = {
    "none",     "behind_exec",   "through_exec", "hidden_trade", "l3_behind",
    "print_at", "print_through", "queue_print",  "opp_add",      "better_price",
    "emptied",  "halt",          "cutoff",       "end_of_data"};

struct Config {
  uint64_t seed = 1;
  uint32_t stocks = 50;       // D26: the top 50
  uint32_t per_stock = 1000;  // placement times per stock, a buy and a sell at each
  uint32_t min_bid = 10'000;  // $1.00
  // D32: rank the eligible stocks as D26 does, keep the large-tick ones, then take the
  // first `stocks`. Off (D26's set, large-tick only a flag on it) unless asked for.
  bool large_tick_only = false;
  uint64_t window_start = hm(9, 30);
  uint64_t window_end = hm(10, 0);
  uint64_t place_start = hm(10, 0);
  uint64_t place_end = hm(15, 30);
  uint64_t cutoff = hm(15, 59);
  std::array<uint64_t, 3> horizons{1 * kSec, 10 * kSec, 60 * kSec};
  std::array<uint64_t, 5> ages{1 * kSec, 5 * kSec, 10 * kSec, 30 * kSec, 60 * kSec};
};

inline constexpr int kHorizons = 3;
inline constexpr int kAges = 5;

// splitmix64 (Steele, Lea, Flood 2014): fully specified, so placement times are the same
// on every platform and compiler (std:: distributions are not).
struct SplitMix64 {
  uint64_t s;
  uint64_t next() {
    uint64_t z = (s += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
  }
  // Uniform in [0, n): the high 64 bits of next() * n.
  uint64_t below(uint64_t n) {
    __extension__ typedef unsigned __int128 u128;  // GCC and Clang; -Wpedantic-clean
    return static_cast<uint64_t>((static_cast<u128>(next()) * n) >> 64);
  }
};

struct ArmOut {
  uint8_t state = kLive;
  uint8_t why = kNone;
  uint64_t ts = 0;                                  // fill or withdrawal time
  double q = 0;                                     // queue family: estimated shares ahead
  std::array<int64_t, kHorizons> mid2{-1, -1, -1};  // bid + ask at fill + horizon; -1 none
};

struct QueueSample {
  uint8_t valid = 0;   // both truth and this arm live, the level not emptied
  float err = 0;       // estimated minus true shares ahead
  uint32_t truth = 0;  // true shares ahead
  uint32_t level = 0;  // displayed shares at p
};

// One hypothetical order (a placement on one side) and every arm's outcome.
struct Hypo {
  uint32_t stock = 0;  // rank in the chosen set (0 = most executions in the window)
  uint16_t locate = 0;
  uint8_t side = 0;            // 0 buy, 1 sell
  uint8_t c_with_display = 0;  // truth filled first by (c) with displayed orders at p
  uint32_t price = 0;
  uint32_t level0 = 0;  // displayed shares at p at placement
  uint32_t lvl = kNil;  // level index at placement (valid until the level empties)
  uint64_t t_place = 0;
  uint64_t seq = 0;  // the join counter at placement: an order with seq <= this is ahead
  int64_t mid2_0 = 0;
  uint64_t pending = 0;  // ts at which its level emptied (0: not emptied)
  uint8_t live_arms = kArms;
  std::array<ArmOut, kArms> arm{};
  std::array<std::array<QueueSample, kQueueArms>, kAges> qs{};
};

// Aggregate counters, safe to publish (no stock, no order).
struct Counts {
  uint64_t window_samples = 0;      // 1-second samples in the selection window
  uint64_t candidates = 0;          // stocks with executions in the window, before filters
  uint64_t excluded_min_bid = 0;    // a best bid under min_bid at a sample
  uint64_t excluded_halted = 0;     // a trading state other than T in the window
  uint64_t eligible = 0;            // candidates left after both filters, before the cut
  uint64_t eligible_large_tick = 0;  // of those, large-tick (D32's pool)
  uint64_t chosen = 0;              // stocks in the set (at most cfg.stocks)
  uint64_t large_tick = 0;          // of those, spread one tick at half the samples or more
  uint64_t placement_times = 0;     // drawn
  uint64_t placed = 0;              // hypothetical orders made (two per time that placed)
  uint64_t skipped_one_sided = 0;   // placement times skipped: a side empty
  uint64_t skipped_locked = 0;      // ... the book locked or crossed
  uint64_t skipped_halted = 0;      // ... not trading
  uint64_t skipped_after_end = 0;   // ... after the input ended (truncated inputs only)
  uint64_t unknown_ref = 0;         // E C X D U on a reference the book does not hold
  uint64_t opp_add_live = 0;        // an opposite add at or through p, level not emptied
  uint64_t opp_exec_live = 0;       // an opposite-side execution at or through p
  uint64_t c_fires_truth = 0;       // truth fills by (c), any time
  uint64_t c_with_display = 0;      // ... with displayed orders at p still present
  uint64_t markouts_one_sided = 0;  // markouts read from an earlier two-sided mid
  uint64_t markouts_no_mid = 0;     // markouts with no two-sided mid yet (never on a day)
};

class FillGrade {
 public:
  explicit FillGrade(const Config& cfg = {}) : cfg_(cfg) {
    rank_of_.assign(65536, -1);
    exec_.assign(65536, 0);
    min_bid_.assign(65536, ~uint32_t{0});
    one_tick_.assign(65536, 0);
    bad_.assign(65536, 0);
    seen_.assign(65536, 0);
    market_.assign(65536, 0);
    last_mid2_.assign(65536, -1);
    next_sample_ = cfg_.window_start;
  }

  // ---- Handler observer hooks
  template <class H>
  void linked(const H&, uint32_t i, uint64_t, uint8_t) {
    if (i >= seq_.size()) seq_.resize(size_t{i} + 1, 0);
    seq_[i] = ++join_counter_;
  }
  template <class H>
  void exec(const H&, uint32_t, uint32_t, uint8_t, const OrderExecutedWithPrice*) {}

  template <class H>
  void before(const H& h, View v) {
    const uint64_t ts = v.timestamp();
    const uint8_t t = v.type();
    const uint16_t loc = v.locate();
    last_ts_ = ts;
    if (!chosen_done_) window(h, v, ts, t, loc);
    if (rank_of_[loc] >= 0) {
      const int64_t m = mid2(h, loc);
      if (m >= 0) last_mid2_[loc] = m;
    }
    clock(h, ts);
    if (rank_of_[loc] < 0 || live_[static_cast<size_t>(rank_of_[loc])].empty()) return;
    Ev e;
    if (!describe(h, v, t, ts, e)) return;
    auto& lv = live_[static_cast<size_t>(rank_of_[loc])];
    for (size_t k = 0; k < lv.size();) {
      Hypo& o = orders[lv[k]];
      if (o.live_arms > 0) apply(o, lv[k], e);
      if (o.live_arms == 0) {
        lv[k] = lv.back();
        lv.pop_back();
      } else {
        ++k;
      }
    }
  }

  // The input ended: settle what a later message would have settled.
  template <class H>
  void finish(const H& h) {
    if (!chosen_done_) choose();
    const uint64_t ts = last_ts_;
    // Orders whose level emptied in the last nanosecond: the nanosecond is over.
    resolve_pending(ts + 1);
    for (auto& lv : live_) {
      for (uint32_t id : lv) withdraw(orders[id], kEndOfData, ts);
      lv.clear();
    }
    while (!marks_.empty()) {
      settle_mark(h, marks_.top());
      marks_.pop();
    }
    n.skipped_after_end += times_.size() - next_place_;
    next_place_ = times_.size();
  }

  // ---- results
  std::vector<Hypo> orders;
  Counts n;
  const Config& config() const { return cfg_; }
  // Large-tick flag by rank, and the number chosen.
  const std::vector<uint8_t>& large_tick() const { return large_; }
  uint32_t chosen() const { return static_cast<uint32_t>(chosen_.size()); }
  // The chosen locates by rank: for tests only; never written anywhere (D11).
  const std::vector<uint16_t>& chosen_locates_for_tests() const { return chosen_; }
  // The chosen locates by rank and each one's Market Category (the Stock Directory's
  // byte 19; 0 if no R named the locate before 10:00), for the runner-local identity file
  // only (D32): per-stock data, never in git, an artifact or a log (D11).
  const std::vector<uint16_t>& chosen_locates_runner_local() const { return chosen_; }
  uint8_t market_category_by_rank(size_t r) const { return market_[chosen_[r]]; }

 private:
  enum Kind : uint8_t { kAddEv, kExecEv, kCancelEv, kReplaceEv, kTradeEv, kHaltEv };
  struct Ev {
    uint64_t ts = 0;
    uint8_t kind = 0;
    uint8_t side = 0;     // the order's side (not used for P)
    uint8_t print = 0;    // a print on the tape (E, printable C, P)
    uint8_t state = 0;    // H
    uint32_t price = 0;   // display price (add: its price; replace: the old price)
    uint32_t xprice = 0;  // execution price (exec, P)
    uint32_t shares = 0;  // shares removed (exec, cancel, replace: the old order), added, traded
    uint32_t new_price = 0, new_shares = 0;  // replace
    uint64_t seq = 0;                        // the order's join number
    uint64_t lb = 0, la = 0;                 // displayed shares at `price` before and after
  };

  // ---- the 09:30-10:00 window (D26)
  template <class H>
  void window(const H& h, View v, uint64_t ts, uint8_t t, uint16_t loc) {
    if (t == 'R') market_[loc] = StockDirectory{v}.market_category();
    if (t == 'A' || t == 'F') {
      if (!seen_[loc]) {
        seen_[loc] = 1;
        seen_list_.push_back(loc);
      }
    }
    if (ts >= cfg_.window_end) {
      sample_until(h, cfg_.window_end);
      choose();
      return;
    }
    sample_until(h, ts);
    if (ts < cfg_.window_start) return;
    if (t == 'E' || t == 'C') {
      const uint64_t ref = t == 'E' ? OrderExecuted{v}.ref() : OrderExecutedWithPrice{v}.ref();
      if (h.find(ref) != kNil) ++exec_[loc];
    } else if (t == 'H') {
      if (!tradable(TradingAction{v}.state())) bad_[loc] = 1;
    }
  }

  // 1-second samples at window_start, +1 s, ... before `upto` (state before the message).
  template <class H>
  void sample_until(const H& h, uint64_t upto) {
    while (next_sample_ < cfg_.window_end && next_sample_ <= upto) {
      if (next_sample_ >= cfg_.window_start) {
        ++n.window_samples;
        for (uint16_t loc : seen_list_) {
          const auto& b = h.book(loc);
          if (!tradable(b.trading_state)) bad_[loc] = 1;
          const uint32_t bb = b.bids.best(), ba = b.asks.best();
          if (bb != kNil) min_bid_[loc] = std::min(min_bid_[loc], h.level(bb).price);
          if (bb != kNil && ba != kNil && h.level(ba).price == h.level(bb).price + kTick)
            ++one_tick_[loc];
        }
      }
      next_sample_ += kSec;
    }
  }

  // No H message, or one that set T (D26: a state other than T excludes).
  static bool tradable(uint8_t state) { return state == 0 || state == 'T'; }

  void choose() {
    chosen_done_ = true;
    std::vector<uint16_t> cand;
    for (uint16_t loc : seen_list_)
      if (exec_[loc] > 0) cand.push_back(loc);
    n.candidates = cand.size();
    std::vector<uint16_t> ok;
    for (uint16_t loc : cand) {
      if (bad_[loc]) {
        ++n.excluded_halted;
        continue;
      }
      if (min_bid_[loc] == ~uint32_t{0} || min_bid_[loc] < cfg_.min_bid) {
        ++n.excluded_min_bid;
        continue;
      }
      ok.push_back(loc);
    }
    std::sort(ok.begin(), ok.end(), [&](uint16_t a, uint16_t b) {
      return exec_[a] != exec_[b] ? exec_[a] > exec_[b] : a < b;
    });
    const auto is_large = [&](uint16_t loc) {
      return n.window_samples > 0 && 2 * uint64_t{one_tick_[loc]} >= n.window_samples;
    };
    n.eligible = ok.size();
    for (uint16_t loc : ok) n.eligible_large_tick += is_large(loc);
    if (cfg_.large_tick_only)  // D32: the rank order is kept
      ok.erase(std::remove_if(ok.begin(), ok.end(), [&](uint16_t loc) { return !is_large(loc); }),
               ok.end());
    if (ok.size() > cfg_.stocks) ok.resize(cfg_.stocks);
    chosen_ = ok;
    n.chosen = ok.size();
    large_.assign(ok.size(), 0);
    live_.assign(ok.size(), {});
    for (size_t r = 0; r < ok.size(); ++r) {
      rank_of_[ok[r]] = static_cast<int32_t>(r);
      large_[r] = is_large(ok[r]);
      n.large_tick += large_[r];
    }
    // Placement times: per rank, per_stock draws uniform in [place_start, place_end).
    SplitMix64 rng{cfg_.seed};
    const uint64_t span = cfg_.place_end - cfg_.place_start;
    for (uint32_t r = 0; r < ok.size(); ++r)
      for (uint32_t j = 0; j < cfg_.per_stock; ++j)
        times_.push_back({cfg_.place_start + rng.below(span), r});
    std::sort(times_.begin(), times_.end(), [](const Time& a, const Time& b) {
      return a.t != b.t ? a.t < b.t : a.rank < b.rank;
    });
    n.placement_times = times_.size();
  }

  // ---- clock-driven events, before the message at ts is applied
  // Everything here reads the book as it stood before the message at ts, which is the
  // book at any moment after the previous message: placements, then queue samples (which
  // may belong to orders just placed, after a gap over 1 s), then the cutoff, in time order.
  template <class H>
  void clock(const H& h, uint64_t ts) {
    resolve_pending(ts);
    while (next_place_ < times_.size() && times_[next_place_].t <= ts) {
      if (times_[next_place_].t < cfg_.cutoff) place(h, times_[next_place_]);
      ++next_place_;
    }
    while (!ages_.empty() && ages_.top().target <= ts) {
      if (ages_.top().target < cfg_.cutoff) sample_age(h, ages_.top());
      ages_.pop();
    }
    if (ts >= cfg_.cutoff && !cut_) {
      cut_ = true;
      for (auto& lv : live_) {
        for (uint32_t id : lv) withdraw(orders[id], kCutoff, cfg_.cutoff);
        lv.clear();
      }
    }
    while (!marks_.empty() && marks_.top().target < ts) {
      settle_mark(h, marks_.top());
      marks_.pop();
    }
  }

  // Orders whose level emptied in a nanosecond before ts: withdrawn (D24).
  void resolve_pending(uint64_t ts) {
    for (size_t k = 0; k < pending_.size();) {
      Hypo& o = orders[pending_[k]];
      if (o.pending < ts) {
        withdraw(o, kEmptied, o.pending);
        pending_[k] = pending_.back();
        pending_.pop_back();
      } else {
        ++k;
      }
    }
    // Drop fully ended orders from the live lists lazily (before() does it per stock).
  }

  template <class H>
  int64_t mid2(const H& h, uint16_t loc) const {
    const auto& b = h.book(loc);
    const uint32_t bb = b.bids.best(), ba = b.asks.best();
    if (bb == kNil || ba == kNil) return -1;
    const uint32_t bp = h.level(bb).price, ap = h.level(ba).price;
    if (bp >= ap) return -1;
    return int64_t{bp} + int64_t{ap};
  }

  struct Time {
    uint64_t t;
    uint32_t rank;
  };

  template <class H>
  void place(const H& h, const Time& tm) {
    const uint16_t loc = chosen_[tm.rank];
    const auto& b = h.book(loc);
    if (!tradable(b.trading_state)) {
      ++n.skipped_halted;
      return;
    }
    const uint32_t bb = b.bids.best(), ba = b.asks.best();
    if (bb == kNil || ba == kNil) {
      ++n.skipped_one_sided;
      return;
    }
    if (h.level(bb).price >= h.level(ba).price) {
      ++n.skipped_locked;
      return;
    }
    const int64_t m = int64_t{h.level(bb).price} + int64_t{h.level(ba).price};
    for (uint8_t side = 0; side < 2; ++side) {
      const uint32_t l = side ? ba : bb;
      Hypo o;
      o.stock = tm.rank;
      o.locate = loc;
      o.side = side;
      o.price = h.level(l).price;
      o.level0 = static_cast<uint32_t>(h.level(l).shares);
      o.lvl = l;
      o.t_place = tm.t;
      o.seq = join_counter_;
      o.mid2_0 = m;
      for (int a = kQueueNone; a <= kQueuePower2; ++a)
        o.arm[static_cast<size_t>(a)].q = static_cast<double>(o.level0);
      const uint32_t id = static_cast<uint32_t>(orders.size());
      orders.push_back(o);
      live_[tm.rank].push_back(id);
      for (int k = 0; k < kAges; ++k)
        ages_.push({tm.t + cfg_.ages[static_cast<size_t>(k)], id, 0, static_cast<uint8_t>(k)});
      ++n.placed;
    }
  }

  // ---- markouts and queue samples
  struct Mark {
    uint64_t target;
    uint32_t id;
    uint8_t arm;
    uint8_t k;
    bool operator>(const Mark& o) const {
      if (target != o.target) return target > o.target;
      if (id != o.id) return id > o.id;
      if (arm != o.arm) return arm > o.arm;
      return k > o.k;
    }
  };

  template <class H>
  void settle_mark(const H& h, const Mark& mk) {
    Hypo& o = orders[mk.id];
    int64_t m = mid2(h, o.locate);
    if (m < 0) {
      m = last_mid2_[o.locate];
      if (m < 0)
        ++n.markouts_no_mid;
      else
        ++n.markouts_one_sided;
    }
    o.arm[mk.arm].mid2[mk.k] = m;
  }

  template <class H>
  void sample_age(const H& h, const Mark& mk) {
    Hypo& o = orders[mk.id];
    if (o.arm[kTruth].state != kLive || o.pending) return;
    uint64_t truth = 0;
    const Level& lv = h.level(o.lvl);
    for (uint32_t j = lv.head; j != kNil; j = h.order(j).next) {
      if (seq_[j] > o.seq) break;  // a level's FIFO is in join order
      truth += h.order(j).shares;
    }
    for (int a = kQueueNone; a <= kQueuePower2; ++a) {
      const ArmOut& r = o.arm[static_cast<size_t>(a)];
      if (r.state != kLive) continue;
      QueueSample& s = o.qs[mk.k][static_cast<size_t>(a - kQueueNone)];
      s.valid = 1;
      s.err = static_cast<float>(r.q - static_cast<double>(truth));
      s.truth = static_cast<uint32_t>(truth);
      s.level = static_cast<uint32_t>(lv.shares);
    }
  }

  // ---- one message, described once from the book before it applies
  template <class H>
  bool describe(const H& h, View v, uint8_t t, uint64_t ts, Ev& e) {
    e.ts = ts;
    auto removal = [&](uint64_t ref, uint32_t shares, bool all) -> bool {
      const uint32_t i = h.find(ref);
      if (i == kNil) {
        ++n.unknown_ref;
        return false;
      }
      const Order& o = h.order(i);
      e.side = o.side;
      e.price = o.price;
      e.seq = i < seq_.size() ? seq_[i] : 0;
      e.shares = all ? o.shares : std::min(shares, o.shares);
      e.lb = h.level(o.level).shares;
      e.la = e.lb - e.shares;
      return true;
    };
    switch (t) {
      case 'A':
      case 'F': {
        const AddOrder a{v};
        if (a.side() != 'B' && a.side() != 'S') return false;
        e.kind = kAddEv;
        e.side = a.side() == 'S';
        e.price = a.price();
        e.shares = a.shares();
        return a.shares() > 0;
      }
      case 'E': {
        const OrderExecuted x{v};
        if (x.shares() == 0 || !removal(x.ref(), x.shares(), false)) return false;
        e.kind = kExecEv;
        e.xprice = e.price;
        e.print = 1;  // E has no printable flag
        return true;
      }
      case 'C': {
        const OrderExecutedWithPrice x{v};
        if (x.shares() == 0 || !removal(x.ref(), x.shares(), false)) return false;
        e.kind = kExecEv;
        e.xprice = x.price();
        e.print = x.printable() != 'N';
        return true;
      }
      case 'X': {
        const OrderCancel x{v};
        if (x.shares() == 0 || !removal(x.ref(), x.shares(), false)) return false;
        e.kind = kCancelEv;
        return true;
      }
      case 'D': {
        if (!removal(OrderDelete{v}.ref(), 0, true)) return false;
        e.kind = kCancelEv;
        return true;
      }
      case 'U': {
        const OrderReplace u{v};
        if (!removal(u.orig_ref(), 0, true)) return false;
        e.kind = kReplaceEv;
        e.new_price = u.price();
        e.new_shares = u.shares();
        return true;
      }
      case 'P': {
        const Trade p{v};
        e.kind = kTradeEv;
        e.xprice = p.price();
        e.shares = p.shares();
        e.print = 1;
        return p.shares() > 0;
      }
      case 'H':
        e.kind = kHaltEv;
        e.state = TradingAction{v}.state();
        return true;
      default:
        return false;
    }
  }

  // ---- arms
  void fill(Hypo& o, uint32_t id, int a, uint8_t why, uint64_t ts) {
    ArmOut& r = o.arm[static_cast<size_t>(a)];
    if (r.state != kLive) return;
    r.state = kFilled;
    r.why = why;
    r.ts = ts;
    --o.live_arms;
    for (uint8_t k = 0; k < kHorizons; ++k)
      marks_.push({ts + cfg_.horizons[k], id, static_cast<uint8_t>(a), k});
  }
  void withdraw(Hypo& o, uint8_t why, uint64_t ts) {
    for (ArmOut& r : o.arm) {
      if (r.state != kLive) continue;
      r.state = kWithdrawn;
      r.why = why;
      r.ts = ts;
      --o.live_arms;
    }
  }

  // A size drop of d shares at p that no print at p explains (a cancel to L2), with L
  // the displayed shares before it (D25).
  static void cancel(Hypo& o, uint64_t d, uint64_t L) {
    if (L == 0) return;
    const double dd = static_cast<double>(d), LL = static_cast<double>(L);
    for (int a = kQueueNone; a <= kQueuePower2; ++a) {
      ArmOut& r = o.arm[static_cast<size_t>(a)];
      if (r.state != kLive) continue;
      double& q = r.q;
      switch (a) {
        case kQueueNone:
          break;
        case kQueueProrata:
          q -= dd * q / LL;
          break;
        case kQueueAll:
          q = std::max(0.0, q - dd);
          break;
        case kQueuePower2: {
          // hftbacktest ProbQueueModel + PowerProbQueueFunc(2) at 5f3ec40: prob is the chance
          // a drop is behind the order. A cancel never fills here, so q stays >= 0.
          const double front = q, back = std::max(0.0, LL - q);
          const double fb = back * back, ff = front * front;
          const double prob = fb + ff > 0 ? fb / (fb + ff) : 1.0;
          const double est = front - (1.0 - prob) * dd + std::min(back - prob * dd, 0.0);
          q = std::max(0.0, est);
          break;
        }
        default:
          break;
      }
    }
  }
  static void clamp(Hypo& o, uint64_t size_after) {
    for (int a = kQueueNone; a <= kQueuePower2; ++a) {
      double& q = o.arm[static_cast<size_t>(a)].q;
      q = std::min(q, static_cast<double>(size_after));
    }
  }

  // A print of v shares at x (side-agnostic: a tape carries no side), D25.
  void print(Hypo& o, uint32_t id, uint32_t x, uint32_t v, uint64_t ts) {
    const bool at = x == o.price, worse = past(o, x);
    if (at || worse) fill(o, id, kOnTouch, at ? kPrintAt : kPrintThrough, ts);
    if (worse) fill(o, id, kOnThrough, kPrintThrough, ts);
    for (int a = kQueueNone; a <= kQueuePower2; ++a) {
      ArmOut& r = o.arm[static_cast<size_t>(a)];
      if (r.state != kLive) continue;
      if (worse) {
        fill(o, id, a, kPrintThrough, ts);
      } else if (at) {
        if (static_cast<double>(v) > r.q)
          fill(o, id, a, kQueuePrint, ts);
        else
          r.q -= v;
      }
    }
  }

  // x is past p for the order: lower for a buy, higher for a sell.
  static bool past(const Hypo& o, uint32_t x) { return o.side == 0 ? x < o.price : x > o.price; }
  static bool better(const Hypo& o, uint32_t x) { return o.side == 0 ? x > o.price : x < o.price; }

  void set_pending(Hypo& o, uint32_t id, uint64_t ts) {
    if (o.pending) return;
    o.pending = ts;
    clamp(o, 0);
    pending_.push_back(id);
  }

  void add_side(Hypo& o, uint32_t id, uint8_t side, uint32_t price, uint64_t ts) {
    if (side == o.side) {
      if (better(o, price)) withdraw(o, kBetterPrice, ts);
    } else if (price == o.price || past(o, price)) {
      if (o.pending) {
        for (int a = 0; a < kArms; ++a) fill(o, id, a, kOppAdd, ts);
      } else {
        ++n.opp_add_live;
      }
    }
  }

  void apply(Hypo& o, uint32_t id, const Ev& e) {
    const uint64_t ts = e.ts;
    const uint32_t p = o.price;
    switch (e.kind) {
      case kAddEv:
        add_side(o, id, e.side, e.price, ts);
        break;
      case kExecEv: {
        const uint32_t x = e.xprice;
        if (e.side == o.side) {
          const bool behind = e.seq > o.seq;
          if ((x == p && behind) || past(o, x)) {
            fill(o, id, kTruth, x == p ? kBehindExec : kThroughExec, ts);
            fill(o, id, kTruthNoC, x == p ? kBehindExec : kThroughExec, ts);
          }
          if (x == p || past(o, x)) {
            fill(o, id, kFront, x == p ? kBehindExec : kThroughExec, ts);
            fill(o, id, kFrontNoC, x == p ? kBehindExec : kThroughExec, ts);
          }
          if (e.price == p && behind)
            fill(o, id, kL3Fifo, kL3Behind, ts);
          else if (past(o, x))
            fill(o, id, kL3Fifo, kThroughExec, ts);
        } else if (x == p || past(o, x)) {
          ++n.opp_exec_live;
        }
        if (e.print) print(o, id, x, e.shares, ts);
        if (e.side == o.side && e.price == p) {
          if (!(e.print && x == p)) cancel(o, e.shares, e.lb);
          clamp(o, e.la);
          if (e.la == 0) set_pending(o, id, ts);
        }
        break;
      }
      case kCancelEv:
        if (e.side == o.side && e.price == p) {
          cancel(o, e.shares, e.lb);
          clamp(o, e.la);
          if (e.la == 0) set_pending(o, id, ts);
        }
        break;
      case kReplaceEv:
        if (e.side == o.side && e.price == p) {
          if (e.new_price == p) {
            // One net size change at p, as a market-by-price feed shows it.
            const uint64_t after = e.la + e.new_shares;
            if (e.new_shares < e.shares) cancel(o, e.shares - e.new_shares, e.lb);
            clamp(o, after);
            if (after == 0) set_pending(o, id, ts);
          } else {
            cancel(o, e.shares, e.lb);
            clamp(o, e.la);
            if (e.la == 0) set_pending(o, id, ts);
          }
        }
        if (e.new_shares > 0) add_side(o, id, e.side, e.new_price, ts);
        break;
      case kTradeEv: {
        const uint32_t x = e.xprice;
        if (x == p || past(o, x)) {
          if (o.arm[kTruth].state == kLive) {
            ++n.c_fires_truth;
            if (!o.pending) {
              o.c_with_display = 1;
              ++n.c_with_display;
            }
          }
          fill(o, id, kTruth, kHiddenTrade, ts);
          fill(o, id, kFront, kHiddenTrade, ts);
        }
        print(o, id, x, e.shares, ts);
        break;
      }
      case kHaltEv:
        if (!tradable(e.state)) withdraw(o, kHalt, ts);
        break;
      default:
        break;
    }
  }

  Config cfg_;
  // selection window
  bool chosen_done_ = false;
  uint64_t next_sample_ = 0;
  std::vector<uint16_t> seen_list_;
  std::vector<uint8_t> seen_;
  std::vector<uint32_t> exec_;
  std::vector<uint32_t> min_bid_;
  std::vector<uint32_t> one_tick_;
  std::vector<uint8_t> bad_;
  std::vector<uint8_t> market_;  // by locate: the R message's Market Category
  // chosen set
  std::vector<int32_t> rank_of_;
  std::vector<uint16_t> chosen_;
  std::vector<uint8_t> large_;
  std::vector<Time> times_;
  size_t next_place_ = 0;
  // running state
  std::vector<uint64_t> seq_;  // order index -> join number
  uint64_t join_counter_ = 0;
  uint64_t last_ts_ = 0;
  bool cut_ = false;
  std::vector<int64_t> last_mid2_;
  std::vector<std::vector<uint32_t>> live_;  // by rank: orders with a live arm
  std::vector<uint32_t> pending_;
  std::priority_queue<Mark, std::vector<Mark>, std::greater<Mark>> marks_;
  std::priority_queue<Mark, std::vector<Mark>, std::greater<Mark>> ages_;
};

}  // namespace itch::fg
