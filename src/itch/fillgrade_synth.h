// A synthetic ITCH 5.0 day for Project B's tests and dry run (DECISIONS.md D29): it must
// never touch the real day. Each stock's book is kept by a small price-time matching
// model, so every execution names the order Nasdaq's queue would fill: the first order
// of the best level, except the cases the real day has and the grading must handle:
//   - "hidden rank" orders: displayed at the best price, ranked one tick better, executed
//     first with a C one tick past the display price (D12's class);
//   - P trades: a hidden order at a level after its displayed queue is gone, and at the
//     midpoint;
//   - sweeps through several levels in one nanosecond, a remainder that rests on the
//     other side at the swept price, non-printable C, replaces at the same and at a new
//     price, partial cancels, one halt (H) and one stock under $1.
// The clock runs 09:30 to 16:00; every message of one event shares one timestamp.
#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <map>
#include <unordered_map>
#include <vector>

#include "itch/fillgrade.h"
#include "itch/itch.h"

namespace itch::fg {

struct SynthConfig {
  uint64_t seed = 1;
  uint16_t stocks = 60;
  uint64_t events = 400'000;
  uint64_t start = hm(9, 30);
  uint64_t end = hm(16, 0);
  uint64_t halt_start = hm(11, 0);  // the halted stock: H 'H' here, H 'T' at halt_end
  uint64_t halt_end = hm(11, 10);
  // D32's dry run: each stock gets its own made-up name ("SYN" and its index, the same on
  // every seed, so a stock recurs across synthetic days) and a Market Category that cycles
  // through Nasdaq's codes, the other exchanges' and one that is not a code. Off: every
  // stock is "SYNTHETC" with no category, the bytes the earlier tests and dry runs read.
  bool names = false;
};

// Market Category by synthetic stock when SynthConfig::names is set: Nasdaq's three
// tiers, NYSE, three other exchanges, IEX, and a space (ITCH's "not available").
inline constexpr char kSynthMarkets[] = {'Q', 'N', 'G', 'P', 'S', 'Z', 'A', 'V', ' '};
inline constexpr size_t kSynthMarketCount = sizeof kSynthMarkets;

class SynthDay {
 public:
  explicit SynthDay(const SynthConfig& c) : c_(c), rng_{c.seed} {}

  // Event i's slot start: start + span * i / events, in 128 bits (span * i passes 2^64 for
  // a full day after about 790,000 events).
  static uint64_t slot(uint64_t start, uint64_t span, uint64_t i, uint64_t events) {
    __extension__ typedef unsigned __int128 u128;
    return start + static_cast<uint64_t>(static_cast<u128>(span) * i / events);
  }

  std::vector<uint8_t> build() {
    stocks_.resize(c_.stocks);
    for (uint16_t s = 0; s < c_.stocks; ++s) {
      Stock& k = stocks_[s];
      k.loc = static_cast<uint16_t>(s + 1);
      // Stock 0 is under $1 (excluded by D26's filter); the others $10 to $110.
      k.base = s == 0 ? 5'000u : 100'000u + 100u * static_cast<uint32_t>(rng_.below(10'000));
      k.weight = 1'000'000 / (10 + uint64_t{s});
      k.improve = s % 2 ? 50 : 8;  // even stocks keep wider spreads (not large-tick)
      total_weight_ += k.weight;
    }
    halted_stock_ = c_.stocks > 3 ? 3 : 0;
    ts_ = c_.start - 30 * kMin;
    for (Stock& k : stocks_) {
      uint8_t* m = frame('R', k.loc);
      name(m + 11, k.loc);
      if (c_.names) m[19] = static_cast<uint8_t>(kSynthMarkets[(k.loc - 1u) % kSynthMarketCount]);
    }
    ts_ = c_.start - 2 * kMin;
    for (Stock& k : stocks_) {
      uint8_t* m = frame('H', k.loc);
      name(m + 11, k.loc);
      m[19] = 'T';
    }
    ts_ = c_.start - kMin;
    for (Stock& k : stocks_) seed_book(k);
    const uint64_t span = c_.end - c_.start;
    bool halt_on = false, halt_off = false;
    for (uint64_t i = 0; i < c_.events; ++i) {
      ts_ =
          std::max(ts_ + 1, slot(c_.start, span, i, c_.events) + rng_.below(span / c_.events + 1));
      if (ts_ >= c_.end) break;
      if (!halt_on && ts_ >= c_.halt_start) {
        halt_on = true;
        halt(stocks_[halted_stock_], 'H');
      }
      if (!halt_off && ts_ >= c_.halt_end) {
        halt_off = true;
        halt(stocks_[halted_stock_], 'T');
      }
      Stock& k = pick();
      if (&k == &stocks_[halted_stock_] && halt_on && !halt_off) continue;
      event(k);
    }
    return std::move(out_);
  }

 private:
  struct SOrder {
    uint32_t price;
    uint32_t shares;
    uint8_t side;    // 0 buy, 1 sell
    uint8_t hidden;  // ranked one tick better than displayed
    uint16_t stock;
  };
  using Queue = std::deque<uint64_t>;
  struct Stock {
    uint16_t loc = 0;
    uint32_t base = 0;
    uint64_t weight = 0;
    uint64_t improve = 50;  // percent of adds that improve a wide spread
    std::map<uint32_t, Queue, std::greater<uint32_t>> bids;  // best first
    std::map<uint32_t, Queue> asks;                          // best first
  };

  // The stock's 8-byte name: "SYNTHETC", or with `names` "SYN" and the locate in 5 digits.
  void name(uint8_t* at, uint16_t loc) const {
    if (!c_.names) {
      std::memcpy(at, "SYNTHETC", 8);
      return;
    }
    std::memcpy(at, "SYN", 3);
    for (int i = 0; i < 5; ++i) {
      at[7 - i] = static_cast<uint8_t>('0' + loc % 10);
      loc = static_cast<uint16_t>(loc / 10);
    }
  }

  // ---- message writing
  uint8_t* frame(char t, uint16_t loc) {
    const size_t len = kLength[static_cast<uint8_t>(t)];
    const size_t at = out_.size();
    out_.resize(at + 2 + len, 0);
    out_[at] = static_cast<uint8_t>(len >> 8);
    out_[at + 1] = static_cast<uint8_t>(len);
    uint8_t* m = out_.data() + at + 2;
    m[0] = static_cast<uint8_t>(t);
    m[1] = static_cast<uint8_t>(loc >> 8);
    m[2] = static_cast<uint8_t>(loc);
    for (int i = 0; i < 6; ++i) m[5 + i] = static_cast<uint8_t>(ts_ >> (40 - 8 * i));
    return m;
  }
  static void w32(uint8_t* p, uint32_t v) {
    for (int i = 0; i < 4; ++i) p[i] = static_cast<uint8_t>(v >> (24 - 8 * i));
  }
  static void w64(uint8_t* p, uint64_t v) {
    for (int i = 0; i < 8; ++i) p[i] = static_cast<uint8_t>(v >> (56 - 8 * i));
  }

  // ---- book helpers
  uint32_t best(const Stock& k, uint8_t side) const {
    if (side == 0) return k.bids.empty() ? 0 : k.bids.begin()->first;
    return k.asks.empty() ? 0 : k.asks.begin()->first;
  }
  Queue* level(Stock& k, uint8_t side, uint32_t px) {
    if (side == 0) {
      auto it = k.bids.find(px);
      return it == k.bids.end() ? nullptr : &it->second;
    }
    auto it = k.asks.find(px);
    return it == k.asks.end() ? nullptr : &it->second;
  }
  Queue& level_make(Stock& k, uint8_t side, uint32_t px) {
    return side == 0 ? k.bids[px] : k.asks[px];
  }
  void drop_level_if_empty(Stock& k, uint8_t side, uint32_t px) {
    if (side == 0) {
      auto it = k.bids.find(px);
      if (it != k.bids.end() && it->second.empty()) k.bids.erase(it);
    } else {
      auto it = k.asks.find(px);
      if (it != k.asks.end() && it->second.empty()) k.asks.erase(it);
    }
  }
  void unlink(Stock& k, uint64_t ref) {
    const SOrder& o = live_[ref];
    Queue* q = level(k, o.side, o.price);
    if (q) {
      auto it = std::find(q->begin(), q->end(), ref);
      if (it != q->end()) q->erase(it);
    }
    const uint8_t side = o.side;
    const uint32_t px = o.price;
    live_.erase(ref);
    drop_level_if_empty(k, side, px);
  }

  // ---- messages that change the model
  void add(Stock& k, uint8_t side, uint32_t px, uint32_t shares, bool hidden) {
    const uint64_t ref = next_ref_++;
    uint8_t* m = frame('A', k.loc);
    w64(m + 11, ref);
    m[19] = side ? 'S' : 'B';
    w32(m + 20, shares);
    std::memcpy(m + 24, "SYNTHETC", 8);
    w32(m + 32, px);
    live_[ref] = SOrder{px, shares, side, static_cast<uint8_t>(hidden), k.loc};
    level_make(k, side, px).push_back(ref);
  }
  void exec(Stock& k, uint64_t ref, uint32_t shares, uint32_t at, bool with_price, bool print) {
    SOrder& o = live_[ref];
    if (with_price) {
      uint8_t* m = frame('C', k.loc);
      w64(m + 11, ref);
      w32(m + 19, shares);
      w64(m + 23, next_match_++);
      m[31] = print ? 'Y' : 'N';
      w32(m + 32, at);
    } else {
      uint8_t* m = frame('E', k.loc);
      w64(m + 11, ref);
      w32(m + 19, shares);
      w64(m + 23, next_match_++);
    }
    o.shares -= shares;
    if (o.shares == 0) unlink(k, ref);
  }
  void hidden_trade(Stock& k, uint32_t px, uint32_t shares) {
    uint8_t* m = frame('P', k.loc);
    w64(m + 11, 0);
    m[19] = 'B';
    w32(m + 20, shares);
    std::memcpy(m + 24, "SYNTHETC", 8);
    w32(m + 32, px);
    w64(m + 36, next_match_++);
  }
  void halt(Stock& k, char state) {
    uint8_t* m = frame('H', k.loc);
    std::memcpy(m + 11, "SYNTHETC", 8);
    m[19] = static_cast<uint8_t>(state);
  }

  void seed_book(Stock& k) {
    for (uint8_t side = 0; side < 2; ++side)
      for (uint32_t lv = 1; lv <= 3; ++lv) {
        const uint32_t px = side == 0 ? k.base - lv * kTick : k.base + lv * kTick;
        const uint64_t nord = 2 + rng_.below(3);
        for (uint64_t j = 0; j < nord; ++j) add(k, side, px, lot(), false);
      }
  }

  uint32_t lot() { return 100u * static_cast<uint32_t>(1 + rng_.below(5)); }

  Stock& pick() {
    uint64_t r = rng_.below(total_weight_);
    for (Stock& k : stocks_) {
      if (r < k.weight) return k;
      r -= k.weight;
    }
    return stocks_.back();
  }

  // A random live order of stock k (0 if none).
  uint64_t random_order(Stock& k) {
    const uint8_t side = static_cast<uint8_t>(rng_.below(2));
    auto pick_in = [&](auto& book) -> uint64_t {
      if (book.empty()) return 0;
      auto it = book.begin();
      std::advance(it, static_cast<long>(rng_.below(std::min<uint64_t>(book.size(), 4))));
      const Queue& q = it->second;
      return q.empty() ? 0 : q[rng_.below(q.size())];
    };
    uint64_t r = side == 0 ? pick_in(k.bids) : pick_in(k.asks);
    if (r == 0) r = side == 0 ? pick_in(k.asks) : pick_in(k.bids);
    return r;
  }

  void event(Stock& k) {
    const uint64_t r = rng_.below(100);
    if (r < 42)
      ev_add(k);
    else if (r < 70)
      ev_cancel(k);
    else if (r < 75)
      ev_replace(k);
    else if (r < 97)
      ev_market(k);
    else
      ev_mid_trade(k);
  }

  void ev_add(Stock& k) {
    uint8_t side = static_cast<uint8_t>(rng_.below(2));
    // Keep both sides at three levels or more.
    if (k.bids.size() < 3) side = 0;
    if (k.asks.size() < 3) side = 1;
    const uint32_t bb = best(k, 0), ba = best(k, 1);
    uint32_t px;
    bool hidden = false;
    const uint64_t r = rng_.below(100);
    const bool wide = bb && ba && ba - bb >= 2 * kTick;
    if (side == 0 && bb == 0) {
      px = (ba ? ba : k.base) - kTick * static_cast<uint32_t>(1 + rng_.below(3));
    } else if (side == 1 && ba == 0) {
      px = (bb ? bb : k.base) + kTick * static_cast<uint32_t>(1 + rng_.below(3));
    } else if (wide && r < k.improve) {
      px = side == 0 ? bb + kTick : ba - kTick;  // improve the best
    } else if (r < 45) {
      px = side == 0 ? bb : ba;  // join the best
    } else if (r < 90) {
      const uint32_t back = kTick * static_cast<uint32_t>(1 + rng_.below(3));
      px = side == 0 ? bb - back : ba + back;
    } else if (wide) {
      px = side == 0 ? bb : ba;  // displayed at the best, ranked one tick better
      hidden = true;
    } else {
      px = side == 0 ? bb : ba;
    }
    if (side == 0 && ba && px >= ba) px = ba - kTick;
    if (side == 1 && bb && px <= bb) px = bb + kTick;
    add(k, side, px, lot(), hidden);
  }

  void ev_cancel(Stock& k) {
    const uint64_t ref = random_order(k);
    if (ref == 0) return;
    SOrder& o = live_[ref];
    if (o.shares > 100 && rng_.below(10) < 3) {
      const uint32_t sh = 100;
      uint8_t* m = frame('X', k.loc);
      w64(m + 11, ref);
      w32(m + 19, sh);
      o.shares -= sh;
    } else {
      uint8_t* m = frame('D', k.loc);
      w64(m + 11, ref);
      unlink(k, ref);
    }
  }

  void ev_replace(Stock& k) {
    const uint64_t ref = random_order(k);
    if (ref == 0) return;
    const SOrder o = live_[ref];
    uint32_t px = o.price;
    if (rng_.below(10) >= 3) {
      const uint32_t d = kTick * static_cast<uint32_t>(1 + rng_.below(2));
      px = rng_.below(2) ? px + d : (px > d ? px - d : px);
    }
    // Never cross the other side.
    const uint32_t bb = best(k, 0), ba = best(k, 1);
    if (o.side == 0 && ba && px >= ba) px = o.price;
    if (o.side == 1 && bb && px <= bb) px = o.price;
    const uint32_t sh = lot();
    const uint64_t nref = next_ref_++;
    uint8_t* m = frame('U', k.loc);
    w64(m + 11, ref);
    w64(m + 19, nref);
    w32(m + 27, sh);
    w32(m + 31, px);
    unlink(k, ref);
    live_[nref] = SOrder{px, sh, o.side, 0, k.loc};
    level_make(k, o.side, px).push_back(nref);
  }

  // An aggressor of `want` shares against side `rest` (0: it sells into the bids).
  void ev_market(Stock& k) {
    const uint8_t rest = static_cast<uint8_t>(rng_.below(2));
    uint32_t want = 100u * static_cast<uint32_t>(1 + rng_.below(6));
    uint32_t last_px = 0;
    // The aggressor's limit: one level most often, at most three.
    const uint64_t lr = rng_.below(10);
    const int max_levels = lr < 7 ? 1 : lr < 9 ? 2 : 3;
    for (int levels = 0; levels < max_levels && want > 0; ++levels) {
      const uint32_t px = best(k, rest);
      if (px == 0) break;
      last_px = px;
      Queue q = *level(k, rest, px);  // a copy: exec() edits the level
      // Rarely, a hidden order at this price trades before the displayed queue (a P that
      // BX's Price/Display/Time rule would not allow: what D24's (c) check is for).
      if (rng_.below(4000) == 0) {
        hidden_trade(k, px, 100);
        want -= std::min<uint32_t>(want, 100);
      }
      // Hidden-rank orders first, at one tick better than displayed (a C past it).
      for (uint64_t ref : q) {
        if (want == 0) break;
        if (!live_.count(ref) || !live_[ref].hidden) continue;
        const uint32_t sh = std::min(want, live_[ref].shares);
        const uint32_t at = rest == 0 ? px + kTick : px - kTick;
        // Its ranked price must not reach the other side (it would have traded there).
        const uint32_t other = best(k, static_cast<uint8_t>(1 - rest));
        const bool clear = other == 0 || (rest == 0 ? at < other : at > other);
        exec(k, ref, sh, clear ? at : px, clear, true);
        want -= sh;
      }
      for (uint64_t ref : q) {
        if (want == 0) break;
        if (!live_.count(ref)) continue;
        const uint32_t sh = std::min(want, live_[ref].shares);
        const uint64_t r = rng_.below(100);
        exec(k, ref, sh, px, r < 3,
             r != 0);  // 3%: C at the display price, 1 in 3 of those non-printable
        want -= sh;
      }
      // A hidden order at this price, after the displayed queue: a P.
      if (want > 0 && rng_.below(5) == 0) {
        const uint32_t sh = std::min<uint32_t>(want, 100);
        hidden_trade(k, px, sh);
        want -= sh;
      }
    }
    // A remainder that rests on the aggressor's side at the last price it swept.
    if (want > 0 && last_px && rng_.below(10) < 4) {
      const uint8_t side = static_cast<uint8_t>(1 - rest);
      const uint32_t other = best(k, rest);
      const bool crosses = other && (side == 0 ? last_px >= other : last_px <= other);
      if (!crosses) add(k, side, last_px, want, false);
    }
  }

  void ev_mid_trade(Stock& k) {
    const uint32_t bb = best(k, 0), ba = best(k, 1);
    if (!bb || !ba || ba - bb < 2 * kTick) return;
    hidden_trade(k, (bb + ba) / 2, 100);
  }

  SynthConfig c_;
  SplitMix64 rng_;
  std::vector<uint8_t> out_;
  std::vector<Stock> stocks_;
  std::unordered_map<uint64_t, SOrder> live_;
  uint64_t total_weight_ = 0;
  size_t halted_stock_ = 0;
  uint64_t ts_ = 0;
  uint64_t next_ref_ = 1;
  uint64_t next_match_ = 1;
};

inline std::vector<uint8_t> synthetic_day(const SynthConfig& c) {
  return SynthDay(c).build();
}

}  // namespace itch::fg
