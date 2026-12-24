// Per-stock book summaries for the cross-check against the Python converter
// (tools/exchange_tools/itch_crosscheck.py computes the same fields the same way).
//
// Only "represented" orders count: price a multiple of `tick` and price/tick in
// 1..max_ticks, which is the set the converter keeps per stock (it tracks the rest
// without a stock). tick = 0 counts every order. The digest is order-sensitive
// inside a level and order-free across levels:
//   level  h = mix64(side << 32 | price); for each order front to back:
//          h = mix64(h ^ mix64(mix64(ref) ^ shares))
//   stock  digest = sum of its levels' h, mod 2^64
// so two books agree on it only if every level holds the same references with the
// same shares in the same queue order.
#pragma once

#include <cstdint>

#include "itch/handler.h"

namespace itch {

inline uint64_t mix64(uint64_t x) {  // splitmix64's finalizer
  x += 0x9E3779B97F4A7C15ull;
  x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ull;
  x = (x ^ (x >> 27)) * 0x94D049BB133111EBull;
  return x ^ (x >> 31);
}

struct Represent {
  uint32_t tick = 0;       // 0: every order
  uint32_t max_ticks = 0;  // price/tick must be in 1..max_ticks
  bool operator()(uint32_t price) const {
    if (tick == 0) return true;
    if (price % tick) return false;
    const uint32_t t = price / tick;
    return t >= 1 && t <= max_ticks;
  }
};

struct StockSnap {
  uint64_t orders = 0;
  uint64_t bid_shares = 0, ask_shares = 0;
  uint64_t bid_levels = 0, ask_levels = 0;
  uint32_t best_bid = 0, best_ask = 0;  // 0: none
  uint64_t digest = 0;
  uint64_t unrepresented = 0;  // live orders of this stock outside the represented set
};

template <class H>
StockSnap snapshot(const H& h, uint16_t loc, Represent rep) {
  StockSnap s;
  const auto& b = h.book(loc);
  auto side = [&](const auto& levels, uint8_t sd) {
    levels.for_each([&](uint32_t l) {
      const Level& lv = h.level(l);
      if (!rep(lv.price)) {
        s.unrepresented += lv.orders;
        return;
      }
      (sd ? s.ask_levels : s.bid_levels) += 1;
      uint32_t& best = sd ? s.best_ask : s.best_bid;
      if (best == 0) best = lv.price;  // levels come best first
      uint64_t x = mix64((uint64_t{sd} << 32) | lv.price);
      h.for_each_order(l, [&](uint32_t i, const Order& o) {
        x = mix64(x ^ mix64(mix64(h.ref_of(i)) ^ o.shares));
        ++s.orders;
        (sd ? s.ask_shares : s.bid_shares) += o.shares;
      });
      s.digest += x;
    });
  };
  side(b.bids, 0);
  side(b.asks, 1);
  return s;
}

}  // namespace itch
