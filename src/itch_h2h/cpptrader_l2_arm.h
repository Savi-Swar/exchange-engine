// CppTrader's two optimized benchmarks as arms: performance/market_manager_optimized.cpp
// and performance/market_manager_optimized_aggressive.cpp, each brought in unmodified by the
// including file (their main() renamed by a macro and never called). Both keep aggregate
// price levels only (no queue of orders at a price), index orders by ITCH reference in a
// vector of 300,000,000 entries and books in a vector of 10,000, and reserve 1,000,000
// levels in a static pool: sized up front by their own constructors. A fresh manager per
// pass, built before the clock starts, as their programs build one before their loop.
//
// T names the variant:
//   kName, kView          the arm's name and which Digest view it can show
//   kBooks, kOrders       its fixed array sizes (a locate or a reference at or past them
//                         would write outside the array, so the driver refuses such a day)
//   State                 { ...; MarketManagerOptimized market; MyITCHHandler handler; }
//   price(PriceLevel)     the level's price as on the wire (the aggressive variant keeps
//                         asks negative)
//   best_orders(Level)    orders at the level, 0 when the variant keeps no count
//   order_is(Order, ref, locate, side, price, shares)   its record of one live order agrees
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "itch_h2h/view.h"

namespace itch_h2h {

template <class T>
class CppTraderL2Arm {
 public:
  static constexpr const char* kName = T::kName;
  static constexpr View kView = T::kView;
  static constexpr bool kCanReuse = false;
  static constexpr uint64_t kLocateLimit = T::kBooks;
  static constexpr uint64_t kRefLimit = T::kOrders;

  void fresh() {
    s_.reset();  // first: two managers at once would be twice the order array
    s_ = std::make_unique<typename T::State>();
  }
  bool recycle() { return false; }
  void feed(const uint8_t* p, size_t n) { s_->handler.Process(const_cast<uint8_t*>(p), n); }
  uint64_t messages() const { return s_->handler.messages(); }
  uint64_t errors() const { return s_->handler.errors(); }
  uint64_t live_orders() const { return 0; }  // not kept by these variants

  Digest digest() const {
    Digest d;
    for (uint64_t loc = 0; loc < T::kBooks; ++loc) {
      const auto* b = s_->market.GetOrderBook(static_cast<uint16_t>(loc));
      if (b->bids().empty() && b->asks().empty()) continue;
      d.book(loc);
      side(d, 0, b->bids(), b->best_bid());
      side(d, 1, b->asks(), b->best_ask());
    }
    return d;
  }

  // Live orders of ours whose record in the variant's order array differs.
  template <class H>
  uint64_t order_mismatches(const H& ours) const {
    uint64_t bad = 0;
    for_each_live_order(ours, [&](uint64_t ref, uint16_t loc, uint8_t sd, uint32_t price,
                                  uint32_t shares) {
      if (ref >= T::kOrders || !T::order_is(*s_->market.GetOrder(ref), ref, loc, sd, price, shares))
        ++bad;
    });
    return bad;
  }

 private:
  // Both variants keep a side's levels in a vector with the best price at the back.
  template <class Levels, class Best>
  static void side(Digest& d, uint64_t s, const Levels& levels, const Best* best) {
    d.side(s, levels.size());
    for (size_t k = levels.size(); k > 0; --k) {
      d.level(T::price(levels[k - 1]));
      if (k == levels.size()) d.level_totals(best->Volume, T::best_orders(*best));
    }
  }

  std::unique_ptr<typename T::State> s_;
};

}  // namespace itch_h2h
