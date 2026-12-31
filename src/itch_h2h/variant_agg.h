// The aggressive L2 baseline's program text: CppTrader's benchmark source, unmodified (its
// main() renamed and never called), and the adapter's view of its global types.
#pragma once

#include "trader/providers/nasdaq/itch_handler.h"

#define main cpptrader_benchmark_main
#include "performance/market_manager_optimized_aggressive.cpp"
#undef main

#include "itch_h2h/cpptrader_l2_arm.h"

namespace itch_h2h {

struct AggressiveTraits {
  static constexpr const char* kName = "cpptrader_optimized_aggressive";
  static constexpr View kView = View::L2;
#if defined(ITCH_H2H_STANDIN)
  static constexpr uint64_t kBooks = ::kStandinBooks;
  static constexpr uint64_t kOrders = ::kStandinOrders;
#else
  static constexpr uint64_t kBooks = 10000;       // _order_books.resize(10000)
  static constexpr uint64_t kOrders = 300000000;  // _orders.resize(300000000)
#endif
  struct State {
    ::MarketManagerOptimized market;
    ::MyITCHHandler handler{market};
  };
  // A sell's price is kept negative.
  static uint64_t price(const ::PriceLevel& pl) {
    return static_cast<uint64_t>(pl.Price < 0 ? -int64_t{pl.Price} : int64_t{pl.Price});
  }
  static uint64_t best_orders(const ::Level&) { return 0; }
  // Its order record has no id, side or price: symbol and quantity are what there is.
  static bool order_is(const ::Order& o, uint64_t, uint16_t locate, uint8_t, uint32_t,
                       uint32_t shares) {
    return o.Symbol == locate && o.Quantity == shares;
  }
};

using BaseArm = CppTraderL2Arm<AggressiveTraits>;
inline constexpr const char* kBinary = "agg";

}  // namespace itch_h2h
