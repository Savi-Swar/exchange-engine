// The optimized L2 baseline's program text: CppTrader's benchmark source, unmodified (its
// main() renamed and never called), and the adapter's view of its global types.
#pragma once

#include "trader/providers/nasdaq/itch_handler.h"

#define main cpptrader_benchmark_main
#include "performance/market_manager_optimized.cpp"
#undef main

#include "itch_h2h/cpptrader_l2_arm.h"

namespace itch_h2h {

struct OptimizedTraits {
  static constexpr const char* kName = "cpptrader_optimized";
  static constexpr View kView = View::L2Counted;
#if defined(ITCH_H2H_STANDIN)
  static constexpr uint64_t kBooks = ::kStandinBooks;
  static constexpr uint64_t kOrders = ::kStandinOrders;
#else
  static constexpr uint64_t kBooks = 10000;       // _order_books.resize(10000)
  static constexpr uint64_t kOrders = 300000000;  // _orders.resize(300000000)
#endif
  struct State {
    ::MarketHandler market_handler;
    ::MarketManagerOptimized market{market_handler};
    ::MyITCHHandler handler{market};
  };
  static uint64_t price(const ::PriceLevel& pl) { return pl.Price; }
  static uint64_t best_orders(const ::Level& level) { return level.Orders; }
  static bool order_is(const ::Order& o, uint64_t ref, uint16_t locate, uint8_t side,
                       uint32_t price, uint32_t shares) {
    return o.Id == ref && o.Symbol == locate && (o.Side == ::OrderSide::SELL) == (side != 0) &&
           o.Price == price && o.Quantity == shares;
  }
};

using BaseArm = CppTraderL2Arm<OptimizedTraits>;
inline constexpr const char* kBinary = "opt";

}  // namespace itch_h2h
