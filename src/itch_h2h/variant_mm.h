// The L3 baseline's program text: CppTrader's headers, its benchmark source (for the glue
// class MyITCHHandler; its main() is renamed and never called) and the adapter. The
// headers come first so the rename cannot reach them.
#pragma once

#include "trader/matching/market_manager.h"
#include "trader/providers/nasdaq/itch_handler.h"

#define main cpptrader_benchmark_main
#include "performance/market_manager.cpp"
#undef main

#include "itch_h2h/cpptrader_l3_arm.h"

namespace itch_h2h {
using BaseArm = CppTraderL3Arm;
inline constexpr const char* kBinary = "mm";
}  // namespace itch_h2h
