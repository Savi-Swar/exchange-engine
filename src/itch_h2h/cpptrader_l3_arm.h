// CppTrader's L3 order book as an arm: its ITCH parser (CppTrader::ITCH::ITCHHandler), its
// MarketManager, and between them the glue class of its own benchmark,
// performance/market_manager.cpp (MyITCHHandler), which the including file brings in
// unmodified. The manager is built with its default constructor: the library's default
// market handler, whose callbacks do nothing, and matching left off, as in that benchmark.
//
// Sizing. MarketManager's two constructors take no sizes: the order hash map starts at
// 16,384 buckets and each pool takes 65,536-byte pages as it needs them, and orders() is
// const, so nothing public reserves either. What its public API does allow is reuse:
// the hash map does not shrink and the pools keep their pages for the manager's life, and
// DeleteOrder, DeleteOrderBook and DeleteSymbol are public. recycle() empties a manager
// that way so the next pass runs on memory an earlier pass grew: the "pre-sized" arm.
//
// Include after CppTrader's headers and performance/market_manager.cpp (or the stand-ins
// in tests/itch_h2h_fake, which have the same names).
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "itch_h2h/view.h"

namespace itch_h2h {

class CppTraderL3Arm {
 public:
  static constexpr const char* kName = "cpptrader_market_manager";
  static constexpr View kView = View::L3;
  static constexpr bool kCanReuse = true;
  static constexpr uint64_t kLocateLimit = 0;  // no fixed arrays
  static constexpr uint64_t kRefLimit = 0;

  void fresh() {
    glue_.reset();
    market_.reset();
    market_ = std::make_unique<CppTrader::Matching::MarketManager>();
    glue_ = std::make_unique<::MyITCHHandler>(*market_);
  }

  // Empty the manager through its public API and start the glue's counts again. True when
  // nothing is left: no order, no order book, no symbol.
  bool recycle() {
    std::vector<uint64_t> ids;
    ids.reserve(market_->orders().size());
    for (const auto& kv : market_->orders()) ids.push_back(kv.first);
    for (uint64_t id : ids) market_->DeleteOrder(id);
    const size_t books = market_->order_books().size();
    for (size_t i = 0; i < books; ++i)
      if (market_->GetOrderBook(static_cast<uint32_t>(i)) != nullptr)
        market_->DeleteOrderBook(static_cast<uint32_t>(i));
    const size_t symbols = market_->symbols().size();
    for (size_t i = 0; i < symbols; ++i)
      if (market_->GetSymbol(static_cast<uint32_t>(i)) != nullptr)
        market_->DeleteSymbol(static_cast<uint32_t>(i));
    glue_.reset();
    glue_ = std::make_unique<::MyITCHHandler>(*market_);
    if (market_->orders().size() != 0) return false;
    for (const auto* b : market_->order_books())
      if (b != nullptr) return false;
    for (const auto* s : market_->symbols())
      if (s != nullptr) return false;
    return true;
  }

  // Process() takes void*; the parity run checks the input is unchanged afterwards.
  void feed(const uint8_t* p, size_t n) { glue_->Process(const_cast<uint8_t*>(p), n); }
  uint64_t messages() const { return glue_->messages(); }
  uint64_t errors() const { return glue_->errors(); }
  uint64_t live_orders() const { return market_->orders().size(); }

  Digest digest() const {
    Digest d;
    std::vector<const CppTrader::Matching::LevelNode*> lv;
    const auto& books = market_->order_books();
    for (size_t loc = 0; loc < books.size(); ++loc) {
      const CppTrader::Matching::OrderBook* b = books[loc];
      if (b == nullptr || (b->bids().empty() && b->asks().empty())) continue;
      d.book(loc);
      side(d, 0, b->bids(), true, lv);
      side(d, 1, b->asks(), false, lv);
    }
    return d;
  }

  template <class H>
  uint64_t order_mismatches(const H&) const {
    return 0;  // the L3 digest already holds every order
  }

 private:
  // Their level trees iterate in ascending price: bids are walked from the back.
  template <class Levels>
  static void side(Digest& d, uint64_t s, const Levels& levels, bool best_is_last,
                   std::vector<const CppTrader::Matching::LevelNode*>& lv) {
    lv.clear();
    for (const auto& level : levels) lv.push_back(&level);
    d.side(s, lv.size());
    for (size_t k = 0; k < lv.size(); ++k) {
      const auto& level = *lv[best_is_last ? lv.size() - 1 - k : k];
      d.level(level.Price);
      d.level_totals(level.TotalVolume, level.Orders);
      for (const auto& o : level.OrderList) d.order(o.Id, o.LeavesQuantity);
    }
  }

  std::unique_ptr<CppTrader::Matching::MarketManager> market_;
  std::unique_ptr<::MyITCHHandler> glue_;
};

}  // namespace itch_h2h
