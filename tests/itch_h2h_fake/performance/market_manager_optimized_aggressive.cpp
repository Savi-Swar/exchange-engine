// A stand-in for CppTrader's performance/market_manager_optimized_aggressive.cpp, written
// here (no third-party code), with the global names and public members the L2 adapter
// (src/itch_h2h/cpptrader_l2_arm.h) uses, as read from CppTrader at d9625c8:
//   * an order is {symbol, quantity, level index}: no price, no side, no id; orders in a
//     vector indexed by ITCH reference, books in a vector indexed by locate (here 1,048,576
//     and 10,000; the real file uses 300,000,000 and 10,000);
//   * prices are signed 32-bit, a buy's positive and a sell's negative, so one ascending
//     vector per side has its best price at the back; a level is {price, volume};
//   * a level leaves when its volume reaches zero; reduce and execute subtract what the
//     message says (no clamp); a replace keeps the old order's side;
//   * no market handler.
// It is not CppTrader's file. The real one is compiled and tested only on offload runners.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "trader/providers/nasdaq/itch_handler.h"

using namespace CppTrader;
using namespace CppTrader::ITCH;

inline constexpr size_t kStandinBooks = 10000;
inline constexpr size_t kStandinOrders = size_t{1} << 20;

struct Level {
  int32_t Price;
  uint32_t Volume;
};

struct Order {
  uint16_t Symbol;
  uint32_t Quantity;
  size_t Level;
};

struct PriceLevel {
  int32_t Price;
  size_t Level;
};

class OrderBook {
  friend class MarketManagerOptimized;

 public:
  typedef std::vector<PriceLevel> Levels;
  OrderBook() = default;
  OrderBook(const OrderBook&) = delete;
  OrderBook(OrderBook&&) noexcept = default;
  OrderBook& operator=(const OrderBook&) = delete;
  OrderBook& operator=(OrderBook&&) noexcept = default;
  ~OrderBook() {
    for (const Levels* side : {&bids_, &asks_})
      for (const PriceLevel& pl : *side) free_.push_back(pl.Level);
  }
  const Levels& bids() const noexcept { return bids_; }
  const Levels& asks() const noexcept { return asks_; }
  const Level* best_bid() const noexcept {
    return bids_.empty() ? nullptr : &pool_[bids_.back().Level];
  }
  const Level* best_ask() const noexcept {
    return asks_.empty() ? nullptr : &pool_[asks_.back().Level];
  }

 private:
  static Levels::iterator Seek(Levels& side, int32_t price) {
    return std::lower_bound(side.begin(), side.end(), price,
                            [](const PriceLevel& pl, int32_t px) { return pl.Price < px; });
  }
  void Add(Order* o, int32_t price) {
    Levels& side = price > 0 ? bids_ : asks_;
    auto it = Seek(side, price);
    if (it == side.end() || it->Price != price) {
      size_t idx;
      if (free_.empty()) {
        idx = pool_.size();
        pool_.emplace_back();
      } else {
        idx = free_.back();
        free_.pop_back();
      }
      pool_[idx] = Level{price, 0};
      it = side.insert(it, PriceLevel{price, idx});
    }
    pool_[it->Level].Volume += o->Quantity;
    o->Level = it->Level;
  }
  void Take(Order* o, uint32_t quantity) {
    Level& lv = pool_[o->Level];
    lv.Volume -= quantity;
    if (lv.Volume != 0) return;
    Levels& side = lv.Price > 0 ? bids_ : asks_;
    auto it = Seek(side, lv.Price);
    if (it != side.end() && it->Price == lv.Price) side.erase(it);
    free_.push_back(o->Level);
  }
  static int32_t PriceOf(const Order* o) { return pool_[o->Level].Price; }

  Levels bids_, asks_;
  static inline std::vector<Level> pool_;
  static inline std::vector<size_t> free_;
};

class MarketManagerOptimized {
 public:
  MarketManagerOptimized() {
    order_books_.resize(kStandinBooks);
    orders_.resize(kStandinOrders);
  }
  MarketManagerOptimized(const MarketManagerOptimized&) = delete;
  MarketManagerOptimized& operator=(const MarketManagerOptimized&) = delete;

  const OrderBook* GetOrderBook(uint16_t id) const noexcept { return &order_books_[id]; }
  const Order* GetOrder(uint64_t id) const noexcept { return &orders_[id]; }

  void AddOrderBook(uint32_t id) { order_books_[id] = OrderBook(); }
  void AddOrder(uint64_t id, uint16_t symbol, int32_t price, uint32_t quantity) {
    Order* o = &orders_[id];
    o->Symbol = symbol;
    o->Quantity = quantity;
    order_books_[symbol].Add(o, price);
  }
  void ReduceOrder(uint64_t id, uint32_t quantity) {
    Order* o = &orders_[id];
    o->Quantity -= quantity;
    order_books_[o->Symbol].Take(o, quantity);
  }
  void DeleteOrder(uint64_t id) {
    Order* o = &orders_[id];
    order_books_[o->Symbol].Take(o, o->Quantity);
  }
  void ReplaceOrder(uint64_t id, uint64_t new_id, int32_t new_price, uint32_t new_quantity) {
    Order* o = &orders_[id];
    if (OrderBook::PriceOf(o) < 0) new_price = -new_price;
    const uint16_t symbol = o->Symbol;
    order_books_[symbol].Take(o, o->Quantity);
    if (new_quantity == 0) return;
    Order* n = &orders_[new_id];
    n->Symbol = symbol;
    n->Quantity = new_quantity;
    order_books_[symbol].Add(n, new_price);
  }
  void ExecuteOrder(uint64_t id, uint32_t quantity) { ReduceOrder(id, quantity); }
  void ExecuteOrder(uint64_t id, int32_t /*price*/, uint32_t quantity) {
    ReduceOrder(id, quantity);
  }

 private:
  std::vector<OrderBook> order_books_;
  std::vector<Order> orders_;
};

class MyITCHHandler : public ITCHHandler {
 public:
  explicit MyITCHHandler(MarketManagerOptimized& market) : market_(market) {}
  size_t messages() const { return messages_; }
  size_t errors() const { return errors_; }

 protected:
  bool onMessage(const SystemEventMessage&) override { return Count(); }
  bool onMessage(const StockDirectoryMessage& m) override {
    market_.AddOrderBook(m.StockLocate);
    return Count();
  }
  bool onMessage(const StockTradingActionMessage&) override { return Count(); }
  bool onMessage(const RegSHOMessage&) override { return Count(); }
  bool onMessage(const MarketParticipantPositionMessage&) override { return Count(); }
  bool onMessage(const MWCBDeclineMessage&) override { return Count(); }
  bool onMessage(const MWCBStatusMessage&) override { return Count(); }
  bool onMessage(const IPOQuotingMessage&) override { return Count(); }
  bool onMessage(const AddOrderMessage& m) override {
    market_.AddOrder(m.OrderReferenceNumber, m.StockLocate, Signed(m.BuySellIndicator, m.Price),
                     m.Shares);
    return Count();
  }
  bool onMessage(const AddOrderMPIDMessage& m) override {
    market_.AddOrder(m.OrderReferenceNumber, m.StockLocate, Signed(m.BuySellIndicator, m.Price),
                     m.Shares);
    return Count();
  }
  bool onMessage(const OrderExecutedMessage& m) override {
    market_.ExecuteOrder(m.OrderReferenceNumber, m.ExecutedShares);
    return Count();
  }
  bool onMessage(const OrderExecutedWithPriceMessage& m) override {
    market_.ExecuteOrder(m.OrderReferenceNumber, static_cast<int32_t>(m.ExecutionPrice),
                         m.ExecutedShares);
    return Count();
  }
  bool onMessage(const OrderCancelMessage& m) override {
    market_.ReduceOrder(m.OrderReferenceNumber, m.CanceledShares);
    return Count();
  }
  bool onMessage(const OrderDeleteMessage& m) override {
    market_.DeleteOrder(m.OrderReferenceNumber);
    return Count();
  }
  bool onMessage(const OrderReplaceMessage& m) override {
    market_.ReplaceOrder(m.OriginalOrderReferenceNumber, m.NewOrderReferenceNumber,
                         static_cast<int32_t>(m.Price), m.Shares);
    return Count();
  }
  bool onMessage(const TradeMessage&) override { return Count(); }
  bool onMessage(const CrossTradeMessage&) override { return Count(); }
  bool onMessage(const BrokenTradeMessage&) override { return Count(); }
  bool onMessage(const NOIIMessage&) override { return Count(); }
  bool onMessage(const RPIIMessage&) override { return Count(); }
  bool onMessage(const LULDAuctionCollarMessage&) override { return Count(); }
  bool onMessage(const UnknownMessage&) override {
    ++errors_;
    return true;
  }

 private:
  static int32_t Signed(char side, uint32_t price) {
    return side == 'B' ? static_cast<int32_t>(price) : -static_cast<int32_t>(price);
  }
  bool Count() {
    ++messages_;
    return true;
  }
  MarketManagerOptimized& market_;
  size_t messages_ = 0;
  size_t errors_ = 0;
};

int main(int, char**) {
  MarketManagerOptimized market;
  MyITCHHandler itch_handler(market);
  return static_cast<int>(itch_handler.errors());
}
