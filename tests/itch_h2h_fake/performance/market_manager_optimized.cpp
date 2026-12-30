// A stand-in for CppTrader's performance/market_manager_optimized.cpp, written here (no
// third-party code), with the global names and public members the L2 adapter
// (src/itch_h2h/cpptrader_l2_arm.h) uses, as read from CppTrader at d9625c8:
//   * orders in a vector indexed by ITCH reference, order books in a vector indexed by
//     locate, both sized by the constructor (here 1,048,576 and 10,000; the real file uses
//     300,000,000 and 10,000);
//   * a book keeps, per side, a vector of {price, level index} with the best price at the
//     back, and each level its price, total volume and order count: no queue of orders;
//   * a level leaves when its volume reaches zero; a reduce takes min(quantity, left);
//   * a market handler object whose members only count.
// It is not CppTrader's file. The real one is compiled and tested only on offload runners.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

#include "trader/providers/nasdaq/itch_handler.h"

using namespace CppTrader;
using namespace CppTrader::ITCH;

inline constexpr size_t kStandinBooks = 10000;
inline constexpr size_t kStandinOrders = size_t{1} << 20;

struct Symbol {
  uint16_t Id = 0;
  char Name[8] = {};
};

enum class LevelType : uint8_t { BID, ASK };
struct Level {
  LevelType Type;
  uint32_t Price;
  uint32_t Volume;
  size_t Orders;
};

enum class OrderSide : uint8_t { BUY, SELL };
struct Order {
  uint64_t Id;
  uint16_t Symbol;
  OrderSide Side;
  uint32_t Price;
  uint32_t Quantity;
  size_t Level;
};

struct PriceLevel {
  uint32_t Price;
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
  // Position of the first entry not worse than price (bids ascend, asks descend).
  static Levels::iterator Seek(Levels& side, bool buy, uint32_t price) {
    return std::lower_bound(
        side.begin(), side.end(), price,
        [buy](const PriceLevel& pl, uint32_t px) { return buy ? pl.Price < px : pl.Price > px; });
  }
  void Add(Order* o) {
    const bool buy = o->Side == OrderSide::BUY;
    Levels& side = buy ? bids_ : asks_;
    auto it = Seek(side, buy, o->Price);
    if (it == side.end() || it->Price != o->Price) {
      size_t idx;
      if (free_.empty()) {
        idx = pool_.size();
        pool_.emplace_back();
      } else {
        idx = free_.back();
        free_.pop_back();
      }
      pool_[idx] = Level{buy ? LevelType::BID : LevelType::ASK, o->Price, 0, 0};
      it = side.insert(it, PriceLevel{o->Price, idx});
    }
    Level& lv = pool_[it->Level];
    lv.Volume += o->Quantity;
    ++lv.Orders;
    o->Level = it->Level;
  }
  // `quantity` leaves the order's level; `gone` when the order itself leaves.
  void Take(Order* o, uint32_t quantity, bool gone) {
    Level& lv = pool_[o->Level];
    lv.Volume -= quantity;
    if (gone) --lv.Orders;
    if (lv.Volume != 0) return;
    const bool buy = o->Side == OrderSide::BUY;
    Levels& side = buy ? bids_ : asks_;
    auto it = Seek(side, buy, o->Price);
    if (it != side.end() && it->Price == o->Price) side.erase(it);
    free_.push_back(o->Level);
  }

  Levels bids_, asks_;
  static inline std::vector<Level> pool_;
  static inline std::vector<size_t> free_;
};

class MarketHandler {
  friend class MarketManagerOptimized;

 public:
  size_t updates() const { return updates_; }

 private:
  size_t updates_ = 0;
};

class MarketManagerOptimized {
 public:
  explicit MarketManagerOptimized(MarketHandler& market_handler) : handler_(market_handler) {
    symbols_.resize(kStandinBooks);
    order_books_.resize(kStandinBooks);
    orders_.resize(kStandinOrders);
  }
  MarketManagerOptimized(const MarketManagerOptimized&) = delete;
  MarketManagerOptimized& operator=(const MarketManagerOptimized&) = delete;

  const Symbol* GetSymbol(uint16_t id) const noexcept { return &symbols_[id]; }
  const OrderBook* GetOrderBook(uint16_t id) const noexcept { return &order_books_[id]; }
  const Order* GetOrder(uint64_t id) const noexcept { return &orders_[id]; }

  void AddSymbol(const Symbol& symbol) {
    symbols_[symbol.Id] = symbol;
    ++handler_.updates_;
  }
  void AddOrderBook(const Symbol& symbol) {
    order_books_[symbol.Id] = OrderBook();
    ++handler_.updates_;
  }
  void AddOrder(uint64_t id, uint16_t symbol, OrderSide side, uint32_t price, uint32_t quantity) {
    Order* o = &orders_[id];
    *o = Order{id, symbol, side, price, quantity, 0};
    ++handler_.updates_;
    order_books_[symbol].Add(o);
  }
  void ReduceOrder(uint64_t id, uint32_t quantity) {
    Order* o = &orders_[id];
    quantity = std::min(quantity, o->Quantity);
    o->Quantity -= quantity;
    ++handler_.updates_;
    order_books_[o->Symbol].Take(o, quantity, o->Quantity == 0);
  }
  void DeleteOrder(uint64_t id) {
    Order* o = &orders_[id];
    ++handler_.updates_;
    order_books_[o->Symbol].Take(o, o->Quantity, true);
  }
  void ReplaceOrder(uint64_t id, uint64_t new_id, uint32_t new_price, uint32_t new_quantity) {
    Order* o = &orders_[id];
    ++handler_.updates_;
    order_books_[o->Symbol].Take(o, o->Quantity, true);
    if (new_quantity == 0) return;
    Order* n = &orders_[new_id];
    *n = Order{new_id, o->Symbol, o->Side, new_price, new_quantity, 0};
    order_books_[n->Symbol].Add(n);
  }
  void ExecuteOrder(uint64_t id, uint32_t quantity) { ReduceOrder(id, quantity); }
  void ExecuteOrder(uint64_t id, uint32_t /*price*/, uint32_t quantity) {
    ReduceOrder(id, quantity);
  }

 private:
  MarketHandler& handler_;
  std::vector<Symbol> symbols_;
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
    Symbol symbol;
    symbol.Id = m.StockLocate;
    std::memcpy(symbol.Name, m.Stock, 8);
    market_.AddSymbol(symbol);
    market_.AddOrderBook(symbol);
    return Count();
  }
  bool onMessage(const StockTradingActionMessage&) override { return Count(); }
  bool onMessage(const RegSHOMessage&) override { return Count(); }
  bool onMessage(const MarketParticipantPositionMessage&) override { return Count(); }
  bool onMessage(const MWCBDeclineMessage&) override { return Count(); }
  bool onMessage(const MWCBStatusMessage&) override { return Count(); }
  bool onMessage(const IPOQuotingMessage&) override { return Count(); }
  bool onMessage(const AddOrderMessage& m) override {
    market_.AddOrder(m.OrderReferenceNumber, m.StockLocate, SideOf(m.BuySellIndicator), m.Price,
                     m.Shares);
    return Count();
  }
  bool onMessage(const AddOrderMPIDMessage& m) override {
    market_.AddOrder(m.OrderReferenceNumber, m.StockLocate, SideOf(m.BuySellIndicator), m.Price,
                     m.Shares);
    return Count();
  }
  bool onMessage(const OrderExecutedMessage& m) override {
    market_.ExecuteOrder(m.OrderReferenceNumber, m.ExecutedShares);
    return Count();
  }
  bool onMessage(const OrderExecutedWithPriceMessage& m) override {
    market_.ExecuteOrder(m.OrderReferenceNumber, m.ExecutionPrice, m.ExecutedShares);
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
    market_.ReplaceOrder(m.OriginalOrderReferenceNumber, m.NewOrderReferenceNumber, m.Price,
                         m.Shares);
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
  static OrderSide SideOf(char c) { return c == 'B' ? OrderSide::BUY : OrderSide::SELL; }
  bool Count() {
    ++messages_;
    return true;
  }
  MarketManagerOptimized& market_;
  size_t messages_ = 0;
  size_t errors_ = 0;
};

int main(int, char**) {
  MarketHandler handler;
  MarketManagerOptimized market(handler);
  MyITCHHandler itch_handler(market);
  return static_cast<int>(itch_handler.errors());
}
