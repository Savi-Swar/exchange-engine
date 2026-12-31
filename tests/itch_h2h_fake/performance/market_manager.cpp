// A stand-in for CppTrader's performance/market_manager.cpp, written here (no third-party
// code): the glue class between its ITCH parser and its MarketManager, with the names the
// L3 adapter uses. One market call per book message, results ignored, every message
// counted, an unknown type counted as an error; and a main(), as the real file has, so the
// including file's rename of it is exercised.
#include "trader/matching/market_manager.h"

#include <cstddef>

#include "trader/providers/nasdaq/itch_handler.h"

using namespace CppTrader;
using namespace CppTrader::ITCH;
using namespace CppTrader::Matching;

class MyMarketHandler : public MarketHandler {};

class MyITCHHandler : public ITCHHandler {
 public:
  explicit MyITCHHandler(MarketManager& market) : market_(market) {}
  size_t messages() const { return messages_; }
  size_t errors() const { return errors_; }

 protected:
  bool onMessage(const SystemEventMessage&) override { return Count(); }
  bool onMessage(const StockDirectoryMessage& m) override {
    const Symbol symbol(m.StockLocate, m.Stock);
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
    market_.AddOrder(Order::Limit(m.OrderReferenceNumber, m.StockLocate, SideOf(m.BuySellIndicator),
                                  m.Price, m.Shares));
    return Count();
  }
  bool onMessage(const AddOrderMPIDMessage& m) override {
    market_.AddOrder(Order::Limit(m.OrderReferenceNumber, m.StockLocate, SideOf(m.BuySellIndicator),
                                  m.Price, m.Shares));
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
  MarketManager& market_;
  size_t messages_ = 0;
  size_t errors_ = 0;
};

int main(int, char**) {
  MyMarketHandler handler;
  MarketManager market(handler);
  MyITCHHandler itch_handler(market);
  return static_cast<int>(itch_handler.errors());
}
