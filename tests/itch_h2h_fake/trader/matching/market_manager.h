// A stand-in for CppTrader's <trader/matching/market_manager.h>, written here (no
// third-party code); see itch_handler.h beside it for why. It has the names, signatures
// and the behaviour the L3 adapter (src/itch_h2h/cpptrader_l3_arm.h) and the benchmark glue
// rely on, as read from CppTrader at d9625c8 with matching off (its default):
//   * symbols and order books live in vectors indexed by symbol id, null where absent; an
//     order needs its symbol's order book;
//   * AddOrder puts a limit order at the back of its price level's queue; ReduceOrder and
//     both ExecuteOrder overloads take min(quantity, leaves) off it, in place, and remove it
//     at zero; ReplaceOrder takes the order out, gives it the new id, price and quantity and
//     puts it at the back of the new level (an id already in use drops the order);
//   * id 0 and quantity 0 are refused with an error code, as is an unknown id;
//   * bids() and asks() iterate levels in ascending price; a level has Price, TotalVolume,
//     Orders and OrderList (front to back);
//   * DeleteOrderBook frees the book's levels and leaves its orders in orders(), so a
//     manager is only empty again once its orders were deleted first.
// It is not CppTrader: no matching, no market, stop or iceberg orders, no handler calls,
// std containers instead of its pools, AVL trees and hash map. The real library is compiled
// and tested only on offload runners.
//
// For the adapter's own "nothing is left" checks it can also be told to misbehave: with one
// of the three fake_keep_* switches on, the matching Delete call reports success and deletes
// nothing. The switches exist only here (ITCH_H2H_FAKE_MARKET_MANAGER says so to the tests).
#pragma once

#define ITCH_H2H_FAKE_MARKET_MANAGER 1

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <list>
#include <unordered_map>
#include <vector>

namespace CppTrader {
namespace Matching {

enum class ErrorCode : uint8_t {
  OK,
  SYMBOL_DUPLICATE,
  SYMBOL_NOT_FOUND,
  ORDER_BOOK_DUPLICATE,
  ORDER_BOOK_NOT_FOUND,
  ORDER_DUPLICATE,
  ORDER_NOT_FOUND,
  ORDER_ID_INVALID,
  ORDER_QUANTITY_INVALID
};

enum class OrderSide : uint8_t { BUY, SELL };

struct Order {
  uint64_t Id = 0;
  uint32_t SymbolId = 0;
  OrderSide Side = OrderSide::BUY;
  uint64_t Price = 0;
  uint64_t Quantity = 0;
  uint64_t ExecutedQuantity = 0;
  uint64_t LeavesQuantity = 0;
  static Order Limit(uint64_t id, uint32_t symbol, OrderSide side, uint64_t price,
                     uint64_t quantity) noexcept {
    Order o;
    o.Id = id;
    o.SymbolId = symbol;
    o.Side = side;
    o.Price = price;
    o.Quantity = quantity;
    o.LeavesQuantity = quantity;
    return o;
  }
};

struct Symbol {
  uint32_t Id;
  char Name[8];
  Symbol(uint32_t id, const char name[8]) noexcept : Id(id) { std::memcpy(Name, name, 8); }
};

struct LevelNode;
struct OrderNode : Order {
  LevelNode* Level = nullptr;
  std::list<OrderNode>::iterator Self;
};

enum class LevelType : uint8_t { BID, ASK };
struct Level {
  LevelType Type = LevelType::BID;
  uint64_t Price = 0;
  uint64_t TotalVolume = 0;
  size_t Orders = 0;
};
struct LevelNode : Level {
  std::list<OrderNode> OrderList;
};

class OrderBook {
  friend class MarketManager;

 public:
  typedef std::list<LevelNode> Levels;  // ascending price
  const Levels& bids() const noexcept { return bids_; }
  const Levels& asks() const noexcept { return asks_; }
  const LevelNode* best_bid() const noexcept { return bids_.empty() ? nullptr : &bids_.back(); }
  const LevelNode* best_ask() const noexcept { return asks_.empty() ? nullptr : &asks_.front(); }

 private:
  Levels bids_, asks_;
};

class MarketHandler {
 public:
  MarketHandler() = default;
  virtual ~MarketHandler() = default;
};

class MarketManager {
 public:
  typedef std::vector<Symbol*> Symbols;
  typedef std::vector<OrderBook*> OrderBooks;
  typedef std::unordered_map<uint64_t, OrderNode*> Orders;

  static inline bool fake_keep_orders = false;
  static inline bool fake_keep_books = false;
  static inline bool fake_keep_symbols = false;

  MarketManager() = default;
  explicit MarketManager(MarketHandler&) {}
  MarketManager(const MarketManager&) = delete;
  MarketManager& operator=(const MarketManager&) = delete;
  ~MarketManager() {
    for (OrderBook* b : order_books_) delete b;
    for (Symbol* s : symbols_) delete s;
  }

  const Symbols& symbols() const noexcept { return symbols_; }
  const OrderBooks& order_books() const noexcept { return order_books_; }
  const Orders& orders() const noexcept { return orders_; }
  const Symbol* GetSymbol(uint32_t id) const noexcept {
    return id < symbols_.size() ? symbols_[id] : nullptr;
  }
  const OrderBook* GetOrderBook(uint32_t id) const noexcept {
    return id < order_books_.size() ? order_books_[id] : nullptr;
  }
  const Order* GetOrder(uint64_t id) const noexcept {
    const auto it = orders_.find(id);
    return it != orders_.end() ? it->second : nullptr;
  }

  ErrorCode AddSymbol(const Symbol& symbol) {
    if (symbols_.size() <= symbol.Id) symbols_.resize(size_t{symbol.Id} + 1, nullptr);
    if (symbols_[symbol.Id] != nullptr) return ErrorCode::SYMBOL_DUPLICATE;
    symbols_[symbol.Id] = new Symbol(symbol);
    return ErrorCode::OK;
  }
  ErrorCode DeleteSymbol(uint32_t id) {
    if (id >= symbols_.size() || symbols_[id] == nullptr) return ErrorCode::SYMBOL_NOT_FOUND;
    if (fake_keep_symbols) return ErrorCode::OK;
    delete symbols_[id];
    symbols_[id] = nullptr;
    return ErrorCode::OK;
  }
  ErrorCode AddOrderBook(const Symbol& symbol) {
    if (GetSymbol(symbol.Id) == nullptr) return ErrorCode::SYMBOL_NOT_FOUND;
    if (order_books_.size() <= symbol.Id) order_books_.resize(size_t{symbol.Id} + 1, nullptr);
    if (order_books_[symbol.Id] != nullptr) return ErrorCode::ORDER_BOOK_DUPLICATE;
    order_books_[symbol.Id] = new OrderBook();
    return ErrorCode::OK;
  }
  ErrorCode DeleteOrderBook(uint32_t id) {
    if (id >= order_books_.size() || order_books_[id] == nullptr)
      return ErrorCode::ORDER_BOOK_NOT_FOUND;
    if (fake_keep_books) return ErrorCode::OK;
    // The book's orders stay in orders_, off any level.
    for (OrderBook::Levels* side : {&order_books_[id]->bids_, &order_books_[id]->asks_})
      for (LevelNode& level : *side) {
        for (OrderNode& o : level.OrderList) o.Level = nullptr;
        orphans_.splice(orphans_.end(), level.OrderList);
      }
    delete order_books_[id];
    order_books_[id] = nullptr;
    return ErrorCode::OK;
  }

  ErrorCode AddOrder(const Order& order) {
    if (order.Id == 0) return ErrorCode::ORDER_ID_INVALID;
    if (order.LeavesQuantity == 0 || order.Quantity < order.LeavesQuantity)
      return ErrorCode::ORDER_QUANTITY_INVALID;
    OrderBook* book = Book(order.SymbolId);
    if (book == nullptr) return ErrorCode::ORDER_BOOK_NOT_FOUND;
    if (orders_.count(order.Id) != 0) return ErrorCode::ORDER_DUPLICATE;
    OrderNode node;
    static_cast<Order&>(node) = order;
    Rest(*book, node);
    return ErrorCode::OK;
  }
  ErrorCode ReduceOrder(uint64_t id, uint64_t quantity) { return Take(id, quantity, false); }
  ErrorCode ExecuteOrder(uint64_t id, uint64_t quantity) { return Take(id, quantity, true); }
  ErrorCode ExecuteOrder(uint64_t id, uint64_t /*price*/, uint64_t quantity) {
    return Take(id, quantity, true);
  }
  ErrorCode DeleteOrder(uint64_t id) {
    if (id == 0) return ErrorCode::ORDER_ID_INVALID;
    if (fake_keep_orders) return ErrorCode::OK;
    const auto it = orders_.find(id);
    if (it == orders_.end()) return ErrorCode::ORDER_NOT_FOUND;
    OrderNode* o = it->second;
    if (o->Level == nullptr) return ErrorCode::ORDER_BOOK_NOT_FOUND;  // its book is gone
    orders_.erase(it);
    Unlink(o);
    return ErrorCode::OK;
  }
  ErrorCode ReplaceOrder(uint64_t id, uint64_t new_id, uint64_t new_price, uint64_t new_quantity) {
    if (id == 0 || new_id == 0) return ErrorCode::ORDER_ID_INVALID;
    if (new_quantity == 0) return ErrorCode::ORDER_QUANTITY_INVALID;
    const auto it = orders_.find(id);
    if (it == orders_.end()) return ErrorCode::ORDER_NOT_FOUND;
    OrderNode* o = it->second;
    OrderBook* book = o->Level != nullptr ? Book(o->SymbolId) : nullptr;
    if (book == nullptr) return ErrorCode::ORDER_BOOK_NOT_FOUND;
    OrderNode node;
    static_cast<Order&>(node) = *o;
    orders_.erase(it);
    Unlink(o);
    node.Id = new_id;
    node.Price = new_price;
    node.Quantity = new_quantity;
    node.ExecutedQuantity = 0;
    node.LeavesQuantity = new_quantity;
    if (orders_.count(new_id) != 0) return ErrorCode::ORDER_DUPLICATE;
    Rest(*book, node);
    return ErrorCode::OK;
  }

 private:
  OrderBook* Book(uint32_t id) { return id < order_books_.size() ? order_books_[id] : nullptr; }

  void Rest(OrderBook& book, const OrderNode& node) {
    const bool buy = node.Side == OrderSide::BUY;
    OrderBook::Levels& side = buy ? book.bids_ : book.asks_;
    auto lv = side.begin();
    while (lv != side.end() && lv->Price < node.Price) ++lv;
    if (lv == side.end() || lv->Price != node.Price) {
      lv = side.emplace(lv);
      lv->Type = buy ? LevelType::BID : LevelType::ASK;
      lv->Price = node.Price;
    }
    lv->OrderList.push_back(node);
    OrderNode& o = lv->OrderList.back();
    o.Level = &*lv;
    o.Self = std::prev(lv->OrderList.end());
    lv->TotalVolume += o.LeavesQuantity;
    ++lv->Orders;
    orders_[o.Id] = &o;
  }

  // Take the order off its level and drop the level when it empties. The caller has
  // already erased it from orders_.
  void Unlink(OrderNode* o) {
    LevelNode* lv = o->Level;
    OrderBook* book = Book(o->SymbolId);
    lv->TotalVolume -= o->LeavesQuantity;
    --lv->Orders;
    const OrderSide side_of = o->Side;
    lv->OrderList.erase(o->Self);
    if (lv->Orders == 0) {
      OrderBook::Levels& side = side_of == OrderSide::BUY ? book->bids_ : book->asks_;
      for (auto it = side.begin(); it != side.end(); ++it)
        if (&*it == lv) {
          side.erase(it);
          break;
        }
    }
  }

  ErrorCode Take(uint64_t id, uint64_t quantity, bool executed) {
    if (id == 0) return ErrorCode::ORDER_ID_INVALID;
    if (quantity == 0) return ErrorCode::ORDER_QUANTITY_INVALID;
    const auto it = orders_.find(id);
    if (it == orders_.end()) return ErrorCode::ORDER_NOT_FOUND;
    OrderNode* o = it->second;
    if (o->Level == nullptr) return ErrorCode::ORDER_BOOK_NOT_FOUND;
    quantity = std::min(quantity, o->LeavesQuantity);
    if (executed) o->ExecutedQuantity += quantity;
    if (quantity == o->LeavesQuantity) {
      orders_.erase(it);
      Unlink(o);
      return ErrorCode::OK;
    }
    o->LeavesQuantity -= quantity;
    o->Level->TotalVolume -= quantity;
    return ErrorCode::OK;
  }

  Symbols symbols_;
  OrderBooks order_books_;
  Orders orders_;
  std::list<OrderNode> orphans_;
};

}  // namespace Matching
}  // namespace CppTrader
