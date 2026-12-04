// Pre-trade risk: a wrapper in front of an Engine that enforces per-account
// limits before a message reaches matching, and keeps per-account position and
// open-order state from the event stream. The matching core stays pure; replay
// without --risk is unchanged, so the determinism fixtures still hold.
//
// Limits (0 = unlimited): max_order_qty, max_notional per order (price * qty;
// market orders use the opposite touch, and are rejected if the book is empty
// on that side while a notional limit is set), max_position (absolute net
// position per account per symbol, counting resting orders in the worst case),
// max_open_orders per account.
#pragma once

#include <algorithm>
#include <cstdlib>
#include <unordered_map>
#include <vector>

#include "exchange/engine.h"

namespace exchange {

struct RiskLimits {
  Qty max_order_qty = 0;
  int64_t max_notional = 0;
  Qty max_position = 0;
  uint32_t max_open_orders = 0;
};

enum class RiskReject : uint8_t {
  OrderQty = 8,  // RejectReason values 8..11 extend the engine's enum
  Notional = 9,
  Position = 10,
  OpenOrders = 11,
};

template <class Eng>
class RiskEngine {
 public:
  RiskEngine(size_t num_symbols, RiskLimits limits, const BookConfig& cfg = BookConfig{})
      : engine_(num_symbols), limits_(limits), symbols_(num_symbols) {
    (void)cfg;
  }

  Eng& engine() { return engine_; }
  void set_limits(AccountId account, RiskLimits l) { per_account_[account] = l; }

  struct AccountState {
    std::vector<Qty> position;  // per symbol, signed (buys positive)
    std::vector<Qty> open_buy;  // resting buy qty per symbol
    std::vector<Qty> open_sell;
    uint32_t open_orders = 0;
  };

  const AccountState* account(AccountId a) const {
    auto it = accounts_.find(a);
    return it == accounts_.end() ? nullptr : &it->second;
  }

  // ---- state image (Raft snapshots): books, positions, live orders ----
  // Per-account limits are configuration, not state, and are not included.
  void save(StateWriter& w) {
    w.put<uint64_t>(symbols_);
    for (size_t s = 0; s < symbols_; ++s) save_book(engine_.book(static_cast<SymbolId>(s)), w);
    std::vector<AccountId> accts;
    for (const auto& kv : accounts_) accts.push_back(kv.first);
    std::sort(accts.begin(), accts.end());
    w.put<uint64_t>(accts.size());
    for (AccountId a : accts) {
      const AccountState& s = accounts_.at(a);
      w.put(a);
      for (size_t i = 0; i < symbols_; ++i) {
        w.put(s.position[i]);
        w.put(s.open_buy[i]);
        w.put(s.open_sell[i]);
      }
      w.put(s.open_orders);
    }
    std::vector<uint64_t> keys;
    for (const auto& kv : live_) keys.push_back(kv.first);
    std::sort(keys.begin(), keys.end());
    w.put<uint64_t>(keys.size());
    for (uint64_t k : keys) {
      const Live& o = live_.at(k);
      w.put(k);
      w.put(o.account);
      w.put(o.symbol);
      w.put(o.side);
      w.put(o.price);
      w.put(o.remaining);
    }
    keys.clear();
    for (const auto& kv : filled_) keys.push_back(kv.first);
    std::sort(keys.begin(), keys.end());
    w.put<uint64_t>(keys.size());
    for (uint64_t k : keys) {
      w.put(k);
      w.put(filled_.at(k));
    }
  }

  // Only on a freshly constructed engine with the same symbol count.
  bool load(StateReader& r) {
    if (r.get<uint64_t>() != symbols_ || !accounts_.empty() || !live_.empty()) return false;
    for (size_t s = 0; s < symbols_; ++s)
      if (!load_book(engine_.book(static_cast<SymbolId>(s)), r)) return false;
    for (uint64_t n = r.count(4 + 24 * symbols_ + 4); n > 0; --n) {
      AccountState& s = state(r.get<AccountId>());
      for (size_t i = 0; i < symbols_; ++i) {
        s.position[i] = r.get<Qty>();
        s.open_buy[i] = r.get<Qty>();
        s.open_sell[i] = r.get<Qty>();
      }
      s.open_orders = r.get<uint32_t>();
    }
    for (uint64_t n = r.count(8 + 4 + 4 + 1 + 8 + 8); n > 0; --n) {
      uint64_t k = r.get<uint64_t>();
      Live o{};
      o.account = r.get<AccountId>();
      o.symbol = r.get<SymbolId>();
      o.side = r.get<Side>();
      o.price = r.get<Price>();
      o.remaining = r.get<Qty>();
      live_[k] = o;
    }
    for (uint64_t n = r.count(16); n > 0; --n) {
      uint64_t k = r.get<uint64_t>();
      filled_[k] = r.get<Qty>();
    }
    return r.ok();
  }

  void apply(const Message& m, EventSink& out) {
    if (m.kind == MsgKind::New) {
      if (!check_new(m, out)) return;
    } else if (m.kind == MsgKind::Replace) {
      if (!check_replace(m, out)) return;
    }
    size_t before = out.events.size();
    engine_.apply(m, out);
    for (size_t i = before; i < out.events.size(); ++i) track(m, out.events[i]);
  }

 private:
  struct Live {
    AccountId account;
    SymbolId symbol;
    Side side;
    Price price;
    Qty remaining;
  };

  const RiskLimits& limits_for(AccountId a) const {
    auto it = per_account_.find(a);
    return it == per_account_.end() ? limits_ : it->second;
  }

  AccountState& state(AccountId a) {
    auto& s = accounts_[a];
    if (s.position.empty()) {
      s.position.assign(symbols_, 0);
      s.open_buy.assign(symbols_, 0);
      s.open_sell.assign(symbols_, 0);
    }
    return s;
  }

  bool reject(const Message& m, RiskReject r, EventSink& out) {
    out.rejected(m.symbol, m.order_id, static_cast<RejectReason>(r));
    return false;
  }

  Price reference_price(const Message& m) const {
    if (m.price != 0) return m.price;
    if (m.symbol >= symbols_) return 0;
    auto& book = const_cast<Eng&>(engine_).book(m.symbol);
    if (m.side == Side::Buy) return book.has_ask() ? book.best_ask() : 0;
    return book.has_bid() ? book.best_bid() : 0;
  }

  bool check_common(const Message& m, Side side, Price price, Qty qty, AccountId acct,
                    Qty freed_same_side, EventSink& out) {
    const RiskLimits& l = limits_for(acct);
    if (l.max_order_qty && qty > l.max_order_qty) return reject(m, RiskReject::OrderQty, out);
    if (l.max_notional) {
      if (price <= 0) return reject(m, RiskReject::Notional, out);
      if (qty > l.max_notional / price) return reject(m, RiskReject::Notional, out);
    }
    if (l.max_position && m.symbol < symbols_) {
      AccountState& s = state(acct);
      Qty pos = s.position[m.symbol];
      // Worst case: every resting order on this side fills, plus this one.
      Qty worst = side == Side::Buy ? pos + s.open_buy[m.symbol] - freed_same_side + qty
                                    : pos - s.open_sell[m.symbol] + freed_same_side - qty;
      if (std::llabs(worst) > l.max_position) return reject(m, RiskReject::Position, out);
    }
    return true;
  }

  bool check_new(const Message& m, EventSink& out) {
    const RiskLimits& l = limits_for(m.account);
    if (l.max_open_orders && state(m.account).open_orders >= l.max_open_orders)
      return reject(m, RiskReject::OpenOrders, out);
    return check_common(m, m.side, reference_price(m), m.qty, m.account, 0, out);
  }

  bool check_replace(const Message& m, EventSink& out) {
    auto it = live_.find(key(m.symbol, m.orig_order_id));
    if (it == live_.end()) return true;  // let the engine reject UnknownOrder
    const Live& o = it->second;
    Qty filled_so_far = 0;
    auto fit = filled_.find(key(m.symbol, m.orig_order_id));
    if (fit != filled_.end()) filled_so_far = fit->second;
    Qty new_remaining = m.qty - filled_so_far;
    if (new_remaining <= 0) return true;  // engine rejects BadReplaceQty
    return check_common(m, o.side, m.price, new_remaining, o.account, o.remaining, out);
  }

  static uint64_t key(SymbolId s, OrderId id) { return (static_cast<uint64_t>(s) << 48) ^ id; }

  void add_live(AccountId acct, SymbolId sym, Side side, Price price, OrderId id, Qty rem) {
    live_[key(sym, id)] = Live{acct, sym, side, price, rem};
    AccountState& s = state(acct);
    (side == Side::Buy ? s.open_buy : s.open_sell)[sym] += rem;
    ++s.open_orders;
  }

  void remove_live(SymbolId sym, OrderId id) {
    auto it = live_.find(key(sym, id));
    if (it == live_.end()) return;
    Live& o = it->second;
    AccountState& s = state(o.account);
    (o.side == Side::Buy ? s.open_buy : s.open_sell)[sym] -= o.remaining;
    --s.open_orders;
    live_.erase(it);
    filled_.erase(key(sym, id));
  }

  void fill(SymbolId sym, OrderId id, AccountId acct_hint, Side side_hint, Qty qty) {
    auto it = live_.find(key(sym, id));
    if (it != live_.end()) {
      Live& o = it->second;
      AccountState& s = state(o.account);
      s.position[sym] += o.side == Side::Buy ? qty : -qty;
      (o.side == Side::Buy ? s.open_buy : s.open_sell)[sym] -= qty;
      o.remaining -= qty;
      filled_[key(sym, id)] += qty;
      if (o.remaining == 0) {
        --s.open_orders;
        live_.erase(it);
        filled_.erase(key(sym, id));
      }
    } else {
      // Taker that is not (yet) resting: account from the inbound message.
      AccountState& s = state(acct_hint);
      s.position[sym] += side_hint == Side::Buy ? qty : -qty;
    }
  }

  // Updates account state from the events the engine produced for message m.
  void track(const Message& m, const Event& e) {
    switch (e.type) {
      case EventType::Accepted:
        // Resting is decided after matching; we register the taker as live with
        // its full qty and let Trade/Cancelled events bring it down.
        add_live(m.account, m.symbol, m.side, m.price, m.order_id, m.qty);
        taker_filled_ = 0;
        break;
      case EventType::Trade: {
        // e.id1 = maker (resting), e.id2 = taker (the inbound order).
        fill(e.symbol, e.id1, 0, Side::Buy, e.qty);
        fill(e.symbol, e.id2, m.account, m.side, e.qty);
        break;
      }
      case EventType::Cancelled:
        remove_live(e.symbol, e.id1);
        break;
      case EventType::Replaced: {
        auto it = live_.find(key(e.symbol, e.id1));
        if (it == live_.end()) break;
        Live o = it->second;
        Qty filled_so_far = 0;
        auto fit = filled_.find(key(e.symbol, e.id1));
        if (fit != filled_.end()) filled_so_far = fit->second;
        remove_live(e.symbol, e.id1);
        add_live(o.account, e.symbol, o.side, e.price, e.id2, e.qty - filled_so_far);
        filled_[key(e.symbol, e.id2)] = filled_so_far;
        break;
      }
      case EventType::Rejected:
        break;
    }
  }

  Eng engine_;
  RiskLimits limits_;
  size_t symbols_;
  std::unordered_map<AccountId, RiskLimits> per_account_;
  std::unordered_map<AccountId, AccountState> accounts_;
  std::unordered_map<uint64_t, Live> live_;
  std::unordered_map<uint64_t, Qty> filled_;
  Qty taker_filled_ = 0;
};

}  // namespace exchange
