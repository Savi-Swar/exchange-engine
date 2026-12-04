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
#include <memory>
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
  RiskEngine(const RiskEngine&) = delete;  // account pointers are into owned_
  RiskEngine& operator=(const RiskEngine&) = delete;

  Eng& engine() { return engine_; }
  void set_limits(AccountId account, RiskLimits l) { per_account_[account] = l; }

  struct AccountState {
    std::vector<Qty> position;  // per symbol, signed (buys positive)
    std::vector<Qty> open_buy;  // resting buy qty per symbol
    std::vector<Qty> open_sell;
    uint32_t open_orders = 0;
  };

  const AccountState* account(AccountId a) const {
    if (a < dense_.size()) return dense_[a];
    auto it = sparse_.find(a);
    return it == sparse_.end() ? nullptr : it->second;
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
    owners_.clear();
    out.owners = &owners_;
    engine_.apply(m, out);
    out.owners = nullptr;
    for (size_t i = before; i < out.events.size(); ++i) track(out.events[i], owners_[i - before]);
  }

 private:
  // Per-account totals only. Everything per order (account, side, remaining,
  // filled) is the book's: read with book().find() before a replace, and
  // reported per event through EventSink::owners after one. Keeping a second
  // per-order index here cost 3x throughput on a book with 300k resting orders
  // (two random-access hash tables no longer fit in cache together).
  const RiskLimits& limits_for(AccountId a) const {
    if (per_account_.empty()) return limits_;
    auto it = per_account_.find(a);
    return it == per_account_.end() ? limits_ : it->second;
  }

  // Account ids are small and dense in practice (SDK 1..65279, gateways from
  // 0xFF00, FIX CompIDs numbered from 1), so state() is a direct-indexed
  // pointer table up to kDenseAccounts and a hash map only above it. Every
  // event touches one or two accounts; at ~36 ns per message for the bare
  // engine, a hash lookup per event was a fifth of the budget.
  static constexpr AccountId kDenseAccounts = 1u << 17;

  AccountState& state(AccountId a) {
    if (a < dense_.size() && dense_[a] != nullptr) return *dense_[a];
    return create(a);
  }

  AccountState& create(AccountId a) {
    if (a >= kDenseAccounts) {
      auto it = sparse_.find(a);
      if (it != sparse_.end()) return *it->second;
    }
    auto& n = owned_.emplace_back(std::make_unique<AccountState>());
    n->position.assign(symbols_, 0);
    n->open_buy.assign(symbols_, 0);
    n->open_sell.assign(symbols_, 0);
    if (a < kDenseAccounts) {
      if (a >= dense_.size()) dense_.resize(std::max<size_t>(size_t{a} + 1, dense_.size() * 2), nullptr);
      dense_[a] = n.get();
    } else {
      sparse_[a] = n.get();
    }
    return *n;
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
    if (m.symbol >= symbols_) return true;  // the engine rejects it
    const Order* o = engine_.book(m.symbol).find(m.orig_order_id);
    if (o == nullptr) return true;  // let the engine reject UnknownOrder
    Qty new_remaining = m.qty - o->filled;
    if (new_remaining <= 0) return true;  // engine rejects BadReplaceQty
    return check_common(m, o->side, m.price, new_remaining, o->account, o->remaining, out);
  }

  static std::vector<Qty>& open_side(AccountState& s, Side side) {
    return side == Side::Buy ? s.open_buy : s.open_sell;
  }

  // The order the current message is driving through the book: the new order,
  // or the re-entered order of a replace that lost priority.
  struct Taker {
    AccountId account = 0;
    Side side = Side::Buy;
    Qty remaining = 0;
  };

  void track(const Event& e, const Owner& w) {
    const SymbolId sym = e.symbol;
    if (sym >= symbols_) return;
    switch (e.type) {
      case EventType::Accepted: {
        // Resting is decided after matching: count the full qty as open and
        // let Trade/Cancelled events bring it down.
        AccountState& s = state(w.account);
        open_side(s, w.side)[sym] += w.remaining;
        ++s.open_orders;
        taker_ = Taker{w.account, w.side, w.remaining};
        break;
      }
      case EventType::Trade: {
        const Qty q = e.qty;
        AccountState& mk = state(w.account);
        mk.position[sym] += w.side == Side::Buy ? q : -q;
        open_side(mk, w.side)[sym] -= q;
        if (w.remaining == 0) --mk.open_orders;
        AccountState& tk = state(taker_.account);
        tk.position[sym] += taker_.side == Side::Buy ? q : -q;
        open_side(tk, taker_.side)[sym] -= q;
        taker_.remaining -= q;
        if (taker_.remaining == 0) --tk.open_orders;
        break;
      }
      case EventType::Cancelled: {
        AccountState& s = state(w.account);
        open_side(s, w.side)[sym] -= e.qty;
        --s.open_orders;
        break;
      }
      case EventType::Replaced: {
        // Still one order; its open qty becomes the new qty minus what had filled.
        AccountState& s = state(w.account);
        const Qty now = e.qty - w.filled;
        open_side(s, w.side)[sym] += now - w.remaining;
        taker_ = Taker{w.account, w.side, now};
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
  std::vector<std::unique_ptr<AccountState>> owned_;  // creation order; stable addresses
  std::vector<AccountState*> dense_;                     // account id -> state, below kDenseAccounts
  std::unordered_map<AccountId, AccountState*> sparse_;  // the rest
  std::vector<Owner> owners_;  // per event of the current apply()
  Taker taker_;
};

}  // namespace exchange
