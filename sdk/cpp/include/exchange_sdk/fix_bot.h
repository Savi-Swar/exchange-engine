// The FIX competition trader without the network: a port of
// sdk/python/exchange_sdk/botproc.py FixTrader's decisions (tick) and its
// ExecutionReport bookkeeping (handle), which is what compete-week reconciles
// against the shard logs (accepted and fills must equal the log's exactly).
//
// The host (examples/bot_host.cpp) owns the FixClient and the market data; it
// calls tick() once per period with a book lookup, sends what tick() returns,
// and passes every inbound message to handle(). Tested in tests/fix_bot_test.cpp.
// Change a rule here and in botproc.py together.
#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "exchange_sdk/bot_core.h"
#include "fix/fix_message.h"

namespace exchange_sdk::bots {

// One FIX request the trader wants sent.
struct FixOrder {
  enum Kind { New, Cancel } kind = New;
  std::string cl, orig, symbol;  // orig: the order a Cancel cancels
  char side = '1';               // FIX 54: '1' buy, '2' sell
  int64_t qty = 0, price = 0;
  char tif = '1';  // FIX 59: '1' GTC, '3' IOC
};

class FixTrader {
 public:
  struct Counters {
    int64_t sent = 0, fills = 0, volume = 0, rejects = 0, accepted = 0, inflight_skips = 0, throttled = 0;
  };

  static constexpr size_t kMaxOpen = 10;
  // Orders and cancels sent and not yet answered. A real client caps this; without a
  // cap a bot pipelined ~30k orders into a gateway that had fallen behind.
  static constexpr size_t kMaxInflight = 8;

  FixTrader(AccountId account, uint32_t symbols, uint64_t seed, std::string prefix)
      : account_(account), symbols_(symbols), rng_(seed), prefix_(std::move(prefix)) {}

  // One decision: nothing (too much in flight), one new order, or a new order and
  // a cancel of the oldest resting one. `book(sym)` returns that symbol's L2Book.
  template <typename BookFn>
  std::vector<FixOrder> tick(BookFn&& book) {
    std::vector<FixOrder> out;
    if (inflight_.size() >= kMaxInflight) {
      ++c_.inflight_skips;
      return out;
    }
    const auto sym = static_cast<SymbolId>(rng_.randrange(symbols_));
    const L2Book b = book(sym);
    const Price bid = b.best_bid().value_or(0), ask = b.best_ask().value_or(0);
    const Price last = b.last_trade_px.value_or(0);
    const char side = rng_.randint(0, 1) == 0 ? '1' : '2';
    const int64_t qty = rng_.randint(1, 5);
    const std::string s = "SYM" + std::to_string(sym);
    FixOrder o;
    o.symbol = s;
    o.side = side;
    o.qty = qty;
    o.cl = next_id();
    if (rng_.random() < 0.6 && bid && ask) {  // marketable IOC at the touch
      o.price = side == '1' ? ask : bid;
      o.tif = '3';
    } else {  // resting limit near the mid
      const Price ref = bid && ask ? (bid + ask) / 2 : (last ? last : 10'000);
      const int64_t off = rng_.randint(1, 4);
      o.price = side == '1' ? ref - off : ref + off;
      o.tif = '1';
      open_.push_back({o.cl, s, side});
    }
    inflight_.insert(o.cl);
    ++c_.sent;
    out.push_back(o);
    if (open_.size() > kMaxOpen) {
      const Open old = open_.front();
      open_.erase(open_.begin());
      FixOrder x;
      x.kind = FixOrder::Cancel;
      x.cl = next_id();
      x.orig = old.cl;
      x.symbol = old.symbol;
      x.side = old.side;
      inflight_.insert(x.cl);
      ++c_.sent;
      out.push_back(x);
    }
    return out;
  }

  // End of the day: a cancel for every order still resting (they stay listed as
  // open until a report closes them, as in Python).
  std::vector<FixOrder> cancel_all() {
    std::vector<FixOrder> out;
    for (const auto& o : open_) {
      FixOrder x;
      x.kind = FixOrder::Cancel;
      x.cl = next_id();
      x.orig = o.cl;
      x.symbol = o.symbol;
      x.side = o.side;
      ++c_.sent;
      out.push_back(x);
    }
    return out;
  }

  void handle(const exchange::fix::Message& m) {
    namespace tag = exchange::fix::tag;
    const std::string_view type = m.type();
    if (type == "9") {  // cancel reject answers the cancel's ClOrdID
      inflight_.erase(std::string(m.get_or(tag::ClOrdID)));
      return;
    }
    if (type == "j") {  // throttled: the message never reached a shard
      const std::string cl(m.get_or(379));  // BusinessRejectRefID
      inflight_.erase(cl);
      drop_open(cl);
      ++c_.throttled;
      return;
    }
    if (type != "8") return;
    const std::string cl(m.get_or(tag::ClOrdID));
    inflight_.erase(cl);
    const std::string_view et = m.get_or(tag::ExecType);
    if (et == "F") {
      const int64_t qty = m.get_int(tag::LastQty).value_or(0);
      std::string_view s = m.get_or(tag::Symbol, "SYM0");
      if (s.substr(0, 3) == "SYM") s.remove_prefix(3);
      const auto sym = static_cast<SymbolId>(std::stoul(std::string(s)));
      position_[sym] += (m.get_or(tag::Side) == "1" ? 1 : -1) * qty;
      ++c_.fills;
      c_.volume += qty;
    } else if (et == "0") {
      ++c_.accepted;
    } else if (et == "8") {
      ++c_.rejects;
    }
    const std::string_view st = m.get_or(tag::OrdStatus);
    if (st == "2" || st == "4" || st == "8" || st == "C") {
      drop_open(cl);
      // A cancel's report names the cancel in 11 and the order it closed in 41.
      if (const std::string* orig = m.get(tag::OrigClOrdID)) drop_open(*orig);
    }
  }

  const Counters& counters() const { return c_; }
  const std::map<SymbolId, int64_t>& positions() const { return position_; }
  size_t open_count() const { return open_.size(); }
  size_t inflight_count() const { return inflight_.size(); }
  bool is_open(const std::string& cl) const {
    for (const auto& o : open_)
      if (o.cl == cl) return true;
    return false;
  }
  AccountId account() const { return account_; }

  // botproc's FixTrader result row.
  std::string row_json() const {
    std::string pos = "{";
    for (const auto& [sym, p] : position_)
      pos += (pos.size() > 1 ? ",\"" : "\"") + std::to_string(sym) + "\":" + std::to_string(p);
    pos += "}";
    return "{\"account\":" + std::to_string(account_) + ",\"name\":\"fix\",\"fills\":" + std::to_string(c_.fills) +
           ",\"volume\":" + std::to_string(c_.volume) + ",\"sent\":" + std::to_string(c_.sent) +
           ",\"rejects\":" + std::to_string(c_.rejects) + ",\"accepted\":" + std::to_string(c_.accepted) +
           ",\"position\":" + pos + ",\"open_orders\":" + std::to_string(open_.size()) +
           ",\"inflight_skips\":" + std::to_string(c_.inflight_skips) +
           ",\"throttled\":" + std::to_string(c_.throttled) + "}";
  }

 private:
  struct Open {
    std::string cl, symbol;
    char side;
  };
  std::string next_id() { return prefix_ + std::to_string(++n_); }
  void drop_open(const std::string& cl) {
    for (auto it = open_.begin(); it != open_.end(); ++it)
      if (it->cl == cl) {
        open_.erase(it);
        return;
      }
  }

  AccountId account_;
  uint32_t symbols_;
  Rng rng_;
  std::string prefix_;
  uint64_t n_ = 0;
  std::vector<Open> open_;  // insertion order: the oldest is cancelled first
  std::set<std::string> inflight_;
  std::map<SymbolId, int64_t> position_;
  Counters c_;
};

}  // namespace exchange_sdk::bots
