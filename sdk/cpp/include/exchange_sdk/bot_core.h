// The parts of a competition bot that need no network: the L2 book rebuilt
// from market data, the per-account order and fill bookkeeping, the five
// strategies a bot host runs, and the parser for md_ws_gateway's JSON frames.
//
// Each piece is a port of the Python SDK (sdk/python/exchange_sdk: book.py,
// bots.py Account and strategies, strategies.py, wsfeed.py) so a compiled bot
// host (examples/bot_host.cpp) plays the same participant the Python host
// does and reports the same numbers, at a fraction of the CPU. Random draws
// come from std::mt19937_64 rather than Python's Mersenne Twister wrapper, so
// a bot makes the same kind of decisions, not the same sequence of them.
//
// Thread model, as in the Python BotRunner: a bot's own thread calls its
// strategy and Context; the drop-copy thread calls Account::apply. Account
// locks internally, and its accessors return copies.
#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "exchange/types.h"

namespace exchange_sdk::bots {

using exchange::AccountId;
using exchange::Event;
using exchange::EventType;
using exchange::OrderId;
using exchange::Price;
using exchange::Qty;
using exchange::RejectReason;
using exchange::SeqNo;
using exchange::Side;
using exchange::SymbolId;
using exchange::TimeInForce;

// Market data update types (exchange.proto MarketDataUpdate.type).
enum MdType : uint32_t { kMdLevel = 0, kMdTrade = 1, kMdSnapshot = 2, kMdHeartbeat = 3 };

// The account an SDK order id belongs to: ids are (account << 48) | n.
constexpr AccountId account_of(OrderId id) { return static_cast<AccountId>(id >> 48); }

// -- L2 book (book.py) -------------------------------------------------------
struct L2Book {
  SymbolId symbol = 0;
  std::map<Price, Qty> bids, asks;  // price -> total qty
  std::optional<Price> last_trade_px;
  uint64_t last_seq = 0;
  uint64_t updates = 0;

  void apply(uint32_t mtype, uint32_t side, Price price, Qty qty, uint64_t seq) {
    if (mtype == kMdLevel || mtype == kMdSnapshot) {
      auto& levels = side == 0 ? bids : asks;
      if (qty <= 0)
        levels.erase(price);
      else
        levels[price] = qty;
    } else if (mtype == kMdTrade) {
      last_trade_px = price;
    }
    if (seq) last_seq = std::max(last_seq, seq);
    ++updates;
  }
  std::optional<Price> best_bid() const {
    return bids.empty() ? std::nullopt : std::optional<Price>(bids.rbegin()->first);
  }
  std::optional<Price> best_ask() const {
    return asks.empty() ? std::nullopt : std::optional<Price>(asks.begin()->first);
  }
  std::optional<double> mid() const {
    auto b = best_bid(), a = best_ask();
    if (!b || !a) return std::nullopt;
    return static_cast<double>(*a + *b) / 2.0;
  }
  static Qty at(const std::map<Price, Qty>& m, Price p) {
    auto it = m.find(p);
    return it == m.end() ? 0 : it->second;
  }
};

// -- account bookkeeping (bots.py Account) -----------------------------------
struct OpenOrder {
  OrderId order_id = 0;
  SymbolId symbol = 0;
  Side side = Side::Buy;
  Price price = 0;
  Qty qty = 0;
  Qty filled = 0;
  Qty remaining() const { return qty - filled; }
};

// Position and PnL from events, both aggressive and resting fills. Two threads
// feed apply (Submit responses and the drop copy) and the response path can run
// ahead: a Replaced or Cancelled can be applied before the drop copy delivers a
// fill that hit the old order earlier. So fills count for any order this
// account ever had, open or not, and a late fill on a replaced order is carried
// to the order that replaced it. Events are deduplicated on (symbol, seq):
// sequence numbers are per shard and a symbol lives on one shard.
class Account {
 public:
  explicit Account(AccountId account) : account_(account) {}

  AccountId account() const { return account_; }

  // Applies one event; false if it was a duplicate (seen via both paths).
  bool apply(const Event& e) {
    std::lock_guard<std::mutex> lk(mu_);
    if (!seen_.insert({e.symbol, e.seq}).second) return false;
    pending_.erase(e.id1);
    if (e.type == EventType::Trade) pending_.erase(e.id2);
    switch (e.type) {
      case EventType::Accepted:
        ++accepted_;
        break;
      case EventType::Rejected:
        ++rejects_;
        // A reject names the message's order_id: a New's id, a cancel's target
        // (UnknownOrder: not resting, so closing it is right) or a replace's
        // NEW id. A DuplicateOrder for an id held open rejects a retry, not
        // the order: the first attempt placed it and it is still resting.
        if (!(e.aux == static_cast<uint8_t>(RejectReason::DuplicateOrder) && open_.count(e.id1)))
          close(e.id1);
        break;
      case EventType::Trade:
        for (OrderId oid : {e.id1, e.id2}) {
          auto it = open_.find(oid);
          std::pair<SymbolId, Side> info;
          if (it != open_.end()) {
            info = {it->second.symbol, it->second.side};
          } else {
            auto c = closed_.find(oid);
            if (c == closed_.end()) continue;
            info = c->second;
          }
          const int64_t sign = info.second == Side::Buy ? 1 : -1;
          position_[info.first] += sign * e.qty;
          cash_[info.first] -= sign * e.qty * e.price;
          ++fills_;
          volume_ += e.qty;
          OrderId live = oid;
          while (it == open_.end()) {  // a late fill on a replaced order
            auto s = successor_.find(live);
            if (s == successor_.end()) break;
            live = s->second;
            it = open_.find(live);
          }
          if (it != open_.end()) {
            it->second.filled += e.qty;
            if (it->second.remaining() <= 0) close(live);
          }
        }
        break;
      case EventType::Cancelled:
        close(e.id1);
        break;
      case EventType::Replaced: {
        auto it = open_.find(e.id1);
        if (it != open_.end()) {
          OpenOrder o = it->second;
          close(e.id1);
          successor_[e.id1] = e.id2;
          open_[e.id2] = OpenOrder{e.id2, o.symbol, o.side, e.price, e.qty, o.filled};
        }
        break;
      }
      default:
        break;
    }
    return true;
  }

  void add_open(const OpenOrder& o) {
    std::lock_guard<std::mutex> lk(mu_);
    open_[o.order_id] = o;
  }
  // A later part of the same competition day (compete-week --parts): the orders this
  // account left resting and its position and cash, as the shard logs say. Fills on
  // these orders then count as on any order this process placed.
  void adopt(const std::vector<OpenOrder>& open, const std::map<SymbolId, int64_t>& position,
             const std::map<SymbolId, int64_t>& cash) {
    std::lock_guard<std::mutex> lk(mu_);
    for (const auto& o : open) open_[o.order_id] = o;
    for (const auto& [s, p] : position) position_[s] = p;
    for (const auto& [s, c] : cash) cash_[s] = c;
  }
  // A New that never reached the venue: forget it.
  void drop_open(OrderId oid) {
    std::lock_guard<std::mutex> lk(mu_);
    open_.erase(oid);
  }
  void count_sent() {
    std::lock_guard<std::mutex> lk(mu_);
    ++sent_;
  }
  // A New whose Submit failed with the outcome unknown stays open; the drop
  // copy's Accepted or Rejected settles it, expire_pending closes it if not.
  void mark_pending(OrderId oid, double now) {
    std::lock_guard<std::mutex> lk(mu_);
    if (open_.count(oid)) pending_[oid] = now;
  }
  bool is_pending(OrderId oid) const {
    std::lock_guard<std::mutex> lk(mu_);
    return pending_.count(oid) != 0;
  }
  size_t pending_count() const {
    std::lock_guard<std::mutex> lk(mu_);
    return pending_.size();
  }
  // Closes pending orders no event settled within `after` seconds: the shard
  // never saw them. A fill that arrives later still counts (a closed order
  // keeps its symbol and side). Returns how many expired.
  size_t expire_pending(double now, double after) {
    std::lock_guard<std::mutex> lk(mu_);
    size_t n = 0;
    for (auto it = pending_.begin(); it != pending_.end();) {
      if (now - it->second > after) {
        close(it->first);
        it = pending_.erase(it);
        ++n;
      } else {
        ++it;
      }
    }
    unresolved_ += n;
    return n;
  }

  std::optional<OpenOrder> find_open(OrderId oid) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = open_.find(oid);
    return it == open_.end() ? std::nullopt : std::optional<OpenOrder>(it->second);
  }
  // In id order, which is the order they were placed: ids only increase.
  std::vector<OpenOrder> open_orders() const {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<OpenOrder> out;
    out.reserve(open_.size());
    for (const auto& [id, o] : open_) out.push_back(o);
    return out;
  }
  size_t open_count() const {
    std::lock_guard<std::mutex> lk(mu_);
    return open_.size();
  }
  int64_t position(SymbolId s) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = position_.find(s);
    return it == position_.end() ? 0 : it->second;
  }
  std::map<SymbolId, int64_t> positions() const {
    std::lock_guard<std::mutex> lk(mu_);
    return position_;
  }

  // Cash plus position marked at marks[symbol]; symbols without a mark count 0.
  double pnl(const std::map<SymbolId, double>& marks) const {
    std::lock_guard<std::mutex> lk(mu_);
    auto mark = [&](SymbolId s) {
      auto it = marks.find(s);
      return it == marks.end() ? 0.0 : it->second;
    };
    double total = 0;
    for (const auto& [s, c] : cash_) {
      auto p = position_.find(s);
      total += static_cast<double>(c) + static_cast<double>(p == position_.end() ? 0 : p->second) * mark(s);
    }
    for (const auto& [s, p] : position_)
      if (!cash_.count(s)) total += static_cast<double>(p) * mark(s);
    return total;
  }

  struct Counters {
    uint64_t fills, volume, sent, rejects, accepted, unresolved;
  };
  Counters counters() const {
    std::lock_guard<std::mutex> lk(mu_);
    return {fills_, static_cast<uint64_t>(volume_), sent_, rejects_, accepted_, unresolved_};
  }

 private:
  void close(OrderId oid) {
    auto it = open_.find(oid);
    if (it != open_.end()) {
      closed_[oid] = {it->second.symbol, it->second.side};
      open_.erase(it);
    }
  }

  AccountId account_;
  mutable std::mutex mu_;
  std::map<SymbolId, int64_t> position_;  // symbol -> signed lots
  std::map<SymbolId, int64_t> cash_;      // symbol -> ticks * lots
  std::map<OrderId, OpenOrder> open_;
  std::set<std::pair<SymbolId, SeqNo>> seen_;
  std::unordered_map<OrderId, std::pair<SymbolId, Side>> closed_;
  std::unordered_map<OrderId, OrderId> successor_;  // replaced -> new id
  std::map<OrderId, double> pending_;               // order id -> when marked
  uint64_t fills_ = 0, sent_ = 0, rejects_ = 0, accepted_ = 0, unresolved_ = 0;
  int64_t volume_ = 0;
};

// -- what a strategy sees and can do (bots.py Context) ---------------------------
class Ctx {
 public:
  virtual ~Ctx() = default;
  virtual L2Book book(SymbolId s) = 0;  // a copy
  virtual int64_t position(SymbolId s) = 0;
  virtual std::vector<OpenOrder> open_orders() = 0;  // oldest first
  // Both return the events the venue answered with (empty if nothing was sent
  // or the outcome is unknown).
  virtual std::vector<Event> send(SymbolId s, Side side, Qty qty, Price price, TimeInForce tif) = 0;
  virtual std::vector<Event> cancel(OrderId id) = 0;

  std::vector<Event> buy(SymbolId s, Qty q, Price p, TimeInForce t = TimeInForce::GTC) {
    return send(s, Side::Buy, q, p, t);
  }
  std::vector<Event> sell(SymbolId s, Qty q, Price p, TimeInForce t = TimeInForce::GTC) {
    return send(s, Side::Sell, q, p, t);
  }
  void cancel_all() {
    for (const auto& o : open_orders()) cancel(o.order_id);
  }
};

// One order message as the bot hands it to its transport.
struct OrderMsg {
  enum Kind { New, Cancel } kind = New;
  SymbolId symbol = 0;
  Side side = Side::Buy;
  TimeInForce tif = TimeInForce::GTC;
  OrderId order_id = 0;
  AccountId account = 0;
  Price price = 0;
  Qty qty = 0;
};

// A transport throws this when the message may have reached the venue (a
// deadline, an UNAVAILABLE that used up the retry budget): the order stays open
// and pending. Any other exception means it never left: the order is dropped.
struct OutcomeUnknown : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// The order side of bots.py Context: rate limit, id allocation, pending orders
// whose Submit outcome is unknown, and no cancel for a pending order. A host
// supplies the book and the transport (bot_host.cpp: gRPC; tests: fakes).
class OrderCtx : public Ctx {
 public:
  static constexpr double kPendingExpiryS = 6.0;  // 3 x the 2 s Submit budget, as in Python

  OrderCtx(AccountId account, uint64_t id_base, int rate_limit)
      : state(account), id_next_(id_base), rate_limit_(rate_limit) {}

  int64_t position(SymbolId s) override { return state.position(s); }
  std::vector<OpenOrder> open_orders() override { return state.open_orders(); }

  std::vector<Event> send(SymbolId s, Side side, Qty qty, Price price, TimeInForce tif) override {
    if (!allow()) return {};
    state.count_sent();
    const OrderId oid = (static_cast<OrderId>(state.account()) << 48) | ++id_next_;
    state.add_open(OpenOrder{oid, s, side, price, qty, 0});
    std::vector<Event> evs;
    try {
      evs = submit(OrderMsg{OrderMsg::New, s, side, tif, oid, state.account(), price, qty});
    } catch (const OutcomeUnknown& ex) {
      // A deadline may have been applied: keep it; the drop copy settles it,
      // expire_pending closes it if nothing does.
      state.mark_pending(oid, now);
      log(std::string("send outcome unknown (") + ex.what() + "): pending " + std::to_string(oid));
      return {};
    } catch (const std::exception& ex) {  // never reached the venue
      state.drop_open(oid);
      log(std::string("send failed: ") + ex.what());
      return {};
    }
    for (const auto& e : evs) state.apply(e);
    return evs;
  }

  std::vector<Event> cancel(OrderId id) override {
    auto o = state.find_open(id);
    // Not for a pending order: a cancel that beat the late New to the shard
    // would come back UnknownOrder and close an order the shard then accepts.
    if (!o || state.is_pending(id) || !allow()) return {};
    state.count_sent();
    std::vector<Event> evs;
    try {
      evs = submit(OrderMsg{OrderMsg::Cancel, o->symbol, o->side, TimeInForce::GTC, id, state.account(), 0, 0});
    } catch (const std::exception& ex) {
      log(std::string("cancel failed: ") + ex.what());
      return {};
    }
    for (const auto& e : evs) state.apply(e);
    return evs;
  }

  void log(std::string s) {
    std::lock_guard<std::mutex> lk(log_mu_);
    logs_.push_back(std::move(s));
    if (logs_.size() > 5) logs_.pop_front();
  }
  // A deque, not a vector: see CLAUDE.md (vector<string> vs gtest under ASan).
  std::deque<std::string> last_logs() {
    std::lock_guard<std::mutex> lk(log_mu_);
    return logs_;
  }

  Account state;
  double now = 0;  // the bot loop sets it each tick (seconds, monotonic)

 protected:
  // Sends one message; returns the venue's events or throws (see OutcomeUnknown).
  virtual std::vector<Event> submit(const OrderMsg& m) = 0;
  // Monotonic seconds for the rate window.
  virtual double clock() {
    return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
  }

 private:
  bool allow() {
    if (!rate_limit_) return true;
    const double t = clock();
    while (!window_.empty() && t - window_.front() >= 1.0) window_.pop_front();
    if (window_.size() >= static_cast<size_t>(rate_limit_)) return false;
    window_.push_back(t);
    return true;
  }

  uint64_t id_next_;
  int rate_limit_;
  std::deque<double> window_;
  std::mutex log_mu_;
  std::deque<std::string> logs_;
};

// Python's random.Random calls used by the strategies, over mt19937_64.
class Rng {
 public:
  explicit Rng(uint64_t seed) : g_(seed) {}
  double random() { return std::uniform_real_distribution<double>(0.0, 1.0)(g_); }
  int64_t randint(int64_t a, int64_t b) { return std::uniform_int_distribution<int64_t>(a, b)(g_); }
  int64_t randrange(int64_t n) { return randint(0, n - 1); }

 private:
  std::mt19937_64 g_;
};

// -- strategies (bots.py, strategies.py) -------------------------------------------
class Bot {
 public:
  Bot(std::string kind, AccountId acct, uint64_t seed) : name(std::move(kind)), account(acct), rng(seed) {}
  virtual ~Bot() = default;
  virtual void on_tick(Ctx& ctx) = 0;
  virtual void on_stop(Ctx& ctx) { ctx.cancel_all(); }

  std::string name;
  AccountId account;
  int tick_ms = 100;
  Rng rng;
};

// Python int() of a positive float: truncation.
inline Price trunc_px(double x) { return static_cast<Price>(x); }

// Quotes `levels` on each side around the mid (or `anchor` on an empty book),
// skewing by inventory. Re-quotes only when the mid moved or quotes are missing.
class MarketMaker : public Bot {
 public:
  MarketMaker(AccountId a, std::vector<SymbolId> symbols, uint64_t seed, Price half_spread, Qty size = 5,
              int levels = 2, Price anchor = 10'000, int64_t max_pos = 50)
      : Bot("mm", a, seed), symbols_(std::move(symbols)), size_(size), half_(half_spread), levels_(levels),
        anchor_(anchor), max_pos_(max_pos) {}

  void on_tick(Ctx& ctx) override {
    for (SymbolId sym : symbols_) {
      L2Book b = ctx.book(sym);
      double mid = b.mid() ? *b.mid() : static_cast<double>(b.last_trade_px ? *b.last_trade_px : anchor_);
      const int64_t pos = ctx.position(sym);
      const double skew = -static_cast<double>(pos) / static_cast<double>(std::max<int64_t>(1, max_pos_)) *
                          static_cast<double>(half_);
      const double center = mid + skew;
      std::vector<OrderId> mine;
      for (const auto& o : ctx.open_orders())
        if (o.symbol == sym) mine.push_back(o.order_id);
      auto last = last_mid_.find(sym);
      const bool moved = std::abs((last == last_mid_.end() ? -1e9 : last->second) - center) >= 1;
      if (!mine.empty() && !moved && mine.size() >= static_cast<size_t>(2 * levels_)) continue;
      for (OrderId id : mine) ctx.cancel(id);
      last_mid_[sym] = center;
      for (int lv = 0; lv < levels_; ++lv) {
        Price bid = trunc_px(center - static_cast<double>(half_) - lv);
        Price ask = trunc_px(center + static_cast<double>(half_) + lv);
        if (ask <= bid) ask = bid + 1;
        if (pos < max_pos_ && bid > 0) ctx.buy(sym, size_, bid);
        if (pos > -max_pos_) ctx.sell(sym, size_, ask);
      }
    }
  }

 private:
  std::vector<SymbolId> symbols_;
  Qty size_;
  Price half_;
  int levels_;
  Price anchor_;
  int64_t max_pos_;
  std::map<SymbolId, double> last_mid_;
};

// A marketable IOC of random side and size with probability p per tick, plus an
// occasional resting limit a few ticks away: the flow makers trade against.
class NoiseTrader : public Bot {
 public:
  NoiseTrader(AccountId a, std::vector<SymbolId> symbols, uint64_t seed, double p, Qty max_size = 5,
              Price anchor = 10'000)
      : Bot("noise", a, seed), symbols_(std::move(symbols)), p_(p), max_size_(max_size), anchor_(anchor) {}

  void on_tick(Ctx& ctx) override {
    const SymbolId sym = symbols_[static_cast<size_t>(rng.randrange(static_cast<int64_t>(symbols_.size())))];
    if (rng.random() >= p_) return;
    L2Book b = ctx.book(sym);
    const Side side = rng.randint(0, 1) == 0 ? Side::Buy : Side::Sell;
    const Qty qty = rng.randint(1, max_size_);
    if (rng.random() < 0.7) {
      auto touch = side == Side::Buy ? b.best_ask() : b.best_bid();
      if (!touch) return;
      ctx.send(sym, side, qty, *touch, TimeInForce::IOC);
    } else {
      const double ref = b.mid() ? *b.mid() : static_cast<double>(b.last_trade_px ? *b.last_trade_px : anchor_);
      const Price off = rng.randint(1, 5);
      const Price price = side == Side::Buy ? trunc_px(ref) - off : trunc_px(ref) + off;
      if (price > 0) {
        ctx.send(sym, side, qty, price, TimeInForce::GTC);
        auto open = ctx.open_orders();
        if (open.size() > 20) ctx.cancel(open.front().order_id);
      }
    }
  }

 private:
  std::vector<SymbolId> symbols_;
  double p_;
  Qty max_size_;
  Price anchor_;
};

// Buys after k consecutive up-ticks of the last trade price, sells after k
// down-ticks; flattens when the streak breaks.
class Momentum : public Bot {
 public:
  Momentum(AccountId a, std::vector<SymbolId> symbols, uint64_t seed, int k, Qty size = 3)
      : Bot("momo", a, seed), symbols_(std::move(symbols)), k_(k), size_(size) {}

  void on_tick(Ctx& ctx) override {
    for (SymbolId sym : symbols_) {
      L2Book b = ctx.book(sym);
      if (!b.last_trade_px) continue;
      const Price px = *b.last_trade_px;
      auto lit = last_.find(sym);
      const std::optional<Price> last = lit == last_.end() ? std::nullopt : std::optional<Price>(lit->second);
      last_[sym] = px;
      if (!last || px == *last) continue;
      int s = streak_[sym];
      s = (px > *last && s >= 0) ? s + 1 : ((px < *last && s <= 0) ? s - 1 : 0);
      streak_[sym] = s;
      const int64_t pos = ctx.position(sym);
      auto bid = b.best_bid(), ask = b.best_ask();
      if (s >= k_ && pos <= 0 && ask)
        ctx.buy(sym, size_ - pos, *ask, TimeInForce::IOC);
      else if (s <= -k_ && pos >= 0 && bid)
        ctx.sell(sym, size_ + pos, *bid, TimeInForce::IOC);
      else if (s == 0 && pos != 0) {
        if (pos > 0 && bid)
          ctx.sell(sym, pos, *bid, TimeInForce::IOC);
        else if (pos < 0 && ask)
          ctx.buy(sym, -pos, *ask, TimeInForce::IOC);
      }
    }
  }

 private:
  std::vector<SymbolId> symbols_;
  int k_;
  Qty size_;
  std::map<SymbolId, Price> last_;
  std::map<SymbolId, int> streak_;
};

// Keeps an exponential average of each mid; sells when the mid is more than
// `band` above it and buys when more than `band` below, up to max_pos;
// flattens once the mid is back within half the band.
class MeanReversion : public Bot {
 public:
  MeanReversion(AccountId a, std::vector<SymbolId> symbols, uint64_t seed, double band, double alpha = 0.05,
                Qty size = 2, int64_t max_pos = 20)
      : Bot("meanrev", a, seed), symbols_(std::move(symbols)), band_(band), alpha_(alpha), size_(size),
        max_pos_(max_pos) {}

  void on_tick(Ctx& ctx) override {
    for (SymbolId sym : symbols_) {
      L2Book b = ctx.book(sym);
      auto mid = b.mid();
      if (!mid) continue;
      auto it = avg_.find(sym);
      if (it == avg_.end()) {
        avg_[sym] = *mid;
        continue;
      }
      const double dev = *mid - it->second;
      it->second += alpha_ * dev;
      const int64_t pos = ctx.position(sym);
      auto bid = b.best_bid(), ask = b.best_ask();
      if (dev > band_ && pos > -max_pos_ && bid)
        ctx.sell(sym, std::min<int64_t>(size_, max_pos_ + pos), *bid, TimeInForce::IOC);
      else if (dev < -band_ && pos < max_pos_ && ask)
        ctx.buy(sym, std::min<int64_t>(size_, max_pos_ - pos), *ask, TimeInForce::IOC);
      else if (std::abs(dev) <= band_ / 2 && pos != 0) {
        if (pos > 0 && bid)
          ctx.sell(sym, pos, *bid, TimeInForce::IOC);
        else if (pos < 0 && ask)
          ctx.buy(sym, -pos, *ask, TimeInForce::IOC);
      }
    }
  }

 private:
  std::vector<SymbolId> symbols_;
  double band_, alpha_;
  Qty size_;
  int64_t max_pos_;
  std::map<SymbolId, double> avg_;
};

// Treats two symbols as the same asset: when one's bid is at least `edge` above
// the other's ask, buys the cheap one and sells the rich one with IOC orders. A
// leg that fills alone leaves a net position, flattened before the next trade.
class CrossSymbolArb : public Bot {
 public:
  CrossSymbolArb(AccountId acct, SymbolId a, SymbolId b, uint64_t seed, Price edge, Qty size = 2,
                 int64_t max_pos = 30)
      : Bot("arb", acct, seed), a_(a), b_(b), edge_(edge), size_(size), max_pos_(max_pos) {}

  void on_tick(Ctx& ctx) override {
    const int64_t pa = ctx.position(a_), pb = ctx.position(b_);
    const int64_t net = pa + pb;
    if (net) {
      flatten(ctx, net, pa, pb);
      return;
    }
    const L2Book ba = ctx.book(a_), bb = ctx.book(b_);
    struct Leg {
      SymbolId cheap, rich;
      const L2Book &cb, &rb;
    };
    for (const Leg& l : {Leg{a_, b_, ba, bb}, Leg{b_, a_, bb, ba}}) {
      auto ask = l.cb.best_ask();
      auto bid = l.rb.best_bid();
      if (!ask || !bid || *bid - *ask < edge_) continue;
      if (std::abs(ctx.position(l.cheap)) >= max_pos_) continue;
      const Qty qty = std::min({size_, L2Book::at(l.cb.asks, *ask), L2Book::at(l.rb.bids, *bid)});
      if (qty <= 0) continue;
      ctx.buy(l.cheap, qty, *ask, TimeInForce::IOC);
      ctx.sell(l.rich, qty, *bid, TimeInForce::IOC);
      return;
    }
  }

 private:
  void flatten(Ctx& ctx, int64_t net, int64_t pa, int64_t pb) {
    if (net > 0) {  // long overall: sell on the leg that is long
      const SymbolId sym = pa >= pb ? a_ : b_;
      if (auto bid = ctx.book(sym).best_bid()) ctx.sell(sym, net, *bid, TimeInForce::IOC);
    } else {
      const SymbolId sym = pa <= pb ? a_ : b_;
      if (auto ask = ctx.book(sym).best_ask()) ctx.buy(sym, -net, *ask, TimeInForce::IOC);
    }
  }

  SymbolId a_, b_;
  Price edge_;
  Qty size_;
  int64_t max_pos_;
};

// botproc.make_bot for the kinds a host runs: per-bot parameters drawn from the
// seed, the bot's own decisions from a second generator on the same seed.
inline std::unique_ptr<Bot> make_bot(const std::string& kind, AccountId account, uint32_t symbols, uint64_t seed) {
  Rng r(seed);
  std::vector<SymbolId> syms;
  for (uint32_t s = 0; s < symbols; ++s) syms.push_back(s);
  if (kind == "mm") return std::make_unique<MarketMaker>(account, syms, seed, 1 + r.randint(0, 2));
  if (kind == "noise") return std::make_unique<NoiseTrader>(account, syms, seed, 0.4);
  if (kind == "momo") return std::make_unique<Momentum>(account, syms, seed, static_cast<int>(2 + r.randint(0, 2)));
  if (kind == "meanrev")
    return std::make_unique<MeanReversion>(account, syms, seed, static_cast<double>(2 + r.randint(0, 2)));
  if (kind == "arb") {
    const auto n = static_cast<int64_t>(symbols);
    const int64_t a = r.randrange(n);
    const int64_t b = n > 1 ? (a + 1 + r.randrange(n - 1)) % n : a;
    return std::make_unique<CrossSymbolArb>(account, static_cast<SymbolId>(a), static_cast<SymbolId>(b), seed,
                                            1 + r.randint(0, 1));
  }
  throw std::invalid_argument(kind + " cannot be hosted");
}

// -- md_ws_gateway frames (wsfeed.py) -------------------------------------------------
// {"t":"snapshot_begin","s":0,"seq":123}
// {"t":"snap"|"l2"|"trade","s":0,"seq":124,"side":"b","px":100500,"qty":300}
// {"t":"snapshot_end",...} and {"t":"heartbeat"} carry nothing for the book.
struct WsMsg {
  enum Kind { Begin, Md } kind;
  SymbolId symbol;
  uint32_t mtype;  // MdType, for Md
  uint32_t side;   // 0 buy, 1 sell
  Price price;
  Qty qty;
  uint64_t seq;
};

namespace detail {
// The raw text after "key": in a flat JSON object, or empty if absent.
inline std::string_view json_field(std::string_view obj, std::string_view key) {
  const std::string pat = "\"" + std::string(key) + "\"";
  size_t p = obj.find(pat);
  if (p == std::string_view::npos) return {};
  p = obj.find(':', p + pat.size());
  if (p == std::string_view::npos) return {};
  ++p;
  while (p < obj.size() && obj[p] == ' ') ++p;
  size_t e = p;
  if (e < obj.size() && obj[e] == '"') {
    e = obj.find('"', p + 1);
    if (e == std::string_view::npos) return {};
    return obj.substr(p + 1, e - p - 1);
  }
  while (e < obj.size() && obj[e] != ',' && obj[e] != '}') ++e;
  return obj.substr(p, e - p);
}
inline int64_t json_int(std::string_view obj, std::string_view key, int64_t dflt = 0) {
  auto v = json_field(obj, key);
  if (v.empty()) return dflt;
  return std::strtoll(std::string(v).c_str(), nullptr, 10);
}
}  // namespace detail

inline std::optional<WsMsg> parse_ws_frame(std::string_view f) {
  const auto t = detail::json_field(f, "t");
  const auto sym = static_cast<SymbolId>(detail::json_int(f, "s"));
  const auto seq = static_cast<uint64_t>(detail::json_int(f, "seq"));
  if (t == "snapshot_begin") return WsMsg{WsMsg::Begin, sym, 0, 0, 0, 0, seq};
  uint32_t mtype;
  if (t == "snap")
    mtype = kMdSnapshot;
  else if (t == "l2")
    mtype = kMdLevel;
  else if (t == "trade")
    mtype = kMdTrade;
  else
    return std::nullopt;
  const uint32_t side = detail::json_field(f, "side") == "b" ? 0u : 1u;
  return WsMsg{WsMsg::Md, sym, mtype, side, detail::json_int(f, "px"), detail::json_int(f, "qty"), seq};
}

}  // namespace exchange_sdk::bots
