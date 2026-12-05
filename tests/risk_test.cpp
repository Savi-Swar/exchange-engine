#include "exchange/risk.h"

#include <gtest/gtest.h>

#include <cstring>
#include <map>
#include <random>
#include <utility>

using namespace exchange;

namespace {

Message limit(OrderId id, Side side, Price px, Qty qty, AccountId acct = 1, SymbolId sym = 0,
              TimeInForce tif = TimeInForce::GTC) {
  Message m{};
  m.kind = MsgKind::New;
  m.side = side;
  m.tif = tif;
  m.symbol = sym;
  m.order_id = id;
  m.account = acct;
  m.price = px;
  m.qty = qty;
  return m;
}
Message cancel(OrderId id) {
  Message m{};
  m.kind = MsgKind::Cancel;
  m.order_id = id;
  return m;
}
Message replace(OrderId orig, OrderId now, Price px, Qty qty) {
  Message m{};
  m.kind = MsgKind::Replace;
  m.order_id = now;
  m.orig_order_id = orig;
  m.price = px;
  m.qty = qty;
  return m;
}

struct RiskFixture : ::testing::Test {
  RiskLimits limits{/*max_order_qty=*/100, /*max_notional=*/1'000'000, /*max_position=*/250,
                    /*max_open_orders=*/3};
  RiskEngine<FastEngine> risk{2, limits};
  EventSink out;

  std::vector<Event> apply(const Message& m) {
    size_t before = out.events.size();
    risk.apply(m, out);
    return {out.events.begin() + static_cast<std::ptrdiff_t>(before), out.events.end()};
  }
  uint8_t last_reject() const {
    EXPECT_EQ(out.events.back().type, EventType::Rejected);
    return out.events.back().aux;
  }
};

TEST_F(RiskFixture, OrderQtyLimit) {
  apply(limit(1, Side::Buy, 100, 101));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::OrderQty));
  auto ev = apply(limit(2, Side::Buy, 100, 100));
  EXPECT_EQ(ev[0].type, EventType::Accepted);
}

TEST_F(RiskFixture, NotionalLimit) {
  apply(limit(1, Side::Buy, 20000, 60));  // 1.2M > 1M
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::Notional));
  auto ev = apply(limit(2, Side::Buy, 20000, 50));  // exactly 1M
  EXPECT_EQ(ev[0].type, EventType::Accepted);
  // Market order on an empty opposite side (symbol 1) has no reference price.
  apply(limit(3, Side::Sell, 0, 10, 2, 1));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::Notional));
  // With a resting bid at 20000, a market sell of 60 is 1.2M notional.
  apply(limit(4, Side::Sell, 0, 60, 2));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::Notional));
  ev = apply(limit(5, Side::Sell, 0, 10, 2));
  EXPECT_EQ(ev[0].type, EventType::Accepted);
  EXPECT_EQ(ev[1].type, EventType::Trade);
}

TEST_F(RiskFixture, OpenOrdersLimit) {
  for (OrderId i = 1; i <= 3; ++i) EXPECT_EQ(apply(limit(i, Side::Buy, 100, 1))[0].type, EventType::Accepted);
  apply(limit(4, Side::Buy, 100, 1));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::OpenOrders));
  apply(cancel(2));
  EXPECT_EQ(apply(limit(5, Side::Buy, 100, 1))[0].type, EventType::Accepted);
  EXPECT_EQ(risk.account(1)->open_orders, 3u);
  // Another account is not affected.
  EXPECT_EQ(apply(limit(6, Side::Buy, 100, 1, 2))[0].type, EventType::Accepted);
}

TEST_F(RiskFixture, PositionLimitCountsRestingWorstCase) {
  // 100 + 100 resting buys = 200 worst case; a third 100 would make 300 > 250.
  apply(limit(1, Side::Buy, 100, 100));
  apply(limit(2, Side::Buy, 99, 100));
  apply(limit(3, Side::Buy, 98, 100));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::Position));
  // A sell of 100 is fine (worst case -100).
  EXPECT_EQ(apply(limit(4, Side::Sell, 200, 100))[0].type, EventType::Accepted);
}

TEST_F(RiskFixture, PositionTracksFills) {
  // Account 1 buys 100 from account 2 twice: position 200. Third would be 300.
  apply(limit(1, Side::Sell, 100, 100, 2));
  apply(limit(2, Side::Buy, 100, 100, 1));
  apply(limit(3, Side::Sell, 100, 100, 2));
  apply(limit(4, Side::Buy, 100, 100, 1));
  ASSERT_NE(risk.account(1), nullptr);
  EXPECT_EQ(risk.account(1)->position[0], 200);
  EXPECT_EQ(risk.account(2)->position[0], -200);
  EXPECT_EQ(risk.account(1)->open_orders, 0u);
  apply(limit(5, Side::Buy, 100, 100, 1));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::Position));
  // Selling reduces exposure and is allowed.
  EXPECT_EQ(apply(limit(6, Side::Sell, 100, 100, 1))[0].type, EventType::Accepted);
  EXPECT_EQ(risk.account(1)->open_sell[0], 100);
}

TEST_F(RiskFixture, PartialFillAndIocBookkeeping) {
  apply(limit(1, Side::Sell, 100, 30, 2));
  auto ev = apply(limit(2, Side::Buy, 100, 50, 1, 0, TimeInForce::IOC));  // fills 30, cancels 20
  EXPECT_EQ(ev.back().type, EventType::Cancelled);
  EXPECT_EQ(risk.account(1)->position[0], 30);
  EXPECT_EQ(risk.account(1)->open_orders, 0u);
  EXPECT_EQ(risk.account(1)->open_buy[0], 0);
  EXPECT_EQ(risk.account(2)->open_orders, 0u);
}

TEST_F(RiskFixture, ReplaceIsChecked) {
  risk.set_limits(1, RiskLimits{1000, 0, 250, 0});  // qty limit high so position binds first
  apply(limit(1, Side::Buy, 100, 100));
  apply(limit(2, Side::Buy, 100, 100));
  // Replacing order 1 up to 200 would make worst case 300.
  apply(replace(1, 11, 100, 200));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::Position));
  // Replacing to 150 is fine (150 + 100 = 250).
  auto ev = apply(replace(1, 12, 100, 150));
  EXPECT_EQ(ev[0].type, EventType::Replaced);
  EXPECT_EQ(risk.account(1)->open_buy[0], 250);
  EXPECT_EQ(risk.account(1)->open_orders, 2u);
  // Qty limit applies to the replaced remaining too.
  apply(replace(2, 13, 100, 1001));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::OrderQty));
}

TEST_F(RiskFixture, PerAccountOverride) {
  risk.set_limits(7, RiskLimits{});  // unlimited
  EXPECT_EQ(apply(limit(1, Side::Buy, 100, 5000, 7))[0].type, EventType::Accepted);
  apply(limit(2, Side::Buy, 100, 5000, 8));
  EXPECT_EQ(last_reject(), static_cast<uint8_t>(RiskReject::OrderQty));
}

// SDK order ids carry the account in bits 48 and up, so (symbol << 48) ^ id is
// not unique across symbols: account 1's order 5 on symbol 1 and account 2's
// order 5 on symbol 0 used to share one tracking slot.
TEST_F(RiskFixture, OrdersOnDifferentSymbolsNeverShareTrackingState) {
  const OrderId a1 = (OrderId{1} << 48) | 5, a2 = (OrderId{2} << 48) | 5;
  EXPECT_EQ(apply(limit(a1, Side::Buy, 100, 50, 1, 1))[0].type, EventType::Accepted);
  EXPECT_EQ(apply(limit(5, Side::Buy, 100, 60, 2, 0))[0].type, EventType::Accepted);
  EXPECT_EQ(apply(limit(a2, Side::Sell, 200, 70, 2, 1))[0].type, EventType::Accepted);
  ASSERT_NE(risk.account(1), nullptr);
  EXPECT_EQ(risk.account(1)->open_buy[1], 50);
  EXPECT_EQ(risk.account(2)->open_buy[0], 60);
  EXPECT_EQ(risk.account(2)->open_sell[1], 70);
  Message c = cancel(a1);
  c.symbol = 1;
  EXPECT_EQ(apply(c)[0].type, EventType::Cancelled);
  EXPECT_EQ(risk.account(1)->open_orders, 0u);
  EXPECT_EQ(risk.account(1)->open_buy[1], 0);
  EXPECT_EQ(risk.account(2)->open_orders, 2u);
  EXPECT_EQ(risk.account(2)->open_buy[0], 60);
  EXPECT_EQ(risk.account(2)->open_sell[1], 70);
}

// Reference model: the per-order bookkeeping the risk layer used to keep,
// keyed by (symbol, id) so it cannot collide, rebuilt from the event stream
// and the messages. The risk layer's per-account totals must match it after
// every message of a random flow with cancels, replaces, IOC and market orders.
struct RefRisk {
  struct Live {
    AccountId account;
    Side side;
    Qty remaining;
  };
  std::map<std::pair<SymbolId, OrderId>, Live> live;
  std::map<AccountId, std::map<SymbolId, Qty>> position, open_buy, open_sell;
  std::map<AccountId, uint32_t> open_orders;

  void add(SymbolId s, OrderId id, Live o) {
    live[{s, id}] = o;
    (o.side == Side::Buy ? open_buy : open_sell)[o.account][s] += o.remaining;
    ++open_orders[o.account];
  }
  void reduce(SymbolId s, OrderId id, Qty q, bool fill) {
    auto it = live.find({s, id});
    ASSERT_NE(it, live.end());
    Live& o = it->second;
    (o.side == Side::Buy ? open_buy : open_sell)[o.account][s] -= q;
    if (fill) position[o.account][s] += o.side == Side::Buy ? q : -q;
    o.remaining -= q;
    if (o.remaining == 0) {
      --open_orders[o.account];
      live.erase(it);
    }
  }
  void apply(const Message& m, const Event* e, size_t n) {
    for (size_t i = 0; i < n; ++i) {
      const Event& v = e[i];
      switch (v.type) {
        case EventType::Accepted:
          add(v.symbol, v.id1, Live{m.account, m.side, v.qty});
          break;
        case EventType::Trade:
          reduce(v.symbol, v.id1, v.qty, true);
          reduce(v.symbol, v.id2, v.qty, true);
          break;
        case EventType::Cancelled:
          reduce(v.symbol, v.id1, v.qty, false);
          break;
        case EventType::Replaced: {
          auto it = live.find({v.symbol, v.id1});
          ASSERT_NE(it, live.end());
          Live o = it->second;
          Qty filled = filled_of(v.symbol, v.id1);
          reduce(v.symbol, v.id1, o.remaining, false);
          o.remaining = v.qty - filled;
          add(v.symbol, v.id2, o);
          filled_[{v.symbol, v.id2}] = filled;
          break;
        }
        case EventType::Rejected:
        case EventType::Status:
          break;
      }
      if (v.type == EventType::Trade) {
        filled_[{v.symbol, v.id1}] += v.qty;
        filled_[{v.symbol, v.id2}] += v.qty;
      }
    }
  }
  Qty filled_of(SymbolId s, OrderId id) const {
    auto it = filled_.find({s, id});
    return it == filled_.end() ? 0 : it->second;
  }
  std::map<std::pair<SymbolId, OrderId>, Qty> filled_;
};

TEST(RiskEngine, AccountTotalsMatchAPerOrderReferenceOnRandomFlow) {
  constexpr SymbolId kSymbols = 3;
  constexpr AccountId kAccounts = 4;
  for (uint32_t seed = 1; seed <= 5; ++seed) {
    RiskEngine<FastEngine> risk(kSymbols, RiskLimits{});
    RefRisk ref;
    EventSink out;
    std::mt19937_64 rng(seed);
    std::vector<std::pair<SymbolId, OrderId>> sent;
    uint64_t next[kAccounts + 1] = {};
    auto pick = [&](uint64_t n) { return static_cast<uint64_t>(rng() % n); };
    for (int step = 0; step < 4000; ++step) {
      Message m{};
      const auto acct = static_cast<AccountId>(1 + pick(kAccounts));
      const uint64_t r = pick(10);
      if (r < 6 || sent.empty()) {
        m.kind = MsgKind::New;
        m.symbol = static_cast<SymbolId>(pick(kSymbols));
        m.side = pick(2) ? Side::Buy : Side::Sell;
        m.tif = pick(5) == 0 ? TimeInForce::IOC : TimeInForce::GTC;
        m.price = pick(20) == 0 ? 0 : 95 + static_cast<Price>(pick(11));
        m.qty = 1 + static_cast<Qty>(pick(30));
        // SDK-style ids: account in the high bits, so ids repeat across symbols
        m.order_id = (OrderId{acct} << 48) | ++next[acct];
        m.account = acct;
        sent.emplace_back(m.symbol, m.order_id);
      } else {
        auto [sym, id] = sent[pick(sent.size())];
        m.symbol = sym;
        if (r < 8) {
          m.kind = MsgKind::Cancel;
          m.order_id = id;
        } else {
          m.kind = MsgKind::Replace;
          m.orig_order_id = id;
          const AccountId owner = static_cast<AccountId>(id >> 48);
          m.order_id = (OrderId{owner} << 48) | ++next[owner];
          m.price = 95 + static_cast<Price>(pick(11));
          m.qty = 1 + static_cast<Qty>(pick(40));
          sent.emplace_back(sym, m.order_id);
        }
      }
      size_t before = out.events.size();
      risk.apply(m, out);
      ref.apply(m, out.events.data() + before, out.events.size() - before);
      for (AccountId a = 1; a <= kAccounts; ++a) {
        const auto* st = risk.account(a);
        const uint32_t want_open = ref.open_orders[a];
        ASSERT_EQ(st ? st->open_orders : 0u, want_open) << "seed " << seed << " step " << step;
        for (SymbolId s = 0; s < kSymbols; ++s) {
          ASSERT_EQ(st ? st->position[s] : 0, ref.position[a][s]) << "seed " << seed << " step " << step;
          ASSERT_EQ(st ? st->open_buy[s] : 0, ref.open_buy[a][s]) << "seed " << seed << " step " << step;
          ASSERT_EQ(st ? st->open_sell[s] : 0, ref.open_sell[a][s]) << "seed " << seed << " step " << step;
        }
      }
    }
  }
}

TEST(RiskEngine, NoLimitsIsTransparent) {
  RiskEngine<FastEngine> risk(1, RiskLimits{});
  FastEngine plain(1);
  EventSink a, b;
  for (OrderId i = 1; i <= 50; ++i) {
    Message m = limit(i, i % 2 ? Side::Buy : Side::Sell, 100 + static_cast<Price>(i % 3), 10, static_cast<AccountId>(1 + i % 3));
    risk.apply(m, a);
    plain.apply(m, b);
  }
  ASSERT_EQ(a.events.size(), b.events.size());
  EXPECT_EQ(std::memcmp(a.events.data(), b.events.data(), a.events.size() * sizeof(Event)), 0);
}

}  // namespace
