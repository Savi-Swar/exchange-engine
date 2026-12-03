#include "exchange/risk.h"

#include <gtest/gtest.h>

#include <cstring>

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
