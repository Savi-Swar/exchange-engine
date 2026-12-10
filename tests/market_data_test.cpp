#include "exchange/market_data.h"

#include <gtest/gtest.h>

#include <cstring>
#include <random>

#include "exchange/engine.h"
#include "exchange/order_book.h"
#include "legacy/market_data_v2.h"

using namespace exchange;

namespace {

Message limit(OrderId id, Side side, Price px, Qty qty, AccountId acct = 1,
              TimeInForce tif = TimeInForce::GTC) {
  Message m{};
  m.kind = MsgKind::New;
  m.side = side;
  m.tif = tif;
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

struct MdFixture : ::testing::Test {
  FastBook book{0};
  MarketDataBuilder md{1};
  legacy::MarketDataBuilderV2 old{1};  // the per-order builder this one replaced
  EventSink sink;
  std::vector<Owner> owners;
  std::vector<MdUpdate> upd, old_upd;

  // Applies m to the book with owner tracking on, as the server's risk layer
  // does, feeds both builders, and requires byte-identical updates.
  std::vector<MdUpdate> apply(const Message& m) {
    sink.clear();
    owners.clear();
    sink.owners = &owners;
    book.apply(m, sink);
    sink.owners = nullptr;
    upd.clear();
    md.on_events(m, sink.events.data(), sink.events.size(),
                 OwnerSpan{owners.data(), 0, owners.size()}, upd);
    old_upd.clear();
    old.on_events(m, sink.events.data(), sink.events.size(), old_upd);
    EXPECT_EQ(upd.size(), old_upd.size());
    EXPECT_TRUE(upd.size() == old_upd.size() &&
                std::memcmp(upd.data(), old_upd.data(), upd.size() * sizeof(MdUpdate)) == 0)
        << "feed differs from the per-order builder's";
    return upd;
  }
  // Every level the book's resting orders imply, against the builder's.
  void expect_levels_match_book() {
    MarketDataBuilder want{1};
    for (const Order& o : book.resting()) want.add_resting(0, o.side, o.price, o.remaining);
    EXPECT_EQ(want.levels(), md.levels());
    for (const Order& o : book.resting())
      ASSERT_EQ(md.level(0, o.side, o.price), want.level(0, o.side, o.price)) << o.price;
  }
  size_t count(MdType t) const {
    size_t n = 0;
    for (const auto& u : upd) n += u.type == t;
    return n;
  }
};

TEST_F(MdFixture, RestingOrderCreatesLevel) {
  auto u = apply(limit(1, Side::Buy, 100, 10));
  ASSERT_EQ(u.size(), 1u);
  EXPECT_EQ(u[0].type, MdType::Level);
  EXPECT_EQ(u[0].side, static_cast<uint8_t>(Side::Buy));
  EXPECT_EQ(u[0].price, 100);
  EXPECT_EQ(u[0].qty, 10);
  apply(limit(2, Side::Buy, 100, 5));
  EXPECT_EQ(md.level(0, Side::Buy, 100), 15);
}

TEST_F(MdFixture, TradeEmitsTickAndLevelDecrement) {
  apply(limit(1, Side::Sell, 101, 10, 1));
  auto u = apply(limit(2, Side::Buy, 101, 4, 2));
  // Level 101 asks 10 -> 6, one trade tick, nothing rests.
  EXPECT_EQ(count(MdType::Trade), 1u);
  EXPECT_EQ(count(MdType::Level), 1u);
  EXPECT_EQ(md.level(0, Side::Sell, 101), 6);
  EXPECT_EQ(md.level(0, Side::Buy, 101), 0);
  auto t = std::find_if(u.begin(), u.end(), [](const MdUpdate& x) { return x.type == MdType::Trade; });
  EXPECT_EQ(t->price, 101);
  EXPECT_EQ(t->qty, 4);
  EXPECT_EQ(t->side, static_cast<uint8_t>(Side::Buy));
}

TEST_F(MdFixture, PartialFillRestsRemainderAtItsPrice) {
  apply(limit(1, Side::Sell, 101, 4, 1));
  apply(limit(2, Side::Buy, 105, 10, 2));  // takes 4 @101, rests 6 @105
  EXPECT_EQ(md.level(0, Side::Sell, 101), 0);
  EXPECT_EQ(md.level(0, Side::Buy, 105), 6);
}

TEST_F(MdFixture, IocAndMarketNeverRest) {
  apply(limit(1, Side::Buy, 100, 10, 1, TimeInForce::IOC));
  EXPECT_EQ(count(MdType::Level), 0u);
  apply(limit(2, Side::Sell, 0, 10, 1));
  EXPECT_EQ(count(MdType::Level), 0u);
  EXPECT_EQ(md.levels(), 0u);
}

TEST_F(MdFixture, CancelRemovesQty) {
  apply(limit(1, Side::Buy, 100, 10));
  apply(limit(2, Side::Buy, 100, 5));
  auto u = apply(cancel(1));
  ASSERT_EQ(u.size(), 1u);
  EXPECT_EQ(u[0].qty, 5);
  apply(cancel(2));
  EXPECT_EQ(upd[0].qty, 0);  // level removed
  EXPECT_EQ(md.level(0, Side::Buy, 100), 0);
}

TEST_F(MdFixture, ReplaceMovesQtyAndTracksFilled) {
  apply(limit(1, Side::Sell, 100, 10, 1));
  apply(limit(2, Side::Buy, 100, 3, 2));  // order 1 filled 3, remaining 7
  apply(replace(1, 11, 102, 9));          // total 9 - filled 3 = 6 remaining at 102
  EXPECT_EQ(md.level(0, Side::Sell, 100), 0);
  EXPECT_EQ(md.level(0, Side::Sell, 102), 6);
  apply(replace(11, 12, 102, 5));  // qty down, same price: 2 remaining
  EXPECT_EQ(md.level(0, Side::Sell, 102), 2);
  EXPECT_EQ(md.levels(), 1u);
  expect_levels_match_book();
}

TEST_F(MdFixture, SelfTradeCancelRemovesRestingLevelQty) {
  apply(limit(1, Side::Sell, 100, 5, 7));
  apply(limit(2, Side::Buy, 100, 5, 7));  // cancels 1, rests 2
  EXPECT_EQ(md.level(0, Side::Sell, 100), 0);
  EXPECT_EQ(md.level(0, Side::Buy, 100), 5);
}

TEST_F(MdFixture, SnapshotIsBestFirst) {
  apply(limit(1, Side::Buy, 99, 1));
  apply(limit(2, Side::Buy, 100, 2));
  apply(limit(3, Side::Sell, 102, 3));
  apply(limit(4, Side::Sell, 101, 4));
  std::vector<MdUpdate> snap;
  md.snapshot(0, 10, snap);
  ASSERT_EQ(snap.size(), 4u);
  EXPECT_EQ(snap[0].price, 100);
  EXPECT_EQ(snap[1].price, 99);
  EXPECT_EQ(snap[2].price, 101);
  EXPECT_EQ(snap[3].price, 102);
  for (auto& u : snap) EXPECT_EQ(u.type, MdType::Snapshot);
}

TEST_F(MdFixture, AgreesWithBookOnRandomFlow) {
  std::mt19937_64 rng(11);
  std::vector<OrderId> live;
  OrderId next = 1;
  for (int i = 0; i < 100000; ++i) {
    int r = static_cast<int>(rng() % 100);
    Message m;
    if (r < 60 || live.empty()) {
      Side s = rng() % 2 ? Side::Buy : Side::Sell;
      Price px = 1000 + static_cast<Price>(rng() % 21) - 10;
      Qty q = 1 + static_cast<Qty>(rng() % 50);
      AccountId a = 1 + static_cast<AccountId>(rng() % 4);
      TimeInForce tif = rng() % 8 == 0 ? TimeInForce::IOC : TimeInForce::GTC;
      m = rng() % 12 == 0 ? limit(next, s, 0, q, a) : limit(next, s, px, q, a, tif);
      live.push_back(next++);
    } else if (r < 85) {
      size_t k = rng() % live.size();
      m = cancel(live[k]);
      live[k] = live.back();
      live.pop_back();
    } else {
      size_t k = rng() % live.size();
      m = replace(live[k], next, 1000 + static_cast<Price>(rng() % 21) - 10, 1 + static_cast<Qty>(rng() % 60));
      live[k] = next++;
    }
    apply(m);
    if (::testing::Test::HasFailure()) FAIL() << "msg " << i;
    if (i % 997 == 0) expect_levels_match_book();
    if (book.has_bid()) {
      ASSERT_EQ(md.level(0, Side::Buy, book.best_bid()), book.best_bid_qty()) << "msg " << i;
    }
    if (book.has_ask()) {
      ASSERT_EQ(md.level(0, Side::Sell, book.best_ask()), book.best_ask_qty()) << "msg " << i;
    }
  }
}

// SDK order ids carry the account in bits 48 and up, so (symbol << 48) ^ id is
// not unique across symbols: account 1's order 5 on symbol 1 and account 2's
// order 5 on symbol 0 used to share one live-order slot, and cancelling one
// moved the other symbol's level.
TEST(MarketData, OrdersOnDifferentSymbolsNeverShareLiveState) {
  FastEngine eng(2);
  MarketDataBuilder md(2);
  EventSink sink;
  std::vector<Owner> owners;
  std::vector<MdUpdate> upd;
  auto apply = [&](Message m, SymbolId sym) {
    m.symbol = sym;
    sink.clear();
    owners.clear();
    sink.owners = &owners;
    eng.apply(m, sink);
    sink.owners = nullptr;
    md.on_events(m, sink.events.data(), sink.events.size(),
                 OwnerSpan{owners.data(), 0, owners.size()}, upd);
  };
  const OrderId a1 = (OrderId{1} << 48) | 5;
  apply(limit(a1, Side::Buy, 100, 10, 1), 1);
  apply(limit(5, Side::Buy, 100, 20, 2), 0);
  EXPECT_EQ(md.level(1, Side::Buy, 100), 10);
  EXPECT_EQ(md.level(0, Side::Buy, 100), 20);
  apply(cancel(a1), 1);
  EXPECT_EQ(md.level(1, Side::Buy, 100), 0);
  EXPECT_EQ(md.level(0, Side::Buy, 100), 20);
  EXPECT_EQ(md.levels(), 1u);
}

}  // namespace
