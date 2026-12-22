// The compiled bot host's network-free core (sdk/cpp/include/exchange_sdk/bot_core.h)
// against a fake venue. Ported from sdk/python/tests/test_bots.py so both hosts
// keep the same bookkeeping rules; each case names the Python test it mirrors.
#include "exchange_sdk/bot_core.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <map>
#include <string>
#include <tuple>
#include <vector>

using namespace exchange_sdk::bots;
using exchange::CancelReason;

namespace {

constexpr auto kReDup = static_cast<uint8_t>(RejectReason::DuplicateOrder);
constexpr auto kReUnknown = static_cast<uint8_t>(RejectReason::UnknownOrder);
constexpr auto kReBadReplaceQty = static_cast<uint8_t>(RejectReason::BadReplaceQty);

Event ev(EventType t, uint8_t aux, SymbolId sym, SeqNo seq, OrderId id1, OrderId id2, Price px, Qty qty) {
  Event e{};
  e.type = t;
  e.aux = aux;
  e.symbol = sym;
  e.seq = seq;
  e.id1 = id1;
  e.id2 = id2;
  e.price = px;
  e.qty = qty;
  return e;
}

L2Book make_book(SymbolId s, std::map<Price, Qty> bids, std::map<Price, Qty> asks,
                 std::optional<Price> last = std::nullopt) {
  L2Book b;
  b.symbol = s;
  b.bids = std::move(bids);
  b.asks = std::move(asks);
  b.last_trade_px = last;
  return b;
}

// What the fake venue does with a New.
enum class Venue { Accept, TimeOut, DuplicateOnRetry, NeverReached, UnknownOnCancel };

struct Call {
  OrderMsg::Kind kind;
  SymbolId symbol;
  Side side;
  Qty qty;
  Price price;
  TimeInForce tif;
};

// FakeClient + Context from the Python tests: accepts everything; with
// fill_every = k, every k-th New trades in full at its price at once.
class FakeCtx final : public OrderCtx {
 public:
  explicit FakeCtx(AccountId a, int rate_limit = 0, Venue venue = Venue::Accept, int fills = 0)
      : OrderCtx(a, 0, rate_limit), mode(venue), fill_every(fills) {}

  L2Book book(SymbolId s) override {
    auto it = books.find(s);
    return it == books.end() ? make_book(s, {}, {}) : it->second;
  }
  // An event as the drop copy delivers it: the venue's next sequence number.
  Event drop_copy(EventType t, uint8_t aux, OrderId id1, OrderId id2 = 0, Price px = 0, Qty qty = 0,
                  SymbolId sym = 0) {
    return ev(t, aux, sym, ++seq, id1, id2, px, qty);
  }
  size_t count(OrderMsg::Kind k) const {
    return static_cast<size_t>(std::count_if(calls.begin(), calls.end(), [k](const Call& c) { return c.kind == k; }));
  }

  std::map<SymbolId, L2Book> books;
  std::vector<Call> calls;
  Venue mode;
  int fill_every;
  SeqNo seq = 0;
  int news = 0;

 protected:
  std::vector<Event> submit(const OrderMsg& m) override {
    calls.push_back({m.kind, m.symbol, m.side, m.qty, m.price, m.tif});
    if (m.kind == OrderMsg::Cancel) {
      if (mode == Venue::UnknownOnCancel) return {ev(EventType::Rejected, kReUnknown, m.symbol, ++seq, m.order_id, 0, 0, 0)};
      return {ev(EventType::Cancelled, 0, m.symbol, ++seq, m.order_id, 0, 0, 1)};
    }
    switch (mode) {
      case Venue::TimeOut:
      case Venue::UnknownOnCancel:
        throw OutcomeUnknown("DEADLINE_EXCEEDED");
      case Venue::NeverReached:
        throw std::invalid_argument("symbol out of range");
      case Venue::DuplicateOnRetry:
        return {ev(EventType::Rejected, kReDup, m.symbol, ++seq, m.order_id, 0, 0, 0)};
      case Venue::Accept:
        break;
    }
    ++news;
    std::vector<Event> out{ev(EventType::Accepted, 0, m.symbol, ++seq, m.order_id, 0, m.price, m.qty)};
    if (fill_every && news % fill_every == 0)
      out.push_back(ev(EventType::Trade, static_cast<uint8_t>(m.side), m.symbol, ++seq, 999, m.order_id,
                       m.price ? m.price : 100, m.qty));
    else if (m.tif == TimeInForce::IOC)  // nothing to hit: the venue cancels the remainder
      out.push_back(ev(EventType::Cancelled, static_cast<uint8_t>(CancelReason::Ioc), m.symbol, ++seq, m.order_id, 0,
                       0, m.qty));
    return out;
  }
};

OrderId only_open(OrderCtx& c) {
  auto open = c.open_orders();
  EXPECT_EQ(open.size(), 1u);
  return open.empty() ? 0 : open.front().order_id;
}

// -- Account (test_account_bookkeeping_dedupes_and_marks and friends) ----------

TEST(BotAccount, DedupesAndMarks) {
  Account a(1);
  a.add_open({5, 0, Side::Buy, 100, 10, 0});
  const Event t = ev(EventType::Trade, 1, 0, 7, 5, 6, 100, 4);
  EXPECT_TRUE(a.apply(t));
  EXPECT_FALSE(a.apply(t));  // second delivery (drop copy) is ignored
  EXPECT_EQ(a.position(0), 4);
  EXPECT_EQ(a.find_open(5)->remaining(), 6);
  EXPECT_DOUBLE_EQ(a.pnl({{0, 101.0}}), 4.0);  // cash -400 + 4 x 101
  a.apply(ev(EventType::Trade, 1, 0, 8, 5, 9, 100, 6));
  EXPECT_FALSE(a.find_open(5));
  EXPECT_EQ(a.position(0), 10);
  EXPECT_EQ(a.counters().fills, 2u);
  EXPECT_EQ(a.counters().volume, 10u);
}

TEST(BotAccount, SameSeqOnTwoShardsIsTwoFills) {
  Account a(1);
  a.add_open({5, 0, Side::Buy, 100, 10, 0});
  a.add_open({6, 1, Side::Sell, 200, 10, 0});
  EXPECT_TRUE(a.apply(ev(EventType::Trade, 1, 0, 7, 5, 9, 100, 2)));
  EXPECT_TRUE(a.apply(ev(EventType::Trade, 1, 1, 7, 6, 9, 200, 3)));
  EXPECT_EQ(a.counters().fills, 2u);
  EXPECT_EQ(a.position(0), 2);
  EXPECT_EQ(a.position(1), -3);
  EXPECT_FALSE(a.apply(ev(EventType::Trade, 1, 1, 7, 6, 9, 200, 3)));  // a true duplicate still is
}

TEST(BotAccount, LateFillOnReplacedOrCancelledOrderStillCounts) {
  Account a(1);
  a.add_open({5, 0, Side::Buy, 100, 10, 0});
  EXPECT_TRUE(a.apply(ev(EventType::Replaced, 0, 0, 11, 5, 6, 101, 10)));  // response path first
  EXPECT_TRUE(a.apply(ev(EventType::Trade, 1, 0, 10, 5, 99, 100, 4)));     // drop copy, later
  EXPECT_EQ(a.counters().fills, 1u);
  EXPECT_EQ(a.position(0), 4);
  EXPECT_DOUBLE_EQ(a.pnl({}), -400.0);
  ASSERT_TRUE(a.find_open(6));
  EXPECT_EQ(a.find_open(6)->remaining(), 6);
  a.add_open({7, 1, Side::Sell, 200, 3, 0});
  a.apply(ev(EventType::Cancelled, 0, 1, 21, 7, 0, 0, 3));
  a.apply(ev(EventType::Trade, 1, 1, 20, 7, 98, 200, 2));
  EXPECT_EQ(a.counters().fills, 2u);
  EXPECT_EQ(a.position(1), -2);
}

TEST(BotAccount, RejectClosesOnlyAnOrderTheVenueDoesNotHold) {
  Account a(27);
  a.add_open({5, 0, Side::Buy, 100, 1, 0});
  a.add_open({6, 0, Side::Buy, 100, 1, 0});
  a.apply(ev(EventType::Rejected, kReDup, 0, 1, 6, 0, 0, 0));      // a retry of 6
  a.apply(ev(EventType::Rejected, kReUnknown, 0, 2, 5, 0, 0, 0));  // cancel of a gone 5
  auto open = a.open_orders();
  ASSERT_EQ(open.size(), 1u);
  EXPECT_EQ(open[0].order_id, 6u);
  EXPECT_EQ(a.counters().rejects, 2u);
  // A replace's reject names the replacement's NEW id: the original stays open.
  a.apply(ev(EventType::Rejected, kReBadReplaceQty, 0, 3, 77, 0, 0, 0));
  EXPECT_TRUE(a.find_open(6));
}

// -- OrderCtx: sends whose outcome is unknown (ladder run 47419440161) ----------

TEST(BotOrderCtx, RateLimitBlocksExcessSends) {
  FakeCtx c(11, /*rate_limit=*/5);
  std::vector<bool> sent;
  for (int i = 0; i < 8; ++i) sent.push_back(!c.buy(0, 1, 10).empty());
  EXPECT_EQ(sent, (std::vector<bool>{true, true, true, true, true, false, false, false}));
  EXPECT_EQ(c.state.counters().sent, 5u);
}

TEST(BotOrderCtx, TimedOutSendStaysOpenAndTheDropCopyResolvesIt) {
  FakeCtx c(21, 0, Venue::TimeOut);
  EXPECT_TRUE(c.buy(0, 3, 100).empty());
  const OrderId oid = only_open(c);
  EXPECT_TRUE(c.state.is_pending(oid));
  c.state.apply(c.drop_copy(EventType::Accepted, 0, oid, 0, 100, 3));
  EXPECT_EQ(c.state.pending_count(), 0u);
  c.state.apply(c.drop_copy(EventType::Trade, static_cast<uint8_t>(Side::Sell), oid, 999, 100, 2));
  EXPECT_EQ(c.state.counters().fills, 1u);
  EXPECT_EQ(c.position(0), 2);
  EXPECT_EQ(c.state.find_open(oid)->remaining(), 1);
  EXPECT_EQ(c.state.counters().rejects, 0u);
}

TEST(BotOrderCtx, RetryRejectedAsDuplicateKeepsTheFirstAttemptsOrder) {
  FakeCtx c(22, 0, Venue::DuplicateOnRetry);
  c.sell(0, 2, 105);
  const OrderId oid = only_open(c);  // the order the first attempt placed is still ours
  c.state.apply(c.drop_copy(EventType::Trade, static_cast<uint8_t>(Side::Buy), oid, 998, 105, 2));
  EXPECT_EQ(c.state.counters().fills, 1u);
  EXPECT_EQ(c.position(0), -2);
  EXPECT_TRUE(c.open_orders().empty());  // filled
}

TEST(BotOrderCtx, TimedOutSendTheShardNeverSawExpiresAndLateFillsStillCount) {
  FakeCtx c(23, 0, Venue::TimeOut);
  c.now = 50.0;
  c.buy(0, 1, 100);
  const OrderId oid = only_open(c);
  EXPECT_EQ(c.state.expire_pending(50.0 + OrderCtx::kPendingExpiryS - 0.1, OrderCtx::kPendingExpiryS), 0u);
  EXPECT_TRUE(c.state.find_open(oid));  // not yet
  EXPECT_EQ(c.state.expire_pending(50.0 + OrderCtx::kPendingExpiryS + 0.1, OrderCtx::kPendingExpiryS), 1u);
  EXPECT_TRUE(c.open_orders().empty());
  EXPECT_EQ(c.state.counters().unresolved, 1u);
  // Should it arrive after all, its fill is still this account's.
  c.state.apply(c.drop_copy(EventType::Trade, static_cast<uint8_t>(Side::Sell), oid, 997, 100, 1));
  EXPECT_EQ(c.state.counters().fills, 1u);
  EXPECT_EQ(c.position(0), 1);
}

TEST(BotOrderCtx, ATimedOutOrdersOwnTradeAsTheAggressorSettlesIt) {
  // A timed-out order that crossed on arrival may first be seen in a Trade, where it
  // is id2 (the aggressor), not id1. That Trade settles it as an Accepted would: it
  // is no longer pending, so expiry does not close it and count it unresolved.
  FakeCtx c(26, 0, Venue::TimeOut);
  c.now = 10.0;
  c.buy(0, 3, 100);
  const OrderId oid = only_open(c);
  ASSERT_TRUE(c.state.is_pending(oid));
  c.state.apply(c.drop_copy(EventType::Trade, static_cast<uint8_t>(Side::Buy), 996, oid, 100, 1));
  EXPECT_FALSE(c.state.is_pending(oid));
  EXPECT_EQ(c.state.expire_pending(10.0 + 3600, OrderCtx::kPendingExpiryS), 0u);
  EXPECT_EQ(c.state.counters().unresolved, 0u);
  EXPECT_EQ(c.position(0), 1);
}

TEST(BotOrderCtx, PendingOrdersExpireAfterThreeSubmitBudgets) {
  // The host's Submit budget is 2 s (bot_host.cpp); an order no event settled within
  // three of them was never seen by the shard. Same bound as the Python bots
  // (3 x the client timeout), so the two hosts reconcile alike.
  EXPECT_DOUBLE_EQ(OrderCtx::kPendingExpiryS, 6.0);
  FakeCtx c(27, 0, Venue::TimeOut);
  c.now = 50.0;
  c.buy(0, 1, 100);
  EXPECT_EQ(c.state.expire_pending(56.5, OrderCtx::kPendingExpiryS), 1u);
}

TEST(BotOrderCtx, SendThatFailsBeforeReachingTheVenueIsDropped) {
  FakeCtx c(24, 0, Venue::NeverReached);
  EXPECT_TRUE(c.buy(0, 1, 100).empty());
  EXPECT_TRUE(c.open_orders().empty());
  EXPECT_EQ(c.state.pending_count(), 0u);
  ASSERT_FALSE(c.last_logs().empty());
  EXPECT_NE(c.last_logs().back().find("send failed"), std::string::npos);
}

TEST(BotOrderCtx, CancelOfAPendingOrderWaitsForTheDropCopy) {
  FakeCtx c(25, 0, Venue::UnknownOnCancel);
  c.buy(0, 2, 100);
  const OrderId oid = only_open(c);
  EXPECT_TRUE(c.cancel(oid).empty());
  c.cancel_all();
  EXPECT_EQ(c.calls.size(), 1u);  // nothing sent for a pending order
  EXPECT_TRUE(c.state.find_open(oid));
  EXPECT_TRUE(c.state.is_pending(oid));
  c.state.apply(c.drop_copy(EventType::Accepted, 0, oid, 0, 100, 2));
  EXPECT_EQ(c.state.pending_count(), 0u);
  c.cancel(oid);  // settled: now it goes out
  ASSERT_EQ(c.calls.size(), 2u);
  EXPECT_EQ(c.calls[1].kind, OrderMsg::Cancel);
}

// A later part of the day (compete-week --parts): the orders, position and cash the
// logs carry in. A fill on an adopted order counts, moves the position from the carried
// one, and closes the order when it is done; another account's fill does not.
TEST(BotAccount, AdoptedOrdersFillAndCarryThePosition) {
  FakeCtx c(9);
  const OrderId resting = (OrderId{9} << 48) | 5;
  c.state.adopt({OpenOrder{resting, 0, Side::Buy, 100, 4, 1}}, {{0, 7}}, {{0, -700}});
  EXPECT_EQ(c.state.open_count(), 1u);
  EXPECT_EQ(c.state.position(0), 7);
  ASSERT_TRUE(c.state.apply(c.drop_copy(EventType::Trade, 0, resting, 777, 100, 2)));
  EXPECT_EQ(c.state.position(0), 9);
  EXPECT_EQ(c.state.counters().fills, 1u);
  EXPECT_EQ(c.state.open_count(), 1u);  // 1 + 2 of 4 filled
  ASSERT_TRUE(c.state.apply(c.drop_copy(EventType::Trade, 0, resting, 778, 100, 1)));
  EXPECT_EQ(c.state.open_count(), 0u);
  EXPECT_EQ(c.state.position(0), 10);
  EXPECT_DOUBLE_EQ(c.state.pnl({{0, 100.0}}), -700 - 300 + 10 * 100.0);
}

TEST(BotOrderCtx, OrderIdsCarryTheAccountAndIncrease) {
  FakeCtx c(300);
  c.buy(0, 1, 10);
  c.buy(0, 1, 11);
  auto open = c.open_orders();
  ASSERT_EQ(open.size(), 2u);
  EXPECT_EQ(account_of(open[0].order_id), 300u);
  EXPECT_LT(open[0].order_id, open[1].order_id);
  EXPECT_EQ(open[0].price, 10);
}

// -- strategies -----------------------------------------------------------------

TEST(BotStrategy, MarketMakerQuotesBothSidesAndRequotesOnMove) {
  FakeCtx c(7);
  MarketMaker mm(7, {0}, 1, /*half_spread=*/2, /*size=*/5, /*levels=*/2);
  c.books[0] = make_book(0, {{100, 5}}, {{102, 5}});
  mm.on_tick(c);
  ASSERT_EQ(c.calls.size(), 4u);
  std::vector<Price> bids, asks;
  for (const auto& k : c.calls) (k.side == Side::Buy ? bids : asks).push_back(k.price);
  std::sort(bids.begin(), bids.end());
  std::sort(asks.begin(), asks.end());
  EXPECT_EQ(bids, (std::vector<Price>{98, 99}));
  EXPECT_EQ(asks, (std::vector<Price>{103, 104}));
  c.calls.clear();
  mm.on_tick(c);  // unchanged mid: no churn
  EXPECT_TRUE(c.calls.empty());
  c.books[0] = make_book(0, {{104, 5}}, {{106, 5}});
  mm.on_tick(c);
  EXPECT_EQ(c.count(OrderMsg::Cancel), 4u);
  EXPECT_EQ(c.count(OrderMsg::New), 4u);
}

TEST(BotStrategy, MarketMakerSkewsWhenLong) {
  FakeCtx c(8);
  c.state.add_open({1, 0, Side::Buy, 100, 10, 0});
  c.state.apply(ev(EventType::Trade, 0, 0, 1000, 999, 1, 100, 10));
  ASSERT_EQ(c.position(0), 10);
  MarketMaker mm(8, {0}, 1, 2, 5, /*levels=*/1, 10'000, /*max_pos=*/10);
  c.books[0] = make_book(0, {{100, 5}}, {{102, 5}});
  mm.on_tick(c);  // at max long: no more bids, ask skewed down
  ASSERT_FALSE(c.calls.empty());
  for (const auto& k : c.calls) EXPECT_EQ(k.side, Side::Sell);
  EXPECT_LT(c.calls[0].price, 103);
}

TEST(BotStrategy, NoiseTraderIsMarketableAndBounded) {
  FakeCtx c(9);
  NoiseTrader nt(9, {0}, 1, /*p=*/1.0, /*max_size=*/3);
  c.books[0] = make_book(0, {{100, 5}}, {{101, 5}});
  for (int i = 0; i < 200; ++i) nt.on_tick(c);
  const size_t news = c.count(OrderMsg::New);
  ASSERT_GT(news, 0u);
  size_t ioc = 0;
  for (const auto& k : c.calls) {
    if (k.kind != OrderMsg::New) continue;
    EXPECT_GE(k.qty, 1);
    EXPECT_LE(k.qty, 3);
    if (k.tif == TimeInForce::IOC) {
      ++ioc;
      EXPECT_TRUE(k.price == 100 || k.price == 101);
    }
  }
  EXPECT_GT(ioc, news / 2);
  EXPECT_LE(c.open_orders().size(), 21u);
}

TEST(BotStrategy, MomentumEntersAfterStreakAndFlattens) {
  FakeCtx c(10, 0, Venue::Accept, /*fill_every=*/1);
  Momentum mo(10, {0}, 1, /*k=*/2, /*size=*/3);
  for (Price px : {100, 101, 102}) {
    c.books[0] = make_book(0, {{px - 1, 5}}, {{px + 1, 5}}, px);
    mo.on_tick(c);
  }
  EXPECT_EQ(c.position(0), 3);
  c.books[0] = make_book(0, {{101, 5}}, {{103, 5}}, 101);  // streak breaks
  mo.on_tick(c);
  EXPECT_EQ(c.position(0), 0);
}

TEST(BotStrategy, MeanReversionSellsAboveTheBandAndFlattensBack) {
  FakeCtx c(12, 0, Venue::Accept, 1);
  MeanReversion mr(12, {0}, 1, /*band=*/2.0, /*alpha=*/0.05, /*size=*/2);
  c.books[0] = make_book(0, {{99, 5}}, {{101, 5}});  // mid 100 seeds the average
  mr.on_tick(c);
  EXPECT_TRUE(c.calls.empty());
  c.books[0] = make_book(0, {{109, 5}}, {{111, 5}});  // mid 110: 10 above
  mr.on_tick(c);
  ASSERT_EQ(c.calls.size(), 1u);
  EXPECT_EQ(c.calls[0].side, Side::Sell);
  EXPECT_EQ(c.calls[0].price, 109);
  EXPECT_EQ(c.calls[0].tif, TimeInForce::IOC);
  EXPECT_EQ(c.position(0), -2);
  // Average is now 100.5; a mid within half the band flattens.
  c.books[0] = make_book(0, {{100, 5}}, {{102, 5}});
  mr.on_tick(c);
  EXPECT_EQ(c.position(0), 0);
}

TEST(BotStrategy, ArbBuysTheCheapSymbolAndSellsTheRichOne) {
  FakeCtx c(13);
  CrossSymbolArb arb(13, 0, 1, 1, /*edge=*/2, /*size=*/2);
  c.books[0] = make_book(0, {{98, 5}}, {{100, 1}});
  c.books[1] = make_book(1, {{103, 5}}, {{105, 5}});
  arb.on_tick(c);
  ASSERT_EQ(c.calls.size(), 2u);
  EXPECT_EQ(c.calls[0].symbol, 0u);
  EXPECT_EQ(c.calls[0].side, Side::Buy);
  EXPECT_EQ(c.calls[0].price, 100);
  EXPECT_EQ(c.calls[0].qty, 1);  // capped by the size at the touch
  EXPECT_EQ(c.calls[1].symbol, 1u);
  EXPECT_EQ(c.calls[1].side, Side::Sell);
  EXPECT_EQ(c.calls[1].price, 103);
  c.calls.clear();
  c.books[1] = make_book(1, {{101, 5}}, {{105, 5}});  // edge 1 < 2: nothing
  arb.on_tick(c);
  EXPECT_TRUE(c.calls.empty());
}

TEST(BotStrategy, ArbFlattensALegThatFilledAlone) {
  FakeCtx c(14);
  c.state.add_open({1, 1, Side::Sell, 103, 2, 0});
  c.state.apply(ev(EventType::Trade, 0, 1, 1000, 999, 1, 103, 2));  // short 2 of symbol 1 only
  CrossSymbolArb arb(14, 0, 1, 1, 2);
  c.books[0] = make_book(0, {{98, 5}}, {{100, 5}});
  c.books[1] = make_book(1, {{103, 5}}, {{105, 5}});
  arb.on_tick(c);
  ASSERT_EQ(c.calls.size(), 1u);
  EXPECT_EQ(c.calls[0].side, Side::Buy);
  EXPECT_EQ(c.calls[0].qty, 2);
  EXPECT_EQ(c.calls[0].symbol, 1u);  // the leg that is short
  EXPECT_EQ(c.calls[0].price, 105);
}

TEST(BotStrategy, MakeBotHostsTheFiveKindsDeterministically) {
  for (const char* kind : {"mm", "noise", "momo", "meanrev", "arb"}) {
    auto run = [&](uint64_t seed) {
      FakeCtx c(40, 0, Venue::Accept, 3);
      auto bot = make_bot(kind, 40, 4, seed);
      EXPECT_EQ(bot->name, kind);
      for (int i = 0; i < 60; ++i) {
        const Price px = 100 + (i % 7) - (i % 3);
        for (SymbolId s = 0; s < 4; ++s)
          c.books[s] = make_book(s, {{px - 1 - s, 5}}, {{px + 1 + 2 * s, 5}}, px + (i % 5 == 0 ? s : 0));
        bot->on_tick(c);
      }
      std::vector<std::tuple<int, SymbolId, int, Qty, Price>> out;
      for (const auto& k : c.calls)
        out.emplace_back(k.kind, k.symbol, static_cast<int>(k.side), k.qty, k.price);
      return out;
    };
    EXPECT_EQ(run(7), run(7)) << kind;
  }
  EXPECT_THROW(make_bot("flood", 1, 4, 1), std::invalid_argument);
  EXPECT_THROW(make_bot("fix", 1, 4, 1), std::invalid_argument);
}

// -- book and websocket frames ---------------------------------------------------

TEST(BotBook, LevelsTradesAndMid) {
  L2Book b;
  b.apply(kMdSnapshot, 0, 100, 5, 1);
  b.apply(kMdSnapshot, 1, 103, 4, 2);
  b.apply(kMdLevel, 0, 101, 2, 3);
  EXPECT_EQ(*b.best_bid(), 101);
  b.apply(kMdLevel, 0, 101, 0, 4);  // qty 0 removes the level
  EXPECT_EQ(*b.best_bid(), 100);
  EXPECT_DOUBLE_EQ(*b.mid(), 101.5);
  b.apply(kMdTrade, 0, 102, 1, 5);
  EXPECT_EQ(*b.last_trade_px, 102);
  EXPECT_EQ(b.last_seq, 5u);
  EXPECT_EQ(b.updates, 5u);
  EXPECT_EQ(L2Book::at(b.asks, 103), 4);
  EXPECT_EQ(L2Book::at(b.asks, 104), 0);
}

TEST(BotWsFrame, ParsesTheGatewaysFrames) {
  auto begin = parse_ws_frame(R"({"t":"snapshot_begin","s":3,"seq":123})");
  ASSERT_TRUE(begin);
  EXPECT_EQ(begin->kind, WsMsg::Begin);
  EXPECT_EQ(begin->symbol, 3u);
  EXPECT_EQ(begin->seq, 123u);

  auto l2 = parse_ws_frame(R"({"t":"l2","s":1,"seq":124,"side":"s","px":100500,"qty":300})");
  ASSERT_TRUE(l2);
  EXPECT_EQ(l2->kind, WsMsg::Md);
  EXPECT_EQ(l2->mtype, kMdLevel);
  EXPECT_EQ(l2->side, 1u);
  EXPECT_EQ(l2->price, 100500);
  EXPECT_EQ(l2->qty, 300);

  auto snap = parse_ws_frame(R"({"t": "snap", "s": 0, "seq": 5, "side": "b", "px": 99, "qty": 0})");
  ASSERT_TRUE(snap);
  EXPECT_EQ(snap->mtype, kMdSnapshot);
  EXPECT_EQ(snap->side, 0u);
  EXPECT_EQ(snap->qty, 0);

  auto trade = parse_ws_frame(R"({"t":"trade","s":2,"seq":9,"side":"b","px":101,"qty":7})");
  ASSERT_TRUE(trade);
  EXPECT_EQ(trade->mtype, kMdTrade);

  EXPECT_FALSE(parse_ws_frame(R"({"t":"heartbeat"})"));
  EXPECT_FALSE(parse_ws_frame(R"({"t":"snapshot_end","s":0,"seq":5})"));
  EXPECT_FALSE(parse_ws_frame("not json"));
}

}  // namespace
