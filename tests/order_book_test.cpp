// Order book semantics, run against both level containers via typed tests.
#include "exchange/order_book.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <random>
#include <vector>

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
Message market(OrderId id, Side side, Qty qty, AccountId acct = 1) {
  return limit(id, side, 0, qty, acct);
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

template <class Book>
struct Fixture : ::testing::Test {
  Book book{0};
  EventSink out;

  // Applies, checks invariants, returns only the events from this call.
  std::vector<Event> apply(const Message& m) {
    size_t before = out.events.size();
    book.apply(m, out);
    EXPECT_TRUE(book.check_invariants());
    return {out.events.begin() + static_cast<std::ptrdiff_t>(before), out.events.end()};
  }
};

using Books = ::testing::Types<MapBook, FastBook>;
TYPED_TEST_SUITE(Fixture, Books);

// The reserves a book reports are its containers' own: the pool holds initial_orders
// before it grows and the id map has 2 x initial_ids slots (rounded up to a power of
// two; it doubles when an insert would pass half full). The diagnosis's reserve arm reads these.
TYPED_TEST(Fixture, ReservesComeFromTheConfigAndGrowOnlyWhenFull) {
  // By default the pool reserves 65,536 orders and the id map starts at 1,024 (2,048
  // slots): the two sizes are set apart (types.h).
  EXPECT_EQ(BookConfig{}.initial_orders, size_t{1} << 16);
  EXPECT_EQ(BookConfig{}.initial_ids, size_t{1} << 10);
  EXPECT_EQ(this->book.pool_capacity(), BookConfig{}.initial_orders);
  EXPECT_EQ(this->book.id_slots(), 2 * BookConfig{}.initial_ids);
  BookConfig big;
  big.initial_ids = 1 << 16;  // what --initial-orders 65536 gives: the reserve before 2026-12-30
  EXPECT_EQ(TypeParam(0, big).id_slots(), size_t{1} << 17);
  BookConfig cfg;
  cfg.initial_orders = 1024;
  TypeParam small(0, cfg);
  EXPECT_EQ(small.pool_capacity(), 1024u);
  EXPECT_EQ(small.id_slots(), 2048u);
  EventSink sink;
  for (uint64_t id = 1; id <= 1024; ++id) small.apply(limit(id, Side::Buy, 100, 1), sink);
  EXPECT_EQ(small.pool_capacity(), 1024u);  // 1,024 resting: no growth yet
  EXPECT_EQ(small.id_slots(), 2048u);
  small.apply(limit(1025, Side::Buy, 100, 1), sink);
  EXPECT_GT(small.pool_capacity(), 1024u);
  EXPECT_EQ(small.id_slots(), 4096u);
}

// What `exchange_server --book-stats` compares: a book inside its reserve keeps the pool
// capacity and id slots it was built with, and its pool size is the most orders resting
// at once (freed slots are reused first); one order past the reserve changes both.
TYPED_TEST(Fixture, CapacityAndSlotsChangeOnlyPastTheReserve) {
  BookConfig cfg;
  cfg.initial_orders = 1024;
  TypeParam small(0, cfg);
  const size_t cap0 = small.pool_capacity(), slots0 = small.id_slots();
  EXPECT_EQ(cap0, 1024u);
  EXPECT_EQ(slots0, 2048u);
  EXPECT_EQ(small.pool_size(), 0u);
  EventSink sink;
  for (uint64_t id = 1; id <= 1024; ++id) small.apply(limit(id, Side::Buy, 100, 1), sink);
  EXPECT_EQ(small.pool_size(), 1024u);  // exactly full: nothing has grown
  EXPECT_EQ(small.pool_capacity(), cap0);
  EXPECT_EQ(small.id_slots(), slots0);
  // Cancel 10 and rest 10 new: the freed slots are reused, so nothing moves.
  for (uint64_t id = 1; id <= 10; ++id) small.apply(cancel(id), sink);
  for (uint64_t id = 2001; id <= 2010; ++id) small.apply(limit(id, Side::Buy, 100, 1), sink);
  EXPECT_EQ(small.pool_size(), 1024u);
  EXPECT_EQ(small.open_orders(), 1024u);
  EXPECT_EQ(small.pool_capacity(), cap0);
  EXPECT_EQ(small.id_slots(), slots0);
  small.apply(limit(3000, Side::Buy, 100, 1), sink);  // the 1,025th resting order
  EXPECT_EQ(small.pool_size(), 1025u);
  EXPECT_GT(small.pool_capacity(), cap0);  // the pool reallocated
  EXPECT_GT(small.id_slots(), slots0);     // and the id map doubled (past half full)
}

// The id map's starting size changes no output. The same 52,000 messages (12,000 rests
// first, so a 2,048-slot start doubles 4 times, then 40,000 of rests, cancels, replaces,
// crosses, reused and unknown ids) go to a book that starts small and one that starts at
// 65,536: the two give the same events, end with the same resting orders, and keep their
// invariants.
TYPED_TEST(Fixture, IdMapStartingSizeChangesNoEvent) {
  BookConfig small_cfg, big_cfg;
  big_cfg.initial_ids = 1 << 16;
  TypeParam small(0, small_cfg), big(0, big_cfg);
  EventSink a, b;
  std::mt19937_64 rng(20261230);
  uint64_t next_id = 1;
  for (; next_id <= 12000; ++next_id) {  // bids 900..999, asks 1001..1100: nothing crosses
    const bool buy = next_id % 2;
    const Price px =
        buy ? 900 + static_cast<Price>(next_id % 100) : 1001 + static_cast<Price>(next_id % 100);
    const Message m = limit(next_id, buy ? Side::Buy : Side::Sell, px, 5);
    small.apply(m, a);
    big.apply(m, b);
  }
  EXPECT_EQ(small.open_orders(), 12000u);
  EXPECT_EQ(small.id_slots(), size_t{1} << 15);  // 2,048 slots doubled 4 times
  for (int i = 0; i < 40000; ++i) {
    const uint64_t r = rng();
    const Side side = (r & 1) ? Side::Buy : Side::Sell;
    // bids 900..1000 and asks 1000..1100: mostly resting, some crossing at 1000
    const Price px = side == Side::Buy ? 900 + static_cast<Price>((r >> 8) % 101)
                                       : 1000 + static_cast<Price>((r >> 8) % 101);
    // one of the last 5,000 ids handed out (it may have filled or been cancelled already)
    const uint64_t recent = next_id - 1 - (r >> 32) % std::min<uint64_t>(next_id, 5000);
    const Qty qty = 1 + static_cast<Qty>((r >> 40) % 9);
    Message m;
    switch ((r >> 24) % 10) {
      case 0:
      case 1:  // cancel a recent id
        m = cancel(recent);
        break;
      case 2:  // replace a recent id with a fresh one
        m = replace(recent, next_id, px, qty);
        ++next_id;
        break;
      case 3:  // a reused id: the duplicate check must reject it in both books
        m = limit(1 + (r >> 32) % next_id, side, px, 1);
        break;
      default:
        m = limit(next_id, side, px, qty);
        ++next_id;
    }
    small.apply(m, a);
    big.apply(m, b);
  }
  ASSERT_EQ(a.events.size(), b.events.size());
  size_t differ = 0;
  for (size_t i = 0; i < a.events.size(); ++i) {
    const Event &x = a.events[i], &y = b.events[i];
    differ += x.type != y.type || x.aux != y.aux || x.symbol != y.symbol || x.seq != y.seq ||
              x.id1 != y.id1 || x.id2 != y.id2 || x.price != y.price || x.qty != y.qty;
  }
  EXPECT_EQ(differ, 0u);
  size_t rejects = 0;
  for (const Event& e : a.events) rejects += e.type == EventType::Rejected;
  EXPECT_GT(rejects, 1000u);  // the reused ids and unknown cancels were exercised
  EXPECT_EQ(big.id_slots(), size_t{1} << 17);
  EXPECT_EQ(small.open_orders(), big.open_orders());
  const auto ra = small.resting(), rb = big.resting();
  ASSERT_EQ(ra.size(), rb.size());
  for (size_t i = 0; i < ra.size(); ++i) {
    EXPECT_EQ(ra[i].id, rb[i].id);
    EXPECT_EQ(ra[i].remaining, rb[i].remaining);
  }
  EXPECT_TRUE(small.check_invariants());
  EXPECT_TRUE(big.check_invariants());
}

// A restore into a default book (an id map that starts at 1,024) of 5,000 resting orders
// grows the map while it restores, and every restored id is found afterwards: a cancel of
// each one is accepted, and a new order reusing one is rejected as a duplicate.
TYPED_TEST(Fixture, RestoreOfMoreOrdersThanTheIdMapStartsWithFindsEveryId) {
  BookConfig big_cfg;
  big_cfg.initial_ids = 1 << 16;
  TypeParam src(0, big_cfg);
  EventSink sink;
  for (uint64_t id = 1; id <= 5000; ++id)
    src.apply(
        limit(id * 7, id % 2 ? Side::Buy : Side::Sell,
              id % 2 ? 900 + static_cast<Price>(id % 50) : 1100 + static_cast<Price>(id % 50), 3),
        sink);
  const auto orders = src.resting();
  ASSERT_EQ(orders.size(), 5000u);
  TypeParam dst(0);
  ASSERT_EQ(dst.id_slots(), 2 * BookConfig{}.initial_ids);
  ASSERT_TRUE(dst.restore_resting(orders));
  EXPECT_GE(dst.id_slots(), size_t{1} << 14);  // grew from 2,048 slots during the restore
  EXPECT_EQ(dst.open_orders(), 5000u);
  EventSink out;
  dst.apply(limit(7, Side::Buy, 900, 1), out);  // a restored id: a duplicate
  ASSERT_EQ(out.events.size(), 1u);
  EXPECT_EQ(out.events[0].type, EventType::Rejected);
  EXPECT_EQ(out.events[0].aux, static_cast<uint8_t>(RejectReason::DuplicateOrder));
  out.events.clear();
  for (uint64_t id = 1; id <= 5000; ++id) dst.apply(cancel(id * 7), out);
  ASSERT_EQ(out.events.size(), 5000u);
  for (const Event& e : out.events) EXPECT_EQ(e.type, EventType::Cancelled);
  EXPECT_EQ(dst.open_orders(), 0u);
  EXPECT_TRUE(dst.check_invariants());
}

TYPED_TEST(Fixture, EmptyBookRestsLimitOrder) {
  auto ev = this->apply(limit(1, Side::Buy, 100, 10));
  ASSERT_EQ(ev.size(), 1u);
  EXPECT_EQ(ev[0].type, EventType::Accepted);
  EXPECT_EQ(ev[0].id1, 1u);
  EXPECT_EQ(ev[0].seq, 1u);
  EXPECT_TRUE(this->book.has_bid());
  EXPECT_FALSE(this->book.has_ask());
  EXPECT_EQ(this->book.best_bid(), 100);
  EXPECT_EQ(this->book.best_bid_qty(), 10);
}

TYPED_TEST(Fixture, MarketOrderOnEmptyBookIsCancelled) {
  auto ev = this->apply(market(1, Side::Sell, 5));
  ASSERT_EQ(ev.size(), 2u);
  EXPECT_EQ(ev[0].type, EventType::Accepted);
  EXPECT_EQ(ev[1].type, EventType::Cancelled);
  EXPECT_EQ(ev[1].aux, static_cast<uint8_t>(CancelReason::MarketRemainder));
  EXPECT_EQ(ev[1].qty, 5);
  EXPECT_EQ(this->book.open_orders(), 0u);
}

TYPED_TEST(Fixture, FullFillAtMakerPrice) {
  this->apply(limit(1, Side::Sell, 101, 10, 1));
  auto ev = this->apply(limit(2, Side::Buy, 105, 10, 2));  // crosses, pays 101
  ASSERT_EQ(ev.size(), 2u);
  EXPECT_EQ(ev[1].type, EventType::Trade);
  EXPECT_EQ(ev[1].id1, 1u);  // maker
  EXPECT_EQ(ev[1].id2, 2u);  // taker
  EXPECT_EQ(ev[1].price, 101);
  EXPECT_EQ(ev[1].qty, 10);
  EXPECT_EQ(ev[1].aux, static_cast<uint8_t>(Side::Buy));
  EXPECT_FALSE(this->book.has_ask());
  EXPECT_FALSE(this->book.has_bid());
}

TYPED_TEST(Fixture, PartialFillRestsRemainder) {
  this->apply(limit(1, Side::Sell, 101, 4, 1));
  auto ev = this->apply(limit(2, Side::Buy, 101, 10, 2));
  ASSERT_EQ(ev.size(), 2u);
  EXPECT_EQ(ev[1].type, EventType::Trade);
  EXPECT_EQ(ev[1].qty, 4);
  EXPECT_TRUE(this->book.has_bid());
  EXPECT_EQ(this->book.best_bid_qty(), 6);
  EXPECT_FALSE(this->book.has_ask());
  const Order* o = this->book.find(2);
  ASSERT_NE(o, nullptr);
  EXPECT_EQ(o->remaining, 6);
  EXPECT_EQ(o->filled, 4);
}

TYPED_TEST(Fixture, PartialFillOfRestingOrder) {
  this->apply(limit(1, Side::Buy, 100, 10, 1));
  auto ev = this->apply(limit(2, Side::Sell, 100, 3, 2));
  ASSERT_EQ(ev.size(), 2u);
  EXPECT_EQ(ev[1].qty, 3);
  EXPECT_EQ(this->book.best_bid_qty(), 7);
  EXPECT_EQ(this->book.find(1)->remaining, 7);
  EXPECT_EQ(this->book.find(2), nullptr);
}

TYPED_TEST(Fixture, PriceTimePriority) {
  this->apply(limit(1, Side::Sell, 102, 5, 1));
  this->apply(limit(2, Side::Sell, 101, 5, 1));  // better price, later time
  this->apply(limit(3, Side::Sell, 101, 5, 1));  // same price, later
  auto ev = this->apply(market(4, Side::Buy, 12, 2));
  ASSERT_EQ(ev.size(), 4u);
  EXPECT_EQ(ev[1].id1, 2u);
  EXPECT_EQ(ev[1].price, 101);
  EXPECT_EQ(ev[2].id1, 3u);
  EXPECT_EQ(ev[2].price, 101);
  EXPECT_EQ(ev[3].id1, 1u);
  EXPECT_EQ(ev[3].price, 102);
  EXPECT_EQ(ev[3].qty, 2);
  EXPECT_EQ(this->book.best_ask_qty(), 3);
}

TYPED_TEST(Fixture, SweepsMultipleLevelsWithPriceImprovement) {
  this->apply(limit(1, Side::Buy, 100, 5, 1));
  this->apply(limit(2, Side::Buy, 99, 5, 1));
  this->apply(limit(3, Side::Buy, 98, 5, 1));
  // Limit sell at 99 trades the 100 and 99 levels at their own prices, rests the rest.
  auto ev = this->apply(limit(4, Side::Sell, 99, 12, 2));
  ASSERT_EQ(ev.size(), 3u);
  EXPECT_EQ(ev[1].price, 100);
  EXPECT_EQ(ev[2].price, 99);
  EXPECT_TRUE(this->book.has_ask());
  EXPECT_EQ(this->book.best_ask(), 99);
  EXPECT_EQ(this->book.best_ask_qty(), 2);
  EXPECT_EQ(this->book.best_bid(), 98);
}

TYPED_TEST(Fixture, IocWithNoLiquidityIsCancelled) {
  auto ev = this->apply(limit(1, Side::Buy, 100, 10, 1, TimeInForce::IOC));
  ASSERT_EQ(ev.size(), 2u);
  EXPECT_EQ(ev[1].type, EventType::Cancelled);
  EXPECT_EQ(ev[1].aux, static_cast<uint8_t>(CancelReason::Ioc));
  EXPECT_FALSE(this->book.has_bid());
}

TYPED_TEST(Fixture, IocPartialFillCancelsRemainder) {
  this->apply(limit(1, Side::Sell, 100, 4, 1));
  auto ev = this->apply(limit(2, Side::Buy, 100, 10, 2, TimeInForce::IOC));
  ASSERT_EQ(ev.size(), 3u);
  EXPECT_EQ(ev[1].type, EventType::Trade);
  EXPECT_EQ(ev[2].type, EventType::Cancelled);
  EXPECT_EQ(ev[2].qty, 6);
  EXPECT_EQ(this->book.open_orders(), 0u);
}

TYPED_TEST(Fixture, MarketOrderPartialThenCancelled) {
  this->apply(limit(1, Side::Sell, 100, 4, 1));
  auto ev = this->apply(market(2, Side::Buy, 10, 2));
  ASSERT_EQ(ev.size(), 3u);
  EXPECT_EQ(ev[2].type, EventType::Cancelled);
  EXPECT_EQ(ev[2].aux, static_cast<uint8_t>(CancelReason::MarketRemainder));
  EXPECT_EQ(ev[2].qty, 6);
}

TYPED_TEST(Fixture, SelfTradeCancelsRestingAndContinues) {
  this->apply(limit(1, Side::Sell, 100, 5, 7));  // account 7
  this->apply(limit(2, Side::Sell, 100, 5, 8));  // account 8
  auto ev = this->apply(limit(3, Side::Buy, 100, 5, 7));  // account 7 again
  ASSERT_EQ(ev.size(), 3u);
  EXPECT_EQ(ev[1].type, EventType::Cancelled);
  EXPECT_EQ(ev[1].id1, 1u);
  EXPECT_EQ(ev[1].aux, static_cast<uint8_t>(CancelReason::SelfTrade));
  EXPECT_EQ(ev[2].type, EventType::Trade);
  EXPECT_EQ(ev[2].id1, 2u);
  EXPECT_EQ(this->book.open_orders(), 0u);
}

TYPED_TEST(Fixture, SelfTradeOnlyRestsRemainder) {
  this->apply(limit(1, Side::Sell, 100, 5, 7));
  auto ev = this->apply(limit(2, Side::Buy, 100, 5, 7));
  ASSERT_EQ(ev.size(), 2u);
  EXPECT_EQ(ev[1].type, EventType::Cancelled);
  EXPECT_TRUE(this->book.has_bid());
  EXPECT_FALSE(this->book.has_ask());
  EXPECT_EQ(this->book.find(2)->remaining, 5);
}

TYPED_TEST(Fixture, CancelRestingOrder) {
  this->apply(limit(1, Side::Buy, 100, 10));
  this->apply(limit(2, Side::Buy, 100, 10));
  auto ev = this->apply(cancel(1));
  ASSERT_EQ(ev.size(), 1u);
  EXPECT_EQ(ev[0].type, EventType::Cancelled);
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(CancelReason::User));
  EXPECT_EQ(ev[0].qty, 10);
  EXPECT_EQ(this->book.best_bid_qty(), 10);
  EXPECT_EQ(this->book.open_orders(), 1u);
  ev = this->apply(cancel(2));
  EXPECT_FALSE(this->book.has_bid());
}

TYPED_TEST(Fixture, CancelUnknownOrFilledIsRejected) {
  auto ev = this->apply(cancel(99));
  ASSERT_EQ(ev.size(), 1u);
  EXPECT_EQ(ev[0].type, EventType::Rejected);
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::UnknownOrder));
  this->apply(limit(1, Side::Sell, 100, 5, 1));
  this->apply(market(2, Side::Buy, 5, 2));
  ev = this->apply(cancel(1));
  EXPECT_EQ(ev[0].type, EventType::Rejected);
  ev = this->apply(cancel(2));
  EXPECT_EQ(ev[0].type, EventType::Rejected);
}

TYPED_TEST(Fixture, CancelMiddleOfQueuePreservesOrder) {
  this->apply(limit(1, Side::Sell, 100, 1, 1));
  this->apply(limit(2, Side::Sell, 100, 1, 1));
  this->apply(limit(3, Side::Sell, 100, 1, 1));
  this->apply(cancel(2));
  auto ev = this->apply(market(4, Side::Buy, 2, 2));
  ASSERT_EQ(ev.size(), 3u);
  EXPECT_EQ(ev[1].id1, 1u);
  EXPECT_EQ(ev[2].id1, 3u);
}

TYPED_TEST(Fixture, RejectsDuplicateBadQtyBadPriceOutOfBand) {
  this->apply(limit(1, Side::Buy, 100, 10));
  auto ev = this->apply(limit(1, Side::Buy, 100, 10));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::DuplicateOrder));
  ev = this->apply(limit(2, Side::Buy, 100, 0));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::BadQty));
  ev = this->apply(limit(3, Side::Buy, -5, 1));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::BadPrice));
  ev = this->apply(limit(4, Side::Buy, (1 << 16) + 1, 1));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::PriceOutOfBand));
  ev = this->apply(limit(5, Side::Buy, 0, 1));  // id 0 is reserved
  EXPECT_EQ(ev[0].type, EventType::Accepted);     // price 0 = market, fine
  ev = this->apply(limit(0, Side::Buy, 100, 1));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::DuplicateOrder));
  EXPECT_EQ(this->book.open_orders(), 1u);
}

TYPED_TEST(Fixture, ReplaceQtyDownKeepsPriority) {
  this->apply(limit(1, Side::Sell, 100, 10, 1));
  this->apply(limit(2, Side::Sell, 100, 10, 1));
  auto ev = this->apply(replace(1, 11, 100, 4));
  ASSERT_EQ(ev.size(), 1u);
  EXPECT_EQ(ev[0].type, EventType::Replaced);
  EXPECT_EQ(ev[0].id1, 1u);
  EXPECT_EQ(ev[0].id2, 11u);
  EXPECT_EQ(this->book.find(1), nullptr);
  EXPECT_EQ(this->book.find(11)->remaining, 4);
  EXPECT_EQ(this->book.best_ask_qty(), 14);
  ev = this->apply(market(3, Side::Buy, 1, 2));
  EXPECT_EQ(ev[1].id1, 11u);  // still first in queue
}

TYPED_TEST(Fixture, ReplaceQtyUpLosesPriority) {
  this->apply(limit(1, Side::Sell, 100, 10, 1));
  this->apply(limit(2, Side::Sell, 100, 10, 1));
  this->apply(replace(1, 11, 100, 12));
  auto ev = this->apply(market(3, Side::Buy, 1, 2));
  EXPECT_EQ(ev[1].id1, 2u);  // order 2 is now first
  EXPECT_EQ(this->book.best_ask_qty(), 21);
}

TYPED_TEST(Fixture, ReplacePriceCrossesAndTrades) {
  this->apply(limit(1, Side::Sell, 105, 10, 1));
  this->apply(limit(2, Side::Buy, 100, 10, 2));
  auto ev = this->apply(replace(2, 22, 105, 10));
  ASSERT_EQ(ev.size(), 2u);
  EXPECT_EQ(ev[0].type, EventType::Replaced);
  EXPECT_EQ(ev[1].type, EventType::Trade);
  EXPECT_EQ(ev[1].id2, 22u);
  EXPECT_EQ(ev[1].price, 105);
  EXPECT_EQ(this->book.open_orders(), 0u);
}

TYPED_TEST(Fixture, ReplaceAfterPartialFillCarriesFilled) {
  this->apply(limit(1, Side::Sell, 100, 10, 1));
  this->apply(market(2, Side::Buy, 3, 2));  // order 1 now filled 3, remaining 7
  auto ev = this->apply(replace(1, 11, 100, 5));  // total 5 -> remaining 2
  EXPECT_EQ(this->book.find(11)->remaining, 2);
  EXPECT_EQ(this->book.find(11)->filled, 3);
  ev = this->apply(replace(11, 12, 100, 3));  // total 3 <= filled 3 -> reject
  EXPECT_EQ(ev[0].type, EventType::Rejected);
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::BadReplaceQty));
  ev = this->apply(replace(11, 12, 101, 20));  // price change, remaining 17
  EXPECT_EQ(this->book.find(12)->remaining, 17);
  EXPECT_EQ(this->book.find(12)->filled, 3);
  EXPECT_EQ(this->book.best_ask(), 101);
}

TYPED_TEST(Fixture, ReplaceRejects) {
  auto ev = this->apply(replace(1, 2, 100, 5));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::UnknownOrder));
  this->apply(limit(1, Side::Buy, 100, 5));
  this->apply(limit(2, Side::Buy, 100, 5));
  ev = this->apply(replace(1, 2, 100, 5));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::DuplicateOrder));
  ev = this->apply(replace(1, 3, 0, 5));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::BadPrice));
  ev = this->apply(replace(1, 3, (1 << 16) + 5, 5));
  EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::PriceOutOfBand));
  EXPECT_EQ(this->book.open_orders(), 2u);
}

TYPED_TEST(Fixture, SequenceNumbersAreContiguous) {
  this->apply(limit(1, Side::Sell, 100, 5, 1));
  this->apply(limit(2, Side::Buy, 100, 5, 2));
  this->apply(cancel(1));
  for (size_t i = 0; i < this->out.events.size(); ++i) EXPECT_EQ(this->out.events[i].seq, i + 1);
}

TYPED_TEST(Fixture, BestPriceTrackingAcrossManyLevels) {
  // Exercises the bitmap scans in ArrayLevels across word and summary boundaries.
  std::vector<Price> prices = {1, 63, 64, 65, 4095, 4096, 4097, 30000, 65536};
  OrderId id = 1;
  for (Price p : prices) this->apply(limit(id++, Side::Sell, p, 1, 1));
  for (size_t i = 0; i < prices.size(); ++i) {
    EXPECT_EQ(this->book.best_ask(), prices[i]);
    this->apply(cancel(static_cast<OrderId>(i + 1)));
  }
  EXPECT_FALSE(this->book.has_ask());
  for (Price p : prices) this->apply(limit(id++, Side::Buy, p, 1, 1));
  for (size_t i = prices.size(); i-- > 0;) {
    EXPECT_EQ(this->book.best_bid(), prices[i]);
    this->apply(cancel(static_cast<OrderId>(prices.size() + i + 1)));
  }
  EXPECT_FALSE(this->book.has_bid());
}

// The two containers must produce identical event logs on random flow.
TEST(OrderBookDifferential, MapAndArrayAgree) {
  MapBook a(0);
  FastBook b(0);
  EventSink oa, ob;
  std::mt19937_64 rng(7);
  std::vector<OrderId> live;
  OrderId next = 1;
  for (int i = 0; i < 200000; ++i) {
    int r = static_cast<int>(rng() % 100);
    Message m;
    if (r < 60 || live.empty()) {
      Side s = rng() % 2 ? Side::Buy : Side::Sell;
      Price px = 1000 + static_cast<Price>(rng() % 41) - 20;
      Qty q = 1 + static_cast<Qty>(rng() % 50);
      AccountId acct = 1 + static_cast<AccountId>(rng() % 5);
      TimeInForce tif = rng() % 10 == 0 ? TimeInForce::IOC : TimeInForce::GTC;
      m = rng() % 15 == 0 ? market(next, s, q, acct) : limit(next, s, px, q, acct, tif);
      live.push_back(next++);
    } else if (r < 85) {
      size_t k = rng() % live.size();
      m = cancel(live[k]);
      live[k] = live.back();
      live.pop_back();
    } else {
      size_t k = rng() % live.size();
      Price px = 1000 + static_cast<Price>(rng() % 41) - 20;
      Qty q = 1 + static_cast<Qty>(rng() % 60);
      m = replace(live[k], next, px, q);
      live[k] = next++;
    }
    size_t before = oa.events.size();
    a.apply(m, oa);
    b.apply(m, ob);
    ASSERT_EQ(oa.events.size(), ob.events.size()) << "at message " << i;
    ASSERT_EQ(std::memcmp(oa.events.data() + before, ob.events.data() + before,
                          (oa.events.size() - before) * sizeof(Event)),
              0)
        << "at message " << i;
    if (i % 5000 == 0) {
      ASSERT_TRUE(a.check_invariants());
      ASSERT_TRUE(b.check_invariants());
    }
  }
  EXPECT_GT(oa.events.size(), 200000u);
}

}  // namespace
