// Order id history and the Status query (DESIGN.md 14.2, 14.3, 14.5): the
// store on its own, then the book's duplicate rule and Status on both level
// containers.
#include "exchange/id_history.h"

#include <gtest/gtest.h>

#include <random>
#include <unordered_map>
#include <vector>

#include "exchange/engine.h"
#include "exchange/order_book.h"

using namespace exchange;

namespace {

TEST(IdHistory, RemembersUntilNNewerIdsThenForgets) {
  IdHistory h(3);
  EXPECT_EQ(h.find(5), IdHistory::Found::No);
  h.remember(5, 10, false);
  h.remember(6, 11, true);
  EXPECT_EQ(h.find(5), IdHistory::Found::Accepted);
  EXPECT_EQ(h.find(6), IdHistory::Found::Fenced);
  EXPECT_EQ(h.oldest_retained(), 0u);  // not full yet
  h.remember(7, 12, false);
  EXPECT_EQ(h.oldest_retained(), 10u);  // full: 5 goes next
  h.remember(8, 13, false);
  EXPECT_EQ(h.find(5), IdHistory::Found::No);
  EXPECT_EQ(h.find(6), IdHistory::Found::Fenced);
  EXPECT_EQ(h.oldest_retained(), 11u);
  h.remember(9, 14, false);  // evicts 6; its slot's fence bit must not leak to 9
  EXPECT_EQ(h.find(6), IdHistory::Found::No);
  EXPECT_EQ(h.find(9), IdHistory::Found::Accepted);
  EXPECT_EQ(h.size(), 3u);
}

// Against a plain model over many evictions, with ids that collide in the
// index (multiples of a power of two) so backward-shift deletion is exercised.
TEST(IdHistory, MatchesAModelOverManyEvictions) {
  for (size_t n : {size_t{1}, size_t{2}, size_t{5}, size_t{64}, size_t{1000}}) {
    IdHistory h(n);
    std::vector<std::pair<OrderId, bool>> model;  // oldest first
    std::mt19937_64 rng(n);
    SeqNo seq = 0;
    for (int i = 0; i < 20000; ++i) {
      const OrderId id = 1 + (rng() % (3 * n + 5)) * 4096;
      bool present = false;
      for (const auto& [mid, f] : model) present |= mid == id;
      if (present) continue;
      const bool fence = rng() % 4 == 0;
      h.remember(id, ++seq, fence);
      model.emplace_back(id, fence);
      if (model.size() > n) model.erase(model.begin());
      if (i % 97 == 0) {
        for (OrderId probe = 1; probe < (3 * n + 5) * 4096; probe += 4096) {
          IdHistory::Found want = IdHistory::Found::No;
          for (const auto& [mid, f] : model)
            if (mid == probe) want = f ? IdHistory::Found::Fenced : IdHistory::Found::Accepted;
          ASSERT_EQ(h.find(probe), want) << "n " << n << " id " << probe;
        }
      }
    }
  }
}

TEST(IdHistory, SaveLoadIsCanonicalAndChecked) {
  IdHistory a(4);
  for (OrderId id = 1; id <= 6; ++id) a.remember(id * 7, id, id % 2 == 0);
  StateWriter w;
  a.save(w);
  const std::string img = w.take();
  IdHistory b(4);
  StateReader r(img);
  ASSERT_TRUE(b.load(r));
  EXPECT_TRUE(r.done());
  StateWriter w2;
  b.save(w2);
  EXPECT_EQ(w2.take(), img);
  EXPECT_EQ(b.oldest_retained(), a.oldest_retained());
  for (OrderId id = 1; id <= 6; ++id) EXPECT_EQ(b.find(id * 7), a.find(id * 7)) << id;
  IdHistory small(3);  // 4 ids do not fit
  StateReader r2(img);
  EXPECT_FALSE(small.load(r2));
  IdHistory used(4);  // not empty
  used.remember(1, 1, false);
  StateReader r3(img);
  EXPECT_FALSE(used.load(r3));
}

Message msg(MsgKind k, OrderId id, Side side = Side::Buy, Price px = 100, Qty qty = 5,
            AccountId acct = 1, TimeInForce tif = TimeInForce::GTC) {
  Message m{};
  m.kind = k;
  m.order_id = id;
  m.side = side;
  m.price = px;
  m.qty = qty;
  m.account = acct;
  m.tif = tif;
  return m;
}
Message replace(OrderId orig, OrderId now, Price px, Qty qty) {
  Message m = msg(MsgKind::Replace, now, Side::Buy, px, qty);
  m.orig_order_id = orig;
  return m;
}
Message status(OrderId id) { return msg(MsgKind::Status, id); }

template <class Book>
struct History : ::testing::Test {
  static BookConfig small() {
    BookConfig c;
    c.id_history = 4;
    return c;
  }
  Book book{0, small()};
  EventSink out;

  std::vector<Event> apply(const Message& m) {
    const size_t before = out.events.size();
    book.apply(m, out);
    EXPECT_TRUE(book.check_invariants());
    return {out.events.begin() + static_cast<std::ptrdiff_t>(before), out.events.end()};
  }
  void expect_duplicate(const Message& m) {
    auto ev = apply(m);
    ASSERT_EQ(ev.size(), 1u);
    EXPECT_EQ(ev[0].type, EventType::Rejected);
    EXPECT_EQ(ev[0].aux, static_cast<uint8_t>(RejectReason::DuplicateOrder));
    EXPECT_EQ(ev[0].id1, m.order_id);
  }
  Event status_of(OrderId id) {
    auto ev = apply(status(id));
    EXPECT_EQ(ev.size(), 1u);
    EXPECT_EQ(ev[0].type, EventType::Status);
    EXPECT_EQ(ev[0].id1, id);
    return ev[0];
  }
};

using Books = ::testing::Types<MapBook, FastBook>;
TYPED_TEST_SUITE(History, Books);

TYPED_TEST(History, ANewReusingAFilledCancelledIocOrReplacedAwayIdIsDuplicate) {
  this->apply(msg(MsgKind::New, 1, Side::Sell, 100, 5, 1));
  this->apply(msg(MsgKind::New, 2, Side::Buy, 100, 5, 2));  // fills 1 and 2
  this->apply(msg(MsgKind::New, 3, Side::Buy, 90, 5, 2));
  this->apply(msg(MsgKind::Cancel, 3));
  this->expect_duplicate(msg(MsgKind::New, 1, Side::Sell, 100, 5, 1));  // filled maker
  this->expect_duplicate(msg(MsgKind::New, 2, Side::Buy, 100, 5, 2));   // filled taker
  this->expect_duplicate(msg(MsgKind::New, 3, Side::Buy, 90, 5, 2));    // cancelled
  TypeParam fresh(0, History<TypeParam>::small());
  EventSink s;
  fresh.apply(msg(MsgKind::New, 7, Side::Buy, 90, 5, 1, TimeInForce::IOC), s);  // IOC, no liquidity
  fresh.apply(msg(MsgKind::New, 8, Side::Buy, 90, 5), s);
  fresh.apply(replace(8, 9, 91, 5), s);  // 8 replaced away
  s.clear();
  fresh.apply(msg(MsgKind::New, 7, Side::Buy, 90, 5), s);
  fresh.apply(msg(MsgKind::New, 8, Side::Buy, 90, 5), s);
  fresh.apply(replace(9, 8, 92, 5), s);  // a replace to an old id: also a duplicate
  ASSERT_EQ(s.events.size(), 3u);
  for (const Event& e : s.events) {
    EXPECT_EQ(e.type, EventType::Rejected);
    EXPECT_EQ(e.aux, static_cast<uint8_t>(RejectReason::DuplicateOrder));
  }
}

TYPED_TEST(History, AnIdEvictedAfterNNewerIdsIsAcceptedAgain) {
  this->apply(msg(MsgKind::New, 1, Side::Buy, 90, 5, 1, TimeInForce::IOC));
  for (OrderId id = 2; id <= 4; ++id) this->apply(msg(MsgKind::New, id, Side::Buy, 90, 5, 1, TimeInForce::IOC));
  this->expect_duplicate(msg(MsgKind::New, 1, Side::Buy, 90, 5));  // 3 newer ids: still held
  this->apply(msg(MsgKind::New, 5, Side::Buy, 90, 5, 1, TimeInForce::IOC));  // the 4th evicts 1
  auto ev = this->apply(msg(MsgKind::New, 1, Side::Buy, 90, 5));
  ASSERT_FALSE(ev.empty());
  EXPECT_EQ(ev[0].type, EventType::Accepted);
}

TYPED_TEST(History, ARestingIdStaysADuplicateAfterItLeavesTheHistory) {
  this->apply(msg(MsgKind::New, 1, Side::Buy, 90, 5));  // rests
  for (OrderId id = 2; id <= 9; ++id) this->apply(msg(MsgKind::New, id, Side::Buy, 80, 1, 1, TimeInForce::IOC));
  this->expect_duplicate(msg(MsgKind::New, 1, Side::Buy, 90, 5));
  Event s = this->status_of(1);
  EXPECT_EQ(s.aux, static_cast<uint8_t>(OrderState::Resting));
}

TYPED_TEST(History, StatusAnswersRestingDoneAndFenced) {
  this->apply(msg(MsgKind::New, 1, Side::Buy, 90, 5));
  this->apply(msg(MsgKind::New, 2, Side::Sell, 90, 2, 2));  // fills 2 of 1
  Event r = this->status_of(1);
  EXPECT_EQ(r.aux, static_cast<uint8_t>(OrderState::Resting));
  EXPECT_EQ(r.qty, 3);
  EXPECT_EQ(r.price, 90);
  Event d = this->status_of(2);
  EXPECT_EQ(d.aux, static_cast<uint8_t>(OrderState::Done));
  EXPECT_EQ(d.qty, 0);
  Event f = this->status_of(42);
  EXPECT_EQ(f.aux, static_cast<uint8_t>(OrderState::Fenced));
  EXPECT_EQ(this->book.history().find(42), IdHistory::Found::Fenced);
  // The late original is a duplicate; a second query still says Fenced.
  this->expect_duplicate(msg(MsgKind::New, 42, Side::Buy, 90, 5));
  this->expect_duplicate(replace(1, 42, 91, 5));
  EXPECT_EQ(this->status_of(42).aux, static_cast<uint8_t>(OrderState::Fenced));
  // Id 0 answers Fenced and takes no slot.
  const size_t before = this->book.history().size();
  EXPECT_EQ(this->status_of(0).aux, static_cast<uint8_t>(OrderState::Fenced));
  EXPECT_EQ(this->book.history().size(), before);
}

TYPED_TEST(History, StatusSeesAReplacedOrderUnderItsNewId) {
  this->apply(msg(MsgKind::New, 1, Side::Buy, 90, 5));
  this->apply(replace(1, 2, 90, 3));  // same price, less qty: keeps its place
  EXPECT_EQ(this->status_of(1).aux, static_cast<uint8_t>(OrderState::Done));
  Event r = this->status_of(2);
  EXPECT_EQ(r.aux, static_cast<uint8_t>(OrderState::Resting));
  EXPECT_EQ(r.qty, 3);
}

// id2 of a Status is the seq at which the oldest retained id was remembered:
// 0 until the ring is full, then the seq of the event that remembered it.
TYPED_TEST(History, OldestRetainedSeqIsZeroUntilTheRingFillsThenMovesWithIt) {
  std::vector<SeqNo> remembered;  // seq of each id's Accepted
  for (OrderId id = 1; id <= 3; ++id) {
    auto ev = this->apply(msg(MsgKind::New, id, Side::Buy, 90, 1, 1, TimeInForce::IOC));
    remembered.push_back(ev[0].seq);
    EXPECT_EQ(this->status_of(id).id2, 0u);  // a Status of a known id remembers nothing
  }
  Event f = this->status_of(100);  // the 4th id: the ring is full now
  remembered.push_back(f.seq);
  EXPECT_EQ(f.id2, remembered[0]);
  auto ev = this->apply(msg(MsgKind::New, 4, Side::Buy, 90, 1, 1, TimeInForce::IOC));
  remembered.push_back(ev[0].seq);
  EXPECT_EQ(this->status_of(4).id2, remembered[1]);
  this->apply(msg(MsgKind::New, 5, Side::Buy, 90, 1, 1, TimeInForce::IOC));
  EXPECT_EQ(this->status_of(5).id2, remembered[2]);
  EXPECT_EQ(this->status_of(1).aux, static_cast<uint8_t>(OrderState::Fenced));  // evicted: fenced anew
}

// Rejected orders never enter the history (only an Accepted New or a
// Replace's new id does), so a retry after a reject is not a duplicate.
TYPED_TEST(History, ARejectedOrderLeavesNoTrace) {
  this->apply(msg(MsgKind::New, 1, Side::Buy, 90, 0));          // BadQty
  this->apply(msg(MsgKind::New, 2, Side::Buy, 1 << 20, 5));     // out of band
  this->apply(replace(77, 3, 90, 5));                           // unknown orig
  for (OrderId id : {OrderId{1}, OrderId{2}, OrderId{3}}) {
    auto ev = this->apply(msg(MsgKind::New, id, Side::Buy, 90, 5));
    ASSERT_FALSE(ev.empty());
    EXPECT_EQ(ev[0].type, EventType::Accepted) << id;
  }
}

TEST(StatusQuery, EngineRejectsStatusForAnUnknownSymbol) {
  FastEngine eng(2);
  EventSink out;
  Message m = status(5);
  m.symbol = 9;
  eng.apply(m, out);
  ASSERT_EQ(out.events.size(), 1u);
  EXPECT_EQ(out.events[0].type, EventType::Rejected);
  EXPECT_EQ(out.events[0].aux, static_cast<uint8_t>(RejectReason::UnknownSymbol));
}

}  // namespace
