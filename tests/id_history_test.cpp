// Order id history and the Status query (DESIGN.md 14.2, 14.3, 14.5): the
// store on its own, then the book's duplicate rule and Status on both level
// containers.
#include "exchange/id_history.h"

#include <gtest/gtest.h>

#include <random>
#include <stdexcept>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

#include "exchange/engine.h"
#include "exchange/order_book.h"

using namespace exchange;

namespace {

// Generations of N: an id is forgotten when the generation after its own fills
// and one more id arrives, so after at least N and at most 2N - 1 newer ids.
TEST(IdHistory, ForgetsAWholeGenerationAtATime) {
  IdHistory h(2);
  h.remember(5, 10, false);
  h.remember(6, 11, true);  // generation A full
  EXPECT_EQ(h.find(5), IdHistory::Found::Accepted);
  EXPECT_EQ(h.find(6), IdHistory::Found::Fenced);
  h.remember(7, 12, false);
  h.remember(8, 13, false);  // generation B full; nothing evicted yet
  EXPECT_EQ(h.oldest_retained(), 0u);
  EXPECT_EQ(h.find(5), IdHistory::Found::Accepted);
  h.remember(9, 14, false);  // drops A: 5 and 6 go together
  EXPECT_EQ(h.find(5), IdHistory::Found::No);
  EXPECT_EQ(h.find(6), IdHistory::Found::No);
  EXPECT_EQ(h.find(7), IdHistory::Found::Accepted);
  EXPECT_EQ(h.find(9), IdHistory::Found::Accepted);  // its slot's old fence bit is gone
  EXPECT_EQ(h.oldest_retained(), 12u);               // everything from seq 12 on is kept
  EXPECT_EQ(h.size(), 3u);
}

// Against a plain model of the two generations over many evictions. Ids are
// drawn out of order with colliding hashes (multiples of 4096), so the lazy
// index is built, dropped and rebuilt again and again.
TEST(IdHistory, MatchesAModelOverManyEvictions) {
  for (size_t n : {size_t{1}, size_t{2}, size_t{5}, size_t{64}, size_t{1000}}) {
    IdHistory h(n);
    std::vector<std::pair<OrderId, bool>> older, cur;
    std::mt19937_64 rng(n);
    SeqNo seq = 0;
    auto model = [&](OrderId id) {
      for (const auto* g : {&older, &cur})
        for (const auto& [mid, f] : *g)
          if (mid == id) return f ? IdHistory::Found::Fenced : IdHistory::Found::Accepted;
      return IdHistory::Found::No;
    };
    for (int i = 0; i < 20000; ++i) {
      const OrderId id = 1 + (rng() % (5 * n + 5)) * 4096;
      if (model(id) != IdHistory::Found::No) continue;
      const bool fence = rng() % 4 == 0;
      if (cur.size() == n) {
        older = std::move(cur);
        cur.clear();
      }
      h.remember(id, ++seq, fence);
      cur.emplace_back(id, fence);
      if (i % 97 == 0) {
        for (OrderId probe = 1; probe < (5 * n + 5) * 4096; probe += 4096)
          ASSERT_EQ(h.find(probe), model(probe)) << "n " << n << " id " << probe;
        ASSERT_EQ(h.size(), older.size() + cur.size());
      }
    }
  }
}

// Ids that only increase per prefix never need the index; one below its
// prefix's watermark does, and gets the exact answer.
TEST(IdHistory, IncreasingIdsSkipTheIndexAndOthersStillGetExactAnswers) {
  IdHistory h(8);
  for (OrderId a : {OrderId{1}, OrderId{2}, OrderId{0xFF01}})
    for (OrderId k = 1; k <= 5; ++k) h.remember((a << 48) | (k * 10), a * 100 + k, false);
  EXPECT_EQ(h.find((OrderId{1} << 48) | 60), IdHistory::Found::No);  // above the mark
  EXPECT_EQ(h.find((OrderId{2} << 48) | 30), IdHistory::Found::Accepted);
  EXPECT_EQ(h.find((OrderId{2} << 48) | 35), IdHistory::Found::No);  // below the mark, not kept
  EXPECT_EQ(h.find((OrderId{7} << 48) | 1), IdHistory::Found::No);   // a prefix never seen
}

// More prefixes than the watermark table holds: the ones without a slot are
// always looked up, and every answer stays exact.
TEST(IdHistory, MorePrefixesThanWatermarkSlotsStayExact) {
  IdHistory h(4096);
  SeqNo seq = 0;
  for (OrderId a = 1; a <= 3000; ++a) h.remember((a << 48) | 5, ++seq, false);
  for (OrderId a = 1; a <= 3000; ++a) {
    ASSERT_EQ(h.find((a << 48) | 5), IdHistory::Found::Accepted) << a;
    ASSERT_EQ(h.find((a << 48) | 6), IdHistory::Found::No) << a;
    ASSERT_EQ(h.find((a << 48) | 4), IdHistory::Found::No) << a;
  }
}

TEST(IdHistory, SaveLoadIsCanonicalAndChecked) {
  for (OrderId last : {OrderId{3}, OrderId{4}, OrderId{6}, OrderId{8}, OrderId{11}}) {
    SCOPED_TRACE("ids 1.." + std::to_string(last));
    IdHistory a(4);
    for (OrderId id = 1; id <= last; ++id) a.remember(id * 7, id, id % 2 == 0);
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
    for (OrderId id = 1; id <= last + 1; ++id) EXPECT_EQ(b.find(id * 7), a.find(id * 7)) << id;
    // The next ids evict at the same points in both.
    for (OrderId id = 20; id <= 30; ++id) {
      a.remember(id * 7, id, false);
      b.remember(id * 7, id, false);
      EXPECT_EQ(b.oldest_retained(), a.oldest_retained()) << id;
    }
  }
  IdHistory a(4);
  for (OrderId id = 1; id <= 6; ++id) a.remember(id, id, false);
  StateWriter w;
  a.save(w);
  const std::string img = w.take();
  IdHistory small(3);  // a full generation of 4 does not fit
  StateReader r2(img);
  EXPECT_FALSE(small.load(r2));
  IdHistory used(4);  // not empty
  used.remember(1, 1, false);
  StateReader r3(img);
  EXPECT_FALSE(used.load(r3));
}

// A hand-built image: N, older count, current count, dropped flag, then
// (id, seq, fenced) per id, oldest first.
struct Img {
  uint64_t n, old_n, cur_n;
  uint8_t dropped;
  std::vector<std::tuple<OrderId, SeqNo, uint8_t>> ids;
  std::string bytes() const {
    StateWriter w;
    w.put<uint64_t>(n);
    w.put<uint64_t>(old_n);
    w.put<uint64_t>(cur_n);
    w.put<uint8_t>(dropped);
    for (const auto& [id, seq, f] : ids) {
      w.put(id);
      w.put(seq);
      w.put<uint8_t>(f);
    }
    return w.take();
  }
};
bool loads(const Img& img, size_t n = 2) {
  IdHistory h(n);
  const std::string b = img.bytes();
  StateReader r(b);
  return h.load(r) && r.done();
}

TEST(IdHistory, LoadRefusesEveryImageAHistoryCannotHave) {
  // N = 2. The valid shapes first, so each refusal below is about one field.
  EXPECT_TRUE(loads({2, 0, 0, 0, {}}));
  EXPECT_TRUE(loads({2, 0, 2, 0, {{5, 1, 0}, {6, 2, 1}}}));
  EXPECT_TRUE(loads({2, 2, 1, 0, {{5, 1, 0}, {6, 2, 0}, {7, 3, 0}}}));
  EXPECT_TRUE(loads({2, 2, 1, 1, {{5, 1, 0}, {6, 2, 0}, {7, 3, 0}}}));
  // Another N, even when the ids would fit: it would evict at other points.
  EXPECT_FALSE(loads({3, 0, 2, 0, {{5, 1, 0}, {6, 2, 0}}}));
  EXPECT_FALSE(loads({2, 0, 2, 0, {{5, 1, 0}, {6, 2, 0}}}, 3));
  // Shape: dropped with nothing older; a partial older generation; a full older
  // one with an empty current one; a generation larger than N (with nothing
  // older, and after a full older one); a flag not 0/1.
  EXPECT_FALSE(loads({2, 0, 1, 1, {{5, 1, 0}}}));
  EXPECT_FALSE(loads({2, 1, 1, 0, {{5, 1, 0}, {6, 2, 0}}}));
  EXPECT_FALSE(loads({2, 2, 0, 0, {{5, 1, 0}, {6, 2, 0}}}));
  EXPECT_FALSE(loads({2, 0, 3, 0, {{5, 1, 0}, {6, 2, 0}, {7, 3, 0}}}));
  EXPECT_FALSE(loads({2, 2, 3, 1, {{5, 1, 0}, {6, 2, 0}, {7, 3, 0}, {8, 4, 0}, {9, 5, 0}}}));
  EXPECT_FALSE(loads({2, 2, 1, 2, {{5, 1, 0}, {6, 2, 0}, {7, 3, 0}}}));
  // Entries: id 0, a repeated id, seqs not increasing, a fence byte not 0/1.
  EXPECT_FALSE(loads({2, 0, 2, 0, {{0, 1, 0}, {6, 2, 0}}}));
  EXPECT_FALSE(loads({2, 2, 1, 0, {{5, 1, 0}, {6, 2, 0}, {5, 3, 0}}}));
  EXPECT_FALSE(loads({2, 0, 2, 0, {{5, 2, 0}, {6, 2, 0}}}));
  EXPECT_FALSE(loads({2, 0, 2, 0, {{5, 1, 0}, {6, 2, 2}}}));
  // Truncated.
  const std::string b = Img{2, 0, 2, 0, {{5, 1, 0}, {6, 2, 0}}}.bytes();
  const std::string cut = b.substr(0, b.size() - 1);
  IdHistory h(2);
  StateReader r(cut);
  EXPECT_FALSE(h.load(r) && r.done());
}

TEST(IdHistory, NOutsideOneToTwoToTheThirtyIsRefused) {
  EXPECT_THROW(IdHistory(0), std::invalid_argument);
  EXPECT_THROW(IdHistory(IdHistory::kMaxN + 1), std::invalid_argument);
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

// N = 4: ids 1-4 fill the first generation, 5-8 the second, and 9 drops the first.
TYPED_TEST(History, AnIdIsForgottenWithItsGenerationThenAcceptedAgain) {
  for (OrderId id = 1; id <= 8; ++id) this->apply(msg(MsgKind::New, id, Side::Buy, 90, 5, 1, TimeInForce::IOC));
  this->expect_duplicate(msg(MsgKind::New, 1, Side::Buy, 90, 5));  // 7 newer ids: still held
  this->apply(msg(MsgKind::New, 9, Side::Buy, 90, 5, 1, TimeInForce::IOC));  // drops 1-4
  for (OrderId id : {OrderId{1}, OrderId{4}}) {
    auto ev = this->apply(msg(MsgKind::New, id, Side::Buy, 90, 5, 1, TimeInForce::IOC));
    ASSERT_FALSE(ev.empty());
    EXPECT_EQ(ev[0].type, EventType::Accepted) << id;
  }
  this->expect_duplicate(msg(MsgKind::New, 5, Side::Buy, 90, 5));
}

// The retry window (types.h) rests on the floor of the history at its default
// size: N newer ids at the declared peak rate take longer than the window. In one
// timeline of 2N ids, id N (the last of its generation, the worst case) is still a
// duplicate after N newer ids and id 1 (the first, the best case) after 2N - 1;
// one more id forgets both, and each is then accepted as a new order.
TYPED_TEST(History, AtTheDefaultSizeAnIdIsKeptForNToTwoNMinusOneNewerIds) {
  const OrderId n = BookConfig{}.id_history;
  ASSERT_GE(n, min_id_history(kPeakNewRatePerSymbol, kRetryWindowMs));
  TypeParam big(0, BookConfig{});
  EventSink s;
  auto send = [&](OrderId id) {
    s.clear();
    big.apply(msg(MsgKind::New, id, Side::Buy, 90, 5, 1, TimeInForce::IOC), s);
    return s.events.at(0);
  };
  auto duplicate = [](const Event& e) {
    return e.type == EventType::Rejected &&
           e.aux == static_cast<uint8_t>(RejectReason::DuplicateOrder);
  };
  for (OrderId id = 1; id <= 2 * n; ++id) ASSERT_EQ(send(id).type, EventType::Accepted) << id;
  EXPECT_TRUE(duplicate(send(n)));  // N newer ids
  EXPECT_TRUE(duplicate(send(1)));  // 2N - 1 newer ids
  ASSERT_EQ(send(2 * n + 1).type, EventType::Accepted);  // drops ids 1..N
  EXPECT_EQ(send(n).type, EventType::Accepted);          // N + 1 newer ids: forgotten
  EXPECT_EQ(send(1).type, EventType::Accepted);          // 2N newer ids: forgotten
  EXPECT_TRUE(duplicate(send(n + 1)));                   // the next generation is kept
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

// id2 of a Status is the seq of the oldest retained id: 0 until a generation
// has been dropped, then the first seq of the older generation still kept.
TYPED_TEST(History, OldestRetainedSeqIsZeroUntilAGenerationIsDroppedThenMovesWithIt) {
  std::vector<SeqNo> seqs;  // the seq at which each remembered id was remembered
  auto add = [&](OrderId id) {
    auto ev = this->apply(msg(MsgKind::New, id, Side::Buy, 90, 1, 1, TimeInForce::IOC));
    seqs.push_back(ev[0].seq);
  };
  for (OrderId id = 1; id <= 3; ++id) add(id);
  Event f = this->status_of(100);  // the 4th id (fenced): the first generation is full
  seqs.push_back(f.seq);
  EXPECT_EQ(f.id2, 0u);
  for (OrderId id = 4; id <= 7; ++id) {
    add(id);
    EXPECT_EQ(this->status_of(id).id2, 0u);  // a query of a known id remembers nothing
  }
  add(8);  // drops ids 1, 2, 3 and 100 together
  EXPECT_EQ(this->status_of(8).id2, seqs[4]);  // id 4's Accepted
  EXPECT_EQ(this->status_of(100).aux, static_cast<uint8_t>(OrderState::Fenced));  // fenced anew
  EXPECT_EQ(this->status_of(2).aux, static_cast<uint8_t>(OrderState::Fenced));
  EXPECT_EQ(this->status_of(5).aux, static_cast<uint8_t>(OrderState::Done));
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
