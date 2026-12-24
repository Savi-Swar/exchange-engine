// ITCH 5.0 handler: every message is built by hand at the offsets of "Nasdaq
// TotalView-ITCH 5.0" section 1 (typed in below, not taken from itch.h). Fields
// the handler should not read (tracking number, timestamp where unused, match
// number, attribution) are filled with 0xA5 junk, so a wrong offset reads junk
// and an assertion fails. No market data is read or stored.
#include "itch/itch.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

#include "itch/handler.h"
#include "itch/snapshot.h"
#include "itch/truth.h"

using namespace itch;

namespace {

constexpr uint8_t kJunk = 0xA5;

void put16(std::vector<uint8_t>& b, size_t off, uint16_t v) {
  b[off] = static_cast<uint8_t>(v >> 8);
  b[off + 1] = static_cast<uint8_t>(v);
}
void put32(std::vector<uint8_t>& b, size_t off, uint32_t v) {
  for (int i = 0; i < 4; ++i)
    b[off + static_cast<size_t>(i)] = static_cast<uint8_t>(v >> (24 - 8 * i));
}
void put48(std::vector<uint8_t>& b, size_t off, uint64_t v) {
  for (int i = 0; i < 6; ++i)
    b[off + static_cast<size_t>(i)] = static_cast<uint8_t>(v >> (40 - 8 * i));
}
void put64(std::vector<uint8_t>& b, size_t off, uint64_t v) {
  for (int i = 0; i < 8; ++i)
    b[off + static_cast<size_t>(i)] = static_cast<uint8_t>(v >> (56 - 8 * i));
}
void put_stock(std::vector<uint8_t>& b, size_t off, const std::string& s) {
  for (size_t i = 0; i < 8; ++i) b[off + i] = i < s.size() ? static_cast<uint8_t>(s[i]) : ' ';
}

// Total length per type from the spec's tables (last field offset + length).
const std::map<char, size_t> kSpec = {
    {'S', 11 + 1}, {'R', 38 + 1}, {'H', 21 + 4}, {'Y', 19 + 1}, {'L', 25 + 1}, {'V', 27 + 8},
    {'W', 11 + 1}, {'K', 24 + 4}, {'J', 31 + 4}, {'h', 20 + 1}, {'A', 32 + 4}, {'F', 36 + 4},
    {'E', 23 + 8}, {'C', 32 + 4}, {'X', 19 + 4}, {'D', 11 + 8}, {'U', 31 + 4}, {'P', 36 + 8},
    {'Q', 39 + 1}, {'B', 11 + 8}, {'I', 49 + 1}, {'N', 19 + 1}, {'O', 44 + 4}};

// A feed of framed messages; each message gets the next timestamp.
struct Feed {
  std::vector<uint8_t> bytes;
  uint64_t ts = 34'200'000'000'123ull;  // 09:30:00.000000123

  std::vector<uint8_t> msg(char t, uint16_t locate) {
    std::vector<uint8_t> b(kSpec.at(t), kJunk);
    b[0] = static_cast<uint8_t>(t);  // type: offset 0
    put16(b, 1, locate);             // stock locate: offset 1
    put16(b, 3, 0xA5A5);             // tracking number: offset 3
    put48(b, 5, ts);                 // timestamp: offset 5
    ts += 1000;
    return b;
  }
  void push(const std::vector<uint8_t>& m) {
    bytes.push_back(static_cast<uint8_t>(m.size() >> 8));
    bytes.push_back(static_cast<uint8_t>(m.size()));
    bytes.insert(bytes.end(), m.begin(), m.end());
  }
  void directory(uint16_t loc, const std::string& stock) {
    auto b = msg('R', loc);
    put_stock(b, 11, stock);  // stock: offset 11
    push(b);
  }
  void add(uint16_t loc, uint64_t ref, char side, uint32_t shares, uint32_t price,
           bool mpid = false, const std::string& stock = "TEST") {
    auto b = msg(mpid ? 'F' : 'A', loc);
    put64(b, 11, ref);                   // reference: offset 11
    b[19] = static_cast<uint8_t>(side);  // buy/sell: offset 19
    put32(b, 20, shares);                // shares: offset 20
    put_stock(b, 24, stock);             // stock: offset 24
    put32(b, 32, price);                 // price: offset 32
    push(b);                             // F: attribution at 36 stays junk
  }
  void exec(uint16_t loc, uint64_t ref, uint32_t shares) {
    auto b = msg('E', loc);
    put64(b, 11, ref);     // reference: offset 11
    put32(b, 19, shares);  // executed shares: offset 19
    push(b);               // match number at 23 stays junk
  }
  void exec_px(uint16_t loc, uint64_t ref, uint32_t shares, char printable, uint32_t price) {
    auto b = msg('C', loc);
    put64(b, 11, ref);
    put32(b, 19, shares);
    b[31] = static_cast<uint8_t>(printable);  // printable: offset 31
    put32(b, 32, price);                      // execution price: offset 32
    push(b);
  }
  void cancel(uint16_t loc, uint64_t ref, uint32_t shares) {
    auto b = msg('X', loc);
    put64(b, 11, ref);
    put32(b, 19, shares);  // cancelled shares: offset 19
    push(b);
  }
  void del(uint16_t loc, uint64_t ref) {
    auto b = msg('D', loc);
    put64(b, 11, ref);
    push(b);
  }
  void replace(uint16_t loc, uint64_t orig, uint64_t nref, uint32_t shares, uint32_t price) {
    auto b = msg('U', loc);
    put64(b, 11, orig);    // original reference: offset 11
    put64(b, 19, nref);    // new reference: offset 19
    put32(b, 27, shares);  // shares: offset 27
    put32(b, 31, price);   // price: offset 31
    push(b);
  }
  void trading(uint16_t loc, char state) {
    auto b = msg('H', loc);
    put_stock(b, 11, "TEST");
    b[19] = static_cast<uint8_t>(state);  // trading state: offset 19
    push(b);
  }
  void raw(char t, uint16_t loc) { push(msg(t, loc)); }
};

template <class H>
H run(const Feed& f, const Config& cfg = {}) {
  H h(cfg);
  EXPECT_EQ(h.feed(f.bytes.data(), f.bytes.size()), f.bytes.size());
  return h;
}

// Queue at the side's level `price`: references front to back.
template <class H>
std::vector<uint64_t> queue(const H& h, uint16_t loc, uint8_t side, uint32_t price) {
  std::vector<uint64_t> out;
  const auto& b = h.book(loc);
  auto scan = [&](const auto& levels) {
    levels.for_each([&](uint32_t l) {
      if (h.level(l).price == price)
        h.for_each_order(l, [&](uint32_t i, const Order&) { out.push_back(h.ref_of(i)); });
    });
  };
  if (side)
    scan(b.asks);
  else
    scan(b.bids);
  return out;
}

template <class H>
std::vector<uint32_t> prices(const H& h, uint16_t loc, uint8_t side) {
  std::vector<uint32_t> out;
  const auto& b = h.book(loc);
  if (side)
    b.asks.for_each([&](uint32_t l) { out.push_back(h.level(l).price); });
  else
    b.bids.for_each([&](uint32_t l) { out.push_back(h.level(l).price); });
  return out;
}

template <class H>
class ItchBook : public ::testing::Test {};
using Handlers = ::testing::Types<FastHandler, MapHandler>;
TYPED_TEST_SUITE(ItchBook, Handlers);

}  // namespace

TEST(Itch, LengthsAreTheSpecs) {
  for (const auto& [t, n] : kSpec) EXPECT_EQ(kLength[static_cast<uint8_t>(t)], n) << t;
  size_t known = 0;
  for (int t = 0; t < 256; ++t) known += kLength[static_cast<size_t>(t)] ? size_t{1} : size_t{0};
  EXPECT_EQ(known, kSpec.size());
}

TEST(Itch, BigEndianLoads) {
  const uint8_t b[8] = {0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08};
  EXPECT_EQ(be16(b), 0x0102u);
  EXPECT_EQ(be32(b), 0x01020304u);
  EXPECT_EQ(be48(b), 0x010203040506ull);
  EXPECT_EQ(be64(b), 0x0102030405060708ull);
}

TYPED_TEST(ItchBook, AddReadsEveryFieldAtItsOffset) {
  Feed f;
  f.directory(7, "ABCD");
  f.add(7, 0x0102030405060708ull, 'B', 300, 1234500);
  const auto h = run<TypeParam>(f);
  const uint32_t i = h.find(0x0102030405060708ull);
  ASSERT_NE(i, kNil);
  EXPECT_EQ(h.order(i).price, 1234500u);
  EXPECT_EQ(h.order(i).shares, 300u);
  EXPECT_EQ(h.order(i).side, 0);
  EXPECT_EQ(h.order(i).locate, 7);
  EXPECT_EQ(h.ticker(7), "ABCD");
  EXPECT_EQ(h.counters().first_ts, 34'200'000'000'123ull);
  EXPECT_EQ(h.counters().last_ts, 34'200'000'001'123ull);
  EXPECT_EQ(h.counters().add_without_directory, 0u);
  EXPECT_EQ(h.locate_adds(7), 1u);
}

TYPED_TEST(ItchBook, AddWithMpidSellAndTickerFromTheAdd) {
  Feed f;
  f.add(9, 5, 'S', 100, 990000, true, "WXYZ");
  const auto h = run<TypeParam>(f);
  ASSERT_NE(h.find(5), kNil);
  EXPECT_EQ(h.order(h.find(5)).side, 1);
  EXPECT_EQ(h.ticker(9), "WXYZ");
  EXPECT_EQ(h.counters().add_without_directory, 1u);
  EXPECT_EQ(h.counters().by_type['F'], 1u);
}

TYPED_TEST(ItchBook, LevelsAreBestFirstAndQueuesAreFifo) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 2, 'B', 100, 10200);
  f.add(1, 3, 'B', 100, 10100);
  f.add(1, 4, 'B', 50, 10200);
  f.add(1, 5, 'S', 100, 10500);
  f.add(1, 6, 'S', 100, 10300);
  f.add(1, 7, 'S', 100, 10400);
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(prices(h, 1, 0), (std::vector<uint32_t>{10200, 10100, 10000}));
  EXPECT_EQ(prices(h, 1, 1), (std::vector<uint32_t>{10300, 10400, 10500}));
  EXPECT_EQ(queue(h, 1, 0, 10200), (std::vector<uint64_t>{2, 4}));
  const QueuePos q = h.queue_ahead(h.find(4));
  EXPECT_EQ(q.orders_ahead, 1u);
  EXPECT_EQ(q.shares_ahead, 100u);
  EXPECT_EQ(h.queue_ahead(h.find(2)).orders_ahead, 0u);
  EXPECT_EQ(h.level(h.book(1).bids.best()).shares, 150u);
  EXPECT_EQ(h.level(h.book(1).bids.best()).orders, 2u);
}

TYPED_TEST(ItchBook, ExecutionKeepsThePlaceAndCountsTheFront) {
  Feed f;
  f.add(1, 1, 'S', 100, 10000);
  f.add(1, 2, 'S', 100, 10000);
  f.add(1, 3, 'S', 100, 10100);
  f.exec(1, 1, 40);  // front of the best level
  f.exec(1, 2, 10);  // second in its queue
  f.exec(1, 3, 5);   // front of a level that is not the best
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(queue(h, 1, 1, 10000), (std::vector<uint64_t>{1, 2}));
  EXPECT_EQ(h.order(h.find(1)).shares, 60u);
  EXPECT_EQ(h.order(h.find(2)).shares, 90u);
  EXPECT_EQ(h.level(h.book(1).asks.best()).shares, 150u);
  EXPECT_EQ(h.counters().exec_front, 2u);
  EXPECT_EQ(h.counters().exec_front_at_best, 1u);
}

// Front and best are told apart: a three-order queue hit in the middle and at the
// front, and a front execution on a level that is not the best beside one that is.
// (Verifier mutants H4 front read as back, H5 best inverted.)
TYPED_TEST(ItchBook, FrontMeansTheHeadAndBestMeansTheTouch) {
  Feed f;
  // Counts differ under every swap: 3 front (2 at the best, 1 not), and no execution
  // hits the back of a queue, so reading the back instead of the front gives 0.
  f.add(1, 1, 'B', 100, 10000);  // best bid level: 1, 2, 3
  f.add(1, 2, 'B', 100, 10000);
  f.add(1, 3, 'B', 100, 10000);
  f.add(1, 4, 'B', 100, 9900);  // a worse level: 4, 5
  f.add(1, 5, 'B', 100, 9900);
  f.exec(1, 2, 10);  // middle of three: neither
  f.exec(1, 1, 10);  // front of the best level
  f.exec(1, 1, 10);  // still the front
  f.exec(1, 4, 10);  // front, not the best level
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(h.counters().exec_front, 3u);
  EXPECT_EQ(h.counters().exec_front_at_best, 2u);
  EXPECT_EQ(queue(h, 1, 0, 10000), (std::vector<uint64_t>{1, 2, 3}));
}

TYPED_TEST(ItchBook, ExecutionPriceDiffersOnlyWhenItDoes) {  // mutant H13
  Feed f;
  f.add(1, 1, 'S', 1000, 10000);
  f.exec_px(1, 1, 10, 'Y', 10000);  // same price
  f.exec_px(1, 1, 10, 'Y', 10100);  // differs
  f.exec_px(1, 1, 10, 'Y', 9900);   // differs
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(h.counters().exec_price_differs, 2u);
  EXPECT_EQ(h.counters().exec_nonprintable, 0u);
}

TYPED_TEST(ItchBook, PeakLiveIsTheHighWaterMark) {  // mutant H14
  Feed f;
  for (uint64_t r = 1; r <= 3; ++r) f.add(1, r, 'B', 100, 10000);
  f.del(1, 1);
  f.del(1, 2);
  f.add(1, 4, 'B', 100, 10000);
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(h.live_orders(), 2u);
  EXPECT_EQ(h.counters().peak_live, 3u);
}

TYPED_TEST(ItchBook, ReferenceZeroIsRefusedAsADuplicate) {  // D7; mutant B10
  Feed f;
  f.add(1, 0, 'B', 100, 10000);
  f.add(1, 1, 'B', 100, 10000);
  f.replace(1, 1, 0, 50, 10000);  // onto reference 0: refused, 1 stays
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(h.live_orders(), 1u);
  EXPECT_EQ(h.find(0), kNil);
  EXPECT_NE(h.find(1), kNil);
  EXPECT_EQ(h.counters().duplicate_ref['A'], 1u);
  EXPECT_EQ(h.counters().duplicate_ref['U'], 1u);
}

TYPED_TEST(ItchBook, ReplaceOntoItsOwnReferenceIsAReplace) {  // mutant H16
  Feed f;
  f.add(1, 7, 'B', 100, 10000);
  f.add(1, 8, 'B', 100, 10000);
  f.replace(1, 7, 7, 60, 10000);  // same reference: to the back with the new size
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(queue(h, 1, 0, 10000), (std::vector<uint64_t>{8, 7}));
  EXPECT_EQ(h.order(h.find(7)).shares, 60u);
  EXPECT_EQ(h.counters().duplicate_ref['U'], 0u);
}

TYPED_TEST(ItchBook, FullExecutionRemovesAndAnOverfillIsClamped) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 2, 'B', 100, 10000);
  f.exec(1, 1, 100);
  f.exec(1, 2, 150);  // more than is left
  f.exec(1, 2, 1);    // gone by now
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(h.find(1), kNil);
  EXPECT_EQ(h.find(2), kNil);
  EXPECT_EQ(h.book(1).bids.size(), 0u);
  EXPECT_EQ(h.live_orders(), 0u);
  EXPECT_EQ(h.live_levels(), 0u);
  EXPECT_EQ(h.counters().exec_exceeds_remaining, 1u);
  EXPECT_EQ(h.counters().unknown_ref['E'], 1u);
}

TYPED_TEST(ItchBook, ExecutedWithPriceCountsItsFlags) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.exec_px(1, 1, 10, 'Y', 10000);
  f.exec_px(1, 1, 10, 'N', 9900);
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(h.order(h.find(1)).shares, 80u);
  EXPECT_EQ(h.counters().exec_nonprintable, 1u);
  EXPECT_EQ(h.counters().exec_price_differs, 1u);
}

TYPED_TEST(ItchBook, PartialCancelKeepsThePlaceAndCancelOfAllRemoves) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 2, 'B', 100, 10000);
  f.cancel(1, 1, 30);
  f.cancel(1, 2, 100);
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(queue(h, 1, 0, 10000), (std::vector<uint64_t>{1}));
  EXPECT_EQ(h.order(h.find(1)).shares, 70u);
  EXPECT_EQ(h.counters().cancel_to_zero, 1u);
}

TYPED_TEST(ItchBook, DeleteEmptiesTheLevelAndMovesTheBest) {
  Feed f;
  f.add(1, 1, 'S', 100, 10000);
  f.add(1, 2, 'S', 100, 10100);
  f.del(1, 1);
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(prices(h, 1, 1), (std::vector<uint32_t>{10100}));
  EXPECT_EQ(h.level(h.book(1).asks.best()).price, 10100u);
  EXPECT_EQ(h.live_levels(), 1u);
}

TYPED_TEST(ItchBook, ReplaceGoesToTheBackAtTheNewPrice) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 2, 'B', 100, 10000);
  f.add(1, 3, 'B', 100, 10100);
  f.replace(1, 1, 11, 50, 10000);   // same price, smaller: still the back
  f.replace(1, 3, 13, 200, 10000);  // new price
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(queue(h, 1, 0, 10000), (std::vector<uint64_t>{2, 11, 13}));
  EXPECT_EQ(h.find(1), kNil);
  EXPECT_EQ(h.order(h.find(13)).shares, 200u);
  EXPECT_EQ(h.order(h.find(13)).side, 0);
  EXPECT_EQ(prices(h, 1, 0), (std::vector<uint32_t>{10000}));
}

TYPED_TEST(ItchBook, ReplaceToZeroAndReplaceOntoALiveReference) {
  Feed f;
  f.add(1, 1, 'S', 100, 10000);
  f.add(1, 2, 'S', 100, 10100);
  f.replace(1, 1, 2, 10, 10000);  // new reference already live: skipped
  f.replace(1, 2, 12, 0, 10100);  // replaced by nothing
  f.replace(1, 99, 100, 5, 1);    // unknown original
  const auto h = run<TypeParam>(f);
  EXPECT_NE(h.find(1), kNil);
  EXPECT_EQ(h.find(2), kNil);
  EXPECT_EQ(h.find(12), kNil);
  EXPECT_EQ(h.counters().duplicate_ref['U'], 1u);
  EXPECT_EQ(h.counters().replace_to_zero, 1u);
  EXPECT_EQ(h.counters().unknown_ref['U'], 1u);
}

TYPED_TEST(ItchBook, AnomaliesAreCountedByType) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 1, 'B', 100, 10000);  // duplicate
  f.add(1, 2, 'B', 0, 10000);    // zero shares: not booked
  f.add(1, 1, 'B', 0, 10000);    // duplicate wins over zero shares
  f.exec(1, 2, 1);               // so 2 is unknown
  f.cancel(1, 1, 0);
  f.exec(1, 1, 0);
  f.del(1, 77);
  f.cancel(1, 78, 1);
  f.exec_px(1, 79, 1, 'Y', 1);
  f.exec(2, 1, 1);  // the order is on locate 1
  const auto h = run<TypeParam>(f);
  const Counters& c = h.counters();
  EXPECT_EQ(c.duplicate_ref['A'], 2u);
  EXPECT_EQ(c.zero_shares['A'], 1u);
  EXPECT_EQ(c.zero_shares['X'], 1u);
  EXPECT_EQ(c.zero_shares['E'], 1u);
  EXPECT_EQ(c.unknown_ref['E'], 1u);
  EXPECT_EQ(c.unknown_ref['D'], 1u);
  EXPECT_EQ(c.unknown_ref['X'], 1u);
  EXPECT_EQ(c.unknown_ref['C'], 1u);
  EXPECT_EQ(c.locate_mismatch, 1u);
  EXPECT_EQ(h.order(h.find(1)).shares, 99u);
}

TYPED_TEST(ItchBook, BadSideIsSkippedAndCounted) {
  Feed f;
  f.add(1, 1, 'Z', 100, 10000);
  const auto h = run<TypeParam>(f);
  EXPECT_EQ(h.counters().bad_side, 1u);
  EXPECT_EQ(h.live_orders(), 0u);
}

TYPED_TEST(ItchBook, OtherTypesAreCountedAndLeaveTheBookAlone) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  for (char t : std::string("SYLVWKJhPQBINO")) f.raw(t, 1);
  f.trading(1, 'H');
  const auto h = run<TypeParam>(f);
  for (char t : std::string("SYLVWKJhPQBINOH"))
    EXPECT_EQ(h.counters().by_type[static_cast<uint8_t>(t)], 1u) << t;
  EXPECT_EQ(h.book(1).trading_state, 'H');
  EXPECT_EQ(h.order(h.find(1)).shares, 100u);
  EXPECT_EQ(h.counters().frames.messages, 16u);
}

TYPED_TEST(ItchBook, TrackOnlySkipsOtherLocates) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(2, 2, 'B', 100, 10000);
  f.del(2, 2);
  f.raw('P', 2);
  TypeParam h;
  h.track_only({1});
  EXPECT_EQ(h.feed(f.bytes.data(), f.bytes.size()), f.bytes.size());
  EXPECT_NE(h.find(1), kNil);
  EXPECT_EQ(h.find(2), kNil);
  EXPECT_EQ(h.counters().untracked, 2u);  // A and D; P is not a book message
  EXPECT_EQ(h.counters().unknown_ref['D'], 0u);
  EXPECT_EQ(h.counters().by_type['A'], 2u);
}

TEST(ItchFraming, UnknownTypesAndBadLengthsAreCountedAndSkipped) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.push({'Z', 1, 2, 3});              // a type the spec does not have
  std::vector<uint8_t> shortA(20, 0);  // an 'A' of the wrong length
  shortA[0] = 'A';
  f.push(shortA);
  f.push({});  // a zero-length frame
  f.add(1, 2, 'B', 100, 10000);
  FastHandler h;
  EXPECT_EQ(h.feed(f.bytes.data(), f.bytes.size()), f.bytes.size());
  EXPECT_EQ(h.counters().frames.messages, 5u);
  EXPECT_EQ(h.counters().frames.unknown, 2u);  // 'Z', and the zero-length frame as type 0x00
  EXPECT_EQ(h.counters().frames.bad_length, 1u);
  EXPECT_EQ(h.counters().unknown_type['Z'], 1u);
  EXPECT_EQ(h.counters().unknown_type[0], 1u);
  EXPECT_EQ(h.counters().bad_length['A'], 1u);
  EXPECT_EQ(h.live_orders(), 2u);
}

TEST(ItchFraming, APartialTrailingFrameIsLeftForTheCaller) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  const size_t whole = f.bytes.size();
  f.add(1, 2, 'B', 100, 10000);
  for (size_t cut = whole + 1; cut < f.bytes.size(); ++cut) {
    FastHandler h;
    EXPECT_EQ(h.feed(f.bytes.data(), cut), whole) << cut;
    EXPECT_EQ(h.counters().frames.messages, 1u);
    // The rest arrives: feeding from where it stopped finishes the message.
    EXPECT_EQ(h.feed(f.bytes.data() + whole, f.bytes.size() - whole), f.bytes.size() - whole);
    EXPECT_EQ(h.live_orders(), 2u);
  }
}

TEST(ItchFraming, LimitStopsAtAnExactMessageCount) {
  Feed f;
  for (uint64_t r = 1; r <= 10; ++r) f.add(1, r, 'B', 100, 10000);
  FastHandler h;
  size_t pos = h.feed(f.bytes.data(), f.bytes.size(), 4);
  EXPECT_EQ(h.counters().frames.messages, 4u);
  pos += h.feed(f.bytes.data() + pos, f.bytes.size() - pos, 7);
  EXPECT_EQ(h.counters().frames.messages, 7u);
  pos += h.feed(f.bytes.data() + pos, f.bytes.size() - pos);
  EXPECT_EQ(pos, f.bytes.size());
  EXPECT_EQ(h.live_orders(), 10u);
}

TEST(ItchFraming, AZeroLengthFrameAtTheVeryEndIsConsumed) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.bytes.push_back(0);  // a whole frame of length 0: the last two bytes
  f.bytes.push_back(0);
  FastHandler h;
  EXPECT_EQ(h.feed(f.bytes.data(), f.bytes.size()), f.bytes.size());
  EXPECT_EQ(h.counters().frames.messages, 2u);
  EXPECT_EQ(h.counters().unknown_type[0], 1u);
}

// The table doubles when an insert would pass half load, not later (mutant B9), and
// reference 0 is refused before that check, so it never grows the table (B10).
TEST(ItchRefTable, GrowsAtHalfLoadAndReferenceZeroNeverCounts) {
  RefTable t(4);  // 16 slots
  for (uint64_t r = 1; r <= 8; ++r) ASSERT_TRUE(t.insert(r, static_cast<uint32_t>(r)));
  EXPECT_EQ(t.growths(), 0u);
  EXPECT_EQ(t.insert_slot(0), nullptr);
  EXPECT_FALSE(t.insert(0, 1));
  EXPECT_EQ(t.growths(), 0u);  // 0 is refused before the load check
  EXPECT_EQ(t.size(), 8u);
  EXPECT_EQ(t.find(0), kNil);
  t.erase(0);  // a no-op: 0 is never stored
  EXPECT_EQ(t.size(), 8u);
  ASSERT_TRUE(t.insert(9, 9));  // the 9th of 16 passes half load
  EXPECT_EQ(t.growths(), 1u);
  for (uint64_t r = 1; r <= 9; ++r) EXPECT_EQ(t.find(r), r);
}

TEST(ItchRefTable, MatchesAHashMapThroughGrowthAndBackwardShift) {
  RefTable t(4);  // 16 slots: grows several times and probes collide
  std::unordered_map<uint64_t, uint32_t> m;
  std::mt19937_64 rng(7);
  for (int step = 0; step < 200000; ++step) {
    // Keys from a small range so inserts, finds and erases hit each other often.
    const uint64_t k = 1 + rng() % 5000;
    const int op = static_cast<int>(rng() % 3);
    if (op == 0) {
      const bool fresh = m.find(k) == m.end();
      EXPECT_EQ(t.insert(k, static_cast<uint32_t>(step)), fresh);
      if (fresh) m[k] = static_cast<uint32_t>(step);
    } else if (op == 1) {
      t.erase(k);
      m.erase(k);
    } else {
      const auto it = m.find(k);
      ASSERT_EQ(t.find(k), it == m.end() ? kNil : it->second) << step;
    }
    ASSERT_EQ(t.size(), m.size());
  }
  EXPECT_GT(t.growths(), 0u);
  EXPECT_FALSE(t.insert(0, 1));
  EXPECT_EQ(t.insert_slot(0), nullptr);
}

TEST(ItchPool, GrowthIsCountedAndFreedSlotsAreReused) {
  Pool<Order> p(2);
  const uint32_t a = p.alloc(), b = p.alloc();
  EXPECT_EQ(p.growths(), 0u);
  p.alloc();
  EXPECT_EQ(p.growths(), 1u);
  p.release(b);
  EXPECT_EQ(p.alloc(), b);
  p.release(a);
  EXPECT_EQ(p.live(), 2u);
  EXPECT_EQ(p.high_water(), 3u);
}

TEST(ItchSnapshot, DigestSeesQueueOrderAndRepresentationFilters) {
  Feed f1, f2;
  f1.add(1, 1, 'B', 100, 10000);
  f1.add(1, 2, 'B', 100, 10000);
  f2.add(1, 2, 'B', 100, 10000);
  f2.add(1, 1, 'B', 100, 10000);
  const auto h1 = run<FastHandler>(f1);
  const auto h2 = run<FastHandler>(f2);
  const Represent all{};
  EXPECT_NE(snapshot(h1, 1, all).digest, snapshot(h2, 1, all).digest);
  const auto m1 = run<MapHandler>(f1);
  EXPECT_EQ(snapshot(h1, 1, all).digest, snapshot(m1, 1, all).digest);

  Feed f3;
  f3.add(1, 1, 'B', 100, 10000);    // $1.00: 100 ticks of $0.01
  f3.add(1, 2, 'B', 100, 10050);    // off the cent tick
  f3.add(1, 3, 'S', 100, 7000000);  // $700: above 65,536 ticks
  f3.add(1, 4, 'S', 70, 20000);
  const auto h3 = run<FastHandler>(f3);
  const StockSnap s = snapshot(h3, 1, Represent{100, 65536});
  EXPECT_EQ(s.orders, 2u);
  EXPECT_EQ(s.unrepresented, 2u);
  EXPECT_EQ(s.best_bid, 10000u);
  EXPECT_EQ(s.best_ask, 20000u);
  EXPECT_EQ(s.bid_shares, 100u);
  EXPECT_EQ(s.ask_shares, 70u);
  EXPECT_EQ(s.bid_levels, 1u);
  EXPECT_EQ(s.ask_levels, 1u);

  // The range is inclusive at both ends: 1 and 65,536 ticks are in, 65,537 is out
  // (mutant S3).
  Feed f4;
  f4.add(1, 1, 'S', 10, 65536 * 100);
  f4.add(1, 2, 'S', 10, 65537 * 100);
  f4.add(1, 3, 'B', 10, 100);
  const StockSnap s4 = snapshot(run<FastHandler>(f4), 1, Represent{100, 65536});
  EXPECT_EQ(s4.orders, 2u);
  EXPECT_EQ(s4.unrepresented, 1u);
  EXPECT_EQ(s4.best_ask, 65536u * 100u);
}

// Differential test: random ITCH book traffic through both level containers and a
// naive model (map of price -> deque of refs per side), compared in full every
// 5,000 messages. ITCH_FUZZ_MESSAGES overrides the default count.
TEST(ItchDifferential, BothContainersMatchANaiveModel) {
  struct M {
    uint16_t loc;
    uint8_t side;
    uint32_t price;
    uint32_t shares;
  };
  std::unordered_map<uint64_t, M> live;
  std::map<std::tuple<uint16_t, uint8_t, uint32_t>, std::deque<uint64_t>> model;
  auto unlink = [&](uint64_t r) {
    const M& m = live.at(r);
    auto& q = model[{m.loc, m.side, m.price}];
    q.erase(std::find(q.begin(), q.end(), r));
    if (q.empty()) model.erase({m.loc, m.side, m.price});
  };
  const char* env = std::getenv("ITCH_FUZZ_MESSAGES");
  const long total = env ? std::atol(env) : 1'000'000;
  std::mt19937_64 rng(42);
  Config small;
  small.order_cap = 16;
  small.level_cap = 16;
  small.ref_log2 = 4;  // force every growth path
  FastHandler fast(small);
  MapHandler slow(small);
  uint64_t next_ref = 1;
  std::vector<uint64_t> refs;
  auto pick = [&]() -> uint64_t {
    // Mostly a live order, sometimes an unknown reference.
    if (live.empty() || rng() % 50 == 0) return next_ref + 1000 + rng() % 1000;
    for (;;) {
      const size_t j = rng() % refs.size();
      if (live.count(refs[j])) return refs[j];
      refs[j] = refs.back();
      refs.pop_back();
    }
  };
  long done = 0;
  while (done < total) {
    Feed f;
    for (int k = 0; k < 5000 && done < total; ++k, ++done) {
      const uint16_t loc = static_cast<uint16_t>(1 + rng() % 3);
      const int op = static_cast<int>(rng() % 100);
      if (op < 40 || live.size() < 20) {
        const uint8_t side = static_cast<uint8_t>(rng() % 2);
        // Prices cluster near a touch with a long tail, so levels are both shallow and deep.
        const uint32_t off = static_cast<uint32_t>(rng() % 4 == 0 ? rng() % 400 : rng() % 12);
        const uint32_t price = side ? 100000 + off * 100 : 99900 - off * 100;
        const uint32_t shares = static_cast<uint32_t>(1 + rng() % 500);
        const uint64_t r = next_ref++;
        f.add(loc, r, side ? 'S' : 'B', shares, price);
        live[r] = {loc, side, price, shares};
        model[{loc, side, price}].push_back(r);
        refs.push_back(r);
      } else if (op < 75) {
        const uint64_t r = pick();
        const auto it = live.find(r);
        f.del(it == live.end() ? loc : it->second.loc, r);
        if (it != live.end()) {
          unlink(r);
          live.erase(it);
        }
      } else if (op < 85) {
        const uint64_t r = pick();
        const auto it = live.find(r);
        const uint32_t sh = static_cast<uint32_t>(1 + rng() % 600);
        if (op % 2)
          f.exec(it == live.end() ? loc : it->second.loc, r, sh);
        else
          f.cancel(it == live.end() ? loc : it->second.loc, r, sh);
        if (it != live.end()) {
          if (sh >= it->second.shares) {
            unlink(r);
            live.erase(it);
          } else {
            it->second.shares -= sh;
          }
        }
      } else {
        const uint64_t r = pick();
        const auto it = live.find(r);
        const uint64_t nr = next_ref++;
        const uint32_t off = static_cast<uint32_t>(rng() % 12);
        const uint8_t side = it == live.end() ? 0 : it->second.side;
        const uint32_t price = side ? 100000 + off * 100 : 99900 - off * 100;
        const uint32_t sh = static_cast<uint32_t>(rng() % 20 == 0 ? 0 : 1 + rng() % 500);
        f.replace(it == live.end() ? loc : it->second.loc, r, nr, sh, price);
        if (it != live.end()) {
          const uint16_t l = it->second.loc;
          unlink(r);
          live.erase(it);
          if (sh) {
            live[nr] = {l, side, price, sh};
            model[{l, side, price}].push_back(nr);
            refs.push_back(nr);
          }
        }
      }
    }
    ASSERT_EQ(fast.feed(f.bytes.data(), f.bytes.size()), f.bytes.size());
    ASSERT_EQ(slow.feed(f.bytes.data(), f.bytes.size()), f.bytes.size());
    // Full comparison: every level of every side, every queue, every order's shares.
    for (uint16_t loc = 1; loc <= 3; ++loc) {
      for (uint8_t side = 0; side < 2; ++side) {
        std::vector<uint32_t> want;
        for (const auto& [key, q] : model)
          if (std::get<0>(key) == loc && std::get<1>(key) == side) want.push_back(std::get<2>(key));
        if (side == 0) std::reverse(want.begin(), want.end());  // bids best (highest) first
        ASSERT_EQ(prices(fast, loc, side), want) << done;
        ASSERT_EQ(prices(slow, loc, side), want) << done;
        for (uint32_t p : want) {
          const auto& q = model.at({loc, side, p});
          const std::vector<uint64_t> wq(q.begin(), q.end());
          ASSERT_EQ(queue(fast, loc, side, p), wq) << done;
          ASSERT_EQ(queue(slow, loc, side, p), wq) << done;
        }
      }
    }
    ASSERT_EQ(fast.live_orders(), live.size());
    ASSERT_EQ(slow.live_orders(), live.size());
    for (const auto& [r, m] : live) {
      ASSERT_EQ(fast.order(fast.find(r)).shares, m.shares);
      ASSERT_EQ(slow.order(slow.find(r)).shares, m.shares);
    }
  }
  EXPECT_GT(fast.ref_table_growths(), 0u);
  EXPECT_GT(fast.order_pool_growths(), 0u);
  EXPECT_EQ(fast.counters().unknown_ref['D'] + fast.counters().unknown_ref['E'] +
                fast.counters().unknown_ref['X'] + fast.counters().unknown_ref['U'],
            slow.counters().unknown_ref['D'] + slow.counters().unknown_ref['E'] +
                slow.counters().unknown_ref['X'] + slow.counters().unknown_ref['U']);
}

// ---- Queue truth check (itch/truth.h) ----

namespace {

template <class H>
class ItchTruth : public ::testing::Test {};
using TruthHandlers =
    ::testing::Types<Handler<SortedVecLevels, TruthStudy>, Handler<MapLevels, TruthStudy>>;
TYPED_TEST_SUITE(ItchTruth, TruthHandlers);

template <class H>
std::unique_ptr<H> run_truth(const Feed& f, bool seq = false) {
  auto h = std::make_unique<H>();
  h->observer().keep_seq = seq;
  EXPECT_EQ(h->feed(f.bytes.data(), f.bytes.size()), f.bytes.size());
  h->observer().finish();
  return h;
}

size_t fate(Fate f) {
  return static_cast<size_t>(f);
}
size_t priced(Priced p) {
  return static_cast<size_t>(p);
}

}  // namespace

static_assert(!FastHandler::kObserved && !MapHandler::kObserved);  // hooks compiled out

TYPED_TEST(ItchTruth, EveryExecutionIsPlacedByQueueLevelAndPrice) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 2, 'B', 100, 10000);
  f.add(1, 3, 'B', 100, 10000, true);  // F
  f.add(1, 4, 'B', 100, 9900);         // a worse level
  f.add(1, 10, 'S', 100, 10100);
  f.exec(1, 1, 10);                 // E, first order, best level
  f.exec_px(1, 2, 10, 'Y', 10100);  // C a cent past its bid, behind ref 1: not first
  f.exec(1, 4, 10);                 // first order of a level that is not the best
  f.exec_px(1, 1, 5, 'N', 10000);   // C at the displayed price, first order
  f.exec_px(1, 10, 5, 'Y', 10200);  // C short of the displayed offer, first order
  const auto h = run_truth<TypeParam>(f, true);
  const TruthStudy& s = h->observer();
  EXPECT_EQ(s.n.executions, 5u);
  EXPECT_EQ(s.n.front, 4u);
  EXPECT_EQ(s.n.front_at_best, 3u);
  EXPECT_EQ(s.n.front_not_best, 1u);
  EXPECT_EQ(s.n.not_front, 1u);
  EXPECT_EQ(s.n.crossed_at_exec, 0u);
  EXPECT_EQ(s.n.by_priced[1][priced(Priced::kE)], 2u);
  EXPECT_EQ(s.n.by_priced[1][priced(Priced::kCSame)], 1u);
  EXPECT_EQ(s.n.by_priced[1][priced(Priced::kCWorse)], 1u);
  EXPECT_EQ(s.n.by_priced[0][priced(Priced::kCBetter)], 1u);
  EXPECT_EQ(s.n.by_priced[0][priced(Priced::kE)], 0u);
  using D = std::map<int64_t, std::array<uint64_t, 2>>;
  EXPECT_EQ(s.n.c_delta, (D{{-100, {0, 1}}, {0, {0, 1}}, {100, {1, 0}}}));
  ASSERT_EQ(s.rows.size(), 1u);
  const TruthRow& r = s.rows[0];
  EXPECT_EQ(r.type, 'C');
  EXPECT_EQ(r.side, 0);
  EXPECT_EQ(r.price_delta, 100);
  EXPECT_EQ(r.price_differs, 1);
  EXPECT_EQ(r.printable, 1);
  EXPECT_EQ(r.via, 'A');
  EXPECT_EQ(r.ahead, 1u);
  EXPECT_EQ(r.ahead_shares, 90u);  // ref 1 after its 10-share execution
  EXPECT_EQ(r.level_rank, 0u);
  EXPECT_EQ(r.shares, 10u);
  EXPECT_EQ(r.order_shares, 100u);
  EXPECT_EQ(r.age_ns, 5000u);                          // joined 5 messages (1000 ns each) before
  EXPECT_EQ(r.fate_later[fate(Fate::kExecuted)], 1u);  // ref 1's C, a later ns
  // The sequence, in message order.
  ASSERT_EQ(s.seq.size(), 5u);
  EXPECT_EQ(s.seq[0].front, 1);
  EXPECT_EQ(s.seq[1].front, 0);
  EXPECT_EQ(s.seq[1].priced, priced(Priced::kCBetter));
  EXPECT_EQ(s.seq[1].shares, 10u);
  EXPECT_EQ(s.seq[4].priced, priced(Priced::kCWorse));
  EXPECT_EQ(s.seq[4].locate, 1);
  const TruthSummary m = s.summarize();
  EXPECT_EQ(m.class_better_hidden_price, 1u);
  EXPECT_EQ(m.class_other, 0u);
  EXPECT_EQ(m.session[1], 1u);
}

TYPED_TEST(ItchTruth, OrdersAheadAreFollowedToTheirFirstEvent) {
  Feed f;
  for (uint64_t r = 1; r <= 5; ++r) f.add(1, r, 'S', 100, 10000);
  f.add(1, 7, 'S', 100, 10500);
  f.replace(1, 7, 6, 100, 10000);  // ref 6 joins at the back by a replace
  f.add(1, 8, 'B', 100, 9900);
  f.exec_px(1, 6, 100, 'Y', 9900);  // C a cent under its offer, five orders ahead
  f.ts -= 1000;                     // the same nanosecond:
  f.exec(1, 1, 100);                //   ref 1 executed
  f.cancel(1, 2, 10);               // later: ref 2 cancelled in part,
  f.del(1, 3);                      //   ref 3 deleted,
  f.replace(1, 4, 40, 100, 10000);  //   ref 4 replaced,
  f.exec(1, 2, 5);                  //   (a second event on ref 2: only the first counts)
  f.del(1, 5);                      //   ref 5 deleted
  const auto h = run_truth<TypeParam>(f);
  const TruthStudy& s = h->observer();
  ASSERT_EQ(s.rows.size(), 1u);
  const TruthRow& r = s.rows[0];
  EXPECT_EQ(r.side, 1);
  EXPECT_EQ(r.price_delta, 100);  // a sell that got a cent less
  EXPECT_EQ(r.via, 'U');
  EXPECT_EQ(r.ahead, 5u);
  EXPECT_EQ(r.fate_same_ns[fate(Fate::kExecuted)], 1u);
  EXPECT_EQ(r.fate_later[fate(Fate::kCancelled)], 1u);
  EXPECT_EQ(r.fate_later[fate(Fate::kDeleted)], 2u);  // refs 3 and 5
  EXPECT_EQ(r.fate_later[fate(Fate::kReplaced)], 1u);
  EXPECT_EQ(r.fate_later[fate(Fate::kExecuted)], 0u);
  EXPECT_EQ(r.fate_later[fate(Fate::kNone)], 0u);
  const TruthSummary m = s.summarize();
  EXPECT_EQ(m.orders_ahead, (std::array<uint64_t, 5>{0, 0, 1, 0, 0}));
  EXPECT_EQ(m.via, (std::array<uint64_t, 4>{0, 0, 1, 0}));
  EXPECT_EQ(m.fully_executed, 1u);
  EXPECT_EQ(m.ahead_orders, 5u);
  EXPECT_EQ(m.all_ahead_executed_same_ns, 0u);
}

TYPED_TEST(ItchTruth, AnOrderAheadOfTwoExecutionsCountsForBothAndTheEndIsNone) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 2, 'B', 100, 10000);
  f.add(1, 3, 'B', 100, 10000);
  f.exec(1, 2, 10);  // an E behind ref 1: a queue disagreement of the other class
  f.exec(1, 3, 10);  // behind refs 1 and 2
  f.ts -= 1000;
  f.exec(1, 1, 100);  // ref 1 executed in the same ns as the second execution only
  const auto h = run_truth<TypeParam>(f);
  const TruthStudy& s = h->observer();
  ASSERT_EQ(s.rows.size(), 2u);
  EXPECT_EQ(s.rows[0].fate_later[fate(Fate::kExecuted)], 1u);
  EXPECT_EQ(s.rows[1].fate_same_ns[fate(Fate::kExecuted)], 1u);
  EXPECT_EQ(s.rows[1].fate_later[fate(Fate::kNone)], 1u);  // ref 2: no event before the end
  const TruthSummary m = s.summarize();
  EXPECT_EQ(m.class_better_hidden_price, 0u);
  EXPECT_EQ(m.class_other, 2u);
  EXPECT_EQ(m.orders_ahead, (std::array<uint64_t, 5>{1, 1, 0, 0, 0}));
  EXPECT_EQ(m.all_ahead_executed_same_ns, 0u);
}

TYPED_TEST(ItchTruth, ALockedOrCrossedBookAndALevelBehindTheBestAreSeen) {
  Feed f;
  f.add(1, 1, 'B', 100, 10000);
  f.add(1, 2, 'B', 100, 9900);
  f.add(1, 3, 'B', 100, 9900);
  f.add(1, 4, 'S', 100, 10000);  // locks the bid
  f.exec(1, 3, 10);              // behind ref 2, one level below the best
  f.ts = 57'600'000'000'000ull;  // 16:00
  f.exec(1, 1, 10);
  const auto h = run_truth<TypeParam>(f);
  const TruthStudy& s = h->observer();
  EXPECT_EQ(s.n.crossed_at_exec, 2u);
  ASSERT_EQ(s.rows.size(), 1u);
  EXPECT_EQ(s.rows[0].level_rank, 1u);
  EXPECT_EQ(s.rows[0].crossed, 1);
  const TruthSummary m = s.summarize();
  EXPECT_EQ(m.level_not_best, 1u);
  EXPECT_EQ(m.crossed, 1u);
  EXPECT_EQ(m.session, (std::array<uint64_t, 3>{0, 1, 0}));
}

TEST(ItchTruthPlain, TheObserverChangesNoCounter) {
  Feed f;
  for (uint64_t r = 1; r <= 6; ++r) f.add(1, r, r % 2 ? 'B' : 'S', 100, r % 2 ? 9900 : 10100);
  f.exec(1, 1, 10);
  f.exec_px(1, 3, 10, 'Y', 10000);
  f.cancel(1, 2, 10);
  f.replace(1, 4, 40, 50, 10200);
  f.del(1, 5);
  f.exec(1, 99, 1);  // unknown reference
  const auto plain = run<FastHandler>(f);
  const auto seen = run_truth<Handler<SortedVecLevels, TruthStudy>>(f);
  EXPECT_TRUE(plain.counters() == seen->counters());
  EXPECT_EQ(seen->observer().n.executions, 2u);
}

TEST(ItchTruthPlain, SummaryCountsEachBucketAtItsEdges) {
  // Rows built directly; each bucket of each array gets a different count, and a row
  // sits on every edge, so a moved edge or a swapped bucket changes the array.
  TruthStudy s;
  auto row = [&](uint32_t ahead, uint64_t ts, uint8_t via) {
    TruthRow r;
    r.type = 'C';
    r.price_delta = 100;
    r.ahead = ahead;
    r.ts = ts;
    r.via = via;
    r.shares = 10;
    r.order_shares = 20;
    s.rows.push_back(r);
  };
  constexpr uint64_t kOpen = 34'200'000'000'000ull, kClose = 57'600'000'000'000ull;
  // ahead: 1 x1, 2 x2, 3-5 x3 (3, 5, 5), 6-10 x4 (6, 6, 10, 10), 11+ x5 (11 x4, 40)
  const std::vector<uint32_t> ahead = {1, 2, 2, 3, 5, 5, 6, 6, 10, 10, 11, 11, 11, 11, 40};
  // session: before x1 (open - 1), in x5 (open exactly x2, mid x3), after x9 (close exactly
  // x2, close + 1, later x6)
  const std::vector<uint64_t> ts = {kOpen - 1,
                                    kOpen,
                                    kOpen,
                                    40'000'000'000'000,
                                    40'000'000'000'000,
                                    40'000'000'000'000,
                                    kClose,
                                    kClose,
                                    kClose + 1,
                                    60'000'000'000'000,
                                    60'000'000'000'000,
                                    60'000'000'000'000,
                                    60'000'000'000'000,
                                    60'000'000'000'000,
                                    60'000'000'000'000};
  // joined: A x1, F x2, U x3, unknown x9
  const std::vector<uint8_t> via = {'A', 'F', 'F', 'U', 'U', 'U', 0, 0, 0, 0, 0, 0, 0, 0, 0};
  for (size_t k = 0; k < ahead.size(); ++k) row(ahead[k], ts[k], via[k]);
  s.rows[0].shares = 20;  // takes every displayed share (equal counts)
  s.rows[1].shares = 30;  // and more
  s.rows[2].type = 'E';   // not the class
  s.rows[2].price_delta = 0;
  s.rows[3].price_delta = -100;  // C short of the display: not the class
  s.rows[0].fate_same_ns[static_cast<size_t>(Fate::kExecuted)] = 1;  // its one ahead, same ns
  s.rows[1].fate_same_ns[static_cast<size_t>(Fate::kExecuted)] = 1;  // one of its two
  s.rows[1].fate_later[static_cast<size_t>(Fate::kDeleted)] = 1;
  s.rows[4].fate_later[static_cast<size_t>(Fate::kNone)] = 2;
  s.rows[4].fate_later[static_cast<size_t>(Fate::kCancelled)] = 3;
  s.rows[5].fate_same_ns[static_cast<size_t>(Fate::kReplaced)] = 4;
  s.rows[6].level_rank = 2;  // two rows off the best level, one in a crossed book
  s.rows[7].level_rank = 1;
  s.rows[8].crossed = 1;
  const TruthSummary m = s.summarize();
  EXPECT_EQ(m.orders_ahead, (std::array<uint64_t, 5>{1, 2, 3, 4, 5}));
  EXPECT_EQ(m.session, (std::array<uint64_t, 3>{1, 5, 9}));
  EXPECT_EQ(m.via, (std::array<uint64_t, 4>{1, 2, 3, 9}));
  EXPECT_EQ(m.class_better_hidden_price, 13u);
  EXPECT_EQ(m.class_other, 2u);
  EXPECT_EQ(m.fully_executed, 2u);
  EXPECT_EQ(m.ahead_orders, 134u);
  EXPECT_EQ(m.fate_same_ns, (std::array<uint64_t, 5>{0, 2, 0, 0, 4}));
  EXPECT_EQ(m.fate_later, (std::array<uint64_t, 5>{2, 0, 3, 1, 0}));
  EXPECT_EQ(m.all_ahead_executed_same_ns, 1u);
  EXPECT_EQ(m.level_not_best, 2u);
  EXPECT_EQ(m.crossed, 1u);
}
