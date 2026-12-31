// Project B's observer (src/itch/fillgrade.h, DECISIONS.md D24-D26): each rule on a
// hand-built feed, then the synthetic day (src/itch/fillgrade_synth.h) for the
// properties a whole day has to keep: no look-ahead past a nanosecond, both level
// containers agreeing, a fixed seed giving fixed placement times. No market data.
#include <gtest/gtest.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "itch/fillgrade.h"
#include "itch/fillgrade_synth.h"
#include "itch/handler.h"
#include "itch/load.h"

using namespace itch;
using namespace itch::fg;

namespace {

// Framed messages with explicit timestamps (offsets: Nasdaq TotalView-ITCH 5.0 section 1).
struct Feed {
  std::vector<uint8_t> d;
  uint64_t ts = hm(9, 30);
  uint64_t next_ref = 1;

  uint8_t* frame(char t, uint16_t loc) {
    const size_t len = kLength[static_cast<uint8_t>(t)];
    const size_t at = d.size();
    d.resize(at + 2 + len, 0);
    d[at] = static_cast<uint8_t>(len >> 8);
    d[at + 1] = static_cast<uint8_t>(len);
    uint8_t* m = d.data() + at + 2;
    m[0] = static_cast<uint8_t>(t);
    m[1] = static_cast<uint8_t>(loc >> 8);
    m[2] = static_cast<uint8_t>(loc);
    for (int i = 0; i < 6; ++i) m[5 + i] = static_cast<uint8_t>(ts >> (40 - 8 * i));
    return m;
  }
  static void w32(uint8_t* p, uint32_t v) {
    for (int i = 0; i < 4; ++i) p[i] = static_cast<uint8_t>(v >> (24 - 8 * i));
  }
  static void w64(uint8_t* p, uint64_t v) {
    for (int i = 0; i < 8; ++i) p[i] = static_cast<uint8_t>(v >> (56 - 8 * i));
  }
  uint64_t add(uint16_t loc, char side, uint32_t px, uint32_t sh) {
    const uint64_t ref = next_ref++;
    uint8_t* m = frame('A', loc);
    w64(m + 11, ref);
    m[19] = static_cast<uint8_t>(side);
    w32(m + 20, sh);
    w32(m + 32, px);
    return ref;
  }
  void E(uint16_t loc, uint64_t ref, uint32_t sh) {
    uint8_t* m = frame('E', loc);
    w64(m + 11, ref);
    w32(m + 19, sh);
  }
  void C(uint16_t loc, uint64_t ref, uint32_t sh, uint32_t px, bool printable = true) {
    uint8_t* m = frame('C', loc);
    w64(m + 11, ref);
    w32(m + 19, sh);
    m[31] = printable ? 'Y' : 'N';
    w32(m + 32, px);
  }
  void X(uint16_t loc, uint64_t ref, uint32_t sh) {
    uint8_t* m = frame('X', loc);
    w64(m + 11, ref);
    w32(m + 19, sh);
  }
  void D(uint16_t loc, uint64_t ref) { w64(frame('D', loc) + 11, ref); }
  uint64_t U(uint16_t loc, uint64_t ref, uint32_t sh, uint32_t px) {
    const uint64_t nref = next_ref++;
    uint8_t* m = frame('U', loc);
    w64(m + 11, ref);
    w64(m + 19, nref);
    w32(m + 27, sh);
    w32(m + 31, px);
    return nref;
  }
  void P(uint16_t loc, uint32_t px, uint32_t sh) {
    uint8_t* m = frame('P', loc);
    m[19] = 'B';
    w32(m + 20, sh);
    w32(m + 32, px);
  }
  void H(uint16_t loc, char state) { frame('H', loc)[19] = static_cast<uint8_t>(state); }
  void R(uint16_t loc, const char* name8, char category) {
    uint8_t* m = frame('R', loc);
    std::memcpy(m + 11, name8, 8);
    m[19] = static_cast<uint8_t>(category);
  }
};

constexpr uint16_t kLoc = 1;
constexpr uint32_t kBid = 100'000;  // $10.00
constexpr uint32_t kAsk = kBid + kTick;
constexpr uint64_t kPlace = hm(10, 0) + kSec;  // every test order is placed here

// One placement time per stock, at kPlace exactly.
fg::Config one_time(uint32_t stocks = 50) {
  fg::Config c;
  c.stocks = stocks;
  c.per_stock = 1;
  c.place_start = kPlace;
  c.place_end = kPlace + 1;
  return c;
}

// Stock 1 in the window: an execution at 09:31 makes it a candidate; at kPlace the book
// is bid `ahead` at $10.00 (one order each, refs returned) and asks 100 at $10.01.
struct Day {
  Feed f;
  std::vector<uint64_t> ahead;
  uint64_t ask = 0;
  explicit Day(std::vector<uint32_t> bids = {100}) {
    f.ts = hm(9, 30) + 1;
    for (uint32_t sh : bids) ahead.push_back(f.add(kLoc, 'B', kBid, sh));
    ask = f.add(kLoc, 'S', kAsk, 100);
    const uint64_t k = f.add(kLoc, 'S', kAsk + 4 * kTick, 100);
    f.ts = hm(9, 31);
    f.E(kLoc, k, 100);
    f.ts = kPlace;  // the next message places the orders, then applies
  }
  // The next nanosecond.
  void tick(uint64_t ns = 1) { f.ts += ns; }
};

using H = Handler<SortedVecLevels, FillGrade>;

std::unique_ptr<H> run(const std::vector<uint8_t>& d, const fg::Config& c) {
  auto h = std::make_unique<H>();
  h->observer() = FillGrade(c);
  EXPECT_EQ(h->feed(d.data(), d.size()), d.size());
  h->observer().finish(*h);
  return h;
}

const Hypo& buy(const H& h) {
  const auto& o = h.observer().orders;
  EXPECT_EQ(o.size(), 2u);
  EXPECT_EQ(o[0].side, 0);
  return o[0];
}

int st(const Hypo& o, int a) {
  return o.arm[static_cast<size_t>(a)].state;
}
int why(const Hypo& o, int a) {
  return o.arm[static_cast<size_t>(a)].why;
}
uint64_t when(const Hypo& o, int a) {
  return o.arm[static_cast<size_t>(a)].ts;
}

}  // namespace

TEST(FillGrade, SplitMixIsTheReferenceSequence) {
  // splitmix64 from seed 0: the published first outputs.
  SplitMix64 r{0};
  EXPECT_EQ(r.next(), 0xE220A8397B1DCDAFull);
  EXPECT_EQ(r.next(), 0x6E789E6AA1B965F4ull);
  SplitMix64 b{0};
  EXPECT_EQ(b.below(1), 0u);
  EXPECT_LT(b.below(10), 10u);
}

TEST(FillGrade, PlacementIsAtTheBestBehindEveryOrderThere) {
  Day day({100, 200});
  day.f.add(kLoc, 'B', kBid - kTick, 500);  // a level behind the best: not the order's
  auto h = run(day.f.d, one_time());
  const FillGrade& g = h->observer();
  EXPECT_EQ(g.chosen(), 1u);
  EXPECT_EQ(g.n.placed, 2u);
  const Hypo& o = buy(*h);
  EXPECT_EQ(o.price, kBid);
  EXPECT_EQ(o.level0, 300u);
  EXPECT_EQ(o.t_place, kPlace);
  EXPECT_EQ(o.mid2_0, int64_t{kBid} + int64_t{kAsk});
  EXPECT_EQ(g.orders[1].side, 1);
  EXPECT_EQ(g.orders[1].price, kAsk);
  // The add at kPlace came after the placement: nothing changed the buy (end of data).
  EXPECT_EQ(why(o, kTruth), kEndOfData);
}

TEST(FillGrade, TruthFillsOnAnExecutionBehindItAndFrontOnTheFirst) {
  Day day;
  const uint64_t b = day.f.add(kLoc, 'B', kBid, 100);  // joins behind the order
  day.tick();
  day.f.E(kLoc, day.ahead[0], 100);  // the order ahead: front, not truth
  const uint64_t t1 = day.f.ts;
  day.tick();
  day.f.E(kLoc, b, 40);  // behind: truth (a), l3_fifo
  const uint64_t t2 = day.f.ts;
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  EXPECT_EQ(st(o, kFront), kFilled);
  EXPECT_EQ(when(o, kFront), t1);
  EXPECT_EQ(why(o, kFront), kBehindExec);
  EXPECT_EQ(st(o, kTruth), kFilled);
  EXPECT_EQ(when(o, kTruth), t2);
  EXPECT_EQ(why(o, kTruth), kBehindExec);
  EXPECT_EQ(when(o, kTruthNoC), t2);
  EXPECT_EQ(why(o, kL3Fifo), kL3Behind);
  EXPECT_EQ(when(o, kL3Fifo), t2);
  // on_touch fills on the first print at p; on_through never (no print past p).
  EXPECT_EQ(why(o, kOnTouch), kPrintAt);
  EXPECT_EQ(when(o, kOnTouch), t1);
  EXPECT_EQ(why(o, kOnThrough), kEndOfData);
  // Queue arms: 100 ahead, a print of 100 takes q to 0, the next print fills.
  for (int a = kQueueNone; a <= kQueuePower2; ++a) {
    EXPECT_EQ(why(o, a), kQueuePrint) << kArmName[a];
    EXPECT_EQ(when(o, a), t2) << kArmName[a];
  }
}

TEST(FillGrade, AnExecutionPastThePriceFillsEveryExecutionArm) {
  Day day;
  const uint64_t low = day.f.add(kLoc, 'B', kBid - kTick, 100);
  day.tick();
  day.f.E(kLoc, day.ahead[0], 100);  // empties the level ...
  day.f.E(kLoc, low, 100);           // ... and the sweep goes on in the same nanosecond
  const uint64_t t = day.f.ts;
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  EXPECT_EQ(why(o, kTruth), kThroughExec);
  EXPECT_EQ(when(o, kTruth), t);
  EXPECT_EQ(why(o, kL3Fifo), kThroughExec);
  EXPECT_EQ(why(o, kOnThrough), kPrintThrough);
  EXPECT_EQ(why(o, kFront), kBehindExec);  // the first execution at p
}

TEST(FillGrade, AnEmptiedLevelWithdrawsAtTheEndOfItsNanosecond) {
  Day day;
  day.tick();
  day.f.D(kLoc, day.ahead[0]);
  const uint64_t t = day.f.ts;
  day.tick();
  day.f.add(kLoc, 'B', kBid - kTick, 100);  // a later nanosecond: settles the withdrawal
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  for (int a = 0; a < kArms; ++a) {
    EXPECT_EQ(st(o, a), kWithdrawn) << kArmName[a];
    EXPECT_EQ(why(o, a), kEmptied) << kArmName[a];
    EXPECT_EQ(when(o, a), t) << kArmName[a];
  }
}

TEST(FillGrade, AnOppositeAddAtThePriceInTheSameNanosecondFills) {
  Day day;
  day.tick();
  day.f.D(kLoc, day.ahead[0]);
  day.f.add(kLoc, 'S', kBid, 100);  // same nanosecond: the order would have traded
  const uint64_t t = day.f.ts;
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  for (int a = 0; a < kArms; ++a) {
    EXPECT_EQ(why(o, a), kOppAdd) << kArmName[a];
    EXPECT_EQ(when(o, a), t) << kArmName[a];
  }
  EXPECT_EQ(h->observer().n.opp_add_live, 0u);
}

TEST(FillGrade, AnOppositeAddWithTheLevelStillThereIsOnlyCounted) {
  Day day;
  day.tick();
  day.f.add(kLoc, 'S', kBid, 50);  // a locked book with the level present
  auto h = run(day.f.d, one_time());
  EXPECT_EQ(why(buy(*h), kTruth), kEndOfData);
  EXPECT_EQ(h->observer().n.opp_add_live, 1u);
}

TEST(FillGrade, AnExecutionPricedPastTheDisplayIsNotATruthFill) {
  // D12's class: an order displayed at p, ranked one tick better, executed at p + 1.
  Day day;
  const uint64_t hid = day.f.add(kLoc, 'B', kBid, 100);  // joins after the order
  day.tick();
  day.f.C(kLoc, hid, 100, kBid + kTick);
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  EXPECT_EQ(why(o, kTruth), kEndOfData);
  EXPECT_EQ(why(o, kFront), kEndOfData);
  EXPECT_EQ(why(o, kOnTouch), kEndOfData);  // a print above a buy's price
  // l3_fifo reads the display price: an order displayed at p that joined after executed.
  EXPECT_EQ(why(o, kL3Fifo), kL3Behind);
}

TEST(FillGrade, ANonPrintableExecutionFillsTruthAndIsACancelToTheTape) {
  Day day({100, 100});
  const uint64_t b = day.f.add(kLoc, 'B', kBid, 100);
  day.tick();
  day.f.C(kLoc, b, 100, kBid, false);
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  EXPECT_EQ(why(o, kTruth), kBehindExec);
  EXPECT_EQ(why(o, kOnTouch), kEndOfData);
  EXPECT_EQ(why(o, kQueueProrata), kEndOfData);
  // queue_all took the 100 as ahead: 200 - 100.
  EXPECT_EQ(o.arm[kQueueAll].q, 100.0);
  EXPECT_EQ(o.arm[kQueueNone].q, 200.0);
}

TEST(FillGrade, AHiddenTradeAtThePriceFillsTruthButNotTheNoCArms) {
  Day day;
  day.tick();
  day.f.P(kLoc, kBid, 100);
  const uint64_t t = day.f.ts;
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  EXPECT_EQ(why(o, kTruth), kHiddenTrade);
  EXPECT_EQ(when(o, kTruth), t);
  EXPECT_EQ(why(o, kFront), kHiddenTrade);
  EXPECT_EQ(why(o, kTruthNoC), kEndOfData);
  EXPECT_EQ(why(o, kFrontNoC), kEndOfData);
  EXPECT_EQ(o.c_with_display, 1);
  EXPECT_EQ(h->observer().n.c_with_display, 1u);
  // P at the midpoint is not at or past either side.
  Day mid;
  mid.tick();
  mid.f.P(kLoc, kBid + kTick / 2, 100);
  auto h2 = run(mid.f.d, one_time());
  EXPECT_EQ(why(buy(*h2), kTruth), kEndOfData);
  EXPECT_EQ(why(h2->observer().orders[1], kTruth), kEndOfData);
}

TEST(FillGrade, AHiddenTradeAfterTheLevelEmptiedIsNotCountedAsBeforeDisplay) {
  // Claim 5's count: a P at p in the nanosecond the level emptied fills truth, but no
  // displayed order was left at p, so it is not "with display" (Verifier 2, OM3).
  Day day;
  day.tick();
  day.f.D(kLoc, day.ahead[0]);
  day.f.P(kLoc, kBid, 100);
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  EXPECT_EQ(why(o, kTruth), kHiddenTrade);
  EXPECT_EQ(o.c_with_display, 0);
  EXPECT_EQ(h->observer().n.c_fires_truth, 1u);
  EXPECT_EQ(h->observer().n.c_with_display, 0u);
}

TEST(FillGrade, ABetterPriceOnTheSideWithdrawsAndAWorseOneDoesNot) {
  Day day;
  day.tick();
  day.f.add(kLoc, 'B', kBid - kTick, 100);
  day.tick();
  const uint64_t r = day.f.add(kLoc, 'B', kBid - 2 * kTick, 100);
  day.tick();
  day.f.U(kLoc, r, 100, kBid + kTick);  // a replace to a better price is an add there
  const uint64_t t = day.f.ts;
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  for (int a = 0; a < kArms; ++a) {
    EXPECT_EQ(why(o, a), kBetterPrice) << kArmName[a];
    EXPECT_EQ(when(o, a), t) << kArmName[a];
  }
}

TEST(FillGrade, AHaltWithdrawsAndAHaltedStockPlacesNothing) {
  Day day;
  day.tick();
  day.f.H(kLoc, 'H');
  const uint64_t t = day.f.ts;
  auto h = run(day.f.d, one_time());
  EXPECT_EQ(why(buy(*h), kTruth), kHalt);
  EXPECT_EQ(when(buy(*h), kTruth), t);

  Day pre;
  pre.f.ts = hm(10, 0) + 10;  // after the window: halted at the placement
  pre.f.H(kLoc, 'H');
  pre.f.ts = kPlace;
  pre.f.add(kLoc, 'B', kBid - kTick, 100);
  auto h2 = run(pre.f.d, one_time());
  EXPECT_EQ(h2->observer().n.placed, 0u);
  EXPECT_EQ(h2->observer().n.skipped_halted, 1u);
}

TEST(FillGrade, TheCutoffWithdrawsWhatIsStillLive) {
  Day day;
  day.f.ts = hm(15, 59) + 5;
  day.f.add(kLoc, 'B', kBid - kTick, 100);
  auto h = run(day.f.d, one_time());
  EXPECT_EQ(why(buy(*h), kTruth), kCutoff);
  EXPECT_EQ(when(buy(*h), kTruth), hm(15, 59));
}

TEST(FillGrade, AMessageStampedExactlyAtTheCutoffSeesTheWithdrawalFirst) {
  // 15:59:00 exactly: the cutoff is decided before that message (choice 5, OM12).
  for (const uint64_t at : {hm(15, 59) - 1, hm(15, 59)}) {
    Day day;
    day.f.ts = at;
    day.f.E(kLoc, day.ahead[0], 100);  // the first execution at p: the front order's fill
    auto h = run(day.f.d, one_time());
    const Hypo& o = buy(*h);
    if (at < hm(15, 59)) {
      EXPECT_EQ(st(o, kFront), kFilled);
      EXPECT_EQ(when(o, kFront), at);
    } else {
      EXPECT_EQ(why(o, kFront), kCutoff);
      EXPECT_EQ(why(o, kTruth), kCutoff);
    }
  }
}

TEST(FillGrade, QueueModelsFollowTheirCancelRules) {
  // 300 ahead (100 + 200), then 100 joins behind; a cancel of 50 from that order.
  Day day({100, 200});
  const uint64_t c = day.f.add(kLoc, 'B', kBid, 100);
  day.tick();
  day.f.X(kLoc, c, 50);
  day.f.ts = kPlace + 2 * kSec;  // past the 1 s queue sample
  day.f.add(kLoc, 'B', kBid - kTick, 100);
  day.f.ts = kPlace + 3 * kSec;
  day.f.D(kLoc, day.ahead[0]);
  day.f.ts = kPlace + 6 * kSec;  // past the 5 s sample
  day.f.add(kLoc, 'B', kBid - 2 * kTick, 100);
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  // The 1 s sample: L = 400, q = 300, d = 50; 300 truly ahead, errors are the estimates
  // minus 300 (power 2: prob = 100^2 / (100^2 + 300^2) = 0.1; 300 - 0.9 * 50 + min(95, 0)).
  const auto& s = o.qs[0];
  EXPECT_FLOAT_EQ(s[kQueueNone - kQueueNone].err, 0.0f);
  EXPECT_EQ(s[0].valid, 1);
  EXPECT_EQ(s[0].truth, 300u);
  EXPECT_EQ(s[0].level, 350u);
  EXPECT_FLOAT_EQ(s[kQueueAll - kQueueNone].err, -50.0f);
  EXPECT_FLOAT_EQ(s[kQueuePower2 - kQueueNone].err, -45.0f);
  EXPECT_FLOAT_EQ(s[kQueueProrata - kQueueNone].err, -37.5f);
  // The 5 s sample, after a delete of 100 ahead (L = 350): each model's own cancel rule.
  const auto& s5 = o.qs[1];
  EXPECT_EQ(s5[0].truth, 200u);
  EXPECT_EQ(s5[0].level, 250u);
  EXPECT_FLOAT_EQ(s5[kQueueNone - kQueueNone].err, 50.0f);  // min(300, 250) - 200
  EXPECT_FLOAT_EQ(s5[kQueueAll - kQueueNone].err, -50.0f);  // 250 - 100 - 200
  EXPECT_FLOAT_EQ(s5[kQueueProrata - kQueueNone].err,
                  static_cast<float>(262.5 - 100.0 * 262.5 / 350.0 - 200.0));
  EXPECT_EQ(o.qs[2][0].valid, 0);  // 10 s: after the end of data
}

TEST(FillGrade, PowerTwoNeverGoesNegativeAndSizeCapsEveryEstimate) {
  // The order is at the back (back = 0): a cancel of the whole level ahead.
  Day day({100});
  day.tick();
  day.f.X(kLoc, day.ahead[0], 60);
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  for (int a = kQueueNone; a <= kQueuePower2; ++a) {
    EXPECT_GE(o.arm[static_cast<size_t>(a)].q, 0.0) << kArmName[a];
    EXPECT_LE(o.arm[static_cast<size_t>(a)].q, 40.0) << kArmName[a];
  }
}

TEST(FillGrade, AMarkoutReadsTheMidAtItsHorizon) {
  Day day;
  const uint64_t b = day.f.add(kLoc, 'B', kBid, 100);
  day.tick();
  day.f.E(kLoc, day.ahead[0], 100);
  day.f.E(kLoc, b, 100);  // truth fills; the bid level is now empty
  const uint64_t t = day.f.ts;
  day.f.ts = t + kSec / 2;
  day.f.add(kLoc, 'B', kBid - kTick, 100);  // the bid at fill + 0.5 s
  day.f.ts = t + kSec;
  day.f.add(kLoc, 'S', kBid, 100);  // at fill + 1 s exactly: counts
  day.f.ts = t + 3 * kSec;
  day.f.add(kLoc, 'B', kBid - 5 * kTick, 100);
  auto h = run(day.f.d, one_time());
  const Hypo& o = buy(*h);
  ASSERT_EQ(when(o, kTruth), t);
  EXPECT_EQ(o.arm[kTruth].mid2[0], int64_t{kBid - kTick} + int64_t{kBid});
  EXPECT_EQ(o.arm[kTruth].mid2[1], int64_t{kBid - 5 * kTick + kTick * 4} + int64_t{kBid});
  EXPECT_EQ(h->observer().n.markouts_one_sided + h->observer().n.markouts_no_mid, 0u);
}

TEST(FillGrade, TheUniverseIsTheTopByExecutionsAfterItsFilters) {
  Feed f;
  f.ts = hm(9, 30) + 1;
  // locate: executions in the window, bid, spread in ticks, a halt
  struct S {
    uint16_t loc;
    int execs;
    uint32_t bid;
    uint32_t spread;
    bool halt;
  };
  const S ss[] = {{1, 3, kBid, 5, false}, {2, 5, kBid, 1, false}, {3, 9, 5'000, 1, false},
                  {4, 7, kBid, 1, true},  {5, 0, kBid, 1, false}, {6, 1, kBid, 1, false}};
  for (const S& s : ss) {
    f.add(s.loc, 'B', s.bid, 100);
    f.add(s.loc, 'S', s.bid + s.spread * kTick, 100);
  }
  f.ts = hm(9, 40);
  for (const S& s : ss) {
    for (int j = 0; j < s.execs; ++j) {
      const uint64_t r = f.add(s.loc, 'S', s.bid + 20 * kTick, 100);
      f.E(s.loc, r, 100);
    }
    if (s.halt) {
      f.H(s.loc, 'H');
      f.H(s.loc, 'T');
    }
  }
  f.ts = kPlace;
  f.add(9, 'B', kBid, 100);
  auto h = run(f.d, one_time(2));
  const FillGrade& g = h->observer();
  EXPECT_EQ(g.n.candidates, 5u);
  EXPECT_EQ(g.n.excluded_min_bid, 1u);
  EXPECT_EQ(g.n.excluded_halted, 1u);
  ASSERT_EQ(g.chosen(), 2u);
  EXPECT_EQ(g.chosen_locates_for_tests()[0], 2);
  EXPECT_EQ(g.chosen_locates_for_tests()[1], 1);
  EXPECT_EQ(g.large_tick()[0], 1);
  EXPECT_EQ(g.large_tick()[1], 0);
  EXPECT_EQ(g.n.window_samples, 1800u);
}

TEST(FillGrade, ExecutionsOnUnknownReferencesDoNotCountTowardRank) {
  // Choice 7: an E or C counts only when its reference is on the book (OM10b).
  Feed f;
  f.ts = hm(9, 30) + 1;
  for (const uint16_t loc : {uint16_t{1}, uint16_t{2}}) {
    f.add(loc, 'B', kBid, 100);
    f.add(loc, 'S', kAsk, 100);
  }
  f.ts = hm(9, 40);
  for (int j = 0; j < 2; ++j) f.E(1, f.add(1, 'S', kAsk + 20 * kTick, 100), 100);
  f.E(2, f.add(2, 'S', kAsk + 20 * kTick, 100), 100);
  for (uint64_t ref = 900'000; ref < 900'003; ++ref) {
    f.E(2, ref, 100);
    f.C(2, ref + 10, 100, kAsk);
  }
  f.ts = kPlace;
  f.add(9, 'B', kBid, 100);
  auto h = std::make_unique<H>();
  h->observer() = FillGrade(one_time(2));
  h->feed(f.d.data(), f.d.size());  // the unknown references are the handler's anomalies
  h->observer().finish(*h);
  const FillGrade& g = h->observer();
  ASSERT_EQ(g.chosen(), 2u);
  EXPECT_EQ(g.chosen_locates_for_tests()[0], 1);  // 2 known executions beat 1 known + 6
  EXPECT_EQ(g.chosen_locates_for_tests()[1], 2);
}

TEST(FillGrade, LargeTickAtExactlyHalfTheSamples) {
  // 1,800 samples at 09:30:00 + k s, each the book before the first message at or after
  // it. Stock 1 is one tick wide for samples 0-899 (exactly half: large), stock 2 for
  // 0-898 (not), then each widens to two ticks (OM11).
  Feed f;
  f.ts = hm(9, 30) - 10;
  uint64_t ask[3] = {0, 0, 0};
  for (const uint16_t loc : {uint16_t{1}, uint16_t{2}}) {
    f.add(loc, 'B', kBid, 100);
    ask[loc] = f.add(loc, 'S', kAsk, 100);
  }
  f.ts = hm(9, 31);
  for (int j = 0; j < 2; ++j) f.E(1, f.add(1, 'S', kAsk + 20 * kTick, 100), 100);
  f.E(2, f.add(2, 'S', kAsk + 20 * kTick, 100), 100);
  for (const uint16_t loc : {uint16_t{2}, uint16_t{1}}) {
    f.ts = hm(9, 30) + (loc == 1 ? 900 : 899) * kSec - 1;
    f.D(loc, ask[loc]);
    f.add(loc, 'S', kAsk + kTick, 100);
  }
  f.ts = kPlace;
  f.add(9, 'B', kBid, 100);
  auto h = run(f.d, one_time(2));
  const FillGrade& g = h->observer();
  EXPECT_EQ(g.n.window_samples, 1800u);
  ASSERT_EQ(g.chosen(), 2u);
  EXPECT_EQ(g.chosen_locates_for_tests()[0], 1);
  EXPECT_EQ(g.large_tick()[0], 1);
  EXPECT_EQ(g.large_tick()[1], 0);
}

TEST(FillGrade, LargeTickOnlyKeepsTheRankOrderAndTakesTheFirstN) {
  // D32: rank as D26 does, drop what is not large-tick, then cut. Locate 1 has the most
  // executions and a wide spread; 2, 3 and 4 are one tick wide; 5 is two ticks wide.
  Feed f;
  f.ts = hm(9, 30) + 1;
  struct S {
    uint16_t loc;
    int execs;
    uint32_t spread;
  };
  const S ss[] = {{1, 9, 5}, {2, 7, 1}, {3, 5, 1}, {4, 3, 1}, {5, 2, 2}};
  for (const S& s : ss) {
    f.add(s.loc, 'B', kBid, 100);
    f.add(s.loc, 'S', kBid + s.spread * kTick, 100);
  }
  f.ts = hm(9, 40);
  for (const S& s : ss)
    for (int j = 0; j < s.execs; ++j) f.E(s.loc, f.add(s.loc, 'S', kBid + 20 * kTick, 100), 100);
  f.ts = kPlace;
  f.add(9, 'B', kBid, 100);
  {
    auto h = run(f.d, one_time(2));  // D26's set: the top two, large-tick or not
    const FillGrade& g = h->observer();
    ASSERT_EQ(g.chosen(), 2u);
    EXPECT_EQ(g.chosen_locates_for_tests()[0], 1);
    EXPECT_EQ(g.chosen_locates_for_tests()[1], 2);
    EXPECT_EQ(g.n.eligible, 5u);
    EXPECT_EQ(g.n.eligible_large_tick, 3u);
    EXPECT_EQ(g.n.large_tick, 1u);
  }
  fg::Config c = one_time(2);
  c.large_tick_only = true;
  auto h = run(f.d, c);
  const FillGrade& g = h->observer();
  ASSERT_EQ(g.chosen(), 2u);
  EXPECT_EQ(g.chosen_locates_for_tests()[0], 2);  // not 1: the most active is not large-tick
  EXPECT_EQ(g.chosen_locates_for_tests()[1], 3);  // not 4: the cut comes after the filter
  EXPECT_EQ(g.large_tick()[0], 1);
  EXPECT_EQ(g.large_tick()[1], 1);
  EXPECT_EQ(g.n.eligible, 5u);
  EXPECT_EQ(g.n.eligible_large_tick, 3u);
  EXPECT_EQ(g.n.large_tick, 2u);
  EXPECT_EQ(g.n.chosen, 2u);
  // Fewer large-tick stocks than asked for: all of them, and no other.
  c.stocks = 10;
  auto all = run(f.d, c);
  ASSERT_EQ(all->observer().chosen(), 3u);
  EXPECT_EQ(all->observer().chosen_locates_for_tests()[2], 4);
  EXPECT_EQ(all->observer().orders.size(), 6u);  // a buy and a sell on each, none on 1 or 5
}

TEST(FillGrade, TheMarketCategoryIsTheDirectoryMessagesByte) {
  // D32 reads the listing market from the R message (ITCH 5.0: Market Category, offset
  // 19). A locate no R named has none (0); an R after 10:00 is not read.
  Feed f;
  f.ts = hm(4, 0);
  f.R(1, "AAAA    ", 'Q');
  f.R(2, "BBBB    ", 'N');
  f.ts = hm(9, 30) + 1;
  for (const uint16_t loc : {uint16_t{1}, uint16_t{2}, uint16_t{3}}) {
    f.add(loc, 'B', kBid, 100);
    f.add(loc, 'S', kAsk, 100);
  }
  f.ts = hm(9, 40);
  for (const uint16_t loc : {uint16_t{1}, uint16_t{2}, uint16_t{3}})
    for (int j = 0; j < 4 - loc; ++j) f.E(loc, f.add(loc, 'S', kAsk + 20 * kTick, 100), 100);
  f.ts = kPlace;
  f.add(9, 'B', kBid, 100);
  f.R(3, "CCCC    ", 'P');
  auto h = run(f.d, one_time(3));
  const FillGrade& g = h->observer();
  ASSERT_EQ(g.chosen(), 3u);
  ASSERT_EQ(g.chosen_locates_runner_local(), (std::vector<uint16_t>{1, 2, 3}));
  EXPECT_EQ(g.market_category_by_rank(0), 'Q');
  EXPECT_EQ(g.market_category_by_rank(1), 'N');
  EXPECT_EQ(g.market_category_by_rank(2), 0);
  EXPECT_EQ(h->ticker(1), "AAAA");
}

TEST(FillGrade, TheNamedSyntheticDayChangesOnlyNamesAndCategories) {
  // SynthConfig::names (D32's dry run): the same day, byte for byte, but for the 8 name
  // bytes of every R and H and the R's category. So every order and count is the same.
  SynthConfig plain;
  plain.events = 60'000;
  SynthConfig named = plain;
  named.names = true;
  const std::vector<uint8_t> a = synthetic_day(plain), b = synthetic_day(named);
  ASSERT_EQ(a.size(), b.size());
  size_t pos = 0, diff_outside = 0, directories = 0;
  while (pos + 2 <= a.size()) {
    const size_t len = be16(a.data() + pos);
    const uint8_t t = a[pos + 2];
    for (size_t i = 0; i < len; ++i) {
      const bool name_or_category =
          (t == 'R' && i >= 11 && i <= 19) || (t == 'H' && i >= 11 && i < 19);
      if (a[pos + 2 + i] != b[pos + 2 + i] && !name_or_category) ++diff_outside;
    }
    directories += t == 'R';
    pos += 2 + len;
  }
  EXPECT_EQ(diff_outside, 0u);
  EXPECT_EQ(directories, 60u);
  auto ha = run(a, fg::Config{}), hb = run(b, fg::Config{});
  const FillGrade &ga = ha->observer(), &gb = hb->observer();
  ASSERT_EQ(ga.orders.size(), gb.orders.size());
  for (size_t i = 0; i < ga.orders.size(); ++i) {
    ASSERT_EQ(ga.orders[i].locate, gb.orders[i].locate);
    for (size_t k = 0; k < kArms; ++k) {
      ASSERT_EQ(ga.orders[i].arm[k].state, gb.orders[i].arm[k].state);
      ASSERT_EQ(ga.orders[i].arm[k].ts, gb.orders[i].arm[k].ts);
    }
  }
  // Each stock has its own name, the same whatever the seed, and the categories cycle.
  EXPECT_EQ(hb->ticker(1), "SYN00001");
  EXPECT_EQ(hb->ticker(60), "SYN00060");
  EXPECT_EQ(ha->ticker(1), "SYNTHETC");
  named.seed = 7;
  auto hc = run(synthetic_day(named), fg::Config{});
  EXPECT_EQ(hc->ticker(37), "SYN00037");
  const FillGrade& gc = hc->observer();
  size_t seen_codes = 0;
  for (size_t r = 0; r < gc.chosen(); ++r) {
    const uint16_t loc = gc.chosen_locates_runner_local()[r];
    EXPECT_EQ(gc.market_category_by_rank(r), kSynthMarkets[(loc - 1u) % kSynthMarketCount]);
    seen_codes |= size_t{1} << ((loc - 1u) % kSynthMarketCount);
  }
  EXPECT_EQ(seen_codes, (size_t{1} << kSynthMarketCount) - 1);  // every code, the space too
  for (size_t r = 0; r < ga.chosen(); ++r) EXPECT_EQ(ga.market_category_by_rank(r), 0);
}

TEST(FillGrade, PlacementTimesAreFixedByTheSeedAndSorted) {
  const std::vector<uint8_t> d = synthetic_day({});
  fg::Config c;
  c.per_stock = 50;
  auto a = run(d, c);
  auto b = run(d, c);
  c.seed = 2;
  auto other = run(d, c);
  const auto& oa = a->observer().orders;
  const auto& ob = b->observer().orders;
  ASSERT_EQ(oa.size(), ob.size());
  ASSERT_GT(oa.size(), 100u);
  bool differs = oa.size() != other->observer().orders.size();
  for (size_t i = 0; i < oa.size(); ++i) {
    EXPECT_EQ(oa[i].t_place, ob[i].t_place);
    if (i) {
      EXPECT_LE(oa[i - 1].t_place, oa[i].t_place);
    }
    EXPECT_GE(oa[i].t_place, c.place_start);
    EXPECT_LT(oa[i].t_place, c.place_end);
    if (!differs && oa[i].t_place != other->observer().orders[i].t_place) differs = true;
  }
  EXPECT_TRUE(differs);
}

namespace {
size_t prefix_before(const std::vector<uint8_t>& d, uint64_t cut) {
  size_t pos = 0;
  while (pos + 2 <= d.size()) {
    const size_t len = be16(d.data() + pos);
    if (View{d.data() + pos + 2}.timestamp() >= cut) break;
    pos += size_t{2} + len;
  }
  return pos;
}
}  // namespace

TEST(FillGrade, TheSyntheticDayIsCleanAndDeterministic) {
  const std::vector<uint8_t> d = synthetic_day({});
  EXPECT_EQ(d, synthetic_day({}));
  SynthConfig other;
  other.seed = 2;
  EXPECT_NE(d, synthetic_day(other));
  auto h = run(d, fg::Config{});
  const Counters& c = h->counters();
  EXPECT_EQ(c.frames.unknown + c.frames.bad_length + c.replace_to_zero + c.exec_exceeds_remaining +
                c.bad_side,
            0u);
  const FillGrade& g = h->observer();
  EXPECT_EQ(g.n.unknown_ref, 0u);
  EXPECT_EQ(g.n.excluded_min_bid, 1u);  // the stock under $1
  EXPECT_EQ(g.n.chosen, 50u);
  EXPECT_GT(g.n.large_tick, 0u);
  EXPECT_LT(g.n.large_tick, 50u);
  EXPECT_GT(g.n.skipped_halted, 0u);  // the halted stock's placements in its halt
  // Every rule fires somewhere.
  std::array<uint64_t, 16> why_truth{}, why_any{};
  for (const Hypo& o : g.orders) {
    ++why_truth[o.arm[kTruth].why];
    for (const ArmOut& r : o.arm) ++why_any[r.why];
  }
  for (uint8_t w :
       {kBehindExec, kThroughExec, kHiddenTrade, kOppAdd, kBetterPrice, kEmptied, kHalt})
    EXPECT_GT(why_truth[w], 0u) << kWhyName[w];
  for (uint8_t w : {kL3Behind, kPrintAt, kPrintThrough, kQueuePrint}) EXPECT_GT(why_any[w], 0u);
  EXPECT_GT(g.n.c_with_display, 0u);
}

TEST(FillGrade, SyntheticEventTimesSpanTheDayAtAnyLength) {
  // The dry run's 5M-event day ended before 10:00: span * i overflowed 64 bits.
  const uint64_t start = hm(9, 30), span = hm(16, 0) - hm(9, 30);
  for (uint64_t events : {1000ull, 400'000ull, 5'000'000ull, 50'000'000ull}) {
    EXPECT_EQ(SynthDay::slot(start, span, 0, events), start);
    const uint64_t last = SynthDay::slot(start, span, events - 1, events);
    EXPECT_LT(last, hm(16, 0)) << events;
    EXPECT_GE(last, hm(16, 0) - span / events) << events;
    EXPECT_LE(SynthDay::slot(start, span, events / 2, events), hm(12, 45)) << events;
    EXPECT_GE(SynthDay::slot(start, span, events / 2, events), hm(12, 44)) << events;
  }
}

TEST(FillGrade, BothLevelContainersGiveTheSameOrders) {
  const std::vector<uint8_t> d = synthetic_day({});
  auto a = run(d, fg::Config{});
  auto m = std::make_unique<Handler<MapLevels, FillGrade>>();
  m->observer() = FillGrade(fg::Config{});
  m->feed(d.data(), d.size());
  m->observer().finish(*m);
  const auto& oa = a->observer().orders;
  const auto& om = m->observer().orders;
  ASSERT_EQ(oa.size(), om.size());
  for (size_t i = 0; i < oa.size(); ++i)
    for (int k = 0; k < kArms; ++k) {
      const ArmOut& x = oa[i].arm[static_cast<size_t>(k)];
      const ArmOut& y = om[i].arm[static_cast<size_t>(k)];
      ASSERT_EQ(x.state, y.state) << i << " " << kArmName[k];
      ASSERT_EQ(x.why, y.why) << i << " " << kArmName[k];
      ASSERT_EQ(x.ts, y.ts) << i << " " << kArmName[k];
      ASSERT_EQ(x.mid2, y.mid2) << i << " " << kArmName[k];
      ASSERT_EQ(x.q, y.q) << i << " " << kArmName[k];
    }
}

TEST(FillGrade, APrefixCutAtANanosecondDecidesNothingDifferently) {
  // D26: every decision stamped before the cut is the same with or without the rest of
  // the day; whatever was still open at the cut ends as end_of_data.
  const std::vector<uint8_t> d = synthetic_day({});
  auto full = run(d, fg::Config{});
  for (uint64_t cut : {hm(10, 0) + 7 * kSec + 3, hm(12, 34) + 5, hm(15, 0)}) {
    const size_t n = prefix_before(d, cut);
    ASSERT_LT(n, d.size());
    auto part =
        run(std::vector<uint8_t>(d.begin(), d.begin() + static_cast<long>(n)), fg::Config{});
    const auto& of = full->observer().orders;
    const auto& op = part->observer().orders;
    ASSERT_LE(op.size(), of.size());
    ASSERT_GT(op.size(), 0u);
    const uint64_t last = [&] {
      uint64_t ts = 0;
      for (size_t pos = 0; pos < n; pos += size_t{2} + be16(d.data() + pos))
        ts = View{d.data() + pos + 2}.timestamp();
      return ts;
    }();
    size_t open = 0, decided = 0;
    for (size_t i = 0; i < op.size(); ++i) {
      ASSERT_EQ(op[i].t_place, of[i].t_place);
      for (int k = 0; k < kArms; ++k) {
        const ArmOut& p = op[i].arm[static_cast<size_t>(k)];
        const ArmOut& f = of[i].arm[static_cast<size_t>(k)];
        if (p.why == kEndOfData) {
          ++open;
          ASSERT_TRUE(f.ts >= p.ts) << i << " " << kArmName[k];
          continue;
        }
        ++decided;
        ASSERT_LT(p.ts, cut);
        ASSERT_EQ(p.state, f.state) << i << " " << kArmName[k];
        ASSERT_EQ(p.why, f.why) << i << " " << kArmName[k];
        ASSERT_EQ(p.ts, f.ts) << i << " " << kArmName[k];
      }
      // and the queue samples taken before the cut
      for (int k = 0; k < kAges; ++k)
        if (op[i].t_place + fg::Config{}.ages[static_cast<size_t>(k)] <= last)
          for (int q = 0; q < kQueueArms; ++q) {
            const QueueSample& p = op[i].qs[static_cast<size_t>(k)][static_cast<size_t>(q)];
            const QueueSample& f = of[i].qs[static_cast<size_t>(k)][static_cast<size_t>(q)];
            ASSERT_EQ(p.valid, f.valid) << i << " age " << k << " arm " << q;
            ASSERT_EQ(p.err, f.err)
                << i << " age " << k << " arm " << q << " placed " << op[i].t_place << " last "
                << last << " cut " << cut << " truth " << p.truth << "/" << f.truth;
          }
    }
    EXPECT_GT(open, 0u);
    EXPECT_GT(decided, 0u);
  }
}

// ------------------------------------------------ the streamed reader (D30)

namespace {

std::string write_temp(const std::string& name, const std::vector<uint8_t>& bytes) {
  const std::string path = testing::TempDir() + "fillgrade_stream_" + name;
  FILE* f = std::fopen(path.c_str(), "wb");
  EXPECT_NE(f, nullptr);
  if (f) {
    EXPECT_EQ(std::fwrite(bytes.data(), 1, bytes.size(), f), bytes.size());
    std::fclose(f);
  }
  return path;
}

// Streams `path` through a fresh handler in chunks of `chunk` bytes, as the tool does.
std::unique_ptr<H> run_streamed(const std::string& path, size_t chunk, bool* ok, size_t* left,
                                std::string* err) {
  auto h = std::make_unique<H>();
  h->observer() = FillGrade(fg::Config{});
  *ok = stream_file(
      path, chunk, [&](const uint8_t* p, size_t n) { return h->feed(p, n); }, left, *err);
  h->observer().finish(*h);
  return h;
}

void expect_same_orders(const H& a, const H& b) {
  const auto& oa = a.observer().orders;
  const auto& ob = b.observer().orders;
  ASSERT_EQ(oa.size(), ob.size());
  ASSERT_GT(oa.size(), 100u);
  for (size_t i = 0; i < oa.size(); ++i) {
    ASSERT_EQ(oa[i].t_place, ob[i].t_place) << i;
    for (int k = 0; k < kArms; ++k) {
      const ArmOut& x = oa[i].arm[static_cast<size_t>(k)];
      const ArmOut& y = ob[i].arm[static_cast<size_t>(k)];
      ASSERT_EQ(x.state, y.state) << i << " " << kArmName[k];
      ASSERT_EQ(x.why, y.why) << i << " " << kArmName[k];
      ASSERT_EQ(x.ts, y.ts) << i << " " << kArmName[k];
      ASSERT_EQ(x.mid2, y.mid2) << i << " " << kArmName[k];
      ASSERT_EQ(x.q, y.q) << i << " " << kArmName[k];
    }
  }
  EXPECT_EQ(a.counters().frames.messages, b.counters().frames.messages);
  EXPECT_EQ(a.observer().n.chosen, b.observer().n.chosen);
  EXPECT_EQ(a.observer().n.large_tick, b.observer().n.large_tick);
  EXPECT_EQ(a.observer().n.placed, b.observer().n.placed);
}

#ifdef ITCH_HAVE_ZLIB
// One gzip member holding `raw`.
std::vector<uint8_t> gz(const std::vector<uint8_t>& raw) {
  z_stream zs{};
  EXPECT_EQ(deflateInit2(&zs, 6, Z_DEFLATED, 16 + MAX_WBITS, 8, Z_DEFAULT_STRATEGY), Z_OK);
  std::vector<uint8_t> out(deflateBound(&zs, static_cast<uLong>(raw.size())) + 64);
  zs.next_in = const_cast<Bytef*>(raw.data());
  zs.avail_in = static_cast<uInt>(raw.size());
  zs.next_out = out.data();
  zs.avail_out = static_cast<uInt>(out.size());
  EXPECT_EQ(deflate(&zs, Z_FINISH), Z_STREAM_END);
  out.resize(zs.total_out);
  deflateEnd(&zs);
  return out;
}
#endif

}  // namespace

TEST(FillGradeStream, APlainFileStreamedInAnyChunkSizeGivesTheInMemoryRun) {
  const std::vector<uint8_t> d = synthetic_day({});
  auto mem = run(d, fg::Config{});
  const std::string path = write_temp("plain.itch", d);
  // 37 bytes: most messages straddle two or more chunks; 4,093: a prime, so boundaries fall
  // everywhere in a message; 1 MiB: the file in a few reads.
  for (size_t chunk : {size_t{1} << 20, size_t{4093}, size_t{37}}) {
    bool ok = false;
    size_t left = 99;
    std::string err;
    auto s = run_streamed(path, chunk, &ok, &left, &err);
    ASSERT_TRUE(ok) << err;
    EXPECT_EQ(left, 0u);
    expect_same_orders(*mem, *s);
  }
  std::remove(path.c_str());
}

TEST(FillGradeStream, APartialMessageAtTheEndIsLeftOverAndAMissingFileIsAnError) {
  std::vector<uint8_t> d = synthetic_day({});
  d.push_back(0);  // a length prefix's first byte, with nothing after it
  d.push_back(12);
  d.push_back('S');
  const std::string path = write_temp("partial.itch", d);
  bool ok = false;
  size_t left = 0;
  std::string err;
  run_streamed(path, 4093, &ok, &left, &err);
  EXPECT_TRUE(ok) << err;
  EXPECT_EQ(left, 3u);
  std::remove(path.c_str());
  run_streamed(path, 4093, &ok, &left, &err);
  EXPECT_FALSE(ok);
  EXPECT_NE(err.find("cannot open"), std::string::npos);
}

#ifdef ITCH_HAVE_ZLIB
TEST(FillGradeStream, AGzipFileOfTwoMembersStreamedGivesTheInMemoryRun) {
  // Two members, split mid-message, as concatenated gzip files are: zlib checks each
  // member's CRC-32 and length, and the reader starts the next member after each end.
  const std::vector<uint8_t> d = synthetic_day({});
  auto mem = run(d, fg::Config{});
  const size_t half = d.size() / 2 + 5;
  std::vector<uint8_t> z = gz(std::vector<uint8_t>(d.begin(), d.begin() + static_cast<long>(half)));
  const std::vector<uint8_t> z2 =
      gz(std::vector<uint8_t>(d.begin() + static_cast<long>(half), d.end()));
  z.insert(z.end(), z2.begin(), z2.end());
  const std::string path = write_temp("two.gz", z);
  for (size_t chunk : {size_t{1} << 20, size_t{4093}, size_t{37}}) {
    bool ok = false;
    size_t left = 99;
    std::string err;
    auto s = run_streamed(path, chunk, &ok, &left, &err);
    ASSERT_TRUE(ok) << err;
    EXPECT_EQ(left, 0u);
    expect_same_orders(*mem, *s);
  }
  std::remove(path.c_str());
}

TEST(FillGradeStream, ATruncatedOrDamagedGzipFileIsAnError) {
  const std::vector<uint8_t> d = synthetic_day({});
  const std::vector<uint8_t> z = gz(d);
  // Truncated: the last 100 bytes (part of the stream and its CRC-32 and length) are gone.
  const std::string cut = write_temp("cut.gz", std::vector<uint8_t>(z.begin(), z.end() - 100));
  bool ok = true;
  size_t left = 0;
  std::string err;
  run_streamed(cut, 4093, &ok, &left, &err);
  EXPECT_FALSE(ok);
  EXPECT_NE(err.find("ends early"), std::string::npos) << err;
  std::remove(cut.c_str());
  // Only the 8-byte trailer gone: every byte of data inflates, the check is still missing.
  const std::string notail = write_temp("notail.gz", std::vector<uint8_t>(z.begin(), z.end() - 8));
  ok = true;
  err.clear();
  run_streamed(notail, 4093, &ok, &left, &err);
  EXPECT_FALSE(ok);
  std::remove(notail.c_str());
  // Damaged: the stored CRC-32 does not match the data.
  std::vector<uint8_t> bad = z;
  bad[bad.size() - 8] ^= 0xff;
  const std::string crc = write_temp("crc.gz", bad);
  ok = true;
  err.clear();
  run_streamed(crc, 4093, &ok, &left, &err);
  EXPECT_FALSE(ok);
  EXPECT_NE(err.find("damaged"), std::string::npos) << err;
  std::remove(crc.c_str());
}
#endif
