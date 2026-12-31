// The ITCH head-to-head's baseline arms (src/itch_h2h) against this repo's handler. Built
// once per baseline (ITCH_H2H_VARIANT_HEADER names it: mm, opt or agg), each twice:
//   itch_h2h_standin_<v>_tests    against tests/itch_h2h_fake (our stand-ins with CppTrader's
//                                 names), everywhere, so the adapters' and the driver's logic
//                                 is tested on every machine;
//   itch_h2h_cpptrader_<v>_tests  against the real CppTrader at the pinned commit, only in
//                                 the offload job (scripts/itch_h2h_job.sh), which fetches it.
// Same tests in both: hand-built days for each message's meaning, what each view of the
// digest can and cannot see, a synthetic day at many checkpoints, reuse, the limits of the
// fixed-size variants, and the driver's modes end to end on a file.
#include <gtest/gtest.h>

#include <cstdint>
#include <cstdio>
#include <fstream>
#include <string>
#include <vector>

#include "itch/fillgrade_synth.h"
#include "itch_h2h/driver.h"
#include ITCH_H2H_VARIANT_HEADER

// CppTrader's benchmark sources bring whole namespaces into the global one; everything here
// lives in a namespace of its own so that none of its names can meet one of theirs.
namespace itch_h2h_tests {

using itch_h2h::BaseArm;
using itch_h2h::Digest;
using itch_h2h::OursArm;
using itch_h2h::ParityReport;
using itch_h2h::Scan;
using itch_h2h::View;

namespace {

// A day written message by message.
struct Day {
  std::vector<uint8_t> b;
  uint64_t ts = 34200ull * 1000000000ull;

  uint8_t* frame(char type, uint16_t locate, size_t len) {
    const size_t at = b.size();
    b.resize(at + 2 + len, 0);
    b[at] = static_cast<uint8_t>(len >> 8);
    b[at + 1] = static_cast<uint8_t>(len);
    uint8_t* m = b.data() + at + 2;
    if (len == 0) return m;
    m[0] = static_cast<uint8_t>(type);
    put(m + 1, locate, 2);
    put(m + 5, ++ts, 6);
    return m;
  }
  uint8_t* known(char type, uint16_t locate) {
    return frame(type, locate, itch::kLength[static_cast<uint8_t>(type)]);
  }
  static void put(uint8_t* p, uint64_t v, int n) {
    for (int i = 0; i < n; ++i) p[i] = static_cast<uint8_t>(v >> (8 * (n - 1 - i)));
  }
  Day& R(uint16_t loc) {
    uint8_t* m = known('R', loc);
    std::memcpy(m + 11, "TESTSTCK", 8);
    return *this;
  }
  Day& A(uint16_t loc, uint64_t ref, char side, uint32_t shares, uint32_t price, char type = 'A') {
    uint8_t* m = known(type, loc);
    put(m + 11, ref, 8);
    m[19] = static_cast<uint8_t>(side);
    put(m + 20, shares, 4);
    std::memcpy(m + 24, "TESTSTCK", 8);
    put(m + 32, price, 4);
    return *this;
  }
  Day& E(uint16_t loc, uint64_t ref, uint32_t shares) {
    uint8_t* m = known('E', loc);
    put(m + 11, ref, 8);
    put(m + 19, shares, 4);
    return *this;
  }
  Day& C(uint16_t loc, uint64_t ref, uint32_t shares, uint32_t price) {
    uint8_t* m = known('C', loc);
    put(m + 11, ref, 8);
    put(m + 19, shares, 4);
    m[31] = 'Y';
    put(m + 32, price, 4);
    return *this;
  }
  Day& X(uint16_t loc, uint64_t ref, uint32_t shares) {
    uint8_t* m = known('X', loc);
    put(m + 11, ref, 8);
    put(m + 19, shares, 4);
    return *this;
  }
  Day& D(uint16_t loc, uint64_t ref) {
    put(known('D', loc) + 11, ref, 8);
    return *this;
  }
  Day& U(uint16_t loc, uint64_t orig, uint64_t ref, uint32_t shares, uint32_t price) {
    uint8_t* m = known('U', loc);
    put(m + 11, orig, 8);
    put(m + 19, ref, 8);
    put(m + 27, shares, 4);
    put(m + 31, price, 4);
    return *this;
  }
  Day& other(char type) {
    known(type, 0);
    return *this;
  }
};

ParityReport parity(const Day& d, uint64_t every = 1, bool reuse = false) {
  const Scan sc = itch_h2h::scan(d.b.data(), d.b.size(), every);
  return itch_h2h::parity_run<BaseArm>(d.b.data(), sc, itch::Config{}, reuse);
}

Digest base_digest(const Day& d) {
  BaseArm a;
  a.fresh();
  a.feed(d.b.data(), d.b.size());
  return a.digest();
}
Digest ours_digest(const Day& d, View v) {
  OursArm a;
  a.fresh();
  a.feed(d.b.data(), d.b.size());
  return itch_h2h::digest_of(a.handler(), v);
}

// Two stocks, both sides, several prices, and every book message kind at least once.
Day busy_day() {
  Day d;
  d.other('S');
  d.R(1).R(2);
  d.A(1, 10, 'B', 100, 100000).A(1, 11, 'B', 200, 100000).A(1, 12, 'B', 300, 99900);
  d.A(1, 13, 'S', 100, 100100).A(1, 14, 'S', 150, 100300, 'F').A(1, 15, 'S', 50, 100100);
  d.A(2, 20, 'B', 500, 2500).A(2, 21, 'S', 500, 2600).A(2, 22, 'S', 70, 2700);
  d.E(1, 10, 40);               // partial execution: keeps its place
  d.X(1, 11, 50);               // partial cancel: keeps its place
  d.C(1, 13, 100, 100050);      // executed in full at another price: the order leaves
  d.U(1, 12, 16, 250, 100000);  // replace onto another level: back of that queue
  d.U(1, 10, 17, 60, 100000);   // replace at its own price: back of its queue
  d.D(2, 21);                   // a level leaves
  d.E(2, 20, 500);              // the last bid of stock 2 leaves
  d.other('P').other('Q').other('B').other('H').other('Y').other('L');
  d.A(2, 23, 'B', 10, 2400);
  return d;
}

std::string slurp(const std::string& path) {
  std::ifstream f(path);
  std::stringstream ss;
  ss << f.rdbuf();
  return ss.str();
}
std::string temp_path(const std::string& name) {
  return testing::TempDir() + "/itch_h2h_" + itch_h2h::kBinary + "_" + name;
}
std::string write_day(const std::vector<uint8_t>& bytes, const std::string& name) {
  const std::string path = temp_path(name);
  std::ofstream f(path, std::ios::binary);
  f.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
  return path;
}
template <class Arm>
int run_driver_as(std::vector<std::string> args) {
  std::vector<char*> argv;
  args.insert(args.begin(), "itch_h2h");
  for (std::string& a : args) argv.push_back(a.data());
  testing::internal::CaptureStdout();
  const int rc = itch_h2h::run<Arm>(static_cast<int>(argv.size()), argv.data(), itch_h2h::kBinary);
  testing::internal::GetCapturedStdout();
  return rc;
}
int run_driver(std::vector<std::string> args) {
  return run_driver_as<BaseArm>(std::move(args));
}

// Baselines that are wrong in one way each, for the gate's own checks.
struct ErrorForAMessage : BaseArm {  // the two counts still add up to the frames
  uint64_t messages() const { return BaseArm::messages() - 1; }
  uint64_t errors() const { return BaseArm::errors() + 1; }
};
struct OneRecordOff : BaseArm {
  template <class H>
  uint64_t order_mismatches(const H&) const {
    return 1;
  }
};
struct Scribbler : BaseArm {  // writes to its input once, after both arms have read the slice
  bool done = false;
  void feed(const uint8_t* p, size_t n) {
    BaseArm::feed(p, n);
    if (!done && n > 0) const_cast<uint8_t*>(p)[n - 1] ^= 1;
    done = true;
  }
};
struct Leaky : BaseArm {  // says its recycle left something behind
  bool recycle() {
    BaseArm::recycle();
    return false;
  }
};
struct ShortCount : BaseArm {
  uint64_t messages() const { return BaseArm::messages() - 1; }
};
struct ErrorsHidden : BaseArm {  // counts what it could not type as messages it typed
  uint64_t messages() const { return BaseArm::messages() + BaseArm::errors(); }
  uint64_t errors() const { return 0; }
};
struct Counting : BaseArm {
  static inline int fresh_calls = 0;
  static inline int recycle_calls = 0;
  void fresh() {
    ++fresh_calls;
    BaseArm::fresh();
  }
  bool recycle() {
    ++recycle_calls;
    return BaseArm::recycle();
  }
};
bool has(const std::string& text, const std::string& part) {
  return text.find(part) != std::string::npos;
}

std::vector<uint8_t> synthetic(uint64_t events, uint64_t seed = 7) {
  itch::fg::SynthConfig c;
  c.seed = seed;
  c.stocks = 40;
  c.events = events;
  return itch::fg::synthetic_day(c);
}

}  // namespace

TEST(ItchH2H, SameBooksAfterEveryMessageOfAHandBuiltDay) {
  const Day d = busy_day();
  const ParityReport rep = parity(d);
  ASSERT_EQ(rep.rounds.size(), 1u);
  const auto& r = rep.rounds[0];
  EXPECT_TRUE(rep.ok);
  EXPECT_EQ(r.mismatched, 0u);
  EXPECT_EQ(r.first_mismatch, -1);
  EXPECT_EQ(r.order_mismatches, 0u);
  EXPECT_EQ(r.checkpoints, r.ours_messages);
  EXPECT_EQ(r.base_messages + r.base_errors, r.ours_messages);
  EXPECT_EQ(r.base_errors, 0u);
  EXPECT_GT(r.nonempty, 10u);
  EXPECT_EQ(r.peak_books, 2u);
  // The end state, by hand: stock 1 bids 100000 {11: 150, 16: 250, 17: 60}; asks 100100
  // {15: 50}, 100300 {14: 150}; stock 2 bids 2400 {23: 10}; asks 2700 {22: 70}.
  const Digest end = ours_digest(d, View::L3);
  EXPECT_EQ(end.books, 2u);
  EXPECT_EQ(end.levels, 5u);
  EXPECT_EQ(end.orders, 7u);
  EXPECT_EQ(end.shares, 150u + 250u + 60u + 50u + 150u + 10u + 70u);
  EXPECT_EQ(base_digest(d), ours_digest(d, BaseArm::kView));
}

TEST(ItchH2H, TheL3ViewSeesQueueOrderAndTheL2ViewsDoNot) {
  Day a, b;
  a.R(1).A(1, 10, 'B', 100, 5000).A(1, 11, 'B', 100, 5000);
  b.R(1).A(1, 11, 'B', 100, 5000).A(1, 10, 'B', 100, 5000);
  EXPECT_NE(ours_digest(a, View::L3), ours_digest(b, View::L3));
  EXPECT_EQ(ours_digest(a, View::L2Counted), ours_digest(b, View::L2Counted));
  EXPECT_EQ(ours_digest(a, View::L2), ours_digest(b, View::L2));
  if (BaseArm::kView == View::L3) {
    EXPECT_NE(base_digest(a), base_digest(b));
  } else {
    EXPECT_EQ(base_digest(a), base_digest(b));
  }
  // Either way each agrees with this repo's handler in its own view.
  EXPECT_EQ(base_digest(a), ours_digest(a, BaseArm::kView));
  EXPECT_EQ(base_digest(b), ours_digest(b, BaseArm::kView));
}

TEST(ItchH2H, EveryViewSeesPricesSidesAndTheBestLevelsShares) {
  Day base;
  base.R(1).A(1, 10, 'B', 100, 5000).A(1, 11, 'S', 100, 5100).A(1, 12, 'S', 30, 5200);
  Day shares = base, price = base, side = base, deep = base, locate = base;
  shares.X(1, 10, 1);                     // one share off the best bid
  price.U(1, 12, 13, 30, 5300);           // a level away from the best moves
  side.D(1, 12).A(1, 14, 'B', 30, 4900);  // the same shares on the other side
  deep.X(1, 12, 1);                       // one share off a level behind the best
  locate.R(2).D(1, 12).A(2, 15, 'S', 30, 5200);
  const Digest d0 = base_digest(base);
  EXPECT_NE(base_digest(shares), d0);
  EXPECT_NE(base_digest(price), d0);
  EXPECT_NE(base_digest(side), d0);
  EXPECT_NE(base_digest(locate), d0);
  // Shares behind the best level: in the L3 digest; for an L2 variant the per-order check.
  if (BaseArm::kView == View::L3) {
    EXPECT_NE(base_digest(deep), d0);
  } else {
    EXPECT_EQ(base_digest(deep), d0);
    BaseArm arm;
    arm.fresh();
    arm.feed(base.b.data(), base.b.size());
    OursArm ours;
    ours.fresh();
    ours.feed(deep.b.data(), deep.b.size());
    EXPECT_EQ(arm.order_mismatches(ours.handler()), 1u);
    ours.fresh();
    ours.feed(base.b.data(), base.b.size());
    EXPECT_EQ(arm.order_mismatches(ours.handler()), 0u);
  }
  for (const Day* d : {&base, &shares, &price, &side, &deep, &locate}) EXPECT_TRUE(parity(*d).ok);
}

TEST(ItchH2H, OrderCountAtTheBestLevelIsInTheViewsThatKeepOne) {
  Day one, two;
  one.R(1).A(1, 10, 'B', 100, 5000);
  two.R(1).A(1, 10, 'B', 60, 5000).A(1, 11, 'B', 40, 5000);
  EXPECT_NE(ours_digest(one, View::L3), ours_digest(two, View::L3));
  EXPECT_NE(ours_digest(one, View::L2Counted), ours_digest(two, View::L2Counted));
  EXPECT_EQ(ours_digest(one, View::L2), ours_digest(two, View::L2));
  EXPECT_EQ(base_digest(one) == base_digest(two), BaseArm::kView == View::L2);
}

TEST(ItchH2H, SyntheticDayAgreesAtEveryCheckpoint) {
  const std::vector<uint8_t> day = synthetic(30000);
  const Scan sc = itch_h2h::scan(day.data(), day.size(), 500);
  ASSERT_EQ(sc.trailing_bytes, 0u);
  ASSERT_GT(sc.frames.messages, 30000u);
  ASSERT_TRUE(itch_h2h::within_limits<BaseArm>(sc));
  for (char t : {'A', 'E', 'C', 'X', 'D', 'U', 'P', 'R', 'H'})
    EXPECT_GT(sc.by_type[static_cast<uint8_t>(t)], 0u) << t;
  const ParityReport rep = itch_h2h::parity_run<BaseArm>(day.data(), sc, itch::Config{}, false);
  ASSERT_EQ(rep.rounds.size(), 1u);
  const auto& r = rep.rounds[0];
  EXPECT_TRUE(rep.ok);
  EXPECT_TRUE(rep.input_unchanged);
  EXPECT_EQ(r.checkpoints, sc.cut.size());
  EXPECT_GE(r.checkpoints, sc.frames.messages / 500);
  EXPECT_EQ(r.mismatched, 0u);
  EXPECT_EQ(r.order_mismatches, 0u);
  EXPECT_EQ(r.nonempty, r.checkpoints);
  EXPECT_GT(r.peak_orders, 100u);
  EXPECT_EQ(r.ours_messages, sc.frames.messages);
  EXPECT_EQ(r.base_messages, sc.frames.messages);
  // A small table and pools that must grow give the same books.
  itch::Config small;
  small.order_cap = 16;
  small.level_cap = 16;
  small.ref_log2 = 4;
  EXPECT_TRUE(itch_h2h::parity_run<BaseArm>(day.data(), sc, small, false).ok);
}

TEST(ItchH2H, ABaselineThatMissesASliceFailsAtThatCheckpoint) {
  struct Dropping : BaseArm {
    int calls = 0;
    void feed(const uint8_t* p, size_t n) {
      // From the 8th slice on nothing reaches the baseline. (Not that slice alone: the
      // messages after it would name orders the baseline never saw, and CppTrader's L2
      // variants index their arrays by whatever reference they are given.)
      if (calls++ >= 7) return;
      BaseArm::feed(p, n);
    }
  };
  const std::vector<uint8_t> day = synthetic(20000);
  const Scan sc = itch_h2h::scan(day.data(), day.size(), 500);
  const ParityReport rep = itch_h2h::parity_run<Dropping>(day.data(), sc, itch::Config{}, false);
  EXPECT_FALSE(rep.ok);
  EXPECT_EQ(rep.rounds[0].first_mismatch, 7);
  EXPECT_GT(rep.rounds[0].mismatched, 0u);
  EXPECT_NE(rep.rounds[0].base_messages + rep.rounds[0].base_errors, sc.frames.messages);
  // Both sides' totals where they first differ are kept, and they are not the same book.
  EXPECT_FALSE(rep.rounds[0].ours_at_first == rep.rounds[0].base_at_first);
  EXPECT_GT(rep.rounds[0].ours_at_first.levels, 0u);
  // A run that agrees keeps none.
  const ParityReport good = itch_h2h::parity_run<BaseArm>(day.data(), sc, itch::Config{}, false);
  EXPECT_TRUE(good.ok);
  EXPECT_EQ(good.rounds[0].first_mismatch, -1);
  EXPECT_TRUE(good.rounds[0].ours_at_first == Digest{});
}

TEST(ItchH2H, CountsAloneFailTheGate) {
  // The books agree (nothing in the missed slice touches a book) but the baseline saw
  // fewer messages: not parity.
  struct Dropping : BaseArm {
    int calls = 0;
    void feed(const uint8_t* p, size_t n) {
      if (calls++ == 1) return;
      BaseArm::feed(p, n);
    }
  };
  Day d;
  d.R(1).other('S').A(1, 10, 'B', 100, 5000);
  const Scan sc = itch_h2h::scan(d.b.data(), d.b.size(), 1);
  const ParityReport rep = itch_h2h::parity_run<Dropping>(d.b.data(), sc, itch::Config{}, false);
  EXPECT_EQ(rep.rounds[0].mismatched, 0u);
  EXPECT_FALSE(rep.ok);
}

TEST(ItchH2H, EachCheckOfTheGateFailsItAlone) {
  Day d = busy_day();
  const Scan sc = itch_h2h::scan(d.b.data(), d.b.size(), 1);
  const itch::Config cfg{};
  ASSERT_TRUE(itch_h2h::parity_run<BaseArm>(d.b.data(), sc, cfg, false).ok);
  // An error counted for a message that was applied: books equal, the sum still right.
  const ParityReport a = itch_h2h::parity_run<ErrorForAMessage>(d.b.data(), sc, cfg, false);
  EXPECT_EQ(a.rounds[0].mismatched, 0u);
  EXPECT_EQ(a.rounds[0].base_messages + a.rounds[0].base_errors, sc.frames.messages);
  EXPECT_FALSE(a.ok);
  // One live order's record differs while every digest agrees.
  const ParityReport b = itch_h2h::parity_run<OneRecordOff>(d.b.data(), sc, cfg, false);
  EXPECT_EQ(b.rounds[0].mismatched, 0u);
  EXPECT_FALSE(b.ok);
  // A recycle that reports something left behind.
  if (BaseArm::kCanReuse) {
    ASSERT_TRUE(itch_h2h::parity_run<BaseArm>(d.b.data(), sc, cfg, true).ok);
    const ParityReport c = itch_h2h::parity_run<Leaky>(d.b.data(), sc, cfg, true);
    ASSERT_EQ(c.rounds.size(), 2u);
    EXPECT_EQ(c.rounds[1].mismatched, 0u);
    EXPECT_FALSE(c.rounds[1].recycle_ok);
    EXPECT_FALSE(c.ok);
  }
  // A baseline that writes to its input (last: the day's bytes are not the same after it).
  const ParityReport s = itch_h2h::parity_run<Scribbler>(d.b.data(), sc, cfg, false);
  EXPECT_EQ(s.rounds[0].mismatched, 0u);
  EXPECT_FALSE(s.input_unchanged);
  EXPECT_FALSE(s.ok);
}

TEST(ItchH2H, TheFirstIndexPastAFixedArrayIsRefused) {
  Scan sc;
  EXPECT_TRUE(itch_h2h::within_limits<BaseArm>(sc));
  if (BaseArm::kLocateLimit == 0) return;
  sc.max_locate = BaseArm::kLocateLimit - 1;
  sc.max_ref = BaseArm::kRefLimit - 1;
  EXPECT_TRUE(itch_h2h::within_limits<BaseArm>(sc));
  sc.max_locate = BaseArm::kLocateLimit;
  EXPECT_FALSE(itch_h2h::within_limits<BaseArm>(sc));
  sc.max_locate = BaseArm::kLocateLimit - 1;
  sc.max_ref = BaseArm::kRefLimit;
  EXPECT_FALSE(itch_h2h::within_limits<BaseArm>(sc));
}

TEST(ItchH2H, ADayWithNoLiveOrderAtAnyCheckpointIsNotParity) {
  Day d;
  d.R(1).other('S').other('P');
  EXPECT_FALSE(parity(d).ok);  // nothing was compared: the gate would be empty
  d.A(1, 10, 'B', 100, 5000);
  EXPECT_TRUE(parity(d).ok);
}

TEST(ItchH2H, TypesCppTraderHasNoNameForAreItsErrorsAndChangeNoBook) {
  Day d = busy_day();
  d.other('h').other('O');  // typed by this repo's parser, not by CppTrader's
  d.frame('z', 0, 9);       // typed by neither
  const Scan sc = itch_h2h::scan(d.b.data(), d.b.size(), 1);
  EXPECT_EQ(sc.frames.unknown, 1u);
  EXPECT_EQ(itch_h2h::expected_base_errors(sc), 3u);
  const ParityReport rep = itch_h2h::parity_run<BaseArm>(d.b.data(), sc, itch::Config{}, false);
  EXPECT_TRUE(rep.ok);
  EXPECT_EQ(rep.rounds[0].base_errors, 3u);
  EXPECT_EQ(rep.rounds[0].base_messages + 3, sc.frames.messages);
}

TEST(ItchH2H, ReuseRunsTheDayAgainOnARecycledBaseline) {
  const std::vector<uint8_t> day = synthetic(20000);
  const Scan sc = itch_h2h::scan(day.data(), day.size(), 1000);
  const ParityReport rep = itch_h2h::parity_run<BaseArm>(day.data(), sc, itch::Config{}, true);
  if (!BaseArm::kCanReuse) {
    EXPECT_FALSE(rep.ok);  // asked for an arm that does not exist
    return;
  }
  ASSERT_EQ(rep.rounds.size(), 2u);
  EXPECT_TRUE(rep.ok);
  EXPECT_FALSE(rep.rounds[0].recycled);
  EXPECT_TRUE(rep.rounds[1].recycled);
  EXPECT_TRUE(rep.rounds[1].recycle_ok);
  EXPECT_EQ(rep.rounds[1].mismatched, 0u);
  EXPECT_EQ(rep.rounds[1].checkpoints, rep.rounds[0].checkpoints);
  // The day ends with orders in the books, so recycle() had orders to delete, and the
  // glue's counts started again.
  EXPECT_GT(rep.rounds[0].ours_end.orders, 0u);
  EXPECT_EQ(rep.rounds[1].base_messages, rep.rounds[0].base_messages);
}

TEST(ItchH2H, RecycleLeavesNothingAndTheNextDayStartsClean) {
  if (!BaseArm::kCanReuse) {
    BaseArm arm;
    arm.fresh();
    EXPECT_FALSE(arm.recycle());
    return;
  }
  const Day d = busy_day();
  BaseArm arm;
  arm.fresh();
  arm.feed(d.b.data(), d.b.size());
  EXPECT_EQ(arm.live_orders(), 7u);
  EXPECT_TRUE(arm.recycle());
  EXPECT_EQ(arm.live_orders(), 0u);
  EXPECT_EQ(arm.messages(), 0u);
  EXPECT_EQ(arm.digest(), Digest{});
  // The same references and locates again: accepted as on a fresh manager.
  arm.feed(d.b.data(), d.b.size());
  EXPECT_EQ(arm.digest(), ours_digest(d, View::L3));
  EXPECT_EQ(arm.live_orders(), 7u);
}

#if defined(ITCH_H2H_FAKE_MARKET_MANAGER)
// The L3 adapter's recycle() checks three things itself: no order, no order book and no
// symbol is left. The real library deletes what it is asked to, so each check is seen to
// fail only here, against a stand-in manager told to keep one kind.
TEST(ItchH2H, RecycleSaysSoWhenAnOrderABookOrASymbolIsLeft) {
  using Manager = CppTrader::Matching::MarketManager;
  const Day d = busy_day();
  for (bool* keep :
       {&Manager::fake_keep_orders, &Manager::fake_keep_books, &Manager::fake_keep_symbols}) {
    BaseArm arm;
    arm.fresh();
    arm.feed(d.b.data(), d.b.size());
    *keep = true;
    const bool clean = arm.recycle();
    *keep = false;
    EXPECT_FALSE(clean);
  }
  BaseArm arm;
  arm.fresh();
  arm.feed(d.b.data(), d.b.size());
  EXPECT_TRUE(arm.recycle());
}
#endif

TEST(ItchH2H, FixedSizeVariantsRefuseADayPastTheirArrays) {
  Day ok, far_locate, far_ref;
  ok.R(1).A(1, 10, 'B', 100, 5000);
  far_locate.R(1).R(20000).A(20000, 10, 'B', 100, 5000);
  far_ref.R(1).A(1, 400000000ull, 'B', 100, 5000);
  auto fits = [](const Day& d) {
    return itch_h2h::within_limits<BaseArm>(itch_h2h::scan(d.b.data(), d.b.size(), 0));
  };
  EXPECT_TRUE(fits(ok));
  const bool fixed = BaseArm::kLocateLimit != 0;
  EXPECT_EQ(fixed, BaseArm::kView != View::L3);
  EXPECT_EQ(fits(far_locate), !fixed);
  EXPECT_EQ(fits(far_ref), !fixed);
  // A replace's new reference counts too.
  Day far_new;
  far_new.R(1).A(1, 10, 'B', 100, 5000).U(1, 10, 400000000ull, 100, 5000);
  EXPECT_EQ(fits(far_new), !fixed);
  if (!fixed) {
    EXPECT_TRUE(parity(far_locate).ok);
    EXPECT_TRUE(parity(far_ref).ok);
  }
}

TEST(ItchH2H, ScanCountsAndCuts) {
  const Day d = busy_day();
  const Scan all = itch_h2h::scan(d.b.data(), d.b.size(), 0);
  ASSERT_EQ(all.cut.size(), 1u);
  EXPECT_EQ(all.cut[0], d.b.size());
  EXPECT_EQ(all.by_type['A'], 9u);
  EXPECT_EQ(all.by_type['F'], 1u);
  EXPECT_EQ(all.by_type['U'], 2u);
  EXPECT_EQ(all.max_locate, 2u);
  EXPECT_EQ(all.max_ref, 23u);
  EXPECT_EQ(all.max_price, 100300u);
  EXPECT_EQ(all.zero_price, 0u);
  const Scan by4 = itch_h2h::scan(d.b.data(), d.b.size(), 4);
  EXPECT_EQ(by4.cut.size(), (all.frames.messages + 3) / 4);
  EXPECT_EQ(by4.cut.back(), d.b.size());
  // Every cut is a frame boundary: feeding the slices is feeding the day.
  OursArm sliced;
  sliced.fresh();
  size_t pos = 0;
  for (size_t c : by4.cut) {
    sliced.feed(d.b.data() + pos, c - pos);
    pos = c;
  }
  EXPECT_EQ(sliced.messages(), all.frames.messages);
  EXPECT_EQ(itch_h2h::digest_of(sliced.handler(), View::L3), ours_digest(d, View::L3));
  // A partial frame at the end is reported, not walked.
  std::vector<uint8_t> cut = d.b;
  cut.pop_back();
  const Scan part = itch_h2h::scan(cut.data(), cut.size(), 0);
  EXPECT_EQ(part.frames.messages + 1, all.frames.messages);
  EXPECT_GT(part.trailing_bytes, 0u);
  // A known type with another length is counted and fails the gate.
  Day bad = d;
  bad.frame('A', 1, 30);
  EXPECT_EQ(itch_h2h::scan(bad.b.data(), bad.b.size(), 0).frames.bad_length, 1u);
}

TEST(ItchH2H, InputSumSeesAnyByte) {
  std::vector<uint8_t> v = busy_day().b;
  const uint64_t s = itch_h2h::input_sum(v.data(), v.size());
  for (size_t i : {size_t{0}, v.size() / 2, v.size() - 1}) {
    v[i] ^= 1;
    EXPECT_NE(itch_h2h::input_sum(v.data(), v.size()), s) << i;
    v[i] ^= 1;
  }
  EXPECT_EQ(itch_h2h::input_sum(v.data(), v.size()), s);
}

TEST(ItchH2HDriver, ParityAndTimeModesOnAFile) {
  const std::string day = write_day(synthetic(8000), "day.itch");
  const std::string out = temp_path("out.json");
  ASSERT_EQ(run_driver({"--mode", "parity", "--input", day, "--json", out, "--every", "1000"}), 0);
  std::string j = slurp(out);
  EXPECT_TRUE(has(j, "\"parity\":true")) << j;
  EXPECT_TRUE(has(j, "\"mapped\":true"));
  EXPECT_TRUE(has(j, "\"mismatched\":0"));
  EXPECT_TRUE(has(j, std::string("\"base\":\"") + BaseArm::kName + "\""));
#if defined(ITCH_H2H_STANDIN)
  EXPECT_TRUE(has(j, "\"standin\":true"));
#else
  EXPECT_TRUE(has(j, "\"standin\":false"));
#endif
  for (const char* arm : {"ours", "base"}) {
    ASSERT_EQ(run_driver({"--mode", "time", "--arm", arm, "--input", day, "--json", out, "--passes",
                          "2", "--warmup", "1", "--cpu", "0"}),
              0);
    j = slurp(out);
    EXPECT_TRUE(has(j, "\"ok\":true")) << j;
    EXPECT_TRUE(has(j, std::string("\"arm\":\"") + arm + "\""));
    EXPECT_TRUE(has(j, "\"ns\":"));
    EXPECT_TRUE(has(j, "\"timed\":false"));
    EXPECT_TRUE(has(j, "\"timed\":true"));
  }
}

TEST(ItchH2HDriver, BlindWritesNoTime) {
  const std::string day = write_day(synthetic(4000), "blind.itch");
  const std::string out = temp_path("blind.json");
  for (const char* arm : {"ours", "base"}) {
    ASSERT_EQ(run_driver({"--mode", "time", "--arm", arm, "--input", day, "--json", out, "--passes",
                          "2", "--blind"}),
              0);
    const std::string j = slurp(out);
    EXPECT_TRUE(has(j, "\"blind\":true"));
    EXPECT_FALSE(has(j, "\"ns\"")) << j;
    EXPECT_FALSE(has(j, "seconds"));
    EXPECT_FALSE(has(j, "csw"));  // context switches grow with a pass's length
    EXPECT_TRUE(has(j, "\"minflt\":"));
    EXPECT_TRUE(has(j, "\"messages\":"));
  }
}

TEST(ItchH2HDriver, ReuseIsTimedOnARecycledBaselineOnly) {
  const std::string day = write_day(synthetic(4000), "reuse.itch");
  const std::string out = temp_path("reuse.json");
  const std::vector<std::string> base = {"--mode", "time",   "--arm", "base",   "--input",
                                         day,      "--json", out,     "--reuse"};
  if (BaseArm::kCanReuse) {
    ASSERT_EQ(run_driver(base), 0);
    const std::string j = slurp(out);
    EXPECT_TRUE(has(j, "\"reuse\":true"));
    EXPECT_TRUE(has(j, "\"recycle_ok\":true"));
    EXPECT_TRUE(has(j, "\"ok\":true"));
    // One fresh manager for the warm-up pass, then a recycle before each of the 5 timed
    // passes: the baseline is built once and recycled every time after.
    EXPECT_TRUE(has(j, "\"timed\":false,\"recycled\":false"));
    EXPECT_TRUE(has(j, "\"timed\":true,\"recycled\":true"));
    EXPECT_FALSE(has(j, "\"timed\":true,\"recycled\":false"));
    Counting::fresh_calls = Counting::recycle_calls = 0;
    ASSERT_EQ(run_driver_as<Counting>(base), 0);
    EXPECT_EQ(Counting::fresh_calls, 1);
    EXPECT_EQ(Counting::recycle_calls, 5);
    // Without --reuse: a fresh one per pass and no recycle.
    Counting::fresh_calls = Counting::recycle_calls = 0;
    ASSERT_EQ(
        run_driver_as<Counting>({"--mode", "time", "--arm", "base", "--input", day, "--json", out}),
        0);
    EXPECT_EQ(Counting::fresh_calls, 6);
    EXPECT_EQ(Counting::recycle_calls, 0);
    EXPECT_FALSE(has(slurp(out), "\"recycled\":true"));
    std::vector<std::string> parity_args = {"--mode", "parity",  "--input", day,  "--json",
                                            out,      "--reuse", "--every", "500"};
    ASSERT_EQ(run_driver(parity_args), 0);
    EXPECT_TRUE(has(slurp(out), "\"recycled\":true"));
  } else {
    EXPECT_EXIT(run_driver(base), testing::ExitedWithCode(1), "");
  }
  // Never this repo's arm, and never without a warm-up pass to grow the baseline.
  EXPECT_EXIT(
      run_driver({"--mode", "time", "--arm", "ours", "--input", day, "--json", out, "--reuse"}),
      testing::ExitedWithCode(1), "");
  std::vector<std::string> cold = base;
  cold.insert(cold.end(), {"--warmup", "0"});
  EXPECT_EXIT(run_driver(cold), testing::ExitedWithCode(1), "");
}

TEST(ItchH2HDriver, ATimedPassThatDidNotCountEveryMessageIsExitCode2) {
  const std::string day = write_day(synthetic(4000), "short.itch");
  const std::string out = temp_path("short.json");
  const std::vector<std::string> args = {"--mode",  "time", "--arm",  "base",
                                         "--input", day,    "--json", out};
  EXPECT_EQ(run_driver(args), 0);
  EXPECT_EQ(run_driver_as<ShortCount>(args), 2);
  EXPECT_TRUE(has(slurp(out), "\"ok\":false"));
}

TEST(ItchH2HDriver, ATimedPassCountsTheTypesCppTraderHasNoNameFor) {
  Day d = busy_day();
  d.other('h').other('O');  // typed by this repo's parser, not by CppTrader's
  const Scan sc = itch_h2h::scan(d.b.data(), d.b.size(), 1);
  ASSERT_EQ(itch_h2h::expected_base_errors(sc), 2u);
  const std::string day = write_day(d.b, "untyped.itch");
  const std::string out = temp_path("untyped.json");
  const std::vector<std::string> args = {"--mode",  "time", "--arm",  "base",
                                         "--input", day,    "--json", out};
  // Every frame of the day is in each pass's count, the two untyped ones as errors.
  ASSERT_EQ(run_driver(args), 0);
  const std::string j = slurp(out);
  EXPECT_TRUE(has(j, "\"ok\":true")) << j;
  EXPECT_TRUE(has(j, "\"messages\":" + std::to_string(sc.frames.messages) + ","));
  EXPECT_TRUE(has(j, "\"errors\":2"));
  EXPECT_FALSE(has(j, "\"errors\":0"));
  // A baseline whose errors are not the day's own count of those types fails the pass,
  // though its two counts still add up to the frames.
  EXPECT_EQ(run_driver_as<ErrorsHidden>(args), 2);
  EXPECT_TRUE(has(slurp(out), "\"ok\":false"));
  // This repo's handler types all of them.
  ASSERT_EQ(run_driver({"--mode", "time", "--arm", "ours", "--input", day, "--json", out}), 0);
  EXPECT_TRUE(has(slurp(out), "\"messages\":" + std::to_string(sc.frames.messages) + ","));
}

TEST(ItchH2HDriver, ADayPastAFixedArrayIsRefusedBeforeAnythingRuns) {
  Day d;
  d.R(1).R(20000).A(20000, 10, 'B', 100, 5000);
  const std::string day = write_day(d.b, "far.itch");
  const std::string out = temp_path("far.json");
  const int rc = run_driver({"--mode", "parity", "--input", day, "--json", out});
  if (BaseArm::kLocateLimit != 0) {
    EXPECT_EQ(rc, 3);
    const std::string j = slurp(out);
    EXPECT_TRUE(has(j, "\"within_limits\":false"));
    EXPECT_TRUE(has(j, "\"ok\":false"));
    EXPECT_FALSE(has(j, "\"parity\":"));
    // This repo's arm alone still runs on such a day.
    EXPECT_EQ(
        run_driver({"--mode", "time", "--arm", "ours", "--input", day, "--json", out, "--blind"}),
        0);
    EXPECT_EQ(
        run_driver({"--mode", "time", "--arm", "base", "--input", day, "--json", out, "--blind"}),
        3);
  } else {
    EXPECT_EQ(rc, 0);
  }
}

TEST(ItchH2HDriver, AFailedGateIsExitCode2) {
  Day d;
  d.R(1).other('S');  // no live order at any checkpoint
  const std::string day = write_day(d.b, "empty.itch");
  const std::string out = temp_path("empty.json");
  EXPECT_EQ(run_driver({"--mode", "parity", "--input", day, "--json", out}), 2);
  EXPECT_TRUE(has(slurp(out), "\"parity\":false"));
  EXPECT_TRUE(has(slurp(out), "\"ok\":false"));
  EXPECT_FALSE(has(slurp(out), "at_first_mismatch"));  // the digests agreed: nothing to show
}

TEST(ItchH2HDriver, SynthWritesAMadeUpDayTheOtherModesRead) {
  const std::string day = temp_path("synth.itch");
  const std::string out = temp_path("synth.json");
  ASSERT_EQ(run_driver({"--mode", "synth", "--events", "4000", "--out", day, "--json", out}), 0);
  EXPECT_TRUE(has(slurp(out), "\"mode\":\"synth\""));
  EXPECT_TRUE(has(slurp(out), "\"messages\":"));
  const std::string again = temp_path("synth-again.itch");
  ASSERT_EQ(run_driver({"--mode", "synth", "--events", "4000", "--out", again, "--json", out}), 0);
  EXPECT_EQ(slurp(day), slurp(again));
  EXPECT_GT(slurp(day).size(), 4000u * 10);
  // One ticker per stock number (the reference book the attribution step runs wants that).
  EXPECT_FALSE(has(slurp(day), "SYNTHETC"));
  EXPECT_TRUE(has(slurp(day), "SAAAB   "));
  EXPECT_TRUE(has(slurp(day), "SAAAC   "));
  const std::string par = temp_path("synth-parity.json");
  ASSERT_EQ(run_driver({"--mode", "parity", "--input", day, "--every", "500", "--json", par}), 0);
  EXPECT_TRUE(has(slurp(par), "\"parity\":true"));
  EXPECT_EXIT(run_driver({"--mode", "synth", "--json", out}), testing::ExitedWithCode(1), "");
}

TEST(ItchH2HDriver, InfoNeedsNoInput) {
  const std::string out = temp_path("info.json");
  ASSERT_EQ(run_driver({"--mode", "info", "--json", out}), 0);
  const std::string j = slurp(out);
  EXPECT_TRUE(has(j, "\"mode\":\"info\""));
  EXPECT_TRUE(has(j, std::string("\"view\":\"") + itch_h2h::view_name(BaseArm::kView) + "\""));
  EXPECT_TRUE(has(j, "\"one_binary_both_arms\":true"));
}

}  // namespace itch_h2h_tests
