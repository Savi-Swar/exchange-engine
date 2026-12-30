// The Liquibook arm (src/h2h/liquibook_arm.h) against this repo's book. Built twice:
//   h2h_standin_tests   against tests/h2h_fake (our stand-in with Liquibook's interface),
//                       everywhere, so the adapter's logic is tested on every machine;
//   h2h_liquibook_tests against the real Liquibook at the pinned commit, only in the
//                       offload job (scripts/book_h2h_job.sh), which fetches it.
// Same tests in both: hand-built cases for each op's meaning, then parity on the phase
// streams, Liquibook's perf-test shape and random streams with every op kind.
#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "exchange/engine.h"
#include "h2h/harness.h"
#include "h2h/liquibook_arm.h"
#include "h2h/ours_arm.h"
#include "h2h/stream.h"

using namespace h2h;

namespace {

Message nw(uint64_t id, Side s, int64_t px, int64_t q, TimeInForce tif = TimeInForce::GTC,
           uint32_t sym = 0) {
  return new_order(sym, id, s, tif, static_cast<uint32_t>(id), px, q);
}
Message cx(uint64_t id, uint32_t sym = 0) {
  Message m{};
  m.kind = MsgKind::Cancel;
  m.symbol = sym;
  m.order_id = id;
  return m;
}
Message rp(uint64_t orig, uint64_t id, int64_t px, int64_t q, uint32_t sym = 0) {
  Message m{};
  m.kind = MsgKind::Replace;
  m.symbol = sym;
  m.order_id = id;
  m.orig_order_id = orig;
  m.price = px;
  m.qty = q;
  return m;
}

// Lockstep on hand-written ops (already in common semantics); returns the report.
ParityReport lockstep(const std::vector<Message>& ops, uint64_t every = 1) {
  std::vector<Segment> segs = {{"t", ops, true, true}};
  OursArm<exchange::FastEngine> a;
  LiquibookArm b;
  return parity(a, b, segs, every);
}

std::vector<Message> random_stream(size_t n, uint64_t seed, size_t symbols) {
  Rng r(seed);
  std::vector<Message> v;
  std::vector<std::vector<uint64_t>> live(symbols);
  uint64_t next = 1;
  for (size_t i = 0; i < n; ++i) {
    const uint32_t s = static_cast<uint32_t>(r.below(symbols));
    const uint64_t k = r.below(100);
    if (k < 20 && !live[s].empty()) {
      const size_t j = r.below(live[s].size());
      v.push_back(cx(live[s][j], s));
      live[s].erase(live[s].begin() + static_cast<long>(j));
    } else if (k < 30 && !live[s].empty()) {
      const size_t j = r.below(live[s].size());
      const int64_t px = 1000 + static_cast<int64_t>(r.below(21)) - 10;
      v.push_back(rp(live[s][j], next, px, 1 + static_cast<int64_t>(r.below(100)), s));
      live[s][j] = next++;
    } else if (k < 32) {
      v.push_back(cx(900000 + next, s));  // never resting: both reject
    } else {
      const Side side = r.below(2) ? Side::Sell : Side::Buy;
      int64_t px = side == Side::Buy ? 999 - static_cast<int64_t>(r.below(10))
                                     : 1001 + static_cast<int64_t>(r.below(10));
      if (r.below(100) < 12) px = side == Side::Buy ? 1008 : 992;
      TimeInForce tif = r.below(100) < 6 ? TimeInForce::IOC : TimeInForce::GTC;
      if (r.below(100) < 2) px = 0;
      v.push_back(new_order(s, next, side, tif, static_cast<uint32_t>(r.below(64)), px,
                            1 + static_cast<int64_t>(r.below(100))));
      if (tif == TimeInForce::GTC && px != 0) live[s].push_back(next);
      ++next;
    }
  }
  return v;
}

}  // namespace

TEST(H2hLiquibookArm, RestThenTradeAtTheMakersPriceInTimeOrder) {
  const ParityReport rep = lockstep({nw(1, Side::Sell, 101, 10), nw(2, Side::Sell, 101, 5),
                                     nw(3, Side::Sell, 100, 3), nw(4, Side::Buy, 105, 15)});
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_EQ(rep.fills, 3u);  // 3 @100, 10 @101 (id 1 first), 2 of id 2
  EXPECT_EQ(rep.resting_at_end, 1u);
}

TEST(H2hLiquibookArm, IocRemainderIsNotAUserCancelAndMarketNeverRests) {
  const ParityReport rep = lockstep(
      {nw(1, Side::Sell, 100, 5), nw(2, Side::Buy, 100, 8, TimeInForce::IOC),
       nw(3, Side::Sell, 101, 5), nw(4, Side::Buy, 0, 9), nw(5, Side::Sell, 0, 4), cx(2), cx(4)});
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_EQ(rep.user_cancels, 0u);
  EXPECT_EQ(rep.rejects, 2u);  // cancels of the IOC and the market order: not resting
  EXPECT_EQ(rep.resting_at_end, 0u);
}

TEST(H2hLiquibookArm, CancelReportsTheOpenQuantityAndUnknownIdsReject) {
  const ParityReport rep =
      lockstep({nw(1, Side::Buy, 100, 10), nw(2, Side::Sell, 100, 4), cx(1), cx(1), cx(77)});
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_EQ(rep.user_cancels, 1u);
  EXPECT_EQ(rep.rejects, 2u);
}

TEST(H2hLiquibookArm, ReplaceKeepsFilledAndRequeuesUnderTheNewId) {
  // 1 rests 10, 4 fill; replace to 20 total at the same price (16 open, back of the queue
  // behind 2); a sell of 18 takes 2 first, then 13 of the replaced order under id 3.
  const ParityReport rep =
      lockstep({nw(1, Side::Buy, 100, 10), nw(9, Side::Sell, 100, 4), nw(2, Side::Buy, 100, 5),
                rp(1, 3, 100, 20), nw(4, Side::Sell, 100, 18), cx(1), cx(3)});
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_EQ(rep.rejects, 1u);  // the old id is gone
  EXPECT_EQ(rep.user_cancels, 1u);
}

TEST(H2hLiquibookArm, ReplaceThatCrossesMatchesAndOneToFilledOrBelowRejects) {
  const ParityReport rep =
      lockstep({nw(1, Side::Sell, 105, 10), nw(2, Side::Buy, 100, 6), nw(3, Side::Sell, 100, 2),
                rp(2, 4, 106, 12), rp(4, 5, 106, 2), rp(4, 6, 0, 9), rp(4, 7, 70000, 9)});
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_EQ(rep.rejects, 3u);         // 4 filled in full when it crossed: the three after it reject
  EXPECT_EQ(rep.resting_at_end, 0u);  // 4 took all 10 of id 1 and ended filled at 12
}

TEST(H2hLiquibookArm, ReplaceOutsideTheBandRejectsAndLeavesTheOrder) {
  // The engine refuses a replace to a price above its band (65536 ticks); the arm answers it
  // without calling Liquibook, so the order keeps resting under its old id in both.
  const ParityReport rep = lockstep({nw(1, Side::Buy, 100, 10), rp(1, 2, 70000, 10),
                                     rp(1, 3, 65536, 10), nw(4, Side::Sell, 65536, 4), cx(3)});
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_EQ(rep.rejects, 1u);
  EXPECT_EQ(rep.fills, 1u);  // 3 at the band's top trades with 4
  EXPECT_EQ(rep.user_cancels, 1u);
}

TEST(H2hLiquibookArm, ParityOnThePhaseStreams) {
  PhaseSpec p;
  p.orders = 20000;
  p.takers = 4000;
  OursArm<exchange::FastEngine> a;
  LiquibookArm b;
  const ParityReport rep = parity(a, b, make_phases(p), 2500);
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_GT(rep.fills, p.takers);
  EXPECT_EQ(rep.user_cancels, p.orders);
}

TEST(H2hLiquibookArm, ParityOnThePerfTestShape) {
  std::vector<Segment> segs = {{"pt", make_ptlike(50000, 3), true, true}};
  OursArm<exchange::FastEngine> a;
  LiquibookArm b;
  const ParityReport rep = parity(a, b, segs, 5000);
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_GT(rep.fills, 10000u);
}

TEST(H2hLiquibookArm, ParityOnRandomStreamsWithEveryOpKind) {
  for (uint64_t seed = 1; seed <= 6; ++seed) {
    RewriteStats st;
    std::vector<Segment> segs = {
        {"r", rewrite_common(random_stream(40000, seed, 1 + seed % 4), st), true, true}};
    OursArm<exchange::FastEngine> a;
    LiquibookArm b;
    const ParityReport rep = parity(a, b, segs, 997);
    ASSERT_TRUE(rep.equal) << "seed " << seed << ": " << rep.field << " at " << rep.first_op;
    EXPECT_GT(st.reduce_rewrites, 0u);
    EXPECT_GT(rep.fills, 1000u);
    EXPECT_GT(rep.rejects, 0u);
  }
}

TEST(H2hLiquibookArm, TheSameStreamHashesTheSameInBothArms) {
  RewriteStats st;
  std::vector<Segment> segs = {{"r", rewrite_common(random_stream(20000, 11, 3), st), true, true}};
  OursArm<exchange::FastEngine> a;
  LiquibookArm b;
  std::vector<uint8_t> ca, cb;
  const RunHash ha = hash_run(a, segs, &ca);
  const RunHash hb = hash_run(b, segs, &cb);
  EXPECT_EQ(ha.fills, hb.fills);
  EXPECT_EQ(ha.book, hb.book);
  EXPECT_EQ(ca, cb);
}

TEST(H2hLiquibookArm, CancelScanCountsTheOrdersAtThePriceUpToThisOne) {
  LiquibookArm b;
  b.reset(1, 10, 10);
  b.apply(nw(1, Side::Buy, 100, 5));
  b.apply(nw(2, Side::Buy, 100, 5));
  b.apply(nw(3, Side::Buy, 99, 5));
  b.apply(nw(4, Side::Buy, 100, 5));
  EXPECT_EQ(b.scan_for(cx(1)).walked, 1u);
  EXPECT_EQ(b.scan_for(cx(4)).walked, 3u);
  EXPECT_EQ(b.scan_for(cx(3)).walked, 1u);
  EXPECT_EQ(b.scan_for(cx(4)).side_size, 4u);
  EXPECT_FALSE(b.scan_for(cx(9)).found);
  EXPECT_TRUE(b.scan_for(rp(2, 5, 100, 9)).found);
}

TEST(H2hLiquibookArm, TimedPathsRunWithoutTheCheckedBookkeeping) {
  PhaseSpec p;
  p.orders = 3000;
  p.takers = 500;
  const std::vector<Segment> s = make_phases(p);
  LiquibookArm b;
  const WallPass w = wall_pass(b, s);
  EXPECT_EQ(w.ops, 2 * p.orders + p.takers);
  std::vector<uint32_t> ticks;
  latency_pass(b, s, ticks);
  EXPECT_EQ(ticks.size(), w.ops);
}
