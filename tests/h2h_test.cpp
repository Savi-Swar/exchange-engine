// The book head-to-head's own parts (src/h2h): the common-semantics rewrite, the phase
// streams, the parity gate (and that it catches a wrong arm), classes and exact quantiles,
// and the C++ ITCH mapping on hand-built messages (tools/tests/test_book_h2h.py checks it
// against the Python converter byte for byte on random days).
#include <gtest/gtest.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <string>
#include <vector>

#include "exchange/engine.h"
#include "h2h/harness.h"
#include "h2h/itch_ops.h"
#include "h2h/ours_arm.h"
#include "h2h/stream.h"

using namespace h2h;

namespace {

Message nw(uint32_t sym, uint64_t id, Side s, int64_t px, int64_t q,
           TimeInForce tif = TimeInForce::GTC, uint32_t acct = 7) {
  return new_order(sym, id, s, tif, acct, px, q);
}
Message cx(uint32_t sym, uint64_t id) {
  Message m{};
  m.kind = MsgKind::Cancel;
  m.symbol = sym;
  m.order_id = id;
  return m;
}
Message rp(uint32_t sym, uint64_t orig, uint64_t id, int64_t px, int64_t q) {
  Message m{};
  m.kind = MsgKind::Replace;
  m.symbol = sym;
  m.order_id = id;
  m.orig_order_id = orig;
  m.price = px;
  m.qty = q;
  return m;
}

// A gen-flow-like random stream: passive and crossing adds, IOC and market orders,
// cancels and replaces (price moves, size up, size down), over a few symbols.
std::vector<Message> random_stream(size_t n, uint64_t seed, size_t symbols = 3) {
  Rng r(seed);
  std::vector<Message> v;
  std::vector<std::vector<uint64_t>> live(symbols);
  uint64_t next = 1;
  for (size_t i = 0; i < n; ++i) {
    const uint32_t s = static_cast<uint32_t>(r.below(symbols));
    const uint64_t k = r.below(100);
    if (k < 22 && !live[s].empty()) {
      const size_t j = r.below(live[s].size());
      v.push_back(cx(s, live[s][j]));
      live[s].erase(live[s].begin() + static_cast<long>(j));
    } else if (k < 30 && !live[s].empty()) {
      const size_t j = r.below(live[s].size());
      const int64_t px = 1000 + static_cast<int64_t>(r.below(21)) - 10;
      v.push_back(rp(s, live[s][j], next, px, 1 + static_cast<int64_t>(r.below(100))));
      live[s][j] = next++;
    } else {
      const Side side = r.below(2) ? Side::Sell : Side::Buy;
      const bool cross = r.below(100) < 10;
      int64_t px = side == Side::Buy ? 999 - static_cast<int64_t>(r.below(10))
                                     : 1001 + static_cast<int64_t>(r.below(10));
      if (cross) px = side == Side::Buy ? 1006 : 994;
      TimeInForce tif = r.below(100) < 6 ? TimeInForce::IOC : TimeInForce::GTC;
      if (r.below(100) < 2) px = 0;
      v.push_back(nw(s, next, side, px, 1 + static_cast<int64_t>(r.below(100)), tif,
                     static_cast<uint32_t>(r.below(64))));
      if (tif == TimeInForce::GTC && px != 0) live[s].push_back(next);
      ++next;
    }
  }
  return v;
}

// OursArm with one deliberate fault, for the parity gate's own test.
template <class Base>
struct FaultyArm : Base {
  uint64_t fault_at = 0;  // 1-based op count at which the fault fires
  int kind = 0;           // 0: one fill's qty off by one; 1: report a reject; 2: lose an order
  uint64_t ops = 0;
  OpResult apply_checked(const Message& m, std::vector<Fill>* fills) {
    ++ops;
    if (kind == 2 && ops == fault_at && m.kind == MsgKind::New) {
      Message gone = m;
      gone.qty = m.qty;  // apply it, then cancel it behind the gate's back
      OpResult r = Base::apply_checked(gone, fills);
      Base::apply(cx(m.symbol, m.order_id));
      return r;
    }
    OpResult r = Base::apply_checked(m, fills);
    if (ops == fault_at && kind == 0 && fills && !fills->empty()) fills->back().qty += 1;
    if (ops == fault_at && kind == 1) r.rejected = !r.rejected;
    return r;
  }
};

}  // namespace

TEST(H2hRewrite, SamePriceSmallerReplaceBecomesCancelAndNewForTheOpenSize) {
  // 30 rest, 10 of them fill, then a replace to a total of 25 at the same price: the
  // engine would shrink it in place; the rewrite cancels and adds 25 - 10 = 15 at the back.
  std::vector<Message> in = {nw(0, 1, Side::Sell, 100, 30), nw(0, 2, Side::Buy, 100, 10),
                             rp(0, 1, 3, 100, 25)};
  RewriteStats st;
  const std::vector<Message> out = rewrite_common(in, st);
  ASSERT_EQ(out.size(), 4u);
  EXPECT_EQ(out[2].kind, MsgKind::Cancel);
  EXPECT_EQ(out[2].order_id, 1u);
  EXPECT_EQ(out[3].kind, MsgKind::New);
  EXPECT_EQ(out[3].order_id, 3u);
  EXPECT_EQ(out[3].side, Side::Sell);
  EXPECT_EQ(out[3].price, 100);
  EXPECT_EQ(out[3].qty, 15);
  EXPECT_EQ(out[3].tif, TimeInForce::GTC);
  EXPECT_EQ(st.reduce_rewrites, 1u);
  EXPECT_EQ(st.in, 3u);
  EXPECT_EQ(st.out, 4u);
}

TEST(H2hRewrite, OtherReplacesPassThrough) {
  std::vector<Message> in = {nw(0, 1, Side::Buy, 100, 30), rp(0, 1, 2, 100, 40),  // size up
                             rp(0, 2, 3, 101, 10),                                // price move
                             rp(0, 99, 4, 100, 5),                                // unknown
                             rp(0, 3, 5, 101, 0)};                                // to zero
  RewriteStats st;
  const std::vector<Message> out = rewrite_common(in, st);
  ASSERT_EQ(out.size(), in.size());
  for (size_t i = 1; i < in.size(); ++i) EXPECT_EQ(out[i].kind, MsgKind::Replace) << i;
  EXPECT_EQ(st.reduce_rewrites, 0u);
}

TEST(H2hRewrite, ReplaceToNoMoreThanFilledPassesThroughForTheEngineToReject) {
  std::vector<Message> in = {nw(0, 1, Side::Sell, 100, 30), nw(0, 2, Side::Buy, 100, 10),
                             rp(0, 1, 3, 100, 10)};
  RewriteStats st;
  const std::vector<Message> out = rewrite_common(in, st);
  ASSERT_EQ(out.size(), 3u);
  EXPECT_EQ(out[2].kind, MsgKind::Replace);
}

TEST(H2hRewrite, EveryNewGetsItsOwnAccountAndStatusIsDropped) {
  Message status{};
  status.kind = MsgKind::Status;
  std::vector<Message> in = {nw(0, 1, Side::Buy, 100, 5, TimeInForce::GTC, 3),
                             nw(0, 2, Side::Sell, 100, 5, TimeInForce::GTC, 3), status};
  RewriteStats st;
  const std::vector<Message> out = rewrite_common(in, st);
  ASSERT_EQ(out.size(), 2u);
  EXPECT_NE(out[0].account, out[1].account);
  EXPECT_EQ(st.status_dropped, 1u);
  // Same account would have been a self-trade cancel; now it trades.
  OursArm<exchange::FastEngine> arm;
  arm.reset(1, 2, 2);
  std::vector<Fill> f;
  (void)arm.apply_checked(out[0], &f);
  const OpResult r = arm.apply_checked(out[1], &f);
  EXPECT_EQ(r.fills, 1u);
}

TEST(H2hPhases, CancelsCoverEveryAddOnceAndTakersCross) {
  PhaseSpec p;
  p.orders = 5000;
  p.takers = 700;
  const std::vector<Segment> s = make_phases(p);
  ASSERT_EQ(s.size(), 4u);
  EXPECT_EQ(s[0].name, "add");
  EXPECT_TRUE(s[0].fresh && s[0].timed);
  EXPECT_FALSE(s[1].fresh);
  EXPECT_TRUE(s[2].fresh);
  EXPECT_FALSE(s[2].timed);
  EXPECT_FALSE(s[3].fresh);
  std::vector<int> seen(p.orders + 1, 0);
  for (const Message& m : s[1].ops) ++seen[m.order_id];
  for (size_t i = 1; i <= p.orders; ++i) ASSERT_EQ(seen[i], 1) << i;
  OursArm<exchange::FastEngine> arm;
  std::vector<uint8_t> cls;
  const RunHash h = hash_run(arm, s, &cls);
  EXPECT_EQ(h.classes[static_cast<size_t>(OpClass::Add)], p.orders);
  EXPECT_EQ(h.classes[static_cast<size_t>(OpClass::Cancel)], p.orders);
  EXPECT_EQ(h.classes[static_cast<size_t>(OpClass::Match)], p.takers);
  EXPECT_EQ(cls.size(), 2 * p.orders + p.takers);
  // Same seed, same streams; another seed, others.
  EXPECT_EQ(make_phases(p)[3].ops[5].price, s[3].ops[5].price);
  PhaseSpec q = p;
  q.seed = 2;
  bool differ = false;
  for (size_t i = 0; i < 50; ++i) differ |= make_phases(q)[0].ops[i].price != s[0].ops[i].price;
  EXPECT_TRUE(differ);
}

TEST(H2hPhases, PtLikeAlternatesSidesOnTenPricesEach) {
  const std::vector<Message> v = make_ptlike(1000, 1);
  for (size_t i = 0; i < v.size(); ++i) {
    const bool buy = i % 2 == 0;
    ASSERT_EQ(v[i].side, buy ? Side::Buy : Side::Sell);
    ASSERT_GE(v[i].price, buy ? 1880 : 1884);
    ASSERT_LE(v[i].price, buy ? 1889 : 1893);
    ASSERT_EQ(v[i].qty % 100, 0);
  }
}

TEST(H2hParity, OursEqualsTheMapBookOnARandomStream) {
  RewriteStats st;
  std::vector<Segment> segs = {{"r", rewrite_common(random_stream(30000, 5), st), true, true}};
  EXPECT_GT(st.reduce_rewrites, 0u);
  OursArm<exchange::FastEngine> a;
  OursArm<exchange::MapEngine> b;
  const ParityReport rep = parity(a, b, segs, 1000);
  EXPECT_TRUE(rep.equal) << rep.field << " at " << rep.first_op;
  EXPECT_EQ(rep.ops, segs[0].ops.size());
  EXPECT_GE(rep.books_compared, 30u);
  EXPECT_GT(rep.fills, 1000u);
  EXPECT_GT(rep.user_cancels, 1000u);
}

TEST(H2hParity, CatchesAWrongFillAReportedRejectAndALostOrder) {
  RewriteStats st;
  std::vector<Segment> segs = {{"r", rewrite_common(random_stream(5000, 9), st), true, true}};
  // the first op with a fill, for the fill fault
  uint64_t first_fill = 0;
  {
    OursArm<exchange::FastEngine> a;
    a.reset(3, 100000, 10000);
    std::vector<Fill> f;
    for (size_t i = 0; i < segs[0].ops.size(); ++i)
      if (a.apply_checked(segs[0].ops[i], &f).fills) {
        first_fill = i + 1;
        break;
      }
  }
  ASSERT_GT(first_fill, 0u);
  {
    OursArm<exchange::FastEngine> a;
    FaultyArm<OursArm<exchange::FastEngine>> b;
    b.kind = 0;
    b.fault_at = first_fill;
    const ParityReport rep = parity(a, b, segs, 0);
    EXPECT_FALSE(rep.equal);
    EXPECT_EQ(rep.first_op, first_fill - 1);
    EXPECT_EQ(rep.field, "fills");
  }
  {
    OursArm<exchange::FastEngine> a;
    FaultyArm<OursArm<exchange::FastEngine>> b;
    b.kind = 1;
    b.fault_at = 40;
    const ParityReport rep = parity(a, b, segs, 0);
    EXPECT_FALSE(rep.equal);
    EXPECT_EQ(rep.first_op, 39u);
    EXPECT_EQ(rep.field, "rejected");
  }
  {
    // A resting order vanishes: no op reports anything different at once; the book check
    // (or a later op that would have hit it) must.
    uint64_t at = 0;
    for (size_t i = 0; i < segs[0].ops.size(); ++i) {
      const Message& m = segs[0].ops[i];
      if (m.kind == MsgKind::New && m.tif == TimeInForce::GTC && m.price != 0 && i > 100) {
        at = i + 1;
        break;
      }
    }
    OursArm<exchange::FastEngine> a;
    FaultyArm<OursArm<exchange::FastEngine>> b;
    b.kind = 2;
    b.fault_at = at;
    const ParityReport rep = parity(a, b, segs, 50);
    EXPECT_FALSE(rep.equal);
    EXPECT_GE(rep.first_op, at - 1);
  }
}

TEST(H2hParity, ABookDifferenceAtTheEndIsCaughtWithNoPeriodicCheck) {
  std::vector<Segment> segs = {
      {"r", {nw(0, 1, Side::Buy, 100, 5), nw(0, 2, Side::Buy, 101, 5)}, true, true}};
  OursArm<exchange::FastEngine> a;
  FaultyArm<OursArm<exchange::FastEngine>> b;
  b.kind = 2;
  b.fault_at = 2;
  const ParityReport rep = parity(a, b, segs, 0);
  EXPECT_FALSE(rep.equal);
  EXPECT_EQ(rep.field, "book size");
}

TEST(H2hClasses, NewSplitsIntoAddAndMatchAndRejectsAreTheirOwn) {
  OpResult r;
  EXPECT_EQ(classify(nw(0, 1, Side::Buy, 1, 1), r), OpClass::Add);
  r.fills = 2;
  EXPECT_EQ(classify(nw(0, 1, Side::Buy, 1, 1), r), OpClass::Match);
  r.fills = 0;
  EXPECT_EQ(classify(cx(0, 1), r), OpClass::Cancel);
  EXPECT_EQ(classify(rp(0, 1, 2, 1, 1), r), OpClass::Replace);
  r.rejected = true;
  EXPECT_EQ(classify(cx(0, 1), r), OpClass::Reject);
}

TEST(H2hQuantiles, ExactRanksAsCeilOfQTimesN) {
  std::vector<uint32_t> v;
  for (uint32_t i = 1000; i >= 1; --i) v.push_back(i);
  const Quantiles q = exact_quantiles(v);
  EXPECT_EQ(q.n, 1000u);
  EXPECT_EQ(q.p50, 500u);
  EXPECT_EQ(q.p90, 900u);
  EXPECT_EQ(q.p99, 990u);
  EXPECT_EQ(q.p999, 999u);
  EXPECT_EQ(q.max, 1000u);
  EXPECT_DOUBLE_EQ(q.mean, 500.5);
  std::vector<uint32_t> one = {7};
  const Quantiles q1 = exact_quantiles(one);
  EXPECT_EQ(q1.p50, 7u);
  EXPECT_EQ(q1.p999, 7u);
  const std::vector<Quantiles> by = class_quantiles({5, 9, 1, 3}, {0, 1, 0, 2});
  EXPECT_EQ(by[0].n, 2u);
  EXPECT_EQ(by[0].max, 5u);
  EXPECT_EQ(by[1].p50, 9u);
  EXPECT_EQ(by[3].n, 0u);
}

TEST(H2hTiming, PassesCoverOnlyTimedSegmentsAndMatchTheClassCount) {
  PhaseSpec p;
  p.orders = 2000;
  p.takers = 300;
  const std::vector<Segment> s = make_phases(p);
  OursArm<exchange::FastEngine> arm;
  const WallPass w = wall_pass(arm, s);
  EXPECT_EQ(w.ops, 2 * p.orders + p.takers);
  EXPECT_EQ(w.segment_ns[2], 0u);
  std::vector<uint32_t> ticks;
  latency_pass(arm, s, ticks);
  EXPECT_EQ(ticks.size(), w.ops);
}

// ------------------------------------------------------------------ ITCH mapping

namespace {

struct ItchFeed {
  std::vector<uint8_t> bytes;
  static void put(std::vector<uint8_t>& b, size_t off, uint64_t v, int n) {
    for (int i = 0; i < n; ++i)
      b[off + static_cast<size_t>(i)] = static_cast<uint8_t>(v >> (8 * (n - 1 - i)));
  }
  std::vector<uint8_t> msg(char t, size_t len, uint16_t loc) {
    std::vector<uint8_t> b(len, 0xA5);
    b[0] = static_cast<uint8_t>(t);
    put(b, 1, loc, 2);
    return b;
  }
  void push(const std::vector<uint8_t>& m) {
    bytes.push_back(static_cast<uint8_t>(m.size() >> 8));
    bytes.push_back(static_cast<uint8_t>(m.size()));
    bytes.insert(bytes.end(), m.begin(), m.end());
  }
  static void stock(std::vector<uint8_t>& b, size_t off, const std::string& s) {
    for (size_t i = 0; i < 8; ++i) b[off + i] = i < s.size() ? static_cast<uint8_t>(s[i]) : ' ';
  }
  void add(uint16_t loc, uint64_t ref, char side, uint32_t sh, const std::string& stk,
           uint32_t px) {
    auto b = msg('A', 36, loc);
    put(b, 11, ref, 8);
    b[19] = static_cast<uint8_t>(side);
    put(b, 20, sh, 4);
    stock(b, 24, stk);
    put(b, 32, px, 4);
    push(b);
  }
  void exec(uint16_t loc, uint64_t ref, uint32_t sh) {
    auto b = msg('E', 31, loc);
    put(b, 11, ref, 8);
    put(b, 19, sh, 4);
    push(b);
  }
  void cancel(uint16_t loc, uint64_t ref, uint32_t sh) {
    auto b = msg('X', 23, loc);
    put(b, 11, ref, 8);
    put(b, 19, sh, 4);
    push(b);
  }
  void del(uint16_t loc, uint64_t ref) {
    auto b = msg('D', 19, loc);
    put(b, 11, ref, 8);
    push(b);
  }
  void replace(uint16_t loc, uint64_t orig, uint64_t nref, uint32_t sh, uint32_t px) {
    auto b = msg('U', 35, loc);
    put(b, 11, orig, 8);
    put(b, 19, nref, 8);
    put(b, 27, sh, 4);
    put(b, 31, px, 4);
    push(b);
  }
};

}  // namespace

TEST(H2hItch, EachMessageTypeMapsAsTheConverterDoes) {
  ItchFeed f;
  f.add(1, 500, 'B', 30, "AAA", 10000);  // New id 1, account 1 + 500 % 1000 = 501
  f.exec(1, 500, 10);                    // IOC sell taker id 2 at 100, account 0
  f.cancel(1, 500, 5);                   // Replace id 3 of 1 to 15 left + 10 executed = 25
  f.replace(1, 500, 600, 40, 10100);     // Replace id 4 of 3, qty 40 + 10 = 50 at 101
  f.replace(1, 600, 601, 20, 10100);     // same price, smaller: Cancel 4 + New 5 (account 602)
  f.del(1, 601);                         // Cancel 5
  f.add(1, 700, 'S', 9, "AAA", 10050);   // off the tick: tracked, no record
  f.del(1, 700);                         // nothing to cancel
  std::vector<Message> out;
  ItchMapStats st;
  std::string err;
  ASSERT_TRUE(map_itch(f.bytes.data(), f.bytes.size(), 1, 100, out, st, err)) << err;
  ASSERT_EQ(out.size(), 7u);
  EXPECT_EQ(out[0].kind, MsgKind::New);
  EXPECT_EQ(out[0].order_id, 1u);
  EXPECT_EQ(out[0].account, 501u);
  EXPECT_EQ(out[0].price, 100);
  EXPECT_EQ(out[0].qty, 30);
  EXPECT_EQ(out[1].kind, MsgKind::New);
  EXPECT_EQ(out[1].tif, TimeInForce::IOC);
  EXPECT_EQ(out[1].side, Side::Sell);
  EXPECT_EQ(out[1].account, 0u);
  EXPECT_EQ(out[1].qty, 10);
  EXPECT_EQ(out[2].kind, MsgKind::Replace);
  EXPECT_EQ(out[2].order_id, 3u);
  EXPECT_EQ(out[2].orig_order_id, 1u);
  EXPECT_EQ(out[2].qty, 25);
  EXPECT_EQ(out[3].kind, MsgKind::Replace);
  EXPECT_EQ(out[3].order_id, 4u);
  EXPECT_EQ(out[3].orig_order_id, 3u);
  EXPECT_EQ(out[3].price, 101);
  EXPECT_EQ(out[3].qty, 50);
  EXPECT_EQ(out[4].kind, MsgKind::Cancel);
  EXPECT_EQ(out[4].order_id, 4u);
  EXPECT_EQ(out[5].kind, MsgKind::New);
  EXPECT_EQ(out[5].order_id, 5u);
  EXPECT_EQ(out[5].account, 602u);
  EXPECT_EQ(out[5].qty, 20);
  EXPECT_EQ(out[6].kind, MsgKind::Cancel);
  EXPECT_EQ(out[6].order_id, 5u);
  EXPECT_EQ(st.price_off_tick, 1u);
  EXPECT_EQ(st.replace_as_cancel_new, 1u);
  EXPECT_EQ(st.live_at_end, 0u);
  EXPECT_EQ(st.engine_ids_used, 5u);
}

TEST(H2hItch, TopPicksByAddCountAndOtherStocksWriteNothing) {
  ItchFeed f;
  f.add(1, 1, 'B', 5, "AAA", 10000);
  f.add(2, 2, 'B', 5, "BBB", 10000);
  f.add(2, 3, 'S', 5, "BBB", 10100);
  f.exec(1, 1, 5);
  std::vector<Message> out;
  ItchMapStats st;
  std::string err;
  ASSERT_TRUE(map_itch(f.bytes.data(), f.bytes.size(), 1, 100, out, st, err)) << err;
  ASSERT_EQ(out.size(), 2u);
  EXPECT_EQ(out[0].symbol, 0u);
  EXPECT_EQ(out[1].symbol, 0u);
  EXPECT_EQ(st.other_symbol, 2u);
  std::deque<std::string> top;
  ASSERT_TRUE(top_tickers(f.bytes.data(), f.bytes.size(), 2, top, err));
  EXPECT_EQ(top[0], "BBB");
  EXPECT_EQ(top[1], "AAA");
  EXPECT_FALSE(top_tickers(f.bytes.data(), f.bytes.size(), 3, top, err));
}

TEST(H2hItch, ABadSideOrATruncatedFeedFails) {
  ItchFeed f;
  f.add(1, 1, 'Q', 5, "AAA", 10000);
  std::vector<Message> out;
  ItchMapStats st;
  std::string err;
  EXPECT_FALSE(map_itch(f.bytes.data(), f.bytes.size(), 1, 100, out, st, err));
  ItchFeed g;
  g.add(1, 1, 'B', 5, "AAA", 10000);
  EXPECT_FALSE(map_itch(g.bytes.data(), g.bytes.size() - 2, 1, 100, out, st, err));
}

TEST(H2hItch, TheStreamedMappingWritesWhatTheWholeBufferMappingWrites) {
  // map_itch_file reads the day in chunks (the Nasdaq day is never held whole); a chunk of a
  // few bytes splits every message, so each pass resumes mid-message many times.
  ItchFeed f;
  f.add(1, 500, 'B', 30, "AAA", 10000);
  f.add(2, 501, 'S', 10, "BBB", 10100);
  f.add(2, 502, 'S', 12, "BBB", 10200);
  f.exec(1, 500, 10);
  f.cancel(2, 501, 4);
  f.replace(2, 502, 600, 40, 10300);
  f.add(3, 700, 'B', 9, "CCC", 9900);
  f.del(2, 600);
  f.add(1, 701, 'S', 7, "AAA", 10100);
  const std::string path = testing::TempDir() + "h2h_streamed_itch.bin";
  FILE* fp = std::fopen(path.c_str(), "wb");
  ASSERT_NE(fp, nullptr);
  ASSERT_EQ(std::fwrite(f.bytes.data(), 1, f.bytes.size(), fp), f.bytes.size());
  std::fclose(fp);
  for (const size_t top : {size_t{1}, size_t{2}}) {
    std::vector<Message> whole;
    ItchMapStats ws;
    std::string err;
    ASSERT_TRUE(map_itch(f.bytes.data(), f.bytes.size(), top, 100, whole, ws, err)) << err;
    for (const size_t chunk : {size_t{3}, size_t{7}, size_t{1} << 16}) {
      std::vector<Message> streamed;
      ItchMapStats ss;
      std::deque<std::string> tickers;
      ASSERT_TRUE(map_itch_file(path, top, 100, streamed, ss, tickers, err, chunk)) << err;
      ASSERT_EQ(streamed.size(), whole.size()) << "top " << top << " chunk " << chunk;
      EXPECT_EQ(std::memcmp(streamed.data(), whole.data(), whole.size() * sizeof(Message)), 0);
      EXPECT_EQ(ss.messages, ws.messages);
      EXPECT_EQ(ss.symbols, ws.symbols);
      EXPECT_EQ(ss.live_at_end, ws.live_at_end);
      EXPECT_EQ(ss.engine_ids_used, ws.engine_ids_used);
      EXPECT_EQ(tickers.size(), top);
    }
  }
  std::vector<Message> out;
  ItchMapStats st;
  std::deque<std::string> tickers;
  std::string err;
  EXPECT_FALSE(map_itch_file(path, 4, 100, out, st, tickers, err, 7));  // three tickers only
  fp = std::fopen(path.c_str(), "wb");
  ASSERT_NE(fp, nullptr);
  ASSERT_EQ(std::fwrite(f.bytes.data(), 1, f.bytes.size() - 2, fp), f.bytes.size() - 2);
  std::fclose(fp);
  EXPECT_FALSE(map_itch_file(path, 1, 100, out, st, tickers, err, 7));  // ends inside a message
  std::remove(path.c_str());
}
