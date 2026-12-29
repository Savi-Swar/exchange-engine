// Tick-to-trade harness pieces (itch/t2t.h, itch/mold.h, itch/tsc.h): framing, the toy
// strategy and its order, the handler thread's per-packet work, CPU placement, the round
// schedule, counter calibration and the synthetic feed. Messages come from
// synthetic_feed() or are built by hand; no market data.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "itch/handler.h"
#include "itch/mold.h"
#include "itch/t2t.h"
#include "itch/tsc.h"

using namespace itch;

namespace {

struct CountHist {
  std::vector<uint64_t> v;
  void record(uint64_t x) { v.push_back(x); }
};

// One framed message of type t (length from the spec table), fields left zero.
std::vector<uint8_t> frame(char t, uint16_t locate) {
  const size_t len = kLength[static_cast<uint8_t>(t)];
  std::vector<uint8_t> b(2 + len, 0);
  put_be16(b.data(), static_cast<uint16_t>(len));
  b[2] = static_cast<uint8_t>(t);
  put_be16(b.data() + 3, locate);
  return b;
}

std::vector<uint8_t> add(uint16_t loc, uint64_t ref, char side, uint32_t shares, uint32_t px) {
  auto b = frame('A', loc);
  uint8_t* m = b.data() + 2;
  put_be64(m + 11, ref);
  m[19] = static_cast<uint8_t>(side);
  for (int i = 0; i < 4; ++i) m[20 + i] = static_cast<uint8_t>(shares >> (24 - 8 * i));
  for (int i = 0; i < 4; ++i) m[32 + i] = static_cast<uint8_t>(px >> (24 - 8 * i));
  return b;
}

std::vector<uint8_t> del(uint16_t loc, uint64_t ref) {
  auto b = frame('D', loc);
  put_be64(b.data() + 2 + 11, ref);
  return b;
}

void append(std::vector<uint8_t>& to, const std::vector<uint8_t>& f) {
  to.insert(to.end(), f.begin(), f.end());
}

}  // namespace

TEST(ItchMold, HeaderRoundTripsAtItsOffsets) {
  MoldHeader h;
  std::memcpy(h.session, "ABCDEFGHIJ", 10);
  h.seq = 0x0102030405060708ull;
  h.count = 0x0A0B;
  uint8_t b[kMoldHeader];
  write_mold_header(b, h);
  EXPECT_EQ(std::string(reinterpret_cast<char*>(b), 10), "ABCDEFGHIJ");  // session: 0, 10
  EXPECT_EQ(b[10], 0x01);                                                // seq: 10, 8, BE
  EXPECT_EQ(b[17], 0x08);
  EXPECT_EQ(b[18], 0x0A);  // count: 18, 2, BE
  EXPECT_EQ(b[19], 0x0B);
  MoldHeader r;
  ASSERT_TRUE(read_mold_header(b, sizeof b, r));
  EXPECT_EQ(r.seq, h.seq);
  EXPECT_EQ(r.count, h.count);
  EXPECT_FALSE(read_mold_header(b, kMoldHeader - 1, r));
}

TEST(ItchMold, PacketsCoverEveryFrameInOrderWithinTheBounds) {
  const std::vector<uint8_t> feed = synthetic_feed(5000, 7, 3);
  const auto plan = plan_packets(feed.data(), feed.size(), 300, 9);
  ASSERT_FALSE(plan.empty());
  size_t pos = 0;
  uint64_t seq = 1;
  for (const PacketPlan& p : plan) {
    EXPECT_EQ(p.begin, pos);  // contiguous
    EXPECT_EQ(p.seq, seq);    // numbered from 1 without a gap
    EXPECT_LE(p.end - p.begin, 300u);
    EXPECT_LE(p.count, 9);
    EXPECT_GE(p.count, 1);
    pos = p.end;
    seq += p.count;
  }
  EXPECT_EQ(pos, feed.size());
  EXPECT_EQ(seq - 1, 5000u);
  // A frame longer than the payload gets a packet of its own; the limit stops early.
  const auto one = plan_packets(feed.data(), feed.size(), 10);
  EXPECT_EQ(one.size(), 5000u);
  const auto lim = plan_packets(feed.data(), feed.size(), 300, 9, 100);
  uint64_t n = 0;
  for (const PacketPlan& p : lim) n += p.count;
  EXPECT_EQ(n, 100u);
}

TEST(ItchT2t, OrderBytesAreAtTheirOffsetsAndRoundTrip) {
  OrderOut o{
      'U', 'B', 0x0102, 0x03040506, 0x0708090A, 0x1112131415161718ull, 0x2122232425262728ull};
  uint8_t b[kOrderBytes];
  std::memset(b, 0xA5, sizeof b);
  encode_order(o, b);
  EXPECT_EQ(b[0], 'U');
  EXPECT_EQ(b[1], 'B');
  EXPECT_EQ(b[2], 0x01);
  EXPECT_EQ(b[4], 0x03);
  EXPECT_EQ(b[8], 0x07);
  EXPECT_EQ(b[12], 0x11);
  EXPECT_EQ(b[20], 0x21);
  EXPECT_EQ(b[27], 0x28);
  EXPECT_EQ(b[28] | b[29] | b[30] | b[31], 0);
  EXPECT_EQ(decode_order(b), o);
}

TEST(ItchT2t, StrategyQuotesInsideAWideSpreadAndJoinsANarrowOne) {
  Strategy s;
  OrderOut o;
  EXPECT_FALSE(s.decide(Signal{1, 2, 3, 9, 0, 100'500, 4}, o));  // no bid
  ASSERT_TRUE(s.decide(Signal{1, 2, 3, 9, 100'000, 100'200, 4}, o));
  EXPECT_EQ(o, (OrderOut{'O', 'B', 4, 100'100, 100, 1, 9}));  // two ticks wide: one inside
  ASSERT_TRUE(s.decide(Signal{1, 2, 3, 10, 100'000, 100'100, 4}, o));
  EXPECT_EQ(o, (OrderOut{'U', 'B', 4, 100'000, 100, 2, 10}));  // one tick: join; a replace
  ASSERT_TRUE(s.decide(Signal{1, 2, 3, 11, 100'000, 0, 4}, o));
  EXPECT_EQ(o.price, 100'000u);  // no ask: join
}

TEST(ItchT2t, ThePacketWorkStampsEachMessageAndSignalsOnlyTouchMoves) {
  std::vector<uint8_t> p;
  append(p, add(5, 1, 'B', 100, 100'000));  // watched: bid appears        -> signal
  append(p, add(5, 2, 'B', 100, 100'000));  // same price, more size       -> none
  append(p, add(6, 3, 'B', 100, 200'000));  // another stock               -> none
  append(p, add(5, 4, 'S', 100, 100'300));  // ask appears                 -> signal
  append(p, frame('S', 0));                 // system event: not a book message
  append(p, del(5, 1));                     // bid still 100'000 (ref 2)  -> none
  append(p, del(5, 2));                     // bid gone                    -> signal
  FastHandler h;
  TouchWatch<FastHandler> w;
  w.locate = 5;
  uint64_t tick = 1000;
  CountHist hist;
  std::vector<Signal> sig;
  const long n = apply_packet(
      h, p.data(), p.size(), 7, 77, 40, w, [&] { return tick += 10; }, hist,
      [&](const Signal& s) { sig.push_back(s); });
  EXPECT_EQ(n, 7);
  ASSERT_EQ(hist.v.size(), 7u);
  for (uint64_t d : hist.v) EXPECT_EQ(d, 10u);  // each message between its two stamps
  ASSERT_EQ(sig.size(), 3u);
  EXPECT_EQ(sig[0].pkt_seq, 40u);  // the message's own sequence number
  EXPECT_EQ(sig[1].pkt_seq, 43u);
  EXPECT_EQ(sig[2].pkt_seq, 46u);
  EXPECT_EQ(sig[0].bid, 100'000u);
  EXPECT_EQ(sig[0].ask, 0u);
  EXPECT_EQ(sig[1].ask, 100'300u);
  EXPECT_EQ(sig[2].bid, 0u);
  EXPECT_EQ(sig[0].t_packet, 77u);
  EXPECT_EQ(sig[0].t_start, 1010u);  // stamps 2 and 3 around the first message
  EXPECT_EQ(sig[0].t_book, 1020u);
  EXPECT_EQ(sig[0].locate, 5);
  // Blocks that do not fit the packet are refused; a bad length is counted and skipped.
  EXPECT_EQ(apply_packet(
                h, p.data(), p.size() - 1, 7, 0, 1, w, [] { return uint64_t{0}; }, hist,
                [](const Signal&) {}),
            -1);
  std::vector<uint8_t> bad = {0, 3, 'A', 0, 0};
  EXPECT_EQ(apply_packet(
                h, bad.data(), bad.size(), 1, 0, 1, w, [] { return uint64_t{0}; }, hist,
                [](const Signal&) {}),
            1);
  EXPECT_EQ(h.counters().bad_length['A'], 1u);
}

TEST(ItchT2t, CpuListsParse) {
  EXPECT_EQ(parse_cpulist("0,2\n"), (std::vector<int>{0, 2}));
  EXPECT_EQ(parse_cpulist("0-1"), (std::vector<int>{0, 1}));
  EXPECT_EQ(parse_cpulist("4,0-1"), (std::vector<int>{0, 1, 4}));
  EXPECT_TRUE(parse_cpulist("").empty());
}

TEST(ItchT2t, PlacementPutsHandlerAndStrategyOnDifferentPhysicalCores) {
  // 2 cores x 2 threads, numbered as Linux does on these VMs: siblings {0,2} and {1,3}.
  const Placement smt = place({0, 1, 2, 3}, {{0, 2}, {1, 3}, {0, 2}, {1, 3}});
  EXPECT_TRUE(smt.ok);
  EXPECT_EQ(smt.handler, 0);
  EXPECT_EQ(smt.strategy, 1);
  EXPECT_EQ(smt.sender, 2);  // the handler core's sibling
  // 4 cores, no SMT: the sender gets a third core.
  const Placement flat = place({0, 1, 2, 3}, {{0}, {1}, {2}, {3}});
  EXPECT_TRUE(flat.ok);
  EXPECT_EQ(flat.sender, 2);
  // 2 cores without SMT: nowhere for the sender. 1 core x 2 threads: no second core.
  EXPECT_FALSE(place({0, 1}, {{0}, {1}}).ok);
  const Placement one = place({0, 1}, {{0, 1}, {0, 1}});
  EXPECT_FALSE(one.ok);
  EXPECT_EQ(one.why, "fewer than 2 physical cores");
  EXPECT_FALSE(place({}, {}).ok);
}

TEST(ItchT2t, ScheduleIsWarmUpThenAAThenAbbaRoundsInBothOrders) {
  const auto s = schedule(2);
  ASSERT_EQ(s.size(), 3u + 8u);
  EXPECT_EQ(s[0].round, -2);
  EXPECT_EQ(s[1].round, -1);
  EXPECT_EQ(s[2].round, -1);
  for (int i = 0; i < 3; ++i) EXPECT_EQ(s[static_cast<size_t>(i)].arm, Arm::kInline);
  const Arm I = Arm::kInline, R = Arm::kRing;
  const std::vector<Arm> want = {I, R, R, I, R, I, I, R};
  for (size_t i = 0; i < 8; ++i) {
    EXPECT_EQ(s[3 + i].arm, want[i]) << i;
    EXPECT_EQ(s[3 + i].round, static_cast<int>(i / 4));
    EXPECT_EQ(s[3 + i].inline_first, i < 4);
  }
}

TEST(ItchTsc, RateIsTheMeanWindowAndResidualTheWorstWindow) {
  // Windows of 1,000 ns at 2.0, 2.0 and 2.3 ticks per ns.
  const TscRate r = rate_from_edges({{0, 0}, {2000, 1000}, {4000, 2000}, {6300, 3000}});
  ASSERT_EQ(r.windows.size(), 3u);
  EXPECT_NEAR(r.ticks_per_ns, 2.1, 1e-12);
  EXPECT_NEAR(r.residual, 0.2 / 2.1, 1e-12);
  EXPECT_EQ(r.to_ns(2100), 1000u);
  const TscRate empty = rate_from_edges({{5, 5}});
  EXPECT_TRUE(empty.windows.empty());
  EXPECT_EQ(empty.ticks_per_ns, 1.0);
  // The real counter advances and calibrates to a positive rate.
  const uint64_t a = stamp(), b = stamp();
  EXPECT_LE(a, b);
  EXPECT_GT(calibrate(2, 20).ticks_per_ns, 0.0);
}

TEST(ItchT2t, SyntheticFeedIsValidItchAndDeterministic) {
  const auto a = synthetic_feed(20000, 5, 9), b = synthetic_feed(20000, 5, 9);
  EXPECT_EQ(a, b);
  EXPECT_NE(a, synthetic_feed(20000, 5, 10));
  FastHandler h;
  EXPECT_EQ(h.feed(a.data(), a.size()), a.size());
  const Counters& c = h.counters();
  EXPECT_EQ(c.frames.messages, 20000u);
  EXPECT_EQ(c.frames.unknown + c.frames.bad_length, 0u);
  uint64_t unknown_refs = 0;
  for (uint64_t v : c.unknown_ref) unknown_refs += v;
  EXPECT_EQ(unknown_refs, 0u);  // every E, X, D, U names a live order
  EXPECT_EQ(c.by_type['R'], 5u);
  EXPECT_GT(c.by_type['A'], 0u);
  EXPECT_GT(c.by_type['E'], 0u);
  EXPECT_GT(c.by_type['U'], 0u);
}

TEST(ItchT2t, SyntheticFeedCapsLiveOrdersSoNoPoolGrowsMidPass) {
  const auto f = synthetic_feed(2'000'000, 50, 1);
  FastHandler h;
  EXPECT_EQ(h.feed(f.data(), f.size()), f.size());
  EXPECT_LE(h.counters().peak_live, kSyntheticMaxLive);
  EXPECT_GT(h.counters().peak_live, kSyntheticMaxLive / 2);  // the cap is what binds
}

// The sender's schedule, driven by a fake clock: `now(i)` is when the sender wakes for
// packet i (at or after its due time).
namespace {
struct PaceRun {
  std::vector<uint64_t> due;
  Pacer p;
};
template <class Late>
PaceRun pace(size_t n, Late extra) {
  PaceRun r;
  r.p.start = 1'000'000;
  r.p.gap = 20'000;
  r.p.threshold = kReanchorGaps * r.p.gap;
  for (size_t i = 0; i < n; ++i) {
    const uint64_t d = r.p.due(i);
    r.due.push_back(d);
    r.p.sent(i, d + extra(i));
  }
  return r;
}
}  // namespace

TEST(ItchT2tPacer, NoStallKeepsTodaysScheduleExactly) {
  // Wakeups jitter up to one gap: the schedule is start + i * gap, as before the pacer.
  const auto r = pace(10'000, [](size_t i) { return static_cast<uint64_t>((i * 7919) % 20'000); });
  for (size_t i = 0; i < r.due.size(); ++i) ASSERT_EQ(r.due[i], 1'000'000 + i * 20'000);
  EXPECT_EQ(r.p.reanchors, 0u);
  EXPECT_EQ(r.p.shift, 0u);
  EXPECT_EQ(r.p.late, 0u);
  EXPECT_EQ(r.p.late_under + r.p.held + r.p.max_shift, 0u);
}

TEST(ItchT2tPacer, StallPastTheThresholdShiftsOnceThenSpacingIsOneGap) {
  const uint64_t stall = 51 * 20'000 + 1;  // just over 50 gaps
  const auto r = pace(1'000, [&](size_t i) { return i == 300 ? stall : uint64_t{0}; });
  EXPECT_EQ(r.p.reanchors, 1u);
  EXPECT_EQ(r.p.shift, stall);
  // The packets the stall held back still count late (51 of them); none bursts after it.
  EXPECT_EQ(r.p.late, 51u);
  EXPECT_EQ(r.p.held, 51u);
  EXPECT_EQ(r.p.max_shift, stall);
  EXPECT_EQ(r.p.late_under, 0u);
  for (size_t i = 1; i < r.due.size(); ++i) {
    const uint64_t want = i == 301 ? 20'000 + stall : 20'000;
    ASSERT_EQ(r.due[i] - r.due[i - 1], want) << i;
  }
  // Packet 301 is due one gap after the stalled packet actually went out.
  EXPECT_EQ(r.due[301], r.due[300] + stall + 20'000);
}

TEST(ItchT2tPacer, StallAtTheThresholdDoesNotShift) {
  const uint64_t stall = 50 * 20'000;  // exactly 50 gaps: not more than the threshold
  const auto r = pace(1'000, [&](size_t i) { return i == 300 ? stall : uint64_t{0}; });
  EXPECT_EQ(r.p.reanchors, 0u);
  EXPECT_EQ(r.p.shift, 0u);
  for (size_t i = 0; i < r.due.size(); ++i) ASSERT_EQ(r.due[i], 1'000'000 + i * 20'000);
  EXPECT_EQ(r.p.late, 1u);
  EXPECT_EQ(r.p.late_under, 1u);  // its backlog goes out back to back, and is counted
  EXPECT_EQ(r.p.held, 0u);
}

TEST(ItchT2tPacer, TwoStallsAddUp) {
  const uint64_t s1 = 60 * 20'000, s2 = 100 * 20'000;
  const auto r = pace(1'000, [&](size_t i) { return i == 100 ? s1 : i == 700 ? s2 : uint64_t{0}; });
  EXPECT_EQ(r.p.reanchors, 2u);
  EXPECT_EQ(r.p.shift, s1 + s2);
  EXPECT_EQ(r.due[999], 1'000'000 + 999 * 20'000 + s1 + s2);
  EXPECT_EQ(r.p.late, 160u);
  EXPECT_EQ(r.p.held, 160u);
  EXPECT_EQ(r.p.max_shift, s2);
}

TEST(ItchT2t, PlacementGivesTheSendThreadTheStrategyCoresSibling) {
  // Siblings {0,2} and {1,3}: handler 0, strategy 1, sender 2, send thread 3.
  const Placement smt = place({0, 1, 2, 3}, {{0, 2}, {1, 3}, {0, 2}, {1, 3}});
  EXPECT_TRUE(smt.send_ok);
  EXPECT_EQ(smt.send, 3);
  // Siblings {0,1} and {2,3} (the scored EPYC 7763 run): handler 0, sender 1, strategy 2, send 3.
  const Placement adj = place({0, 1, 2, 3}, {{0, 1}, {0, 1}, {2, 3}, {2, 3}});
  EXPECT_TRUE(adj.ok);
  EXPECT_TRUE(adj.send_ok);
  EXPECT_EQ(adj.handler, 0);
  EXPECT_EQ(adj.sender, 1);
  EXPECT_EQ(adj.strategy, 2);
  EXPECT_EQ(adj.send, 3);
  // No SMT: the old arms still place, the send thread has no sibling to go to.
  const Placement flat = place({0, 1, 2, 3}, {{0}, {1}, {2}, {3}});
  EXPECT_TRUE(flat.ok);
  EXPECT_FALSE(flat.send_ok);
  EXPECT_EQ(flat.send, -1);
  // No valid placement at all: send_ok stays false.
  EXPECT_FALSE(place({0, 1}, {{0, 1}, {0, 1}}).send_ok);
}

TEST(ItchT2t, ScheduleTakesTheRingArmItIsGiven) {
  const auto s = schedule(2, Arm::kRingSend);
  ASSERT_EQ(s.size(), 11u);
  const Arm I = Arm::kInline, S = Arm::kRingSend;
  const std::vector<Arm> want = {I, I, I, I, S, S, I, S, I, I, S};
  for (size_t i = 0; i < want.size(); ++i) EXPECT_EQ(s[i].arm, want[i]) << i;
  EXPECT_STREQ(arm_name(Arm::kRingSend), "ring_send");
  EXPECT_STREQ(arm_name(Arm::kRing), "ring");
  EXPECT_STREQ(arm_name(Arm::kInline), "inline");
}

TEST(ItchT2t, QueueModelRingWaitIsTheStrategysBacklog) {
  // Packet 0: 4 messages, orders at messages 0 and 2. Packet 1: 2 messages, order at 1.
  ModelFeed f;
  f.count = {4, 2};
  f.first = {0, 2, 3};
  f.order_k = {0, 2, 1};
  ModelCosts c;
  c.gap = 1000;
  c.handler = 10;
  c.decide = 5;
  c.send = 100;
  c.recv = 0;
  // Order 0 ready at 10, taken at once, busy to 115. Order 1 ready at 30: waits 85, busy
  // to 220. Packet 1 starts at 1000; order 2 ready at 1020, strategy free: no wait.
  EXPECT_EQ(model_ring_wait(f, c), (std::vector<uint64_t>{0, 85, 0}));
  // The receive cost delays readiness, not the strategy: order 1 still waits 85.
  c.recv = 7;
  EXPECT_EQ(model_ring_wait(f, c), (std::vector<uint64_t>{0, 85, 0}));
  // The handler falls behind when a packet's work outlasts the gap.
  c.recv = 0;
  c.gap = 20;  // packet 0's work is 40: packet 1 starts at 40, not 20
  c.send = 0;
  c.decide = 0;
  EXPECT_EQ(model_ring_wait(f, c), (std::vector<uint64_t>{0, 0, 0}));
  // A slower strategy: order 0 taken at 10, busy to 110; order 1 (ready 30) waits 80, busy
  // to 210; order 2 (packet 1 starts at 40, ready 60) waits 150.
  c.send = 100;
  EXPECT_EQ(model_ring_wait(f, c), (std::vector<uint64_t>{0, 80, 150}));
  // The receive cost counts once the handler is behind: order 0 ready 17, busy to 117;
  // order 1 (ready 37) waits 80, busy to 217; packet 1 starts at max(20, 47) + 7 = 54,
  // order 2 ready 74 waits 143. (A shift common to every order cannot change a wait.)
  c.recv = 7;
  EXPECT_EQ(model_ring_wait(f, c), (std::vector<uint64_t>{0, 80, 143}));
}

TEST(ItchT2t, QueueModelInlineFeedWaitIsThePacketsTimeInTheSocket) {
  ModelFeed f;
  f.count = {4, 2, 1};
  f.first = {0, 2, 3, 3};  // packet 2 has no order
  f.order_k = {0, 2, 1};
  ModelCosts c;
  c.gap = 100;
  c.handler = 10;
  c.decide = 5;
  c.send = 100;
  c.recv = 3;
  // Packet 0: starts 0, busy 3 + 40 + 2 x 105 = 253. Packet 1 arrives 100, starts 253
  // (waits 153), busy 3 + 20 + 105 = 128, to 381. Packet 2 arrives 200, waits 181, no order.
  EXPECT_EQ(model_inline_feed_wait(f, c), (std::vector<uint64_t>{0, 0, 153}));
  c.send = 0;
  c.decide = 0;
  EXPECT_EQ(model_inline_feed_wait(f, c), (std::vector<uint64_t>{0, 0, 0}));
}

// ring_send's send thread: spin, then park. A producer that pauses between bursts makes
// the consumer park; every item still arrives, in order, and the counts balance.
TEST(ItchT2t, ParkedSendThreadWakesAndTakesEveryItem) {
  exchange::SpscRing<uint64_t> ring(8);  // small, so the producer also waits on full
  ParkGate gate;
  constexpr uint64_t kItems = 400;
  std::thread producer([&] {
    for (uint64_t i = 1; i <= kItems; ++i) {
      while (!ring.try_push(i)) exchange::cpu_relax();
      gate.after_push();
      if (i % 40 == 0) std::this_thread::sleep_for(std::chrono::milliseconds(3));
    }
    while (!ring.try_push(0)) exchange::cpu_relax();  // the end marker
    gate.after_push();
  });
  std::vector<uint64_t> got;
  const auto now = [] {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                     std::chrono::steady_clock::now().time_since_epoch())
                                     .count());
  };
  consume_spin_park(
      ring, gate, 50'000, now, [](uint64_t v) { return v == 0; },
      [&](uint64_t v) { got.push_back(v); });
  producer.join();
  ASSERT_EQ(got.size(), kItems);
  for (uint64_t i = 0; i < kItems; ++i) {
    EXPECT_EQ(got[i], i + 1);
  }
  // Ten 3 ms pauses against a 50 us threshold: the consumer parked and was woken.
  EXPECT_GE(gate.waits, 1u);
  EXPECT_LE(gate.waits, gate.wakes);
  EXPECT_EQ(gate.attempts, gate.cancels + gate.wakes);
  EXPECT_EQ(gate.parked.load(), 0u);
}

// A consumer that looks once more after announcing the park takes the item there and
// cancels its own park: no wait, no wake.
TEST(ItchT2t, ParkFindsAnItemAndCancels) {
  exchange::SpscRing<uint64_t> ring(4);
  ParkGate gate;
  ASSERT_TRUE(ring.try_push(7));
  uint64_t v = 0;
  EXPECT_TRUE(gate.park([&] { return ring.try_pop(v); }));
  EXPECT_EQ(v, 7u);
  EXPECT_EQ(gate.attempts, 1u);
  EXPECT_EQ(gate.cancels, 1u);
  EXPECT_EQ(gate.waits, 0u);
  EXPECT_EQ(gate.parked.load(), 0u);
  gate.after_push();  // nobody parked: no wake
  EXPECT_EQ(gate.wakes, 0u);
}

// Under the threshold the send thread only spins: a producer that never pauses near the
// threshold (10 s here) never sees it park.
TEST(ItchT2t, SendThreadDoesNotParkUnderTheThreshold) {
  exchange::SpscRing<uint64_t> ring(8);
  ParkGate gate;
  std::thread producer([&] {
    for (uint64_t i = 1; i <= 1000; ++i) {
      while (!ring.try_push(i)) exchange::cpu_relax();
      gate.after_push();
    }
    while (!ring.try_push(0)) exchange::cpu_relax();
    gate.after_push();
  });
  uint64_t n = 0;
  uint64_t clock = 0;
  consume_spin_park(
      ring, gate, 10'000'000'000, [&] { return clock += 1000; }, [](uint64_t v) { return v == 0; },
      [&](uint64_t) { ++n; });
  producer.join();
  EXPECT_EQ(n, 1000u);
  EXPECT_EQ(gate.attempts, 0u);
  EXPECT_EQ(gate.wakes, 0u);
}

// A missed wake must fail, not hang: the consumer is left parked, then one push must
// wake it. The state is shared and the thread detached, so a consumer that is never
// woken fails the test after 5 s instead of blocking it.
TEST(ItchT2t, APushWakesAParkedSendThread) {
  struct State {
    exchange::SpscRing<uint64_t> ring{8};
    ParkGate gate;
    std::atomic<uint64_t> got{0};
    std::atomic<bool> done{false};
  };
  auto s = std::make_shared<State>();
  std::thread([s] {
    uint64_t t = 0;
    consume_spin_park(
        s->ring, s->gate, 0, [&] { return ++t; }, [](uint64_t v) { return v == 0; },
        [&](uint64_t v) { s->got.fetch_add(v); });
    s->done.store(true);
  }).detach();
  const auto until = [](const auto& ok) {
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ok() && std::chrono::steady_clock::now() < end)
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    return ok();
  };
  ASSERT_TRUE(until([&] { return s->gate.parked.load() == 1u; })) << "never parked";
  std::this_thread::sleep_for(std::chrono::milliseconds(20));  // let it reach the wait
  ASSERT_TRUE(s->ring.try_push(5));
  s->gate.after_push();
  ASSERT_TRUE(until([&] { return s->got.load() == 5u; })) << "a push did not wake it";
  ASSERT_TRUE(s->ring.try_push(0));
  s->gate.after_push();
  ASSERT_TRUE(until([&] { return s->done.load(); })) << "the end marker did not wake it";
  EXPECT_GE(s->gate.waits, 1u);
  EXPECT_LE(s->gate.waits, s->gate.wakes);
  EXPECT_EQ(s->gate.attempts, s->gate.cancels + s->gate.wakes);
}
