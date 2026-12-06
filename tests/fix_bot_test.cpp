// The C++ SDK's FIX client wire layer (exchange_sdk/fix_client.h FixWire) and the
// FIX competition trader (exchange_sdk/fix_bot.h FixTrader), without sockets.
// FixWire mirrors sdk/python/exchange_sdk/fix.py's framing and inbound sequence
// rules; FixTrader mirrors botproc.py FixTrader, whose accepted and fill counts
// compete-week reconciles exactly against the shard logs. The socket half and
// the reconciliation itself run end to end in tools/tests/test_cpp_fix_bots.py.
#include <gtest/gtest.h>

#include <string>

#include "exchange_sdk/fix_bot.h"
#include "exchange_sdk/fix_client.h"

using exchange::fix::Message;
using exchange::fix::ParseStatus;
using exchange_sdk::bots::FixOrder;
using exchange_sdk::bots::FixTrader;
using exchange_sdk::bots::L2Book;
using exchange_sdk::fix::FixClosed;
using exchange_sdk::fix::FixWire;
namespace tag = exchange::fix::tag;

namespace {

Message decode(const std::string& wire) {
  Message m;
  size_t used = 0;
  EXPECT_EQ(exchange::fix::parse(wire, m, used), ParseStatus::Ok);
  EXPECT_EQ(used, wire.size());
  return m;
}

// A gateway message as the gateway frames it.
std::string from_gateway(std::string_view type, uint64_t seq, std::vector<std::pair<int, std::string>> fields,
                         bool poss_dup = false) {
  Message m;
  m.set(tag::MsgType, type);
  m.set(tag::SenderCompID, "EXCHANGE");
  m.set(tag::TargetCompID, "A1");
  m.set(tag::MsgSeqNum, seq);
  m.set(tag::SendingTime, "20261206-00:00:00.000");
  if (poss_dup) m.set(tag::PossDupFlag, "Y");
  for (auto& [t, v] : fields) m.set(t, v);
  return m.encode();
}

Message er(const std::string& cl, char exec_type, char status, std::string sym = "SYM0", char side = '1',
           int64_t last_qty = 0) {
  Message m;
  m.set(tag::MsgType, "8");
  m.set(tag::ClOrdID, cl);
  m.set(tag::ExecType, exec_type);
  m.set(tag::OrdStatus, status);
  m.set(tag::Symbol, sym);
  m.set(tag::Side, side);
  if (exec_type == 'F') m.set(tag::LastQty, last_qty);
  return m;
}

L2Book empty_book(exchange::SymbolId s) { return L2Book{s, {}, {}, {}, 0, 0}; }
L2Book two_sided(exchange::SymbolId s) {
  L2Book b{s, {}, {}, {}, 0, 0};
  b.bids[9'990] = 5;
  b.asks[10'010] = 5;
  return b;
}

}  // namespace

// -- FixWire (fix.py FixClient framing and recv) --------------------------------

TEST(FixWire, FramesTheHeaderInOrderAndConsumesASequenceNumber) {
  FixWire w("A7");
  const Message m = decode(w.frame("D", {{tag::ClOrdID, "c1"}, {tag::Symbol, "SYM1"}}));
  ASSERT_GE(m.fields().size(), 7u);
  const int want[] = {tag::MsgType, tag::SenderCompID, tag::TargetCompID, tag::MsgSeqNum, tag::SendingTime,
                      tag::ClOrdID, tag::Symbol};
  for (size_t i = 0; i < 7; ++i) EXPECT_EQ(m.fields()[i].tag, want[i]) << i;
  EXPECT_EQ(m.get_or(tag::SenderCompID), "A7");
  EXPECT_EQ(m.get_or(tag::TargetCompID), "EXCHANGE");
  EXPECT_EQ(m.get_int(tag::MsgSeqNum), 1);
  EXPECT_EQ(w.seq, 2u);
  EXPECT_FALSE(m.has(tag::PossDupFlag));
}

TEST(FixWire, AnOverriddenSequenceNumberLeavesTheCounterAlone) {
  FixWire w("A7");
  w.frame("0", {});
  const Message m = decode(w.frame("0", {}, /*seq_override=*/1));  // badfix: seq too low
  EXPECT_EQ(m.get_int(tag::MsgSeqNum), 1);
  EXPECT_EQ(w.seq, 2u);
  const Message d = decode(w.frame("0", {}, std::nullopt, /*poss_dup=*/true));
  EXPECT_EQ(d.get_or(tag::PossDupFlag), "Y");
  EXPECT_TRUE(d.has(tag::OrigSendingTime));
}

TEST(FixWire, AMessageSplitAcrossReadsComesOutWhole) {
  FixWire w("A1");
  const std::string a = from_gateway("A", 1, {{tag::EncryptMethod, "0"}, {tag::HeartBtInt, "30"}});
  const std::string b = from_gateway("8", 2, {{tag::ClOrdID, "c1"}, {tag::ExecType, "0"}});
  const std::string both = a + b;
  w.feed(std::string_view(both).substr(0, a.size() + 5));
  auto m1 = w.next();
  ASSERT_TRUE(m1);
  EXPECT_EQ(m1->type(), "A");
  EXPECT_FALSE(w.next());  // the second is incomplete
  w.feed(std::string_view(both).substr(a.size() + 5));
  auto m2 = w.next();
  ASSERT_TRUE(m2);
  EXPECT_EQ(m2->get_or(tag::ClOrdID), "c1");
  EXPECT_EQ(w.in_seq, 3u);
  EXPECT_EQ(w.buffered(), 0u);
}

TEST(FixWire, TestRequestsAreAnsweredWithTheirIdAndNotReturned) {
  FixWire w("A1");
  w.feed(from_gateway("1", 1, {{tag::TestReqID, "ping-9"}}) + from_gateway("0", 2, {}));
  auto m = w.next();
  ASSERT_TRUE(m);
  EXPECT_EQ(m->type(), "0");  // the TestRequest was consumed
  const Message hb = decode(w.take_outbound());
  EXPECT_EQ(hb.type(), "0");
  EXPECT_EQ(hb.get_or(tag::TestReqID), "ping-9");
  EXPECT_EQ(w.seq, 2u);
  EXPECT_TRUE(w.take_outbound().empty());
  EXPECT_EQ(w.in_seq, 3u);
}

TEST(FixWire, PossDupAndGapFillMoveTheInboundSequence) {
  FixWire w("A1");
  w.feed(from_gateway("0", 1, {}));
  ASSERT_TRUE(w.next());
  w.feed(from_gateway("8", 5, {{tag::ClOrdID, "c"}}, /*poss_dup=*/true));  // a resend we had not seen
  ASSERT_TRUE(w.next());
  EXPECT_EQ(w.in_seq, 6u);
  w.feed(from_gateway("8", 3, {{tag::ClOrdID, "c"}}, /*poss_dup=*/true));  // an older resend: no change
  ASSERT_TRUE(w.next());
  EXPECT_EQ(w.in_seq, 6u);
  w.feed(from_gateway("4", 6, {{tag::GapFillFlag, "Y"}, {tag::NewSeqNo, "10"}}));
  ASSERT_TRUE(w.next());
  EXPECT_EQ(w.in_seq, 10u);
  w.feed(from_gateway("0", 12, {}));  // a gap: noted by the caller, the counter waits
  ASSERT_TRUE(w.next());
  EXPECT_EQ(w.in_seq, 10u);
}

TEST(FixWire, BytesThatDoNotParseAreABrokenStream) {
  FixWire w("A1");
  std::string bad = from_gateway("0", 1, {});
  bad[bad.size() - 2] = bad[bad.size() - 2] == '0' ? '1' : '0';  // wrong checksum digit
  w.feed(bad);
  EXPECT_THROW(w.next(), FixClosed);
}

// -- FixTrader (botproc.py FixTrader) --------------------------------------------

TEST(FixTrader, FillsMovePositionFillsAndVolumeBySide) {
  FixTrader t(1001, 4, 1, "d0f");
  t.handle(er("d0f1", 'F', '1', "SYM2", '1', 3));
  t.handle(er("d0f2", 'F', '2', "SYM2", '2', 1));
  t.handle(er("d0f3", 'F', '2', "SYM0", '2', 4));
  EXPECT_EQ(t.counters().fills, 3);
  EXPECT_EQ(t.counters().volume, 8);
  EXPECT_EQ(t.positions().at(2), 2);
  EXPECT_EQ(t.positions().at(0), -4);
}

TEST(FixTrader, AcceptsRejectsAndOnlyTerminalStatusesCloseAnOrder) {
  FixTrader t(1001, 1, 1, "f");
  auto out = t.tick(empty_book);  // no book: a resting limit
  ASSERT_EQ(out.size(), 1u);
  const std::string cl = out[0].cl;
  EXPECT_TRUE(t.is_open(cl));
  EXPECT_EQ(t.inflight_count(), 1u);
  t.handle(er(cl, '0', '0'));  // New: answered, still resting
  EXPECT_EQ(t.counters().accepted, 1);
  EXPECT_EQ(t.inflight_count(), 0u);
  EXPECT_TRUE(t.is_open(cl));
  t.handle(er(cl, 'F', '1', "SYM0", out[0].side, 1));  // partial: still resting
  EXPECT_TRUE(t.is_open(cl));
  t.handle(er(cl, 'F', '2', "SYM0", out[0].side, 1));  // filled: gone
  EXPECT_FALSE(t.is_open(cl));
  t.handle(er("other", '8', '8'));
  EXPECT_EQ(t.counters().rejects, 1);
  for (char st : {'4', 'C'}) {
    auto o = t.tick(empty_book);
    t.handle(er(o[0].cl, '4', st));
    EXPECT_FALSE(t.is_open(o[0].cl)) << st;
  }
}

TEST(FixTrader, AThrottleRejectIsCountedAndForgetsTheOrder) {
  FixTrader t(1001, 1, 1, "f");
  auto out = t.tick(empty_book);
  Message j;
  j.set(tag::MsgType, "j");
  j.set(379, out[0].cl);
  j.set(380, "0");
  t.handle(j);
  EXPECT_EQ(t.counters().throttled, 1);
  EXPECT_EQ(t.inflight_count(), 0u);
  EXPECT_FALSE(t.is_open(out[0].cl));
  EXPECT_EQ(t.counters().accepted, 0);
}

TEST(FixTrader, ACancelRejectOnlyAnswersTheCancel) {
  FixTrader t(1001, 1, 1, "f");
  for (size_t i = 0; i < FixTrader::kMaxOpen; ++i) t.handle(er(t.tick(empty_book)[0].cl, '0', '0'));
  auto out = t.tick(empty_book);  // the eleventh resting order: the oldest is cancelled
  ASSERT_EQ(out.size(), 2u);
  ASSERT_EQ(out[1].kind, FixOrder::Cancel);
  EXPECT_EQ(t.inflight_count(), 2u);
  Message r;
  r.set(tag::MsgType, "9");
  r.set(tag::ClOrdID, out[1].cl);
  r.set(tag::OrigClOrdID, out[1].orig);
  t.handle(r);
  EXPECT_EQ(t.inflight_count(), 1u);
  EXPECT_EQ(t.open_count(), FixTrader::kMaxOpen);
}

TEST(FixTrader, OrdersAreIocAtTheTouchOrRestingNearTheMid) {
  FixTrader t(1001, 4, 7, "f");
  int ioc = 0, gtc = 0;
  for (int i = 0; i < 400; ++i) {
    auto out = t.tick(two_sided);
    for (const auto& o : out) {
      if (o.kind == FixOrder::Cancel) {
        t.handle(er(o.cl, '4', '4'));
        continue;
      }
      EXPECT_GE(o.qty, 1);
      EXPECT_LE(o.qty, 5);
      EXPECT_EQ(o.symbol.rfind("SYM", 0), 0u);
      if (o.tif == '3') {
        ++ioc;
        EXPECT_EQ(o.price, o.side == '1' ? 10'010 : 9'990);  // crosses at the touch
      } else {
        ++gtc;
        const int64_t off = o.side == '1' ? 10'000 - o.price : o.price - 10'000;
        EXPECT_GE(off, 1);
        EXPECT_LE(off, 4);
      }
      t.handle(er(o.cl, '0', o.tif == '3' ? '4' : '0'));  // answer it: never at the in-flight cap
    }
  }
  EXPECT_NEAR(ioc / 400.0, 0.6, 0.08);
  EXPECT_EQ(ioc + gtc, 400);
  EXPECT_LE(t.open_count(), FixTrader::kMaxOpen);
  // One-sided or empty book: always a resting limit, around the last trade or 10,000.
  FixTrader u(1002, 1, 7, "g");
  for (int i = 0; i < 50; ++i) {
    auto out = u.tick([](exchange::SymbolId s) {
      L2Book b{s, {}, {}, {}, 0, 0};
      b.bids[9'990] = 1;
      b.last_trade_px = 9'000;
      return b;
    });
    EXPECT_EQ(out[0].tif, '1');
    const int64_t off = out[0].side == '1' ? 9'000 - out[0].price : out[0].price - 9'000;
    EXPECT_GE(off, 1);
    EXPECT_LE(off, 4);
    u.handle(er(out[0].cl, '0', '4'));
  }
}

TEST(FixTrader, TooMuchInFlightSkipsTheTick) {
  FixTrader t(1001, 2, 3, "f");
  for (size_t i = 0; i < FixTrader::kMaxInflight; ++i) ASSERT_FALSE(t.tick(two_sided).empty());
  EXPECT_GE(t.inflight_count(), FixTrader::kMaxInflight);
  const int64_t sent = t.counters().sent;
  EXPECT_TRUE(t.tick(two_sided).empty());
  EXPECT_EQ(t.counters().inflight_skips, 1);
  EXPECT_EQ(t.counters().sent, sent);
}

TEST(FixTrader, TheEleventhRestingOrderCancelsTheOldest) {
  FixTrader t(1001, 1, 5, "d3f");
  std::vector<std::string> ids;
  for (size_t i = 0; i < FixTrader::kMaxOpen; ++i) {
    auto out = t.tick(empty_book);
    ASSERT_EQ(out.size(), 1u);
    ids.push_back(out[0].cl);
    t.handle(er(out[0].cl, '0', '0'));
  }
  EXPECT_EQ(ids.front(), "d3f1");
  auto out = t.tick(empty_book);
  ASSERT_EQ(out.size(), 2u);
  EXPECT_EQ(out[1].kind, FixOrder::Cancel);
  EXPECT_EQ(out[1].orig, ids.front());
  EXPECT_EQ(out[1].cl, "d3f12");
  EXPECT_EQ(t.counters().sent, 12);
  EXPECT_FALSE(t.is_open(ids.front()));
  // End of day: one cancel per resting order, counted as sent; each cancel's report
  // (11 = the cancel, 41 = the order) closes the order it names.
  auto all = t.cancel_all();
  EXPECT_EQ(all.size(), FixTrader::kMaxOpen);
  for (const auto& c : all) EXPECT_EQ(c.kind, FixOrder::Cancel);
  EXPECT_EQ(t.counters().sent, 12 + static_cast<int64_t>(FixTrader::kMaxOpen));
  for (const auto& c : all) {
    Message r = er(c.cl, '4', '4');
    r.set(tag::OrigClOrdID, c.orig);
    t.handle(r);
  }
  EXPECT_EQ(t.open_count(), 0u);
}

// What compete-week reconciles: the trader's own accepted and fill counts after a
// session's reports, and the row it writes.
TEST(FixTrader, CountsWhatTheReportsSayAndWritesBotprocsRow) {
  FixTrader t(1042, 2, 1, "d0f");
  t.handle(er("d0f1", '0', '0'));
  t.handle(er("d0f1", 'F', '1', "SYM1", '1', 2));
  t.handle(er("d0f1", 'F', '2', "SYM1", '1', 3));
  t.handle(er("d0f2", '0', '0', "SYM0", '2'));
  t.handle(er("d0f2", '4', '4', "SYM0", '2'));
  t.handle(er("d0f3", '8', '8'));
  t.handle(er("d0f4", 'F', '2', "SYM0", '2', 1));  // an IOC filled on arrival: no New report
  EXPECT_EQ(t.counters().accepted, 2);
  EXPECT_EQ(t.counters().fills, 3);
  EXPECT_EQ(t.counters().rejects, 1);
  EXPECT_EQ(t.row_json(),
            "{\"account\":1042,\"name\":\"fix\",\"fills\":3,\"volume\":6,\"sent\":0,\"rejects\":1,"
            "\"accepted\":2,\"position\":{\"0\":-1,\"1\":5},\"open_orders\":0,\"inflight_skips\":0,"
            "\"throttled\":0}");
}
