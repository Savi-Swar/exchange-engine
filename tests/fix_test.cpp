#include <gtest/gtest.h>

#include <limits>
#include <string>
#include <vector>

#include "fix/fix_message.h"
#include "fix/fix_session.h"

using namespace exchange::fix;

namespace {

std::string soh(std::string s) {
  for (auto& c : s)
    if (c == '|') c = kSoh;
  return s;
}

std::string pipes(std::string s) {
  for (auto& c : s)
    if (c == kSoh) c = '|';
  return s;
}

// Split a byte stream into parsed messages.
std::vector<Message> parse_all(std::string_view buf) {
  std::vector<Message> out;
  while (!buf.empty()) {
    Message m;
    size_t used = 0;
    std::string err;
    ParseStatus st = parse(buf, m, used, &err);
    if (st != ParseStatus::Ok) ADD_FAILURE() << "parse failed: " << err << " in " << pipes(std::string(buf));
    if (st != ParseStatus::Ok) break;
    out.push_back(std::move(m));
    buf.remove_prefix(used);
  }
  return out;
}

TEST(FixMessage, EncodeHasCorrectLengthAndChecksum) {
  Message m;
  m.set(tag::MsgType, msg::Heartbeat);
  m.set(tag::SenderCompID, "A");
  m.set(tag::TargetCompID, "B");
  m.set(tag::MsgSeqNum, 1);
  m.set(tag::SendingTime, "20260101-00:00:00.000");
  std::string wire = m.encode();
  // Known-good framing for this body computed by hand.
  std::string body = soh("35=0|49=A|56=B|34=1|52=20260101-00:00:00.000|");
  EXPECT_EQ(wire.substr(0, 10), soh("8=FIX.4.4|"));
  EXPECT_NE(wire.find(soh("9=" + std::to_string(body.size()) + "|")), std::string::npos);
  unsigned sum = 0;
  for (size_t i = 0; i < wire.size() - 7; ++i) sum += static_cast<unsigned char>(wire[i]);
  char cs[8];
  std::snprintf(cs, sizeof cs, "10=%03u", sum % 256);
  EXPECT_EQ(wire.substr(wire.size() - 7, 6), cs);
}

TEST(FixMessage, ParseRoundTrip) {
  Message m;
  m.set(tag::MsgType, msg::NewOrderSingle);
  m.set(tag::ClOrdID, "abc=1");  // '=' inside a value is legal
  m.set(tag::Price, 10050);
  m.set(tag::Text, "");
  std::string wire = m.encode();
  Message p;
  size_t used = 0;
  ASSERT_EQ(parse(wire + "trailing", p, used), ParseStatus::Ok);
  EXPECT_EQ(used, wire.size());
  EXPECT_EQ(p.type(), "D");
  EXPECT_EQ(p.get_or(tag::ClOrdID), "abc=1");
  EXPECT_EQ(p.get_int(tag::Price), 10050);
  EXPECT_TRUE(p.has(tag::Text));
  EXPECT_FALSE(p.has(tag::BeginString));
}

TEST(FixMessage, IncompleteAndMalformed) {
  Message m;
  m.set(tag::MsgType, msg::Heartbeat);
  std::string wire = m.encode();
  Message p;
  size_t used = 0;
  for (size_t n = 0; n < wire.size(); ++n)
    EXPECT_EQ(parse(wire.substr(0, n), p, used), ParseStatus::Incomplete) << n;
  std::string bad = wire;
  bad[bad.size() - 2] = bad[bad.size() - 2] == '0' ? '1' : '0';  // corrupt checksum digit
  EXPECT_EQ(parse(bad, p, used), ParseStatus::Malformed);
  EXPECT_EQ(parse(soh("8=FIX.4.2|9=5|35=0|10=000|"), p, used), ParseStatus::Malformed);
  EXPECT_EQ(parse(soh("8=FIX.4.4|9=x|35=0|10=000|"), p, used), ParseStatus::Malformed);
}

TEST(FixMessage, BodyLengthOverTheLimitIsRefusedFromTheHeader) {
  Message m;
  m.set(tag::MsgType, msg::Heartbeat);
  std::string wire = m.encode();
  Message p;
  size_t used = 0;
  std::string err;
  // BodyLength as encoded: the number between "9=" and the next SOH.
  const size_t b = wire.find(soh("|9=")) + 3;
  const size_t body = std::stoul(wire.substr(b, wire.find('\x01', b) - b));
  EXPECT_EQ(parse(wire, p, used, &err, body), ParseStatus::Ok) << err;
  EXPECT_EQ(parse(wire, p, used, &err, body - 1), ParseStatus::Malformed);
  EXPECT_EQ(err, "BodyLength over the limit");
  // Refused with only the header in hand: the body is never waited for.
  const std::string header = soh("8=FIX.4.4|9=1048576|");
  EXPECT_EQ(parse(header, p, used, &err, 64 * 1024), ParseStatus::Malformed);
  EXPECT_EQ(err, "BodyLength over the limit");
  // Without a limit the same header waits for the body, as before.
  EXPECT_EQ(parse(header, p, used), ParseStatus::Incomplete);
  // A BodyLength longer than any size_t is refused before its SOH arrives;
  // 20 digits may still be a number, so they wait.
  EXPECT_EQ(parse(soh("8=FIX.4.4|9=") + std::string(20, '9'), p, used), ParseStatus::Incomplete);
  EXPECT_EQ(parse(soh("8=FIX.4.4|9=") + std::string(21, '9'), p, used, &err),
            ParseStatus::Malformed);
  EXPECT_EQ(err, "bad BodyLength");
  EXPECT_EQ(parse(soh("8=FIX.4.4|9=") + std::string(20, '9') + "\x01", p, used, &err),
            ParseStatus::Malformed);  // over size_t: from_chars reports out of range
}

TEST(FixMessage, BodyLengthThatWouldWrapIsMalformedWithoutALimit) {
  // body_begin is 12 + 20 digits + SOH = 33; a BodyLength of SIZE_MAX - 2 - 33
  // made body_end + 7 wrap to 4, and substr() threw std::out_of_range.
  const std::string header = soh("8=FIX.4.4|9=");
  const size_t body_begin = header.size() + 20 + 1;
  ASSERT_EQ(body_begin, 33u);
  const std::string len = std::to_string(std::numeric_limits<size_t>::max() - 2 - body_begin);
  ASSERT_EQ(len.size(), 20u);
  for (std::string tail : {std::string(), soh("35=0|10=000|")}) {
    const std::string wire = header + len + soh("|") + tail;
    Message p;
    size_t used = 0;
    std::string err;
    ParseStatus st = ParseStatus::Ok;
    EXPECT_NO_THROW(st = parse(wire, p, used, &err)) << tail.size();
    EXPECT_EQ(st, ParseStatus::Malformed) << tail.size();
    EXPECT_EQ(err, "bad BodyLength");
  }
  // The largest BodyLength that cannot wrap still waits for its body.
  const std::string most = std::to_string(std::numeric_limits<size_t>::max() - 7 - body_begin);
  ASSERT_EQ(most.size(), 20u);
  Message p;
  size_t used = 0;
  EXPECT_EQ(parse(header + most + soh("|35=0|"), p, used), ParseStatus::Incomplete);
}

TEST(FixMessage, UtcTimestamp) {
  EXPECT_EQ(utc_timestamp(0), "19700101-00:00:00.000");
  EXPECT_EQ(utc_timestamp(1'764'806'400'123), "20251204-00:00:00.123");  // 2025-12-04
}

// Counterparty (initiator) helper that frames messages the way a client would.
struct Client {
  std::string comp = "BOT1";
  uint64_t seq = 1;
  std::string frame(Message body, bool poss_dup = false) {
    Message m;
    m.set(tag::MsgType, body.type());
    m.set(tag::SenderCompID, comp);
    m.set(tag::TargetCompID, "EXCHANGE");
    m.set(tag::MsgSeqNum, static_cast<int64_t>(seq++));
    m.set(tag::SendingTime, "20260101-00:00:00.000");
    if (poss_dup) m.set(tag::PossDupFlag, 'Y');
    for (auto& f : body.fields())
      if (f.tag != tag::MsgType) m.set(f.tag, f.value);
    return m.encode();
  }
  std::string logon(int hb = 5, bool reset = false) {
    Message m;
    m.set(tag::MsgType, msg::Logon);
    m.set(tag::EncryptMethod, 0);
    m.set(tag::HeartBtInt, hb);
    if (reset) m.set(tag::ResetSeqNumFlag, 'Y');
    return frame(m);
  }
  std::string order(std::string id) {
    Message m;
    m.set(tag::MsgType, msg::NewOrderSingle);
    m.set(tag::ClOrdID, id);
    return frame(m);
  }
};

struct SessionFixture : ::testing::Test {
  std::vector<Message> app;
  Session s{SessionConfig{}, 0, [this](const Message& m) { app.push_back(m); }};
  Client c;
  std::vector<Message> out() { return parse_all(s.take_outbound()); }
};

TEST_F(SessionFixture, LogonHeartbeatTestRequestLogout) {
  s.on_bytes(c.logon(5), 0);
  auto o = out();
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].type(), "A");
  EXPECT_EQ(o[0].get_or(tag::HeartBtInt), "5");
  EXPECT_EQ(o[0].get_or(tag::TargetCompID), "BOT1");
  EXPECT_EQ(o[0].get_or(tag::MsgSeqNum), "1");
  EXPECT_TRUE(s.logged_on());
  EXPECT_EQ(s.heartbeat_ms(), 5000);

  s.on_timer(4999);
  EXPECT_FALSE(s.has_outbound());
  s.on_timer(5000);  // heartbeat due
  o = out();
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].type(), "0");

  Message tr;
  tr.set(tag::MsgType, msg::TestRequest);
  tr.set(tag::TestReqID, "hello");
  s.on_bytes(c.frame(tr), 5100);
  o = out();
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].type(), "0");
  EXPECT_EQ(o[0].get_or(tag::TestReqID), "hello");

  Message lo;
  lo.set(tag::MsgType, msg::Logout);
  s.on_bytes(c.frame(lo), 5200);
  o = out();
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].type(), "5");
  EXPECT_TRUE(s.should_disconnect());
}

TEST_F(SessionFixture, IdleCounterpartyGetsTestRequestThenDisconnect) {
  s.on_bytes(c.logon(5), 0);
  out();
  s.on_timer(6000);  // 1.2 * hb idle: TestRequest (plus our heartbeat at 5s boundary)
  auto o = out();
  bool saw_tr = false;
  for (auto& m : o) saw_tr |= m.type() == "1";
  EXPECT_TRUE(saw_tr);
  s.on_timer(12'100);  // no reply: Logout + disconnect
  o = out();
  ASSERT_FALSE(o.empty());
  EXPECT_EQ(o.back().type(), "5");
  EXPECT_TRUE(s.should_disconnect());
}

TEST_F(SessionFixture, HeartbeatAnswersTestRequest) {
  s.on_bytes(c.logon(5), 0);
  out();
  s.on_timer(6000);
  auto o = out();
  std::string id;
  for (auto& m : o)
    if (m.type() == "1") id = m.get_or(tag::TestReqID);
  ASSERT_FALSE(id.empty());
  Message hb;
  hb.set(tag::MsgType, msg::Heartbeat);
  hb.set(tag::TestReqID, id);
  s.on_bytes(c.frame(hb), 6500);
  s.on_timer(12'100);
  EXPECT_FALSE(s.should_disconnect());
}

TEST_F(SessionFixture, FirstMessageMustBeLogon) {
  Message hb;
  hb.set(tag::MsgType, msg::Heartbeat);
  s.on_bytes(c.frame(hb), 0);
  auto o = out();
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].type(), "5");
  EXPECT_TRUE(s.should_disconnect());
}

TEST_F(SessionFixture, NoLogonWithinTimeoutDisconnects) {
  s.on_timer(9'999);
  EXPECT_FALSE(s.should_disconnect());
  s.on_timer(10'000);
  EXPECT_TRUE(s.should_disconnect());
}

TEST_F(SessionFixture, AppMessagesDeliveredInOrder) {
  s.on_bytes(c.logon(), 0);
  out();
  std::string two = c.order("o1");  // sequenced: operand evaluation order of + is unspecified
  two += c.order("o2");
  s.on_bytes(two, 1);
  ASSERT_EQ(app.size(), 2u);
  EXPECT_EQ(app[0].get_or(tag::ClOrdID), "o1");
  EXPECT_EQ(app[1].get_or(tag::ClOrdID), "o2");
  EXPECT_EQ(s.in_seq_expected(), 4u);
}

TEST_F(SessionFixture, PartialBytesReassemble) {
  std::string wire = c.logon();
  wire += c.order("o1");
  for (size_t i = 0; i < wire.size(); i += 7) s.on_bytes(wire.substr(i, 7), 0);
  EXPECT_TRUE(s.logged_on());
  ASSERT_EQ(app.size(), 1u);
}

TEST_F(SessionFixture, SeqTooLowIsFatalUnlessPossDup) {
  s.on_bytes(c.logon(), 0);
  out();
  c.seq = 1;  // replay seq 1 as a duplicate
  Message o1;
  o1.set(tag::MsgType, msg::NewOrderSingle);
  o1.set(tag::ClOrdID, "dup");
  s.on_bytes(c.frame(o1, /*poss_dup=*/true), 1);
  EXPECT_TRUE(app.empty());
  EXPECT_FALSE(s.should_disconnect());
  c.seq = 1;
  s.on_bytes(c.order("x"), 2);
  auto o = out();
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].type(), "5");
  EXPECT_NE(o[0].get_or(tag::Text).find("too low"), std::string::npos);
  EXPECT_TRUE(s.should_disconnect());
}

TEST_F(SessionFixture, SeqGapTriggersOneResendRequestAndDropsMessage) {
  s.on_bytes(c.logon(), 0);
  out();
  c.seq = 5;  // skip 2..4
  std::string gap = c.order("late");
  gap += c.order("later");
  s.on_bytes(gap, 1);
  EXPECT_TRUE(app.empty());
  auto o = out();
  ASSERT_EQ(o.size(), 1u);  // one ResendRequest for both out-of-order messages
  EXPECT_EQ(o[0].type(), "2");
  EXPECT_EQ(o[0].get_or(tag::BeginSeqNo), "2");
  EXPECT_EQ(o[0].get_or(tag::EndSeqNo), "0");
  // Counterparty gap-fills 2..4 and resends 5, 6.
  c.seq = 2;
  Message sr;
  sr.set(tag::MsgType, msg::SequenceReset);
  sr.set(tag::GapFillFlag, 'Y');
  sr.set(tag::NewSeqNo, 5);
  s.on_bytes(c.frame(sr, true), 2);
  c.seq = 5;
  Message o5;
  o5.set(tag::MsgType, msg::NewOrderSingle);
  o5.set(tag::ClOrdID, "late");
  s.on_bytes(c.frame(o5, true), 3);
  s.on_bytes(c.order("later"), 3);
  ASSERT_EQ(app.size(), 2u);
  EXPECT_EQ(app[0].get_or(tag::ClOrdID), "late");
  EXPECT_EQ(s.in_seq_expected(), 7u);
  EXPECT_FALSE(s.should_disconnect());
}

TEST_F(SessionFixture, ResendRequestReplaysAppWithPossDupAndGapFillsAdmin) {
  s.on_bytes(c.logon(30), 0);  // our seq 1 = Logon (admin)
  Message er;
  er.set(tag::MsgType, msg::ExecutionReport);
  er.set(tag::ClOrdID, "o1");
  s.send_app(er, 10);  // our seq 2
  s.on_timer(30'010);  // our seq 3 = Heartbeat (admin): 30 s since the last send
  Message er2;
  er2.set(tag::MsgType, msg::ExecutionReport);
  er2.set(tag::ClOrdID, "o2");
  s.send_app(er2, 30'001);  // our seq 4
  out();
  Message rr;
  rr.set(tag::MsgType, msg::ResendRequest);
  rr.set(tag::BeginSeqNo, 1);
  rr.set(tag::EndSeqNo, 0);
  s.on_bytes(c.frame(rr), 40'000);
  auto o = out();
  ASSERT_EQ(o.size(), 4u);
  EXPECT_EQ(o[0].type(), "4");  // gap fill for seq 1
  EXPECT_EQ(o[0].get_or(tag::MsgSeqNum), "1");
  EXPECT_EQ(o[0].get_or(tag::NewSeqNo), "2");
  EXPECT_EQ(o[0].get_or(tag::PossDupFlag), "Y");
  EXPECT_EQ(o[1].type(), "8");
  EXPECT_EQ(o[1].get_or(tag::MsgSeqNum), "2");
  EXPECT_EQ(o[1].get_or(tag::PossDupFlag), "Y");
  EXPECT_EQ(o[1].get_or(tag::OrigSendingTime), utc_timestamp(10));
  EXPECT_EQ(o[1].get_or(tag::ClOrdID), "o1");
  EXPECT_EQ(o[2].type(), "4");
  EXPECT_EQ(o[2].get_or(tag::MsgSeqNum), "3");
  EXPECT_EQ(o[2].get_or(tag::NewSeqNo), "4");
  EXPECT_EQ(o[3].type(), "8");
  EXPECT_EQ(o[3].get_or(tag::ClOrdID), "o2");
  EXPECT_EQ(s.out_seq_next(), 5u);  // resends do not consume new sequence numbers
}

TEST_F(SessionFixture, ResetSeqNumFlagResetsBothSides) {
  s.on_bytes(c.logon(), 0);
  Message er;
  er.set(tag::MsgType, msg::ExecutionReport);
  s.send_app(er, 1);
  out();
  Message lo;
  lo.set(tag::MsgType, msg::Logout);
  s.on_bytes(c.frame(lo), 2);
  EXPECT_TRUE(s.should_disconnect());
  // New session object (new connection), client logs on with reset at seq 1.
  Session s2{SessionConfig{}, 100, nullptr};
  Client c2;
  s2.on_bytes(c2.logon(30, true), 100);
  auto o = parse_all(s2.take_outbound());
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].get_or(tag::ResetSeqNumFlag), "Y");
  EXPECT_EQ(o[0].get_or(tag::MsgSeqNum), "1");
}

TEST_F(SessionFixture, WrongTargetCompIdIsFatal) {
  Message m;
  m.set(tag::MsgType, msg::Logon);
  m.set(tag::SenderCompID, "X");
  m.set(tag::TargetCompID, "SOMEONE_ELSE");
  m.set(tag::MsgSeqNum, 1);
  m.set(tag::SendingTime, "20260101-00:00:00.000");
  m.set(tag::HeartBtInt, 30);
  s.on_bytes(m.encode(), 0);
  EXPECT_TRUE(s.should_disconnect());
}

TEST_F(SessionFixture, MissingSeqNumGetsSessionReject) {
  s.on_bytes(c.logon(), 0);
  out();
  Message m;
  m.set(tag::MsgType, msg::NewOrderSingle);
  m.set(tag::SenderCompID, "BOT1");
  m.set(tag::TargetCompID, "EXCHANGE");
  m.set(tag::SendingTime, "20260101-00:00:00.000");
  s.on_bytes(m.encode(), 1);
  auto o = out();
  ASSERT_EQ(o.size(), 1u);
  EXPECT_EQ(o[0].type(), "3");
  EXPECT_EQ(o[0].get_or(tag::RefTagID), "34");
  EXPECT_FALSE(s.should_disconnect());
}

TEST_F(SessionFixture, OversizedMessageDisconnectsAtItsHeader) {
  s.on_bytes(c.logon(), 0);
  ASSERT_FALSE(s.should_disconnect());
  // The first 8 KB of a message declaring 1 MB, as one gateway read delivers it.
  std::string first = soh("8=FIX.4.4|9=1048576|35=D|");
  first.resize(8192, 'x');
  s.on_bytes(first, 1);
  EXPECT_TRUE(s.should_disconnect());
  EXPECT_NE(s.last_error().find("BodyLength over the limit"), std::string::npos) << s.last_error();
  EXPECT_TRUE(app.empty());
}

TEST_F(SessionFixture, MessageUnderASmallLimitIsServed) {
  SessionConfig cfg;
  cfg.max_body_bytes = 300;
  Session small{cfg, 0, [this](const Message& m) { app.push_back(m); }};
  small.on_bytes(c.logon(), 0);
  std::string o = c.order("o1");
  const size_t b = o.find(soh("|9=")) + 3;
  const size_t body = std::stoul(o.substr(b, o.find('\x01', b) - b));
  ASSERT_LT(body, 300u);
  small.on_bytes(o, 1);
  EXPECT_FALSE(small.should_disconnect()) << small.last_error();
  EXPECT_EQ(app.size(), 1u);
}

TEST_F(SessionFixture, MalformedBytesDisconnect) {
  s.on_bytes(c.logon(), 0);
  s.on_bytes("garbage garbage garbage", 1);
  EXPECT_TRUE(s.should_disconnect());
  EXPECT_NE(s.last_error().find("malformed"), std::string::npos);
}

TEST_F(SessionFixture, BodyLengthThatWouldWrapDisconnectsUnderAnyLimit) {
  SessionConfig cfg;
  cfg.max_body_bytes = std::numeric_limits<size_t>::max();
  Session wide{cfg, 0, [this](const Message& m) { app.push_back(m); }};
  const std::string len = std::to_string(std::numeric_limits<size_t>::max() - 2 - 33);
  EXPECT_NO_THROW(wide.on_bytes(soh("8=FIX.4.4|9=") + len + soh("|35=A|10=000|"), 0));
  EXPECT_TRUE(wide.should_disconnect());
  EXPECT_NE(wide.last_error().find("bad BodyLength"), std::string::npos) << wide.last_error();
}

}  // namespace
