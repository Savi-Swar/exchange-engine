// server/raft_tcp.h: frames, one connection end to end, a bad frame ending its
// connection, a connect or send that does not return until it times out, is
// aborted or the sender stops, and readers reaped.
#include "server/raft_tcp.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "raft/outbox.h"

namespace {

using exchange::v1::RaftMessage;
namespace rt = exchange::raft_tcp;

RaftMessage msg(uint64_t term, int entries) {
  RaftMessage m;
  m.set_type(3);
  m.set_term(term);
  m.set_prev_log_index(term * 10);
  for (int i = 0; i < entries; ++i) {
    auto* e = m.add_entries();
    e->set_term(term);
    e->set_index(term * 10 + static_cast<uint64_t>(i) + 1);
    e->set_payload(std::string(48, static_cast<char>('a' + i)));
  }
  return m;
}

// A listening socket on a free loopback port that nobody accepts on; its port.
int listen_silent(int* port, int rcvbuf) {
  const int s = ::socket(AF_INET, SOCK_STREAM, 0);
  if (rcvbuf > 0) setsockopt(s, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof rcvbuf);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.sin_port = 0;
  EXPECT_EQ(::bind(s, reinterpret_cast<sockaddr*>(&a), sizeof a), 0);
  EXPECT_EQ(::listen(s, 4), 0);
  socklen_t len = sizeof a;
  ::getsockname(s, reinterpret_cast<sockaddr*>(&a), &len);
  *port = ntohs(a.sin_port);
  return s;
}

int free_port() {
  int port = 0;
  ::close(listen_silent(&port, 0));
  return port;
}

using Ms = std::chrono::milliseconds;

// A connect to ip:port that has not completed after `ms` (a non-blocking socket,
// left open); -1 if it completed or failed.
int pending_connect(const char* ip, int port, int ms) {
  const int s = ::socket(AF_INET, SOCK_STREAM, 0);
  ::fcntl(s, F_SETFL, ::fcntl(s, F_GETFL, 0) | O_NONBLOCK);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  ::inet_pton(AF_INET, ip, &a.sin_addr);
  a.sin_port = htons(static_cast<uint16_t>(port));
  if (::connect(s, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0 || errno != EINPROGRESS) {
    ::close(s);
    return -1;
  }
  pollfd p{s, POLLOUT, 0};
  if (::poll(&p, 1, ms) != 0) {
    ::close(s);
    return -1;
  }
  return s;
}

// An address a connect to neither completes nor fails for a while; "" if none was
// found. First a loopback listener whose accept queue is full (Linux drops the
// SYNs); macOS resets those instead, so then TEST-NET-1 (192.0.2.1, RFC 5737,
// never routed), where the SYN goes unanswered. `fds`: sockets to close after.
std::string hanging_addr(std::vector<int>* fds) {
  int port = 0;
  fds->push_back(listen_silent(&port, 0));
  ::listen(fds->front(), 1);
  for (int i = 0; i < 16; ++i) {
    const int s = pending_connect("127.0.0.1", port, 200);
    if (s >= 0) {
      fds->push_back(s);
      return "127.0.0.1:" + std::to_string(port);
    }
    // completed into the queue (or reset): fill the queue with one more, kept
    const int keep = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = htons(static_cast<uint16_t>(port));
    ::fcntl(keep, F_SETFL, ::fcntl(keep, F_GETFL, 0) | O_NONBLOCK);
    (void)::connect(keep, reinterpret_cast<sockaddr*>(&a), sizeof a);
    fds->push_back(keep);
  }
  const int s = pending_connect("192.0.2.1", 9, 300);
  if (s < 0) return "";
  ::close(s);
  return "192.0.2.1:9";
}

void close_all(const std::vector<int>& fds) {
  for (int f : fds) ::close(f);
}

// A raw client connection to 127.0.0.1:port.
int raw_connect(int port) {
  const int s = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.sin_port = htons(static_cast<uint16_t>(port));
  EXPECT_EQ(::connect(s, reinterpret_cast<sockaddr*>(&a), sizeof a), 0);
  return s;
}

// True if the peer ends the connection within `ms` (a read returns 0 or fails).
bool ended_within(int fd, int ms) {
  pollfd p{fd, POLLIN, 0};
  if (::poll(&p, 1, ms) != 1) return false;
  char c;
  return ::recv(fd, &c, 1, 0) <= 0;
}

// Waits up to 1 s for `result` to leave -1. If it does not (the send is still
// stuck), closes `silent`: the kernel resets the connection it holds unaccepted,
// so the send returns and the caller's join ends instead of hanging.
void settle(std::atomic<int>& result, int& silent) {
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(1);
  while (result.load() == -1 && std::chrono::steady_clock::now() < end)
    std::this_thread::sleep_for(Ms(5));
  if (result.load() == -1) {
    ADD_FAILURE() << "the send did not return within 1 s";
    ::close(silent);
    silent = -1;
  }
}

// Collects the terms a Listener hands on.
struct Got {
  std::mutex mu;
  std::condition_variable cv;
  std::vector<uint64_t> terms;
  rt::Listener::OnMessage on() {
    return [this](const RaftMessage& m) {
      std::lock_guard<std::mutex> g(mu);
      terms.push_back(m.term());
      cv.notify_all();
    };
  }
  bool wait_for(size_t n) {
    std::unique_lock<std::mutex> lk(mu);
    return cv.wait_for(lk, std::chrono::seconds(5), [&] { return terms.size() >= n; });
  }
  std::vector<uint64_t> now() {
    std::lock_guard<std::mutex> g(mu);
    return terms;
  }
};

TEST(RaftTcp, FramesParseWholeAndLeaveAPartialOne) {
  std::string buf;
  rt::append_frame(msg(1, 2), &buf);
  rt::append_frame(msg(2, 0), &buf);
  const size_t two = buf.size();
  rt::append_frame(msg(3, 5), &buf);
  std::vector<RaftMessage> got;
  RaftMessage scratch;
  auto on = [&](const RaftMessage& m) { got.push_back(m); };
  // All but the last byte: the third frame waits for the rest.
  EXPECT_EQ(rt::parse_frames(buf.data(), buf.size() - 1, on, &scratch), static_cast<long>(two));
  ASSERT_EQ(got.size(), 2u);
  EXPECT_EQ(got[0].term(), 1u);
  EXPECT_EQ(got[0].entries_size(), 2);
  EXPECT_EQ(got[0].entries(1).payload(), std::string(48, 'b'));
  EXPECT_EQ(got[1].term(), 2u);
  got.clear();
  EXPECT_EQ(rt::parse_frames(buf.data() + two, buf.size() - two, on, &scratch),
            static_cast<long>(buf.size() - two));
  ASSERT_EQ(got.size(), 1u);
  EXPECT_EQ(got[0].entries_size(), 5);
  // Fewer than 4 bytes: nothing.
  EXPECT_EQ(rt::parse_frames(buf.data(), 3, on, &scratch), 0);
}

TEST(RaftTcp, RefusesAFrameTooLongOrThatDoesNotParse) {
  RaftMessage scratch;
  auto on = [](const RaftMessage&) { FAIL(); };
  const unsigned char huge[4] = {0xff, 0xff, 0xff, 0x7f};
  EXPECT_EQ(rt::parse_frames(reinterpret_cast<const char*>(huge), 4, on, &scratch), -1);
  const unsigned char bad[6] = {2, 0, 0, 0, 0xff, 0xff};  // a truncated varint key
  EXPECT_EQ(rt::parse_frames(reinterpret_cast<const char*>(bad), 6, on, &scratch), -1);
}

TEST(RaftTcp, MessagesArriveInOrderAcrossAReconnect) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  std::mutex mu;
  std::condition_variable cv;
  std::vector<uint64_t> terms;
  rt::Listener l;
  ASSERT_TRUE(l.start(addr, [&](const RaftMessage& m) {
    std::lock_guard<std::mutex> g(mu);
    terms.push_back(m.term());
    cv.notify_all();
  }));
  rt::Sender s(addr);
  auto wait_for = [&](size_t n) {
    std::unique_lock<std::mutex> lk(mu);
    return cv.wait_for(lk, std::chrono::seconds(5), [&] { return terms.size() >= n; });
  };
  std::string batch;
  for (uint64_t t = 1; t <= 3; ++t) rt::append_frame(msg(t, 3), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(wait_for(3));
  s.close();  // the next send connects again
  batch.clear();
  rt::append_frame(msg(4, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(wait_for(4));
  EXPECT_EQ(terms, (std::vector<uint64_t>{1, 2, 3, 4}));
  EXPECT_EQ(s.connects(), 2u);
  l.stop();
  EXPECT_EQ(l.accepted(), 2u);
}

// A peer that restarted: the sender's connection is to the old one, which the
// kernel closed. The first message after the restart must reach the new one, not
// vanish into that connection (it used to cost an election its first pre-vote).
TEST(RaftTcp, TheFirstMessageAfterThePeerRestartedArrives) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  Got before;
  auto old_peer = std::make_unique<rt::Listener>();
  ASSERT_TRUE(old_peer->start(addr, before.on()));
  rt::Sender s(addr);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(before.wait_for(1));
  old_peer->stop();  // closes its connections, as a killed process's kernel does
  old_peer.reset();
  std::this_thread::sleep_for(Ms(50));  // the close reaches the sender's socket
  Got after;
  rt::Listener new_peer;
  ASSERT_TRUE(new_peer.start(addr, after.on()));
  batch.clear();
  rt::append_frame(msg(2, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(after.wait_for(1));
  EXPECT_EQ(after.now(), (std::vector<uint64_t>{2}));
  EXPECT_EQ(s.stale(), 1u);
  EXPECT_EQ(s.resent(), 0u);
  EXPECT_EQ(s.connects(), 2u);
  new_peer.stop();
}

// Without the check (a peer that died just after it): the first send after the
// restart goes into the old connection and is lost without an error; the next one
// fails on it and is sent again on a new connection, so only one batch is lost.
TEST(RaftTcp, ASendThatFailsOnAnOldConnectionIsSentOnceMoreOnANewOne) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  Got before;
  auto old_peer = std::make_unique<rt::Listener>();
  ASSERT_TRUE(old_peer->start(addr, before.on()));
  rt::Options o;
  o.check_before_send = false;
  rt::Sender s(addr, o);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(before.wait_for(1));
  old_peer->stop();
  old_peer.reset();
  std::this_thread::sleep_for(Ms(50));
  Got after;
  rt::Listener new_peer;
  ASSERT_TRUE(new_peer.start(addr, after.on()));
  batch.clear();
  rt::append_frame(msg(2, 1), &batch);
  s.send(batch, 1000);                  // into the old connection: lost, whatever it returns
  std::this_thread::sleep_for(Ms(50));  // the old connection's reset comes back
  batch.clear();
  rt::append_frame(msg(3, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(after.wait_for(1));
  EXPECT_EQ(after.now(), (std::vector<uint64_t>{3}));
  EXPECT_EQ(s.resent(), 1u);
  EXPECT_EQ(s.stale(), 0u);
  new_peer.stop();
}

// A connection found closed by a peer that has not come back: the check replaces it,
// the connect fails, and that is the end of the send. The batch is not tried on a
// second connect (the connection was new), so a down peer costs one connect attempt.
TEST(RaftTcp, AClosedConnectionToAPeerStillDownCostsOneConnect) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  Got got;
  auto peer = std::make_unique<rt::Listener>();
  ASSERT_TRUE(peer->start(addr, got.on()));
  rt::Sender s(addr);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(got.wait_for(1));
  peer->stop();
  peer.reset();
  std::this_thread::sleep_for(Ms(50));
  batch.clear();
  rt::append_frame(msg(2, 1), &batch);
  EXPECT_FALSE(s.send(batch, 200));
  EXPECT_EQ(s.stale(), 1u);
  EXPECT_EQ(s.resent(), 0u);
  EXPECT_EQ(s.connects(), 1u);
}

// A send on a connection opened in that call is not repeated: a peer that is down
// costs one connect attempt per batch, not two.
TEST(RaftTcp, AFailedConnectIsNotRetried) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  rt::Sender s(addr);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  EXPECT_FALSE(s.send(batch, 200));
  EXPECT_EQ(s.resent(), 0u);
  EXPECT_EQ(s.connects(), 0u);
}

TEST(RaftTcp, AbortEndsASendThatDoesNotReturn) {
  int port = 0;
  int silent = listen_silent(&port, 4096);  // takes the connection, reads nothing
  rt::Sender s("127.0.0.1:" + std::to_string(port));
  const std::string big(64 << 20, 'x');
  std::atomic<int> result{-1};
  std::thread t([&] { result = s.send(big, 1000) ? 1 : 0; });
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  EXPECT_EQ(result.load(), -1);  // still inside send
  s.abort();
  settle(result, silent);
  t.join();
  EXPECT_EQ(result.load(), 0);
  if (silent >= 0) ::close(silent);
}

// An abort on a connection opened by an earlier send ends the send for good: the
// resend after a failure on an old connection must not undo the loop's watchdog.
TEST(RaftTcp, AnAbortedSendOnAnOldConnectionIsNotSentAgain) {
  int port = 0;
  int silent = listen_silent(&port, 4096);
  rt::Sender s("127.0.0.1:" + std::to_string(port));
  std::string small;
  rt::append_frame(msg(1, 1), &small);
  ASSERT_TRUE(s.send(small, 1000));  // the connection now exists
  const std::string big(64 << 20, 'x');
  std::atomic<int> result{-1};
  std::thread t([&] { result = s.send(big, 1000) ? 1 : 0; });
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  EXPECT_EQ(result.load(), -1);
  s.abort();
  settle(result, silent);
  t.join();
  EXPECT_EQ(result.load(), 0);
  EXPECT_EQ(s.resent(), 0u);
  EXPECT_EQ(s.connects(), 1u);
  if (silent >= 0) ::close(silent);
}

// A frame that does not parse, or announces more than kMaxFrame, ends its
// connection: nothing after it on that connection is handed on, and the
// listener takes the next connection.
class BadFrame : public ::testing::TestWithParam<int> {};

TEST_P(BadFrame, EndsItsConnectionAndOnlyIt) {
  const int port = free_port();
  const std::string addr = "127.0.0.1:" + std::to_string(port);
  Got got;
  rt::Listener l;
  ASSERT_TRUE(l.start(addr, got.on()));
  const int c = raw_connect(port);
  std::string bytes;
  rt::append_frame(msg(1, 1), &bytes);
  if (GetParam() == 0) {
    const unsigned char bad[6] = {2, 0, 0, 0, 0xff, 0xff};  // a truncated varint key
    bytes.append(reinterpret_cast<const char*>(bad), sizeof bad);
  } else {
    const uint32_t n = rt::kMaxFrame + 1;
    const unsigned char huge[4] = {
        static_cast<unsigned char>(n), static_cast<unsigned char>(n >> 8),
        static_cast<unsigned char>(n >> 16), static_cast<unsigned char>(n >> 24)};
    bytes.append(reinterpret_cast<const char*>(huge), sizeof huge);
  }
  rt::append_frame(msg(2, 1), &bytes);
  ASSERT_EQ(::send(c, bytes.data(), bytes.size(), 0), static_cast<ssize_t>(bytes.size()));
  ASSERT_TRUE(got.wait_for(1));
  EXPECT_TRUE(ended_within(c, 2000));
  ::close(c);
  rt::Sender s(addr);
  std::string next;
  rt::append_frame(msg(3, 1), &next);
  ASSERT_TRUE(s.send(next, 1000));
  ASSERT_TRUE(got.wait_for(2));
  EXPECT_EQ(got.now(), (std::vector<uint64_t>{1, 3}));
  l.stop();
}

INSTANTIATE_TEST_SUITE_P(RaftTcp, BadFrame, ::testing::Values(0, 1),
                         [](const auto& i) { return i.param == 0 ? "NotParsing" : "TooLong"; });

TEST(RaftTcp, AConnectIsBoundedByItsTimeout) {
  std::vector<int> fds;
  const std::string addr = hanging_addr(&fds);
  ASSERT_FALSE(addr.empty()) << "no address left a connect pending";
  rt::Sender s(addr);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  const auto t0 = std::chrono::steady_clock::now();
  EXPECT_FALSE(s.send(batch, 150));
  const auto took = std::chrono::steady_clock::now() - t0;
  EXPECT_GE(took, Ms(100));
  EXPECT_LT(took, Ms(1000));
  EXPECT_EQ(s.connects(), 0u);
  close_all(fds);
}

// abort() and stop() from another thread end a connect that would wait 5 s.
class EndsAConnect : public ::testing::TestWithParam<bool> {};

TEST_P(EndsAConnect, FromAnotherThread) {
  std::vector<int> fds;
  const std::string addr = hanging_addr(&fds);
  ASSERT_FALSE(addr.empty()) << "no address left a connect pending";
  rt::Sender s(addr);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  std::atomic<int> result{-1};
  std::thread t([&] { result = s.send(batch, 5'000) ? 1 : 0; });
  std::this_thread::sleep_for(Ms(200));
  EXPECT_EQ(result.load(), -1);  // still connecting
  const auto t0 = std::chrono::steady_clock::now();
  if (GetParam())
    s.stop();
  else
    s.abort();
  t.join();
  EXPECT_EQ(result.load(), 0);
  EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds(1));
  EXPECT_EQ(s.connects(), 0u);
  close_all(fds);
}

INSTANTIATE_TEST_SUITE_P(RaftTcp, EndsAConnect, ::testing::Values(false, true),
                         [](const auto& i) { return i.param ? "Stop" : "Abort"; });

TEST(RaftTcp, StopEndsASendThatDoesNotReturnAndRefusesTheNext) {
  int port = 0;
  int silent = listen_silent(&port, 4096);  // takes the connection, reads nothing
  rt::Sender s("127.0.0.1:" + std::to_string(port));
  const std::string big(64 << 20, 'x');
  std::atomic<int> result{-1};
  std::thread t([&] { result = s.send(big, 1000) ? 1 : 0; });
  std::this_thread::sleep_for(Ms(200));
  EXPECT_EQ(result.load(), -1);  // still inside send
  s.stop();
  settle(result, silent);
  t.join();
  EXPECT_EQ(result.load(), 0);
  EXPECT_FALSE(s.send("x", 1000));
  EXPECT_EQ(s.connects(), 1u);
  if (silent >= 0) ::close(silent);
}

TEST(RaftTcp, ReadersThatEndedAreReapedAtTheNextAccept) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  Got got;
  rt::Listener l;
  ASSERT_TRUE(l.start(addr, got.on()));
  rt::Sender s(addr);
  for (uint64_t t = 1; t <= 20; ++t) {
    std::string batch;
    rt::append_frame(msg(t, 1), &batch);
    ASSERT_TRUE(s.send(batch, 1000));
    ASSERT_TRUE(got.wait_for(t));
    s.close();
    std::this_thread::sleep_for(Ms(20));  // the reader sees the close and ends
  }
  EXPECT_EQ(l.accepted(), 20u);
  EXPECT_LE(l.held(), 2u);  // the last one, and at most one not yet seen to end
  l.stop();
  EXPECT_EQ(l.held(), 0u);
}

// The largest message that goes by TCP: an AppendEntries of kMaxMergedEntries
// entries, each one order (48 bytes), every number at its widest. It must fit the
// frame limit eight times over; a message over the limit is never framed.
TEST(RaftTcp, TheLargestAppendIsWellUnderTheFrameLimit) {
  constexpr uint64_t kTop = std::numeric_limits<uint64_t>::max();
  RaftMessage m;
  m.set_type(std::numeric_limits<uint32_t>::max());
  m.set_from(std::numeric_limits<uint32_t>::max());
  m.set_to(std::numeric_limits<uint32_t>::max());
  m.set_term(kTop);
  m.set_last_log_index(kTop);
  m.set_last_log_term(kTop);
  m.set_ok(true);
  m.set_prev_log_index(kTop);
  m.set_prev_log_term(kTop);
  m.set_leader_commit(kTop);
  m.set_match_index(kTop);
  m.set_hint_index(kTop);
  m.set_sent_steady_ns(kTop);
  for (size_t i = 0; i < raft::kMaxMergedEntries; ++i) {
    auto* e = m.add_entries();
    e->set_term(kTop);
    e->set_index(kTop);
    e->set_payload(std::string(48, '\xff'));
  }
  const size_t framed = m.ByteSizeLong() + 4;
  EXPECT_LT(framed, rt::kMaxFrame / 8) << framed;
  std::string out = "x";
  EXPECT_TRUE(rt::append_frame(m, &out));
  EXPECT_EQ(out.size(), 1 + framed);

  RaftMessage big;
  big.set_snapshot(std::string(rt::kMaxFrame, 's'));
  out = "x";
  EXPECT_FALSE(rt::append_frame(big, &out));
  EXPECT_EQ(out, "x");
}

TEST(RaftTcp, AFrameOfExactlyTheLimitIsAwaitedNotRefused) {
  RaftMessage scratch;
  auto on = [](const RaftMessage&) { FAIL(); };
  const uint32_t n = rt::kMaxFrame;
  const unsigned char at[5] = {static_cast<unsigned char>(n), static_cast<unsigned char>(n >> 8),
                               static_cast<unsigned char>(n >> 16),
                               static_cast<unsigned char>(n >> 24), 0x08};
  EXPECT_EQ(rt::parse_frames(reinterpret_cast<const char*>(at), sizeof at, on, &scratch), 0);
}

// A host name is looked up on a helper thread, waited for at most the connect's
// bound; the answer that arrives later is used by the next connect.
TEST(RaftTcp, ASlowLookupIsBoundedByTheConnectTimeout) {
  const int port = free_port();
  const std::string addr = "127.0.0.1:" + std::to_string(port);
  Got got;
  rt::Listener l;
  ASSERT_TRUE(l.start(addr, got.on()));
  std::atomic<int> lookups{0};
  rt::Sender s("replica-2.example:" + std::to_string(port), {},
               [&, port](const std::string& host, const std::string&, rt::Resolver::Addr* a) {
                 ++lookups;
                 EXPECT_EQ(host, "replica-2.example");
                 std::this_thread::sleep_for(Ms(1500));
                 auto* v4 = reinterpret_cast<sockaddr_in*>(&a->sa);
                 v4->sin_family = AF_INET;
                 v4->sin_addr.s_addr = htonl(INADDR_LOOPBACK);
                 v4->sin_port = htons(static_cast<uint16_t>(port));
                 a->len = sizeof(sockaddr_in);
                 return true;
               });
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  const auto t0 = std::chrono::steady_clock::now();
  EXPECT_FALSE(s.send(batch, 150));
  const auto took = std::chrono::steady_clock::now() - t0;
  EXPECT_GE(took, Ms(100));
  EXPECT_LT(took, Ms(600));
  EXPECT_FALSE(s.send(batch, 150));  // the same lookup, still running: not a second one
  EXPECT_EQ(lookups.load(), 1);
  std::this_thread::sleep_for(Ms(1500));
  // A new lookup starts and is slow again, but the first one's answer is there.
  ASSERT_TRUE(s.send(batch, 150));
  ASSERT_TRUE(got.wait_for(1));
  EXPECT_EQ(s.connects(), 1u);
  l.stop();
}

void loopback_at(int port, rt::Resolver::Addr* a) {
  auto* v4 = reinterpret_cast<sockaddr_in*>(&a->sa);
  v4->sin_family = AF_INET;
  v4->sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  v4->sin_port = htons(static_cast<uint16_t>(port));
  a->len = sizeof(sockaddr_in);
}

// A name that moves (a pod restarted with a new address): every connect looks it
// up again, so the next connect after the move goes to the new address.
TEST(RaftTcp, ANameThatMovesIsFollowedAtTheNextConnect) {
  const int pa = free_port(), pb = free_port();
  Got ga, gb;
  rt::Listener la, lb;
  ASSERT_TRUE(la.start("127.0.0.1:" + std::to_string(pa), ga.on()));
  ASSERT_TRUE(lb.start("127.0.0.1:" + std::to_string(pb), gb.on()));
  std::atomic<int> lookups{0};
  rt::Sender s("replica-2.example:1", {},
               [&](const std::string&, const std::string&, rt::Resolver::Addr* a) {
                 loopback_at(++lookups == 1 ? pa : pb, a);
                 return true;
               });
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(ga.wait_for(1));
  s.close();  // the connection ends (as after a failed send)
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(gb.wait_for(1));
  EXPECT_EQ(lookups.load(), 2);
  EXPECT_EQ(s.connects(), 2u);
  EXPECT_EQ(ga.now().size(), 1u);
  la.stop();
  lb.stop();
}

// The same move behind a slow lookup costs one failed connect: the connect that
// cannot wait for the new answer falls back to the old address (gone: refused),
// and the one after it has the new answer.
TEST(RaftTcp, ANameThatMovesBehindASlowLookupCostsOneFailedConnect) {
  const int pa = free_port(), pb = free_port();
  Got ga, gb;
  rt::Listener la, lb;
  ASSERT_TRUE(la.start("127.0.0.1:" + std::to_string(pa), ga.on()));
  ASSERT_TRUE(lb.start("127.0.0.1:" + std::to_string(pb), gb.on()));
  std::atomic<int> lookups{0};
  rt::Sender s("replica-2.example:1", {},
               [&](const std::string&, const std::string&, rt::Resolver::Addr* a) {
                 if (++lookups > 1) std::this_thread::sleep_for(Ms(400));
                 loopback_at(lookups == 1 ? pa : pb, a);
                 return true;
               });
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(ga.wait_for(1));
  la.stop();  // the old address is gone
  s.close();
  EXPECT_FALSE(s.send(batch, 150));  // lookup still running: the old address, refused
  std::this_thread::sleep_for(Ms(600));
  ASSERT_TRUE(s.send(batch, 150));  // the new answer arrived meanwhile
  ASSERT_TRUE(gb.wait_for(1));
  EXPECT_EQ(s.connects(), 2u);
  lb.stop();
}

TEST(RaftTcp, AHostNameIsLookedUp) {
  const int port = free_port();
  Got got;
  rt::Listener l;
  // Both ends resolve "localhost" (::1 first on macOS, 127.0.0.1 on most Linux).
  ASSERT_TRUE(l.start("localhost:" + std::to_string(port), got.on()));
  rt::Sender s("localhost:" + std::to_string(port));
  std::string batch;
  rt::append_frame(msg(7, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(got.wait_for(1));
  l.stop();
}

// Linux with passwordless sudo only (CI's gRPC job, which sets
// EXCHANGE_REQUIRE_IPTABLES=1 so a skip there fails): iptables drops every packet
// to and from the listener's port, so the peer goes silent without closing. With
// short keepalive and user-timeout settings both ends drop the connection: the
// sender's next sends fail, and the reader ends.
TEST(RaftTcp, ASilentPeerIsDroppedOnBothEnds) {
  const bool required = std::getenv("EXCHANGE_REQUIRE_IPTABLES") != nullptr;
#ifndef __linux__
  ASSERT_FALSE(required) << "EXCHANGE_REQUIRE_IPTABLES set off Linux";
  GTEST_SKIP() << "Linux only (iptables)";
#else
  if (std::system("sudo -n iptables -L -n >/dev/null 2>&1") != 0) {
    ASSERT_FALSE(required) << "EXCHANGE_REQUIRE_IPTABLES set, but no passwordless sudo iptables";
    GTEST_SKIP() << "needs passwordless sudo iptables";
  }
  const int port = free_port();
  const std::string p = std::to_string(port);
  const rt::Options o{1000, 1, 1, 2};
  Got got;
  rt::Listener l;
  ASSERT_TRUE(l.start("127.0.0.1:" + p, got.on(), o));
  rt::Sender s("127.0.0.1:" + p, o);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(got.wait_for(1));
  EXPECT_EQ(l.live(), 1u);
  const std::string add = "sudo -n iptables -I INPUT -i lo -p tcp --dport " + p +
                          " -j DROP && sudo -n iptables -I INPUT -i lo -p tcp --sport " + p +
                          " -j DROP";
  const std::string del = "sudo -n iptables -D INPUT -i lo -p tcp --dport " + p +
                          " -j DROP; sudo -n iptables -D INPUT -i lo -p tcp --sport " + p +
                          " -j DROP";
  ASSERT_EQ(std::system(add.c_str()), 0);
  struct Undo {
    std::string cmd;
    ~Undo() {
      const int rc = std::system(cmd.c_str());  // warn_unused_result: (void) is not enough
      static_cast<void>(rc);
    }
  } undo{del};
  const auto t0 = std::chrono::steady_clock::now();
  bool failed = false;
  while (!failed && std::chrono::steady_clock::now() - t0 < std::chrono::seconds(15)) {
    failed = !s.send(batch, 1000);
    if (!failed) std::this_thread::sleep_for(Ms(100));
  }
  EXPECT_TRUE(failed) << "every send for 15 s went into the buffer";
  EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds(8));
  while (l.live() != 0 && std::chrono::steady_clock::now() - t0 < std::chrono::seconds(15))
    std::this_thread::sleep_for(Ms(50));
  EXPECT_EQ(l.live(), 0u) << "the reader still waits on a silent peer";
  EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds(10));
  l.stop();
#endif
}

TEST(RaftTcp, NoConnectAfterStop) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  rt::Listener l;
  ASSERT_TRUE(l.start(addr, [](const RaftMessage&) {}));
  rt::Sender s(addr);
  s.stop();
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  EXPECT_FALSE(s.send(batch, 1000));
  EXPECT_EQ(s.connects(), 0u);
  l.stop();
}

TEST(RaftTcp, ListenerStopsWithAPeerConnected) {
  const std::string addr = "127.0.0.1:" + std::to_string(free_port());
  Got got;
  rt::Listener l;
  ASSERT_TRUE(l.start(addr, got.on()));
  rt::Sender s(addr);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  ASSERT_TRUE(got.wait_for(1));  // a reader exists, and is back inside recv
  std::this_thread::sleep_for(Ms(50));
  std::atomic<bool> done{false};
  std::thread t([&] {
    l.stop();
    done = true;
  });
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(1);
  while (!done && std::chrono::steady_clock::now() < end) std::this_thread::sleep_for(Ms(5));
  EXPECT_TRUE(done.load()) << "stop() waited on a reader of an open connection";
  s.close();  // lets a reader that was not shut down see EOF, so the join ends
  t.join();
}

}  // namespace
