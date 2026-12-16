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
#include <mutex>
#include <string>
#include <thread>
#include <vector>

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
    const unsigned char huge[4] = {0x01, 0x00, 0x00, 0x04};  // 64 MiB + 1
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
