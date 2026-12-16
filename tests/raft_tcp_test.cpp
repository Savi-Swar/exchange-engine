// server/raft_tcp.h: frames, one connection end to end, and a send that does not
// return until it is aborted.
#include "server/raft_tcp.h"

#include <gtest/gtest.h>
#include <netinet/in.h>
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
  const int silent = listen_silent(&port, 4096);  // takes the connection, reads nothing
  rt::Sender s("127.0.0.1:" + std::to_string(port));
  const std::string big(64 << 20, 'x');
  std::atomic<int> result{-1};
  std::thread t([&] { result = s.send(big, 1000) ? 1 : 0; });
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  EXPECT_EQ(result.load(), -1);  // still inside send
  const auto t0 = std::chrono::steady_clock::now();
  s.abort();
  t.join();
  EXPECT_EQ(result.load(), 0);
  EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds(1));
  ::close(silent);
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
  rt::Listener l;
  ASSERT_TRUE(l.start(addr, [](const RaftMessage&) {}));
  rt::Sender s(addr);
  std::string batch;
  rt::append_frame(msg(1, 1), &batch);
  ASSERT_TRUE(s.send(batch, 1000));
  const auto t0 = std::chrono::steady_clock::now();
  l.stop();  // the reader is inside recv on an open connection
  EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds(1));
}

}  // namespace
