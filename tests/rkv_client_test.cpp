// rkv client retry rules against in-process fake servers: session seq kept
// across retries, NotLeader hints followed, backoff 10 ms doubling to 200 ms,
// the caller's deadline, Error/WrongShard/Frozen not retried, Hello.
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cstring>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>

#include "rkv/client.h"

namespace {

using namespace std::chrono_literals;
using rkv::Bytes;
using rkv::Message;

// What the fake server does with one incoming frame.
struct Action {
  std::deque<Message> replies;  // sent in order
  bool close = false;           // then drop the connection
};

class FakeServer {
 public:
  using Handler = std::function<Action(const Message&)>;

  explicit FakeServer(Handler h) : handler_(std::move(h)) {
    lfd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    ::setsockopt(lfd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = 0;
    EXPECT_EQ(::bind(lfd_, reinterpret_cast<sockaddr*>(&a), sizeof a), 0);
    EXPECT_EQ(::listen(lfd_, 16), 0);
    socklen_t len = sizeof a;
    ::getsockname(lfd_, reinterpret_cast<sockaddr*>(&a), &len);
    addr_ = "127.0.0.1:" + std::to_string(ntohs(a.sin_port));
    thread_ = std::thread([this] { run(); });
  }
  ~FakeServer() {
    stop_ = true;
    thread_.join();
    ::close(lfd_);
  }
  const std::string& addr() const { return addr_; }
  std::deque<Message> received() {
    std::lock_guard<std::mutex> g(mu_);
    return received_;
  }
  std::deque<rkv::Request> requests() {
    std::deque<rkv::Request> out;
    for (const auto& m : received()) {
      if (const auto* r = std::get_if<rkv::Request>(&m)) out.push_back(*r);
    }
    return out;
  }
  int connections() const { return connections_; }

 private:
  bool readable(int fd) {
    while (!stop_) {
      pollfd p{fd, POLLIN, 0};
      if (::poll(&p, 1, 20) > 0) return true;
    }
    return false;
  }
  bool read_exact(int fd, std::uint8_t* out, std::size_t n) {
    std::size_t off = 0;
    while (off < n) {
      if (!readable(fd)) return false;
      const ssize_t r = ::recv(fd, out + off, n - off, 0);
      if (r <= 0) return false;
      off += static_cast<std::size_t>(r);
    }
    return true;
  }
  void serve(int fd) {
    while (!stop_) {
      std::uint8_t hdr[4];
      if (!read_exact(fd, hdr, 4)) return;
      auto len = rkv::frame_body_len(rkv::ByteSpan(hdr, 4));
      if (!len) return;
      Bytes body(*len.value);
      if (!read_exact(fd, body.data(), body.size())) return;
      auto m = rkv::decode_body(body);
      if (!m) return;
      {
        std::lock_guard<std::mutex> g(mu_);
        received_.push_back(*m.value);
      }
      Action a = handler_(*m.value);
      for (const auto& reply : a.replies) {
        auto f = rkv::encode(reply);
        if (!f || ::send(fd, f.value->data(), f.value->size(), 0) < 0) return;
      }
      if (a.close) return;
    }
  }
  void run() {
    while (!stop_) {
      pollfd p{lfd_, POLLIN, 0};
      if (::poll(&p, 1, 20) <= 0) continue;
      const int fd = ::accept(lfd_, nullptr, nullptr);
      if (fd < 0) continue;
      ++connections_;
      serve(fd);
      ::close(fd);
    }
  }

  Handler handler_;
  int lfd_ = -1;
  std::string addr_;
  std::thread thread_;
  std::atomic<bool> stop_{false};
  std::atomic<int> connections_{0};
  std::mutex mu_;
  std::deque<Message> received_;
};

std::uint64_t req_id(const Message& m) {
  return std::get<rkv::Request>(m).id;
}
Action reply(const Message& m, rkv::ResponseBody b) {
  return Action{{rkv::Response{req_id(m), std::move(b)}}, false};
}

std::string dead_addr() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  ::bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof a);
  socklen_t len = sizeof a;
  ::getsockname(fd, reinterpret_cast<sockaddr*>(&a), &len);
  ::close(fd);  // nothing listens there now
  return "127.0.0.1:" + std::to_string(ntohs(a.sin_port));
}

rkv::ClientOptions opts(std::deque<std::string> addrs,
                        std::deque<std::chrono::milliseconds>* backoffs = nullptr) {
  rkv::ClientOptions o;
  o.addrs = std::move(addrs);
  if (backoffs) o.on_backoff = [backoffs](std::chrono::milliseconds d) { backoffs->push_back(d); };
  return o;
}

auto in(std::chrono::milliseconds d) {
  return rkv::Clock::now() + d;
}
const Bytes kKey{'k'}, kVal{'v'};

// The kit's `retry` case in miniature: the reply to a put is lost (the
// connection drops), the retry must carry the same session and seq, and the
// next write the next seq.
TEST(RkvClient, RetryKeepsTheSessionSeq) {
  std::atomic<int> puts{0};
  FakeServer s([&](const Message& m) {
    if (std::holds_alternative<rkv::Put>(std::get<rkv::Request>(m).kind) && puts++ == 0) {
      return Action{{}, true};  // applied, reply lost
    }
    return reply(m, rkv::Ok{});
  });
  rkv::Client c(opts({s.addr()}));
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  const auto rs = s.requests();
  ASSERT_EQ(rs.size(), 3u);
  ASSERT_TRUE(rs[0].session && rs[1].session && rs[2].session);
  EXPECT_EQ(rs[0].session->id, c.session_id());
  EXPECT_EQ(rs[0].session, rs[1].session) << "a retry keeps its seq";
  EXPECT_NE(rs[0].id, rs[1].id) << "each attempt has its own request id";
  EXPECT_EQ(rs[0].session->seq, 1u);
  EXPECT_EQ(rs[2].session->seq, 2u);
  EXPECT_EQ(rs[2].session->id, rs[0].session->id);
  EXPECT_EQ(s.connections(), 2);
}

TEST(RkvClient, TimeoutRetriesWithTheSameSeq) {
  std::atomic<int> n{0};
  FakeServer s(
      [&](const Message& m) { return n++ < 2 ? reply(m, rkv::Timeout{}) : reply(m, rkv::Ok{}); });
  std::deque<std::chrono::milliseconds> backoffs;
  rkv::Client c(opts({s.addr()}, &backoffs));
  ASSERT_TRUE(c.del(kKey, in(2s)).ok());
  const auto rs = s.requests();
  ASSERT_EQ(rs.size(), 3u);
  for (const auto& r : rs) {
    ASSERT_TRUE(std::holds_alternative<rkv::Delete>(r.kind));
    EXPECT_EQ(r.session, (rkv::Session{c.session_id(), 1}));
  }
  EXPECT_EQ(backoffs, (std::deque<std::chrono::milliseconds>{10ms, 20ms}));
}

TEST(RkvClient, ReadsCarryNoSession) {
  FakeServer s([&](const Message& m) {
    const auto& q = std::get<rkv::Request>(m);
    if (std::holds_alternative<rkv::Get>(q.kind)) return reply(m, rkv::Value{Bytes{'x'}});
    return reply(m, rkv::Kvs{{{Bytes{'a'}, Bytes{'1'}}}});
  });
  rkv::Client c(opts({s.addr()}));
  auto g = c.get(kKey, in(2s));
  ASSERT_TRUE(g.ok());
  EXPECT_EQ(g.value(), Bytes{'x'});
  auto sc = c.scan(Bytes{'a'}, std::nullopt, 10, in(2s));
  ASSERT_TRUE(sc.ok());
  EXPECT_EQ(sc.value().kvs.size(), 1u);
  const auto rs = s.requests();
  ASSERT_EQ(rs.size(), 2u);
  EXPECT_FALSE(rs[0].session);
  EXPECT_FALSE(rs[1].session);
  EXPECT_EQ(std::get<rkv::Scan>(rs[1].kind).end, Bytes{}) << "no end: unbounded";
  EXPECT_EQ(c.last_seq(), 0u);
}

TEST(RkvClient, NoSessionSwitchDropsTheTrailer) {
  FakeServer s([&](const Message& m) { return reply(m, rkv::Ok{}); });
  auto o = opts({s.addr()});
  o.session_trailer = false;
  rkv::Client c(std::move(o));
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  EXPECT_FALSE(s.requests().at(0).session);
}

TEST(RkvClient, FollowsTheHintAtOnce) {
  FakeServer leader([&](const Message& m) { return reply(m, rkv::Ok{}); });
  FakeServer follower([&](const Message& m) { return reply(m, rkv::NotLeader{leader.addr()}); });
  std::deque<std::chrono::milliseconds> backoffs;
  rkv::Client c(opts({follower.addr()}, &backoffs));
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  EXPECT_EQ(c.current_addr(), leader.addr()) << "a hint not in the list is added";
  EXPECT_TRUE(backoffs.empty()) << "a hint is followed without a backoff";
  ASSERT_EQ(leader.requests().size(), 1u);
  EXPECT_EQ(leader.requests()[0].session, follower.requests()[0].session);
  // The client stays on the leader.
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  EXPECT_EQ(follower.requests().size(), 1u);
}

TEST(RkvClient, EmptyHintMovesToTheNextReplicaAfterABackoff) {
  FakeServer a([&](const Message& m) { return reply(m, rkv::NotLeader{""}); });
  FakeServer b([&](const Message& m) { return reply(m, rkv::Ok{}); });
  std::deque<std::chrono::milliseconds> backoffs;
  rkv::Client c(opts({a.addr(), b.addr()}, &backoffs));
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  EXPECT_EQ(backoffs, (std::deque<std::chrono::milliseconds>{10ms}));
  EXPECT_EQ(a.requests().size(), 1u);
  EXPECT_EQ(b.requests().size(), 1u);
}

TEST(RkvClient, ConnectionErrorMovesToTheNextReplica) {
  FakeServer b([&](const Message& m) { return reply(m, rkv::Ok{}); });
  std::deque<std::chrono::milliseconds> backoffs;
  rkv::Client c(opts({dead_addr(), b.addr()}, &backoffs));
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  EXPECT_EQ(backoffs, (std::deque<std::chrono::milliseconds>{10ms}));
}

TEST(RkvClient, BackoffDoublesFrom10msTo200ms) {
  FakeServer s([&](const Message& m) { return reply(m, rkv::Timeout{}); });
  std::deque<std::chrono::milliseconds> backoffs;
  rkv::Client c(opts({s.addr()}, &backoffs));
  const auto t0 = rkv::Clock::now();
  auto r = c.put(kKey, kVal, t0 + 1500ms);
  const auto took = rkv::Clock::now() - t0;
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::Unavailable);
  ASSERT_GE(backoffs.size(), 8u);
  const std::deque<std::chrono::milliseconds> head(backoffs.begin(), backoffs.begin() + 7);
  EXPECT_EQ(head,
            (std::deque<std::chrono::milliseconds>{10ms, 20ms, 40ms, 80ms, 160ms, 200ms, 200ms}));
  for (auto d : backoffs) EXPECT_LE(d, 200ms);
  EXPECT_GE(took, 1500ms);
  EXPECT_LT(took, 1700ms);
  for (const auto& q : s.requests()) EXPECT_EQ(q.session->seq, 1u);
}

TEST(RkvClient, DeadlineWithNothingListening) {
  std::deque<std::chrono::milliseconds> backoffs;
  rkv::Client c(opts({dead_addr()}, &backoffs));
  const auto t0 = rkv::Clock::now();
  auto r = c.get(kKey, t0 + 400ms);
  const auto took = rkv::Clock::now() - t0;
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::Unavailable);
  EXPECT_GE(took, 400ms);
  EXPECT_LT(took, 550ms);
}

// A server that reads and never answers: the attempt's socket wait is clipped
// to the caller's deadline, not to the (longer) per-attempt timeout.
TEST(RkvClient, DeadlineClipsASilentServer) {
  FakeServer s([&](const Message&) { return Action{}; });
  auto o = opts({s.addr()});
  o.rpc_timeout = 5000ms;
  rkv::Client c(std::move(o));
  const auto t0 = rkv::Clock::now();
  auto r = c.put(kKey, kVal, t0 + 300ms);
  const auto took = rkv::Clock::now() - t0;
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::Unavailable);
  EXPECT_GE(took, 300ms);
  EXPECT_LT(took, 450ms);
}

// rpc_timeout bounds one attempt: a replica that accepts and never answers
// costs 100 ms, and the call goes on to the next replica well before the
// caller's 2 s deadline.
TEST(RkvClient, RpcTimeoutBoundsOneAttempt) {
  FakeServer silent([&](const Message&) { return Action{}; });
  FakeServer ok([&](const Message& m) { return reply(m, rkv::Ok{}); });
  auto o = opts({silent.addr(), ok.addr()});
  o.rpc_timeout = 100ms;
  rkv::Client c(std::move(o));
  const auto t0 = rkv::Clock::now();
  ASSERT_TRUE(c.put(kKey, kVal, t0 + 2s).ok());
  const auto took = rkv::Clock::now() - t0;
  EXPECT_GE(took, 100ms);
  EXPECT_LT(took, 1s) << "the attempt waited for the deadline, not rpc_timeout";
  EXPECT_EQ(silent.requests().size(), 1u);
  EXPECT_EQ(ok.requests().size(), 1u);
}

// A Timeout reply moves the retry to the next replica, as the pinned doc
// (storage-engine 410babf) says. storage-engine PR 64 changes the doc to
// "ask the same replica again"; this test changes with the re-pin to it.
TEST(RkvClient, TimeoutReplyMovesToTheNextReplica) {
  FakeServer first([&](const Message& m) { return reply(m, rkv::Timeout{}); });
  FakeServer second([&](const Message& m) { return reply(m, rkv::Ok{}); });
  rkv::Client c(opts({first.addr(), second.addr()}));
  ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
  EXPECT_EQ(first.requests().size(), 1u) << "the retry went back to the replica that timed out";
  ASSERT_EQ(second.requests().size(), 1u);
  EXPECT_EQ(second.requests()[0].session, first.requests()[0].session) << "same seq";
}

// A backoff longer than the time left is cut to the time left.
TEST(RkvClient, BackoffIsClippedToTheDeadline) {
  std::deque<std::chrono::milliseconds> backoffs;
  auto o = opts({dead_addr()}, &backoffs);
  o.backoff_initial = 200ms;
  o.backoff_max = 200ms;
  rkv::Client c(std::move(o));
  const auto t0 = rkv::Clock::now();
  auto r = c.get(kKey, t0 + 50ms);
  const auto took = rkv::Clock::now() - t0;
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::Unavailable);
  ASSERT_FALSE(backoffs.empty());
  for (const auto d : backoffs) EXPECT_LE(d, 50ms);
  EXPECT_LT(took, 120ms) << "slept a 200 ms backoff past a 50 ms deadline";
}

// A frame that is not a response (a Hello, or a request) where a response is
// due: the connection is dropped at once and the call moves on, instead of
// waiting out the attempt for a response that will not come.
TEST(RkvClient, ANonResponseFrameDropsTheConnection) {
  const rkv::Message wrong[] = {rkv::Message{rkv::Hello{0}},
                                rkv::Message{rkv::Request{1, rkv::Get{kKey}, std::nullopt}}};
  for (const auto& w : wrong) {
    FakeServer odd([&](const Message&) { return Action{{w}, false}; });
    FakeServer ok([&](const Message& m) { return reply(m, rkv::Ok{}); });
    auto o = opts({odd.addr(), ok.addr()});
    o.rpc_timeout = 1500ms;
    rkv::Client c(std::move(o));
    const auto t0 = rkv::Clock::now();
    ASSERT_TRUE(c.put(kKey, kVal, t0 + 3s).ok());
    EXPECT_LT(rkv::Clock::now() - t0, 500ms) << "waited out the attempt after frame " << w.index();
    EXPECT_EQ(odd.requests().size(), 1u);
    EXPECT_EQ(ok.requests().size(), 1u);
  }
}

TEST(RkvClient, ErrorIsNotRetried) {
  FakeServer s([&](const Message& m) { return reply(m, rkv::Error{"key contains 00 00"}); });
  rkv::Client c(opts({s.addr()}));
  const auto t0 = rkv::Clock::now();
  auto r = c.put(Bytes{'a', 0, 0, 'b'}, kVal, t0 + 5s);
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::Rejected);
  EXPECT_EQ(r.error().message, "key contains 00 00");
  EXPECT_EQ(s.requests().size(), 1u);
  EXPECT_LT(rkv::Clock::now() - t0, 500ms);
}

TEST(RkvClient, WrongShardAndFrozenAreSurfacedNotRetried) {
  const rkv::WrongShard ws{3, Bytes{'m'}, Bytes{}, {"127.0.0.1:1", "127.0.0.1:2"}};
  std::atomic<int> n{0};
  FakeServer s(
      [&](const Message& m) { return n++ == 0 ? reply(m, ws) : reply(m, rkv::Frozen{7}); });
  rkv::Client c(opts({s.addr()}));
  auto a = c.get(kKey, in(2s));
  ASSERT_FALSE(a.ok());
  EXPECT_EQ(a.error().kind, rkv::ErrorKind::WrongShard);
  ASSERT_TRUE(std::holds_alternative<rkv::WrongShard>(a.error().detail));
  EXPECT_EQ(std::get<rkv::WrongShard>(a.error().detail), ws);
  auto b = c.put(kKey, kVal, in(2s));
  ASSERT_FALSE(b.ok());
  EXPECT_EQ(b.error().kind, rkv::ErrorKind::Frozen);
  EXPECT_EQ(std::get<rkv::Frozen>(b.error().detail).into, 7u);
  EXPECT_EQ(s.requests().size(), 2u);
}

// A frame over the limit would fail every attempt: it is refused at once, before
// a connection is opened, and the error names the size.
TEST(RkvClient, OversizedRequestFailsAtOnceAndSendsNothing) {
  FakeServer s([&](const Message& m) { return reply(m, rkv::Ok{}); });
  auto o = opts({s.addr()});
  o.max_frame = 64;
  o.session_id = 1;  // so the frame length is known: tag 1, id 10 (counted at its widest),
                     // kind 1, key 2, value 101, session 1 + 1 = 117
  rkv::Client c(std::move(o));
  const auto t0 = rkv::Clock::now();
  auto r = c.put(kKey, Bytes(100, 'v'), t0 + 2s);
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::TooLarge);
  EXPECT_NE(r.error().message.find("frame of 117 bytes"), std::string::npos) << r.error().message;
  EXPECT_NE(r.error().message.find("limit of 64 bytes"), std::string::npos) << r.error().message;
  EXPECT_LT(rkv::Clock::now() - t0, 100ms);
  std::this_thread::sleep_for(50ms);  // anything sent would have reached the fake by now
  EXPECT_EQ(s.connections(), 0);
  EXPECT_TRUE(s.received().empty());
  EXPECT_EQ(c.last_seq(), 0u) << "a write never sent takes no seq";
  // A request that fits still goes through on the same client, as seq 1.
  EXPECT_TRUE(c.put(kKey, Bytes(10, 'v'), t0 + 2s).ok());
  ASSERT_EQ(s.requests().size(), 1u);
  ASSERT_TRUE(s.requests()[0].session.has_value());
  EXPECT_EQ(s.requests()[0].session->seq, 1u);
  EXPECT_EQ(c.last_seq(), 1u);
  // And every kind is checked, not only puts.
  auto g = c.get(Bytes(100, 'k'), rkv::Clock::now() + 2s);
  ASSERT_FALSE(g.ok());
  EXPECT_EQ(g.error().kind, rkv::ErrorKind::TooLarge);
}

TEST(RkvClient, SkipsAStaleResponse) {
  FakeServer s([&](const Message& m) {
    Action a;
    a.replies.push_back(rkv::Response{req_id(m) + 1000, rkv::Value{Bytes{'o', 'l', 'd'}}});
    a.replies.push_back(rkv::Response{req_id(m), rkv::Value{Bytes{'n', 'e', 'w'}}});
    return a;
  });
  rkv::Client c(opts({s.addr()}));
  auto r = c.get(kKey, in(2s));
  ASSERT_TRUE(r.ok());
  EXPECT_EQ(r.value(), (Bytes{'n', 'e', 'w'}));
}

TEST(RkvClient, HintPingPongBacksOff) {
  std::string a_addr, b_addr;
  std::mutex mu;
  FakeServer a([&](const Message& m) {
    std::lock_guard<std::mutex> g(mu);
    return reply(m, rkv::NotLeader{b_addr});
  });
  FakeServer b([&](const Message& m) { return reply(m, rkv::NotLeader{a.addr()}); });
  {
    std::lock_guard<std::mutex> g(mu);
    b_addr = b.addr();
  }
  std::deque<std::chrono::milliseconds> backoffs;
  rkv::Client c(opts({a.addr(), b.addr()}, &backoffs));
  auto r = c.get(kKey, in(500ms));
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::Unavailable);
  EXPECT_GE(backoffs.size(), 3u);
  EXPECT_LT(a.requests().size() + b.requests().size(), 60u) << "not a hot loop";
}

// A node that names a new address in every hint (here the same server spelled
// with ever more leading zeros: 127.0.0.01, 127.0.0.001, ...) must not hold the
// client in a connect loop: it backs off after as many hints as it has
// configured addresses, and remembers at most kMaxHinted hinted ones.
TEST(RkvClient, EndlessNewHintsBackOffAndAreNotAllKept) {
  std::atomic<int> zeros{0};
  std::string port;
  FakeServer s([&](const Message& m) {
    const int z = ++zeros;
    return reply(m, rkv::NotLeader{"127.0.0." + std::string(static_cast<std::size_t>(z), '0') +
                                   "1:" + port});
  });
  port = s.addr().substr(s.addr().rfind(':') + 1);
  std::deque<std::chrono::milliseconds> backoffs;
  auto o = opts({s.addr()}, &backoffs);
  o.backoff_max = o.backoff_initial;  // a steady 10 ms, so the run counts many rounds
  rkv::Client c(std::move(o));
  auto r = c.get(kKey, in(400ms));
  ASSERT_FALSE(r.ok());
  EXPECT_EQ(r.error().kind, rkv::ErrorKind::Unavailable);
  const std::size_t n = s.requests().size();
  ASSERT_GE(n, 2 * rkv::Client::kMaxHinted) << "the hinted addresses must reach the server";
  // One configured address: a backoff after every second hint at most.
  EXPECT_LE(n, 2 * (backoffs.size() + 1)) << n << " requests, " << backoffs.size() << " backoffs";
  EXPECT_LE(c.known_addrs().size(), 1 + rkv::Client::kMaxHinted);
  EXPECT_EQ(c.known_addrs().front(), s.addr()) << "the configured address is never forgotten";
}

TEST(RkvClient, HelloChecksTheClusterId) {
  auto server = [](std::uint64_t id) {
    return [id](const Message& m) {
      if (std::holds_alternative<rkv::Hello>(m)) return Action{{rkv::Hello{id}}, false};
      return reply(m, rkv::Ok{});
    };
  };
  FakeServer other(server(99));
  FakeServer ours(server(42));
  {
    auto o = opts({other.addr()});
    o.cluster = 42;
    rkv::Client c(std::move(o));
    auto r = c.put(kKey, kVal, in(300ms));
    ASSERT_FALSE(r.ok());
    EXPECT_EQ(r.error().kind, rkv::ErrorKind::WrongCluster);
    EXPECT_TRUE(other.requests().empty()) << "nothing is sent to another cluster";
  }
  {
    auto o = opts({other.addr(), ours.addr()});
    o.cluster = 42;
    rkv::Client c(std::move(o));
    ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
    ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
    const auto got = ours.received();
    ASSERT_EQ(got.size(), 3u) << "one Hello per connection, then the requests";
    EXPECT_EQ(std::get<rkv::Hello>(got[0]).cluster, 42u);
  }
  {
    rkv::Client c(opts({ours.addr()}));  // cluster 0: no Hello
    ASSERT_TRUE(c.put(kKey, kVal, in(2s)).ok());
    EXPECT_TRUE(std::holds_alternative<rkv::Request>(ours.received().back()));
  }
}

}  // namespace
