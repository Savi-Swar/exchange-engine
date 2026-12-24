// EBO1 codec (src/server/binary_entry.h): layouts, round trips, and the frames
// a server must refuse. No sockets. Also the async server's in-order release
// (BinaryServer::finish, src/server/binary_server.h) over a pipe, and the order
// trace's Batch records from a synchronous server on loopback.
#include "server/binary_entry.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <memory>
#include <string>
#include <vector>

#include "server/binary_server.h"
#include "server/order_trace.h"

using namespace exchange;
namespace be = exchange::binentry;

namespace {

Message sample() {
  Message m{};
  m.kind = MsgKind::Replace;
  m.side = Side::Sell;
  m.tif = TimeInForce::IOC;
  m.symbol = 7;
  m.order_id = 0x0102030405060708ULL;
  m.orig_order_id = 99;
  m.account = 4242;
  m.price = -12345;
  m.qty = 1000000;
  return m;
}

const unsigned char* bytes(const std::string& s) {
  return reinterpret_cast<const unsigned char*>(s.data());
}

}  // namespace

TEST(BinaryEntry, RequestRoundTripsAndHasTheDocumentedLayout) {
  std::string f;
  be::append_request(f, sample(), 0xAABBCCDDEEFF0011ULL);
  ASSERT_EQ(f.size(), 64u);
  EXPECT_EQ(be::load<uint32_t>(bytes(f)), 60u);  // bytes after the length field
  EXPECT_EQ(be::load<uint16_t>(bytes(f) + 4), be::kTypeRequest);
  EXPECT_EQ(be::load<uint64_t>(bytes(f) + 8), 0xAABBCCDDEEFF0011ULL);
  EXPECT_EQ(static_cast<uint8_t>(f[16]), 2);                                // kind = Replace
  EXPECT_EQ(be::load<uint64_t>(bytes(f) + 16 + 8), 0x0102030405060708ULL);  // order_id
  EXPECT_EQ(be::load<int64_t>(bytes(f) + 16 + 32), -12345);                 // price

  be::Request r{};
  size_t used = 0;
  ASSERT_EQ(be::parse_request(bytes(f), f.size(), r, used), be::Parse::Ok);
  EXPECT_EQ(used, 64u);
  EXPECT_EQ(r.client_tag, 0xAABBCCDDEEFF0011ULL);
  const Message m = sample();
  EXPECT_EQ(r.msg.kind, m.kind);
  EXPECT_EQ(r.msg.side, m.side);
  EXPECT_EQ(r.msg.tif, m.tif);
  EXPECT_EQ(r.msg.symbol, m.symbol);
  EXPECT_EQ(r.msg.order_id, m.order_id);
  EXPECT_EQ(r.msg.orig_order_id, m.orig_order_id);
  EXPECT_EQ(r.msg.account, m.account);
  EXPECT_EQ(r.msg.price, m.price);
  EXPECT_EQ(r.msg.qty, m.qty);
}

TEST(BinaryEntry, EveryPrefixOfARequestNeedsMore) {
  std::string f;
  be::append_request(f, sample(), 1);
  be::Request r{};
  size_t used = 0;
  for (size_t n = 0; n < f.size(); ++n)
    EXPECT_EQ(be::parse_request(bytes(f), n, r, used), be::Parse::NeedMore) << n;
}

TEST(BinaryEntry, MalformedRequestsAreRefused) {
  std::string good;
  be::append_request(good, sample(), 1);
  be::Request r{};
  size_t used = 0;
  // A byte vector, not a copied std::string: GCC 13's -Wstringop-overflow reads a
  // write into a string copy as a write past the 32-byte string object.
  auto refused = [&](size_t at, unsigned char v) {
    std::vector<unsigned char> f(good.begin(), good.end());
    f.at(at) = v;
    return be::parse_request(f.data(), f.size(), r, used) == be::Parse::Bad;
  };
  EXPECT_TRUE(refused(0, 61));  // length
  EXPECT_TRUE(refused(4, 2));   // type: a response
  EXPECT_TRUE(refused(6, 1));   // flags
  EXPECT_TRUE(refused(16, 4));  // kind past Status
  EXPECT_TRUE(refused(17, 2));  // side
  EXPECT_TRUE(refused(18, 2));  // tif
  EXPECT_TRUE(refused(19, 1));  // message flags
  // A bad length is refused before the rest of the frame arrives.
  const unsigned char big[4] = {0xff, 0, 0, 0};
  EXPECT_EQ(be::parse_request(big, 4, r, used), be::Parse::Bad);
}

TEST(BinaryEntry, ResponsesCarryEveryEventInOrder) {
  Event ev[3]{};
  for (int i = 0; i < 3; ++i) {
    ev[i].type = static_cast<EventType>(i);
    ev[i].aux = static_cast<uint8_t>(10 + i);
    ev[i].symbol = 5;
    ev[i].seq = 100u + static_cast<SeqNo>(i);
    ev[i].id1 = 7;
    ev[i].id2 = 8;
    ev[i].price = -3;
    ev[i].qty = 1LL << 40;
  }
  std::string f;
  be::append_response(f, 77, ev, 3);
  be::append_response(f, 78, nullptr, 0);
  ASSERT_EQ(f.size(), 16u + 3 * 48 + 16u);
  be::ResponseView v{};
  size_t used = 0;
  ASSERT_EQ(be::parse_response(bytes(f), f.size(), v, used), be::Parse::Ok);
  EXPECT_EQ(v.client_tag, 77u);
  ASSERT_EQ(v.events, 3u);
  for (size_t i = 0; i < 3; ++i) {
    const Event e = be::load_event(v.first + i * be::kBody);
    EXPECT_EQ(e.type, ev[i].type);
    EXPECT_EQ(e.aux, ev[i].aux);
    EXPECT_EQ(e.symbol, ev[i].symbol);
    EXPECT_EQ(e.seq, ev[i].seq);
    EXPECT_EQ(e.id1, ev[i].id1);
    EXPECT_EQ(e.id2, ev[i].id2);
    EXPECT_EQ(e.price, ev[i].price);
    EXPECT_EQ(e.qty, ev[i].qty);
  }
  ASSERT_EQ(be::parse_response(bytes(f) + used, f.size() - used, v, used), be::Parse::Ok);
  EXPECT_EQ(v.client_tag, 78u);
  EXPECT_EQ(v.events, 0u);
  for (size_t n = 0; n < 16 + 3 * 48; ++n)
    EXPECT_EQ(be::parse_response(bytes(f), n, v, used), be::Parse::NeedMore) << n;
}

TEST(BinaryEntry, StatusFramesCarryCodeAndLeaderAndNoEvents) {
  std::string f;
  be::append_status(f, 9, be::kStatusNotLeader, 2);
  be::append_status(f, 10, be::kStatusTimeout, -1);
  be::append_response(f, 11, nullptr, 0);
  ASSERT_EQ(f.size(), 2 * (16u + 8u) + 16u);
  be::ResponseView v{};
  size_t used = 0, off = 0;
  ASSERT_EQ(be::parse_response(bytes(f), f.size(), v, used), be::Parse::Ok);
  EXPECT_EQ(v.client_tag, 9u);
  EXPECT_EQ(v.status, be::kStatusNotLeader);
  EXPECT_EQ(v.leader, 2);
  EXPECT_EQ(v.events, 0u);
  off += used;
  ASSERT_EQ(be::parse_response(bytes(f) + off, f.size() - off, v, used), be::Parse::Ok);
  EXPECT_EQ(v.client_tag, 10u);
  EXPECT_EQ(v.status, be::kStatusTimeout);
  EXPECT_EQ(v.leader, -1);
  off += used;
  // A response after a status resets both fields.
  ASSERT_EQ(be::parse_response(bytes(f) + off, f.size() - off, v, used), be::Parse::Ok);
  EXPECT_EQ(v.client_tag, 11u);
  EXPECT_EQ(v.status, 0u);
  EXPECT_EQ(v.leader, -1);
  for (size_t n = 0; n < 24; ++n)
    EXPECT_EQ(be::parse_response(bytes(f), n, v, used), be::Parse::NeedMore) << n;
  // A status of the wrong length, or with an unknown code, is Bad.
  std::vector<unsigned char> g(f.begin(), f.begin() + 24);
  g.at(0) = 21;
  EXPECT_EQ(be::parse_response(g.data(), g.size(), v, used), be::Parse::Bad);
  g.at(0) = 20;
  g.at(16) = 7;
  EXPECT_EQ(be::parse_response(g.data(), g.size(), v, used), be::Parse::Bad);
  g.at(16) = 1;
  ASSERT_EQ(be::parse_response(g.data(), g.size(), v, used), be::Parse::Ok);
  g.at(4) = 4;  // an unknown frame type
  EXPECT_EQ(be::parse_response(g.data(), g.size(), v, used), be::Parse::Bad);
}

// Replicated shards finish requests out of order (a redirect on the worker thread,
// a commit on the Raft loop); the connection must still see them in request order,
// and one wake per batch of releases.
TEST(BinaryServer, FinishReleasesInRequestOrderAndWakesOnce) {
  using BS = exchange::net::BinaryServer;
  int p[2];
  ASSERT_EQ(::pipe(p), 0);
  auto o = std::make_shared<BS::Ordered>();
  o->wake_w = p[1];
  o->issued = 4;
  BS::finish(o, 2, "c");
  BS::finish(o, 1, "b");
  EXPECT_FALSE(o->has_ready.load());  // 0 is still out: nothing released, no wake
  EXPECT_EQ(o->released.load(), 0u);
  BS::finish(o, 0, "a");
  EXPECT_TRUE(o->has_ready.load());
  EXPECT_EQ(o->ready, "abc");
  EXPECT_EQ(o->released.load(), 3u);
  EXPECT_TRUE(o->early.empty());
  BS::finish(o, 3, "d");  // released while the worker has not taken "abc": no second wake
  EXPECT_EQ(o->ready, "abcd");
  char buf[8];
  EXPECT_EQ(::read(p[0], buf, sizeof buf), 1);
  {
    std::lock_guard<std::mutex> g(o->mu);
    o->closed = true;  // the connection went away: later answers are dropped
  }
  BS::finish(o, 4, "e");
  EXPECT_EQ(o->ready, "abcd");
  EXPECT_EQ(o->released.load(), 4u);
  ::close(p[0]);
  ::close(p[1]);
}

TEST(BinaryEntry, MalformedResponsesAreRefused) {
  Event ev{};
  std::string f;
  be::append_response(f, 5, &ev, 1);
  be::ResponseView v{};
  size_t used = 0;
  ASSERT_EQ(be::parse_response(bytes(f), f.size(), v, used), be::Parse::Ok);
  // A body that is not whole events: the length after the header is not a multiple of 48.
  std::vector<unsigned char> g(f.begin(), f.end());
  g.push_back(0);
  g.at(0) = static_cast<unsigned char>(g.at(0) + 1);
  EXPECT_EQ(be::parse_response(g.data(), g.size(), v, used), be::Parse::Bad);
  // A request frame where a response belongs.
  std::vector<unsigned char> h(f.begin(), f.end());
  h.at(4) = 1;
  EXPECT_EQ(be::parse_response(h.data(), h.size(), v, used), be::Parse::Bad);
}

namespace {

// A synchronous BinaryServer answering every request with no events, on a free port
// below the ephemeral range; one client connection. The order trace must be installed
// (or not) before start(), as the server does.
struct EchoServer {
  exchange::net::BinaryServer srv{[](const be::Request* reqs, size_t n, std::string& out) {
                                    for (size_t i = 0; i < n; ++i)
                                      be::append_response(out, reqs[i].client_tag, nullptr, 0);
                                  },
                                  1};
  int port = 0;
  int fd = -1;
  EchoServer() {
    std::string err;
    for (int p = 20000 + static_cast<int>(::getpid() % 5000); p < 30000; p += 7)
      if (srv.bind(p, &err)) {
        port = p;
        break;
      }
    if (port == 0) return;
    srv.start();
    fd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(static_cast<uint16_t>(port));
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&sa), sizeof sa) != 0) {
      ::close(fd);
      fd = -1;
    }
  }
  ~EchoServer() {
    if (fd >= 0) ::close(fd);
    srv.stop();
  }
  // Sends requests with tags first .. first + n - 1 (symbol 3) in one write and reads
  // their n answers; returns the tags answered, in order.
  std::vector<uint64_t> round_trip(uint64_t first, size_t n) {
    std::string f;
    Message m = sample();
    m.symbol = 3;
    for (size_t i = 0; i < n; ++i) be::append_request(f, m, first + i);
    if (::send(fd, f.data(), f.size(), 0) != static_cast<ssize_t>(f.size())) return {};
    std::vector<uint64_t> tags;
    std::string in;
    char buf[4096];
    while (tags.size() < n) {
      const ssize_t k = ::recv(fd, buf, sizeof buf, 0);
      if (k <= 0) break;
      in.append(buf, static_cast<size_t>(k));
      size_t off = 0, used = 0;
      be::ResponseView v{};
      while (be::parse_response(bytes(in) + off, in.size() - off, v, used) == be::Parse::Ok) {
        tags.push_back(v.client_tag);
        off += used;
      }
      in.erase(0, off);
    }
    return tags;
  }
};

}  // namespace

// Off (no trace installed, the default): the worker records nothing.
TEST(BinaryServerTrace, NoTraceInstalledRecordsNothing) {
  exchange::OrderTrace trace(1024);
  ASSERT_EQ(exchange::order_trace_slot(), nullptr);
  {
    EchoServer s;
    ASSERT_GE(s.fd, 0);
    EXPECT_EQ(s.round_trip(10, 4), (std::vector<uint64_t>{10, 11, 12, 13}));
  }
  EXPECT_EQ(trace.recorded(), 0u);
}

// On: one Batch record per connection per pass, naming the connection's symbol, the
// batch's first client tag and its size, with times in pass order; together the
// records cover every request exactly once.
TEST(BinaryServerTrace, BatchRecordsCoverEveryRequestOnce) {
  exchange::OrderTrace trace(1024);
  exchange::order_trace_slot() = &trace;
  {
    EchoServer s;
    ASSERT_GE(s.fd, 0);
    EXPECT_EQ(s.round_trip(100, 5).size(), 5u);
    EXPECT_EQ(s.round_trip(105, 3).size(), 3u);
  }  // the worker has stopped: the records are final
  exchange::order_trace_slot() = nullptr;
  // Read the records back through the file format the reducer reads.
  const std::string path = ::testing::TempDir() + "batch-trace.bin";
  ASSERT_TRUE(trace.write(path));
  std::FILE* f = std::fopen(path.c_str(), "rb");
  ASSERT_NE(f, nullptr);
  uint64_t head[4] = {};
  ASSERT_EQ(std::fread(head, sizeof head, 1, f), 1u);
  EXPECT_EQ(head[0], exchange::OrderTrace::kMagic);
  EXPECT_EQ(head[1], sizeof(exchange::TraceRec));
  std::vector<exchange::TraceRec> r(head[2]);
  if (!r.empty()) {
    ASSERT_EQ(std::fread(r.data(), sizeof(exchange::TraceRec), r.size(), f), r.size());
  }
  std::fclose(f);
  std::remove(path.c_str());
  ASSERT_GE(r.size(), 2u);  // two writes, each answered before the next: two passes at least
  uint64_t next = 100, covered = 0;
  for (const auto& x : r) {
    EXPECT_EQ(x.kind, exchange::TraceKind::Batch);
    EXPECT_EQ(x.sym, 3u);
    EXPECT_EQ(x.seq, next);  // batches follow on in tag order
    EXPECT_GE(x.idx, 1u);
    next += x.idx;
    covered += x.idx;
    EXPECT_GT(x.t[0], 0);
    EXPECT_LE(x.t[0], x.t[1]);  // poll returned, then recv returned
    EXPECT_LE(x.t[1], x.t[2]);  // then the batch was applied
    EXPECT_LE(x.t[2], x.t[3]);  // then the send returned
    EXPECT_EQ(x.t[4], 0);       // nothing left unsent on an idle loopback socket
  }
  EXPECT_EQ(covered, 8u);
}
