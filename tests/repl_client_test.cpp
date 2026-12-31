// src/h2h/repl_client.h: the replication head-to-head's requests, its open loop and its
// closed loop, against transports made up here (no sockets, no gRPC).
#include "h2h/repl_client.h"

#include <gtest/gtest.h>

#include <map>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

#include "exchange/engine.h"

using namespace h2h::repl;
using namespace std::chrono_literals;

namespace {

constexpr uint64_t kSeed = 1;
constexpr uint32_t kConns = 100;

TEST(ReplClientFlow, PutRequestIsEtcdsWireFormat) {
  // etcdserverpb.PutRequest{key = 1 (bytes), value = 2 (bytes)}: tag = field << 3 | 2.
  const std::string r = put_request(7, kSeed);
  ASSERT_EQ(r.size(), 52u);
  EXPECT_EQ(static_cast<unsigned char>(r[0]), (1u << 3) | 2u);
  EXPECT_EQ(static_cast<unsigned char>(r[1]), 16u);
  EXPECT_EQ(r.substr(2, 16), "k000000000000007");
  EXPECT_EQ(static_cast<unsigned char>(r[18]), (2u << 3) | 2u);
  EXPECT_EQ(static_cast<unsigned char>(r[19]), 32u);
  EXPECT_EQ(r.substr(20), put_value(7, kSeed));
  EXPECT_EQ(put_value(7, kSeed).size(), 32u);
  // key + value are the 48 bytes this repo replicates per order.
  EXPECT_EQ(kKeyBytes + kValueBytes, sizeof(exchange::Message));
}

TEST(ReplClientFlow, KeysCountUpAndNeverRepeat) {
  std::string prev;
  for (uint64_t i = 0; i < 200'000; ++i) {
    const std::string k = put_key(i);
    ASSERT_EQ(k.size(), kKeyBytes);
    if (i) {
      ASSERT_LT(prev, k) << i;
    }
    prev = k;
  }
  EXPECT_NE(put_value(1, kSeed), put_value(2, kSeed));
  EXPECT_NE(put_value(1, kSeed), put_value(1, kSeed + 1));
}

TEST(ReplClientFlow, OrdersAreNewLimitsWithIdsRisingPerConnection) {
  std::map<uint32_t, uint64_t> last;  // account -> last id
  std::set<uint64_t> ids;
  uint64_t per_symbol_side[kSymbols][2] = {};
  for (uint64_t i = 0; i < 400'000; ++i) {
    const exchange::Message m = order_at(i, kConns, kSeed);
    ASSERT_EQ(m.kind, exchange::MsgKind::New);
    ASSERT_EQ(m.tif, exchange::TimeInForce::GTC);
    ASSERT_LT(m.symbol, kSymbols);
    ASSERT_GE(m.price, kMid - 8);
    ASSERT_LE(m.price, kMid + 8);
    ASSERT_GE(m.qty, 1);
    ASSERT_LE(m.qty, 100);
    const uint32_t c = static_cast<uint32_t>(i % kConns);
    // One connection, two accounts: the odd one only buys, the even one only sells.
    ASSERT_EQ(m.account, 1 + 2 * c + (m.side == exchange::Side::Sell ? 1u : 0u));
    ASSERT_EQ(m.order_id >> 48, m.account);
    ASSERT_TRUE(ids.insert(m.order_id).second) << "id repeats at " << i;
    // Ids of one prefix rise in the order its connection sends them.
    ASSERT_GT(m.order_id, last[m.account]);
    last[m.account] = m.order_id;
    ++per_symbol_side[m.symbol][m.side == exchange::Side::Sell];
  }
  for (uint32_t s = 0; s < kSymbols; ++s)
    for (int side = 0; side < 2; ++side) {
      // 400,000 / 16 = 25,000 expected per symbol and side.
      EXPECT_GT(per_symbol_side[s][side], 24'000u);
      EXPECT_LT(per_symbol_side[s][side], 26'000u);
    }
  // Another seed is another flow; the same seed is the same flow.
  uint64_t differ = 0;
  for (uint64_t i = 0; i < 100; ++i) {
    const exchange::Message a = order_at(i, kConns, 1), b = order_at(i, kConns, 2),
                            a2 = order_at(i, kConns, 1);
    differ += a.price != b.price || a.qty != b.qty || a.symbol != b.symbol;
    ASSERT_EQ(std::memcmp(&a, &a2, sizeof a), 0);
  }
  EXPECT_GT(differ, 90u);
}

TEST(ReplClientFlow, OrderIdsCountFromOnePerConnection) {
  // The SDK's convention, (account << 48) | n with n = 1, 2, ...: connection c sends requests
  // c, c + conns, c + 2 conns, ..., and the k-th of them (from 0) carries n = k + 1. Never 0.
  const uint64_t low48 = (1ull << 48) - 1;
  for (uint64_t i = 0; i < 1'000; ++i) {
    const exchange::Message m = order_at(i, kConns, kSeed);
    ASSERT_EQ(m.order_id & low48, i / kConns + 1) << i;
  }
  EXPECT_EQ(order_at(0, kConns, kSeed).order_id & low48, 1u);
  EXPECT_EQ(order_at(kConns - 1, kConns, kSeed).order_id & low48, 1u);
  EXPECT_EQ(order_at(kConns, kConns, kSeed).order_id & low48, 2u);
}

// What the flow does to the matching engine, frozen: the prediction quotes these shares.
struct FlowFacts {
  uint64_t orders = 0, rejected = 0, self_trade_cancels = 0, takers = 0, trades = 0, resting = 0;
};
FlowFacts run_flow(uint64_t n, uint32_t conns) {
  exchange::FastEngine eng(kSymbols);
  exchange::EventSink out;
  FlowFacts f;
  f.orders = n;
  for (uint64_t i = 0; i < n; ++i) {
    out.events.clear();
    const exchange::Message m = order_at(i, conns, kSeed);
    eng.apply(m, out);
    bool took = false;
    for (const exchange::Event& e : out.events) {
      f.rejected += e.type == exchange::EventType::Rejected;
      f.self_trade_cancels += e.type == exchange::EventType::Cancelled;
      if (e.type == exchange::EventType::Trade) {
        ++f.trades;
        took = true;
      }
    }
    f.takers += took;
  }
  for (uint32_t s = 0; s < kSymbols; ++s) f.resting += eng.book(s).open_orders();
  return f;
}

TEST(ReplClientFlow, NothingIsRejectedAndTheMatchingPathIsExercised) {
  const FlowFacts f = run_flow(1'000'000, kConns);
  EXPECT_EQ(f.rejected, 0u);
  EXPECT_EQ(f.self_trade_cancels, 0u);  // no cancel of any kind: New orders only
  // Frozen (the prediction quotes them): of the first 1,000,000 orders at 100 connections and
  // seed 1, 43.9% trade on arrival, and 19.6% are resting at the end.
  EXPECT_EQ(f.takers, 439'204u);
  EXPECT_EQ(f.trades, 795'469u);
  EXPECT_EQ(f.resting, 196'219u);
}

TEST(ReplClientPlan, DueTimesAndCounts) {
  Plan p;
  p.rate = 2000;
  p.warm_n = 6000;
  p.window_n = 30'000;
  p.drain_ns = 5'000'000'000;
  EXPECT_EQ(p.total(), 36'000u);
  EXPECT_EQ(p.due_ns(0), 0);
  EXPECT_EQ(p.due_ns(1), 500'000);
  EXPECT_EQ(p.due_ns(2000), 1'000'000'000);
  EXPECT_EQ(p.close_ns(), p.due_ns(35'999) + 5'000'000'000);
  EXPECT_EQ(p.due_by(-1), 0u);
  EXPECT_EQ(p.due_by(0), 1u);        // request 0 is due at the start
  EXPECT_EQ(p.due_by(499'999), 1u);  // request 1 not yet
  EXPECT_EQ(p.due_by(500'000), 2u);
  EXPECT_EQ(p.due_by(100'000'000'000), 36'000u);
  // Rates that do not divide a second: request i is due exactly from its own due time on.
  for (uint64_t rate : {3000u, 2828u, 7u, 128'000u, 90'510u}) {
    p.rate = rate;
    p.warm_n = 0;
    p.window_n = 100'000;
    for (uint64_t i = 1; i < 20'000; ++i) {
      ASSERT_EQ(p.due_by(p.due_ns(i)), i + 1) << rate << " " << i;
      ASSERT_LE(p.due_by(p.due_ns(i) - 1), i) << rate << " " << i;
    }
  }
}

// A transport that answers from its own thread: every request handed over is answered OK
// `delay` after it was sent, except while `stalled` (then they wait for the stall to end).
class FakeServer {
 public:
  explicit FakeServer(OpenLoop& run) : run_(run), th_([this] { loop(); }) {}
  ~FakeServer() { stop(); }
  bool send(uint64_t i) {
    std::lock_guard<std::mutex> g(mu_);
    if (refuse_) return false;
    q_.push_back(i);
    sent_.push_back(i);
    return true;
  }
  void stall(bool on) {
    std::lock_guard<std::mutex> g(mu_);
    stalled_ = on;
  }
  void fail(bool on) {
    std::lock_guard<std::mutex> g(mu_);
    fail_ = on;
  }
  void refuse(bool on) {
    std::lock_guard<std::mutex> g(mu_);
    refuse_ = on;
  }
  void stop() {
    {
      std::lock_guard<std::mutex> g(mu_);
      stop_ = true;
    }
    if (th_.joinable()) th_.join();
  }
  std::vector<uint64_t> sent() {
    std::lock_guard<std::mutex> g(mu_);
    return sent_;
  }

 private:
  void loop() {
    for (;;) {
      std::vector<uint64_t> take;
      bool fail = false;
      {
        std::lock_guard<std::mutex> g(mu_);
        if (stop_) return;
        if (!stalled_) take.swap(q_);
        fail = fail_;
      }
      for (uint64_t i : take) run_.done(i, !fail, Clock::now());
      std::this_thread::sleep_for(200us);
    }
  }
  OpenLoop& run_;
  std::mutex mu_;
  std::vector<uint64_t> q_, sent_;
  bool stalled_ = false, fail_ = false, refuse_ = false, stop_ = false;
  std::thread th_;
};

Plan small_plan(uint64_t rate, uint64_t warm_ms, uint64_t window_ms, uint64_t drain_ms) {
  Plan p;
  p.rate = rate;
  p.warm_n = rate * warm_ms / 1000;
  p.window_n = rate * window_ms / 1000;
  p.cap = rate;
  p.drain_ns = static_cast<int64_t>(drain_ms) * 1'000'000;
  return p;
}

uint64_t at_or_above(const Hist& h, uint64_t ns) {
  uint64_t n = 0;
  for (const auto& [b, c] : h.nonzero())
    if (exchange::LatencyHistogram::lower_bound(b) >= ns) n += c;
  return n;
}

TEST(ReplClientOpenLoop, EveryRequestIsSentOnceAndCounted) {
  for (uint64_t pacers : {1u, 2u, 4u}) {
    OpenLoop run(small_plan(2000, 100, 400, 2000), Clock::now() + 20ms);
    FakeServer srv(run);
    std::vector<std::thread> th;
    for (uint64_t t = 0; t < pacers; ++t)
      th.emplace_back([&, t] { run.pace([&](uint64_t i) { return srv.send(i); }, t, pacers); });
    for (auto& x : th) x.join();
    while (run.inflight() != 0 && Clock::now() < run.close_time()) std::this_thread::sleep_for(1ms);
    srv.stop();
    std::vector<uint64_t> sent = srv.sent();
    std::sort(sent.begin(), sent.end());
    ASSERT_EQ(sent.size(), 1000u) << pacers;
    for (uint64_t i = 0; i < sent.size(); ++i) ASSERT_EQ(sent[i], i);
    const Counts c = run.counts();
    EXPECT_EQ(c.offered, 800u);
    EXPECT_EQ(c.acked, 800u);  // the 200 warm-up requests are answered and counted apart
    EXPECT_EQ(c.warm_acked, 200u);
    EXPECT_EQ(c.errors + c.shed + c.unanswered + c.warm_errors + c.warm_shed, 0u);
    EXPECT_EQ(run.response().count(), 800u);
    EXPECT_EQ(run.send_lag().count(), 800u);
  }
}

TEST(ReplClientOpenLoop, AStalledServerIsChargedForEveryRequestThatFellDue) {
  // 1,000/s for 1 s; the server answers nothing from about 0.2 s to about 0.7 s. An open
  // loop keeps sending: a request due at the stall's start waits the whole stall, one due
  // 0.1 s before its end waits 0.1 s. So every request due from the stall's start to 100 ms
  // before its end takes 100 ms or more: about 400. A client that waited for each answer
  // before sending the next would have recorded one slow request.
  OpenLoop run(small_plan(1000, 0, 1000, 3000), Clock::now() + 20ms);
  FakeServer srv(run);
  int64_t began = 0, ended = 0;  // the stall as it happened (a late thread moves its edges)
  std::thread stall([&] {
    std::this_thread::sleep_until(run.start() + 200ms);
    srv.stall(true);
    began = (Clock::now() - run.start()).count();
    std::this_thread::sleep_until(run.start() + 700ms);
    ended = (Clock::now() - run.start()).count();
    srv.stall(false);
  });
  run.pace([&](uint64_t i) { return srv.send(i); });
  stall.join();
  while (run.inflight() != 0 && Clock::now() < run.close_time()) std::this_thread::sleep_for(1ms);
  srv.stop();
  const Counts c = run.counts();
  EXPECT_EQ(c.acked, 1000u);
  ASSERT_GE(ended - began, 450'000'000);
  // Requests due in [began, ended - w] cannot be answered before `ended`, however late any
  // thread runs: at least w late. One request per ms; 2 off for the edges.
  auto due_in = [&](int64_t w) {
    const int64_t last = std::min<int64_t>(ended - w, 999'000'000);
    return static_cast<uint64_t>((last - began) / 1'000'000 - 2);
  };
  EXPECT_GE(at_or_above(run.response(), 100'000'000),
            due_in(107'000'000));  // 107: one bucket of slack
  EXPECT_GE(due_in(107'000'000), 340u);
  EXPECT_GE(at_or_above(run.response(), 400'000'000), due_in(430'000'000));
  EXPECT_GE(due_in(430'000'000), 15u);
}

TEST(ReplClientOpenLoop, ResponseTimeRunsFromTheDueTimeNotTheSend) {
  // The pacer itself starts 300 ms late: every request was due before it was sent, and the
  // lateness is the client's, recorded as send lag and inside the response time.
  OpenLoop run(small_plan(1000, 0, 100, 3000), Clock::now() - 300ms);
  FakeServer srv(run);
  run.pace([&](uint64_t i) { return srv.send(i); });
  while (run.inflight() != 0 && Clock::now() < run.close_time()) std::this_thread::sleep_for(1ms);
  srv.stop();
  EXPECT_EQ(run.counts().acked, 100u);
  EXPECT_EQ(at_or_above(run.response(), 190'000'000), 100u);  // due 0..99 ms, sent at 300 ms
  EXPECT_EQ(at_or_above(run.send_lag(), 190'000'000), 100u);
}

TEST(ReplClientOpenLoop, ResponseTimeIsExactAtTheTwentyMillisecondScale) {
  // The tight bound is 20 ms and a bucket there is about 1 ms wide, so a response time that
  // is off by a few ms must show. Answers at instants this test names: `late` after each
  // request's own due time, whatever the clock did. Every measured response is then in the
  // one bucket that holds `late`.
  using LH = exchange::LatencyHistogram;
  struct Case {
    int64_t late_ns;
    uint64_t lower, upper;  // the edges of the bucket that holds it
  };
  for (const Case& c :
       {Case{25'000'000, 24'117'248, 25'165'824}, Case{20'000'000, 19'922'944, 20'971'520},
        Case{19'000'000, 18'874'368, 19'922'944}}) {
    // A start far in the past: every request is due at once, the pacer never sleeps.
    OpenLoop run(small_plan(1000, 100, 400, 2000), Clock::now() - 10s);
    run.pace([&](uint64_t i) {
      run.done(i, true, run.start() + std::chrono::nanoseconds(run.plan().due_ns(i) + c.late_ns));
      return true;
    });
    const Counts n = run.counts();
    EXPECT_EQ(n.acked, 400u);
    EXPECT_EQ(n.warm_acked, 100u);
    const auto got = run.response().nonzero();
    ASSERT_EQ(got.size(), 1u) << c.late_ns;
    EXPECT_EQ(got[0].first, LH::bucket(static_cast<uint64_t>(c.late_ns)));
    EXPECT_EQ(got[0].second, 400u);
    EXPECT_EQ(LH::lower_bound(got[0].first), c.lower) << c.late_ns;
    EXPECT_EQ(LH::lower_bound(got[0].first + 1), c.upper) << c.late_ns;
  }
}

TEST(ReplClientOpenLoop, APacerTwentyFiveMillisecondsLateIsChargedThemAtAnInstantServer) {
  // 20 requests all due in the first 19 us, a pacer that starts 25 ms after the start, and a
  // server that answers inside the send. The clock only runs forward, so every response time
  // and every send lag is at least 25 ms less 19 us: none is in a bucket below the one that
  // holds 24.981 ms (lower edge 24,117,248 ns). A later pacer only moves them up.
  using LH = exchange::LatencyHistogram;
  Plan p;
  p.rate = 1'000'000;
  p.window_n = 20;
  p.cap = 20;
  p.drain_ns = 3'000'000'000;
  OpenLoop run(p, Clock::now() - 25ms);
  run.pace([&](uint64_t i) {
    run.done(i, true, Clock::now());
    return true;
  });
  EXPECT_EQ(run.counts().acked, 20u);
  const uint64_t edge = LH::lower_bound(LH::bucket(25'000'000 - 19'000));
  EXPECT_EQ(edge, 24'117'248u);
  EXPECT_EQ(at_or_above(run.response(), edge), 20u);
  EXPECT_EQ(at_or_above(run.send_lag(), edge), 20u);
}

TEST(ReplClientOpenLoop, RequestsDueAtTheCapAreShedAndCountAsNotAcknowledged) {
  Plan p = small_plan(1000, 0, 500, 200);
  p.cap = 100;
  OpenLoop run(p, Clock::now() + 20ms);
  FakeServer srv(run);
  srv.stall(true);  // never answers
  run.pace([&](uint64_t i) { return srv.send(i); });
  std::this_thread::sleep_until(run.close_time() + 20ms);
  srv.stall(false);  // the answers arrive after the close: too late to count
  std::this_thread::sleep_for(50ms);
  srv.stop();
  const Counts c = run.counts();
  EXPECT_EQ(srv.sent().size(), 100u);
  EXPECT_EQ(c.offered, 500u);
  EXPECT_EQ(c.shed, 400u);
  EXPECT_EQ(c.unanswered, 100u);
  EXPECT_EQ(c.acked, 0u);
  EXPECT_EQ(c.errors, 0u);
  EXPECT_EQ(run.response().count(), 0u);
}

TEST(ReplClientOpenLoop, FailedAnswersAndFailedSendsAreErrors) {
  {
    OpenLoop run(small_plan(1000, 100, 200, 1000), Clock::now() + 20ms);
    FakeServer srv(run);
    srv.fail(true);
    run.pace([&](uint64_t i) { return srv.send(i); });
    while (run.inflight() != 0 && Clock::now() < run.close_time()) std::this_thread::sleep_for(1ms);
    srv.stop();
    const Counts c = run.counts();
    EXPECT_EQ(c.errors, 200u);
    EXPECT_EQ(c.warm_errors, 100u);
    EXPECT_EQ(c.acked, 0u);
    EXPECT_EQ(c.unanswered, 0u);
  }
  {
    OpenLoop run(small_plan(1000, 0, 200, 1000), Clock::now() + 20ms);
    FakeServer srv(run);
    srv.refuse(true);
    run.pace([&](uint64_t i) { return srv.send(i); });
    srv.stop();
    const Counts c = run.counts();
    EXPECT_EQ(c.errors, 200u);
    EXPECT_EQ(run.inflight(), 0u);
  }
}

TEST(ReplClientClosedLoop, KeepsToItsLimitAndCountsEveryAnswer) {
  for (uint64_t limit : {1u, 8u}) {
    Closed closed(500, limit);
    std::mutex mu;
    std::vector<uint64_t> q;
    uint64_t out = 0, most = 0;
    bool stop = false;
    std::vector<uint64_t> order;
    std::thread server([&] {
      for (;;) {
        std::vector<uint64_t> take;
        {
          std::lock_guard<std::mutex> g(mu);
          if (stop) return;
          take.swap(q);
        }
        for (uint64_t i : take) {
          {
            std::lock_guard<std::mutex> g(mu);
            --out;
          }
          closed.done(i, i % 100 != 99);
        }
        std::this_thread::sleep_for(50us);
      }
    });
    const bool ok = closed.run(
        [&](uint64_t i) {
          std::lock_guard<std::mutex> g(mu);
          q.push_back(i);
          order.push_back(i);
          most = std::max(most, ++out);
          return true;
        },
        10);
    {
      std::lock_guard<std::mutex> g(mu);
      stop = true;
    }
    server.join();
    EXPECT_TRUE(ok);
    EXPECT_LE(most, limit);
    if (limit > 1) {
      EXPECT_GT(most, 1u);
    }
    EXPECT_EQ(closed.acked(), 495u);
    EXPECT_EQ(closed.errors(), 5u);
    ASSERT_EQ(order.size(), 500u);
    for (uint64_t i = 0; i < 500; ++i) ASSERT_EQ(order[i], i);
  }
}

TEST(ReplClientClosedLoop, GivesUpWhenNoAnswerComes) {
  Closed closed(10, 1);
  uint64_t sent = 0;
  EXPECT_FALSE(closed.run(
      [&](uint64_t) {
        ++sent;
        return true;
      },
      1));
  EXPECT_EQ(sent, 1u);
  EXPECT_EQ(closed.acked(), 0u);
  // A send that fails is an error at once, and the loop goes on.
  Closed refused(10, 1);
  EXPECT_TRUE(refused.run([](uint64_t) { return false; }, 1));
  EXPECT_EQ(refused.errors(), 10u);
}

}  // namespace
