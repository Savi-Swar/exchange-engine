// The SPSC ring and the two handoffs of src/exchange/handoff.h. The ring tests
// and the threaded handoff tests also run under ThreadSanitizer in CI.
#include "exchange/handoff.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "exchange/engine.h"
#include "exchange/risk.h"

using namespace exchange;
using Eng = RiskEngine<FastEngine>;

namespace {

std::vector<Message> fixture_flow() {
  const std::string path = std::string(EXCHANGE_FIXTURES) + "/flow_20k.bin";
  std::ifstream f(path, std::ios::binary | std::ios::ate);
  const auto size = static_cast<size_t>(f.tellg());
  std::vector<Message> msgs(size / sizeof(Message));
  f.seekg(0);
  f.read(reinterpret_cast<char*>(msgs.data()), static_cast<std::streamsize>(size));
  return msgs;
}

size_t symbol_count(const std::vector<Message>& msgs) {
  size_t n = 1;
  for (const Message& m : msgs) n = std::max<size_t>(n, m.symbol + 1);
  return n;
}

std::vector<Event> direct(const std::vector<Message>& msgs, size_t symbols) {
  Eng eng(symbols, RiskLimits{});
  EventSink sink;
  for (const Message& m : msgs) eng.apply(m, sink);
  return sink.events;
}

uint64_t log_hash(const std::vector<Event>& events) {  // whole log, seq included
  uint64_t x = 1469598103934665603ULL;
  for (const Event& e : events) {
    unsigned char b[sizeof(Event)];
    std::memcpy(b, &e, sizeof b);
    for (unsigned char c : b) x = (x ^ c) * 1099511628211ULL;
  }
  return x;
}

// Producer `me` submits `mine` (indices into msgs) one at a time and collects
// the events, the way handoff_bench's window-1 producer does.
void ring_producer(RingHandoff<Eng>& rh, size_t me, const std::vector<Message>& msgs,
                   const std::vector<size_t>& mine, std::vector<Event>& out) {
  HandoffResponse r;
  Backoff b(rh.wait());
  for (size_t k = 0; k < mine.size(); ++k) {
    while (!rh.try_submit(me, HandoffRequest{k, msgs[mine[k]]})) b.pause();
    b.reset();
    for (bool last = false; !last;) {
      if (!rh.try_poll(me, r)) {
        b.pause();
        continue;
      }
      b.reset();
      EXPECT_EQ(r.tag, k);
      out.insert(out.end(), r.events, r.events + r.n);
      last = r.last != 0;
    }
  }
}

}  // namespace

TEST(SpscRing, EmptyFullAndCapacity) {
  SpscRing<int> q(4);
  EXPECT_EQ(q.capacity(), 4u);
  int v = -1;
  EXPECT_FALSE(q.try_pop(v));
  for (int i = 0; i < 4; ++i) {
    EXPECT_TRUE(q.try_push(i));
  }
  EXPECT_FALSE(q.try_push(99));  // full
  EXPECT_EQ(q.size_approx(), 4u);
  EXPECT_TRUE(q.try_pop(v));
  EXPECT_EQ(v, 0);
  EXPECT_TRUE(q.try_push(4));  // one slot freed
  EXPECT_FALSE(q.try_push(5));
  for (int want = 1; want <= 4; ++want) {
    EXPECT_TRUE(q.try_pop(v));
    EXPECT_EQ(v, want);
  }
  EXPECT_FALSE(q.try_pop(v));
  EXPECT_EQ(q.size_approx(), 0u);
}

TEST(SpscRing, WrapsAroundManyTimes) {
  SpscRing<uint64_t> q(8);
  uint64_t next_in = 0, next_out = 0, v = 0;
  // Uneven push/pop bursts walk the indices across the end of the slot array
  // hundreds of times.
  for (int round = 0; round < 1000; ++round) {
    const int pushes = 1 + round % 8, pops = 1 + (round * 5) % 8;
    for (int i = 0; i < pushes && q.try_push(next_in); ++i) ++next_in;
    for (int i = 0; i < pops && q.try_pop(v); ++i) {
      ASSERT_EQ(v, next_out);
      ++next_out;
    }
  }
  while (q.try_pop(v)) {
    ASSERT_EQ(v, next_out);
    ++next_out;
  }
  EXPECT_EQ(next_out, next_in);
  EXPECT_GT(next_in, 8u * 100);
}

TEST(SpscRing, RejectsCapacityNotPowerOfTwo) {
  EXPECT_THROW(SpscRing<int>(3), std::invalid_argument);
  EXPECT_THROW(SpscRing<int>(1), std::invalid_argument);
  EXPECT_THROW(SpscRing<int>(0), std::invalid_argument);
  EXPECT_NO_THROW(SpscRing<int>(2));
}

TEST(SpscRing, OneProducerOneConsumerThreadInOrder) {
  constexpr uint64_t kN = 200000;
  for (Wait w : {Wait::Spin, Wait::SpinYield}) {
    SpscRing<uint64_t> q(64);
    std::thread prod([&] {
      Backoff b(w);
      for (uint64_t i = 0; i < kN; ++i) {
        while (!q.try_push(i)) b.pause();
        b.reset();
      }
    });
    uint64_t want = 0, v = 0, bad = 0;
    Backoff b(w);
    while (want < kN) {
      if (!q.try_pop(v)) {
        b.pause();
        continue;
      }
      b.reset();
      bad += v != want;
      ++want;
    }
    prod.join();
    EXPECT_EQ(bad, 0u);
    EXPECT_FALSE(q.try_pop(v));
  }
}

// One producer: the mutex handoff and the ring handoff produce the same event
// log, sequence numbers included, as applying the flow directly.
TEST(Handoff, MutexAndRingMatchDirectReplayOneProducer) {
  const auto msgs = fixture_flow();
  ASSERT_EQ(msgs.size(), 20000u);
  const size_t symbols = symbol_count(msgs);
  const uint64_t want = log_hash(direct(msgs, symbols));

  std::vector<Event> via_mutex;
  {
    Eng eng(symbols, RiskLimits{});
    MutexHandoff<Eng> mh(eng);
    for (const Message& m : msgs)
      mh.submit<std::chrono::steady_clock>(m, via_mutex, std::chrono::steady_clock::now());
  }
  EXPECT_EQ(log_hash(via_mutex), want);

  for (Wait w : {Wait::Spin, Wait::SpinYield}) {
    Eng eng(symbols, RiskLimits{});
    RingHandoff<Eng> rh(eng, 1, 16, w);
    std::atomic<bool> stop{false};
    std::thread consumer([&] { rh.consume(stop); });
    std::vector<size_t> all(msgs.size());
    for (size_t i = 0; i < all.size(); ++i) all[i] = i;
    std::vector<Event> via_ring;
    ring_producer(rh, 0, msgs, all, via_ring);
    stop.store(true);
    consumer.join();
    EXPECT_EQ(via_ring.size(), via_mutex.size());
    EXPECT_EQ(log_hash(via_ring), want);
  }
}

// Several producers, symbols split between them: every symbol's events are the
// same as in a direct replay (the shard-wide seq interleaves differently).
TEST(Handoff, RingAndMutexManyProducersMatchPerSymbol) {
  const auto msgs = fixture_flow();
  const size_t symbols = symbol_count(msgs);
  ASSERT_GE(symbols, 2u);
  const auto want = per_symbol_hashes(direct(msgs, symbols), symbols);
  constexpr size_t kP = 2;
  std::vector<std::vector<size_t>> mine(kP);
  for (size_t i = 0; i < msgs.size(); ++i) mine[msgs[i].symbol % kP].push_back(i);

  {
    Eng eng(symbols, RiskLimits{});
    RingHandoff<Eng> rh(eng, kP, 8, Wait::SpinYield);
    std::atomic<bool> stop{false};
    std::thread consumer([&] { rh.consume(stop); });
    std::vector<std::vector<Event>> out(kP);
    std::vector<std::thread> ps;
    for (size_t p = 0; p < kP; ++p)
      ps.emplace_back([&, p] { ring_producer(rh, p, msgs, mine[p], out[p]); });
    for (auto& t : ps) t.join();
    stop.store(true);
    consumer.join();
    std::vector<Event> all;
    for (auto& o : out) all.insert(all.end(), o.begin(), o.end());
    EXPECT_EQ(per_symbol_hashes(all, symbols), want);
  }
  {
    Eng eng(symbols, RiskLimits{});
    MutexHandoff<Eng> mh(eng);
    std::vector<std::vector<Event>> out(kP);
    std::vector<std::thread> ps;
    for (size_t p = 0; p < kP; ++p)
      ps.emplace_back([&, p] {
        for (size_t i : mine[p])
          mh.submit<std::chrono::steady_clock>(msgs[i], out[p], std::chrono::steady_clock::now());
      });
    for (auto& t : ps) t.join();
    std::vector<Event> all;
    for (auto& o : out) all.insert(all.end(), o.begin(), o.end());
    EXPECT_EQ(per_symbol_hashes(all, symbols), want);
  }
}

// An order whose events do not fit one response record arrives in several, in
// order, the last one flagged; a response ring of capacity 2 forces the
// matching thread to wait for the producer to drain it.
TEST(Handoff, LongResponsesSpanRecordsThroughATinyRing) {
  Eng eng(1, RiskLimits{});
  RingHandoff<Eng> rh(eng, 1, 2, Wait::SpinYield);
  std::vector<Message> msgs;
  OrderId id = 1;
  for (int i = 0; i < 10; ++i)  // ten resting asks from another account
    msgs.push_back(
        Message{MsgKind::New, Side::Sell, TimeInForce::GTC, 0, 0, id++, 0, 2, 0, 100 + i, 1});
  msgs.push_back(Message{MsgKind::New, Side::Buy, TimeInForce::GTC, 0, 0, id++, 0, 1, 0, 200, 10});
  std::atomic<bool> stop{false};
  std::thread consumer([&] { rh.consume(stop); });
  std::vector<size_t> all(msgs.size());
  for (size_t i = 0; i < all.size(); ++i) all[i] = i;
  std::vector<Event> got;
  ring_producer(rh, 0, msgs, all, got);
  stop.store(true);
  consumer.join();
  const auto want = direct(msgs, 1);
  ASSERT_EQ(got.size(), want.size());
  EXPECT_EQ(log_hash(got), log_hash(want));
  EXPECT_GT(want.size(), 10u + HandoffResponse::kInlineEvents);  // the sweep needed several records
}
