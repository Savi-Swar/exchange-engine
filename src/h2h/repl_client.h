// The replication head-to-head's load client, the part with no sockets
// (bench/predictions/2026-12-30-repl-h2h-etcd.md): what request i is, when it is due, and how
// an answer is counted. src/h2h/repl_client_main.cpp adds the transports (gRPC's generic stub
// for etcd's KV.Put and this repo's Submit, and this repo's binary order entry).
//
// Open loop. Request i is due at start + i / rate whatever the server does, and its response
// time runs from that instant to its answer, so a server that stalls is charged for every
// request that fell due while it stalled (no coordinated omission). A request due while a
// second's worth of requests is already in flight is shed: never sent, counted as offered and
// not acknowledged. One histogram bucketing (exchange/histogram.h) for every arm.
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "exchange/histogram.h"
#include "exchange/types.h"

namespace h2h::repl {

using Clock = std::chrono::steady_clock;

inline uint64_t splitmix64(uint64_t x) {
  x += 0x9E3779B97F4A7C15ull;
  x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ull;
  x = (x ^ (x >> 27)) * 0x94D049BB133111EBull;
  return x ^ (x >> 31);
}

// ---------------------------------------------------------------- what request i is

inline constexpr uint32_t kSymbols = 8;
inline constexpr int64_t kMid = 10'000;
inline constexpr uint64_t kPriceSpan = 17;  // limit prices kMid - 8 .. kMid + 8, both sides
inline constexpr uint64_t kQtyMax = 100;    // qty 1 .. 100
inline constexpr size_t kKeyBytes = 16;
inline constexpr size_t kValueBytes = 32;
inline constexpr size_t kPutBytes = 2 + kKeyBytes + 2 + kValueBytes;

// This repo's write: a New GTC limit order, nothing else. Connection c = i mod conns is one
// client with two accounts, 1 + 2c buying and 2 + 2c selling, so no account is on both sides
// (self-trade prevention never fires), and ids (account << 48) | n rising per connection, the
// SDK's convention. Side, symbol, price and qty come from a hash of the seed and i. Prices
// overlap across the sides, so some orders trade and the rest rest.
inline exchange::Message order_at(uint64_t i, uint32_t conns, uint64_t seed) {
  const uint64_t h = splitmix64(splitmix64(seed) ^ i);
  const uint32_t c = static_cast<uint32_t>(i % conns);
  const uint64_t k = i / conns;
  const uint32_t side = static_cast<uint32_t>(h & 1);
  exchange::Message m{};
  m.kind = exchange::MsgKind::New;
  m.side = side ? exchange::Side::Sell : exchange::Side::Buy;
  m.tif = exchange::TimeInForce::GTC;
  m.symbol = static_cast<exchange::SymbolId>((h >> 1) % kSymbols);
  m.account = 1 + 2 * c + side;
  m.order_id = (static_cast<uint64_t>(m.account) << 48) | (k + 1);
  m.price =
      kMid - static_cast<int64_t>(kPriceSpan / 2) + static_cast<int64_t>((h >> 8) % kPriceSpan);
  m.qty = 1 + static_cast<int64_t>((h >> 16) % kQtyMax);
  return m;
}

// etcd's write: a 16-byte key that counts up ("k" and i in 15 digits) and a 32-byte value.
inline std::string put_key(uint64_t i) {
  char b[kKeyBytes + 1];
  std::snprintf(b, sizeof b, "k%015llu",
                static_cast<unsigned long long>(i % 1'000'000'000'000'000ull));
  return std::string(b, kKeyBytes);
}
inline std::string put_value(uint64_t i, uint64_t seed) {
  char b[kValueBytes + 1];
  const uint64_t h = splitmix64(splitmix64(seed) ^ i);
  std::snprintf(b, sizeof b, "%016llx%016llx", static_cast<unsigned long long>(h),
                static_cast<unsigned long long>(splitmix64(h)));
  return std::string(b, kValueBytes);
}
// etcdserverpb.PutRequest on the wire, written by hand so that no file of etcd's is in this
// repo: field 1 (key, bytes) is tag 0x0A, field 2 (value, bytes) tag 0x12, each followed by a
// one-byte length (both under 128). 52 bytes; key + value are 48, the size of our Message.
inline std::string put_request(uint64_t i, uint64_t seed) {
  std::string out;
  out.reserve(kPutBytes);
  out.push_back('\x0A');
  out.push_back(static_cast<char>(kKeyBytes));
  out += put_key(i);
  out.push_back('\x12');
  out.push_back(static_cast<char>(kValueBytes));
  out += put_value(i, seed);
  return out;
}

// ---------------------------------------------------------------- a histogram answers can share

class Hist {
 public:
  void record(uint64_t ns) {
    counts_[static_cast<size_t>(exchange::LatencyHistogram::bucket(ns))].fetch_add(
        1, std::memory_order_relaxed);
  }
  // [bucket, count] of every bucket that holds something, ascending.
  std::vector<std::pair<int, uint64_t>> nonzero() const {
    std::vector<std::pair<int, uint64_t>> out;
    for (int b = 0; b < exchange::LatencyHistogram::kBuckets; ++b) {
      const uint64_t c = counts_[static_cast<size_t>(b)].load(std::memory_order_relaxed);
      if (c) out.emplace_back(b, c);
    }
    return out;
  }
  uint64_t count() const {
    uint64_t n = 0;
    for (const auto& c : counts_) n += c.load(std::memory_order_relaxed);
    return n;
  }

 private:
  std::array<std::atomic<uint64_t>, exchange::LatencyHistogram::kBuckets> counts_{};
};

// ---------------------------------------------------------------- the open loop

struct Plan {
  uint64_t rate = 0;      // requests per second offered
  uint64_t warm_n = 0;    // requests before the window: sent and answered, not measured
  uint64_t window_n = 0;  // the measured requests
  uint64_t cap = 0;       // most requests in flight; one due beyond it is shed
  int64_t drain_ns = 0;   // how long after the last due time an answer still counts

  uint64_t total() const { return warm_n + window_n; }
  // When request i is due, in ns after the start.
  int64_t due_ns(uint64_t i) const { return static_cast<int64_t>(i * 1'000'000'000ull / rate); }
  // After this instant an answer is not counted: the request stays unanswered.
  int64_t close_ns() const { return due_ns(total() - 1) + drain_ns; }
  // How many requests are due at or before `now_ns` after the start: exactly the i with
  // due_ns(i) <= now_ns, so a pacer woken at a request's due time finds it due.
  uint64_t due_by(int64_t now_ns) const {
    if (now_ns < 0) return 0;
    // due_ns(i) <= now  <=>  i * 1e9 < (now + 1) * rate: the count is that bound, rounded up.
    const uint64_t n =
        ((static_cast<uint64_t>(now_ns) + 1) * rate + 999'999'999ull) / 1'000'000'000ull;
    return std::min(n, total());
  }
};

struct Counts {
  uint64_t offered = 0;     // the window's requests, sent or shed
  uint64_t acked = 0;       // of them, answered OK before the close
  uint64_t errors = 0;      // answered not OK, or could not be sent
  uint64_t shed = 0;        // never sent: the in-flight cap was reached when they fell due
  uint64_t unanswered = 0;  // sent, no answer by the close
  uint64_t warm_acked = 0;  // the same three for the requests before the window
  uint64_t warm_errors = 0;
  uint64_t warm_shed = 0;
};

class OpenLoop {
 public:
  OpenLoop(const Plan& plan, Clock::time_point start) : plan_(plan), start_(start) {}

  const Plan& plan() const { return plan_; }
  Clock::time_point start() const { return start_; }
  Clock::time_point close_time() const {
    return start_ + std::chrono::nanoseconds(plan_.close_ns());
  }

  // The transport calls this once for every request it was handed, from any thread.
  void done(uint64_t i, bool ok, Clock::time_point at) {
    inflight_.fetch_sub(1, std::memory_order_relaxed);
    const int64_t at_ns = (at - start_).count();
    if (at_ns > plan_.close_ns()) return;  // too late to count: stays unanswered
    if (i < plan_.warm_n) {
      (ok ? warm_acked_ : warm_errors_).fetch_add(1, std::memory_order_relaxed);
      return;
    }
    if (!ok) {
      errors_.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    acked_.fetch_add(1, std::memory_order_relaxed);
    const int64_t ns = at_ns - plan_.due_ns(i);
    response_.record(ns > 0 ? static_cast<uint64_t>(ns) : 0);
  }

  // One pacing thread of `pacers`: it owns the requests with i mod pacers == t, sleeps to the
  // next one's due time and on waking hands over every one of its requests that is due.
  // send(i) returns false when it could not hand the request to the transport (an error);
  // otherwise the transport calls done(i, ...) later.
  template <class Send>
  void pace(Send&& send, uint64_t t = 0, uint64_t pacers = 1) {
    const uint64_t total = plan_.total();
    uint64_t next = t;
    while (next < total) {
      const uint64_t due = plan_.due_by((Clock::now() - start_).count());
      for (; next < due; next += pacers) {
        const bool measured = next >= plan_.warm_n;
        if (inflight_.load(std::memory_order_relaxed) >= plan_.cap) {
          (measured ? shed_ : warm_shed_).fetch_add(1, std::memory_order_relaxed);
          continue;
        }
        inflight_.fetch_add(1, std::memory_order_relaxed);
        if (measured) {
          const int64_t lag = (Clock::now() - start_).count() - plan_.due_ns(next);
          send_lag_.record(lag > 0 ? static_cast<uint64_t>(lag) : 0);
        }
        if (!send(next)) done(next, false, Clock::now());
      }
      if (next < total)
        std::this_thread::sleep_until(start_ + std::chrono::nanoseconds(plan_.due_ns(next)));
    }
  }

  // Read once the transport is quiet: every request it took has had its done().
  Counts counts() const {
    Counts c;
    c.offered = plan_.window_n;
    c.acked = acked_.load();
    c.errors = errors_.load();
    c.shed = shed_.load();
    c.unanswered = c.offered - c.acked - c.errors - c.shed;
    c.warm_acked = warm_acked_.load();
    c.warm_errors = warm_errors_.load();
    c.warm_shed = warm_shed_.load();
    return c;
  }
  const Hist& response() const {
    return response_;
  }  // answer minus due time, acknowledged requests
  const Hist& send_lag() const {
    return send_lag_;
  }  // hand-over minus due time: the client's own lateness
  uint64_t inflight() const { return inflight_.load(std::memory_order_relaxed); }

 private:
  Plan plan_;
  Clock::time_point start_;
  std::atomic<uint64_t> inflight_{0}, acked_{0}, errors_{0}, shed_{0}, warm_acked_{0},
      warm_errors_{0}, warm_shed_{0};
  Hist response_, send_lag_;
};

// ---------------------------------------------------------------- the closed loop
// n requests with at most `inflight` outstanding; nothing is timed. With one outstanding it
// is the durability check's serial phase (every answer needs syncs of its own); with more it
// loads a fixed number of writes for the memory check.

class Closed {
 public:
  Closed(uint64_t n, uint64_t inflight) : n_(n), limit_(inflight) {}

  void done(uint64_t, bool ok) {
    std::lock_guard<std::mutex> g(mu_);
    (ok ? acked_ : errors_) += 1;
    --out_;
    cv_.notify_all();
  }

  // False when no answer came for stall_s seconds with requests outstanding: gave up.
  template <class Send>
  bool run(Send&& send, int stall_s) {
    const auto stall = std::chrono::seconds(stall_s);
    for (uint64_t i = 0; i < n_; ++i) {
      {
        std::unique_lock<std::mutex> l(mu_);
        if (!cv_.wait_for(l, stall, [&] { return out_ < limit_; })) return false;
        ++out_;
      }
      if (!send(i)) done(i, false);
    }
    std::unique_lock<std::mutex> l(mu_);
    for (;;) {
      const uint64_t before = acked_ + errors_;
      if (cv_.wait_for(l, stall, [&] { return out_ == 0; })) return true;
      if (acked_ + errors_ == before) return false;
    }
  }

  uint64_t acked() const {
    std::lock_guard<std::mutex> g(mu_);
    return acked_;
  }
  uint64_t errors() const {
    std::lock_guard<std::mutex> g(mu_);
    return errors_;
  }

 private:
  const uint64_t n_, limit_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  uint64_t out_ = 0, acked_ = 0, errors_ = 0;
};

}  // namespace h2h::repl
