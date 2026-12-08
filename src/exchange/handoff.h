// Handing orders from several producer threads to one matching engine.
//
// Two ways, measured against each other by src/tools/handoff_bench.cpp
// (README "Handoff: ring vs mutex", DESIGN.md 2.3):
//
//   MutexHandoff  what exchange_server does today: the producer takes one
//                 mutex, applies the message to the engine itself and copies
//                 the events out, then unlocks.
//   RingHandoff   one bounded single-producer single-consumer ring per
//                 producer into a dedicated matching thread, and one response
//                 ring per producer back. The matching thread drains the
//                 request rings round-robin (at most kBatch per ring per
//                 pass), applies each message and pushes its events back.
//
// Wait strategy (both sides of the ring: a producer waiting for space or a
// response, the consumer waiting for work or for space in a response ring):
//   Wait::Spin       busy-spin with the CPU's pause/yield hint, never give up
//                    the core. Lowest latency while every spinning thread has
//                    a core to itself; on an oversubscribed machine a spinner
//                    can burn the timeslice the thread it waits for needs.
//   Wait::SpinYield  spin kSpinsBeforeYield times, then sched_yield on every
//                    further check. Costs a syscall per check once it gives
//                    up; lets the thread it waits for run when cores are short.
// Neither blocks in the kernel (no futex): that is the mutex's strategy.
//
// No allocation on the hot path: rings are allocated once at construction;
// responses carry events inline (kInlineEvents per record, continued in
// further records for an order that emits more).
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

#include "exchange/event_sink.h"
#include "exchange/types.h"

namespace exchange {

inline constexpr size_t kCacheLine = 64;

inline void cpu_relax() {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#endif
}

enum class Wait : uint8_t { Spin = 0, SpinYield = 1 };

// One waiter's backoff state: call pause() each time the condition is still false.
class Backoff {
 public:
  static constexpr uint32_t kSpinsBeforeYield = 128;
  explicit Backoff(Wait w) : wait_(w) {}
  void pause() {
    if (wait_ == Wait::SpinYield && spins_ >= kSpinsBeforeYield) {
      std::this_thread::yield();
      return;
    }
    ++spins_;
    cpu_relax();
  }
  void reset() { spins_ = 0; }

 private:
  Wait wait_;
  uint32_t spins_ = 0;
};

// Bounded single-producer single-consumer ring. Capacity is a power of two.
// Indices grow without wrapping (64-bit); slot = index & mask. Each side keeps
// a cached copy of the other side's index on its own cache line, so the shared
// index line moves only when the cache says full (producer) or empty (consumer).
template <class T>
class SpscRing {
 public:
  explicit SpscRing(size_t capacity)
      : mask_(capacity - 1), slots_(std::make_unique<T[]>(capacity)) {
    if (capacity < 2 || (capacity & (capacity - 1)) != 0)
      throw std::invalid_argument("SpscRing capacity must be a power of two >= 2");
  }
  SpscRing(const SpscRing&) = delete;
  SpscRing& operator=(const SpscRing&) = delete;

  size_t capacity() const { return mask_ + 1; }

  // Producer thread only.
  bool try_push(const T& v) {
    const uint64_t t = tail_.load(std::memory_order_relaxed);
    if (t - head_cache_ > mask_) {
      head_cache_ = head_.load(std::memory_order_acquire);
      if (t - head_cache_ > mask_) return false;  // full
    }
    slots_[static_cast<size_t>(t) & mask_] = v;
    tail_.store(t + 1, std::memory_order_release);
    return true;
  }

  // Consumer thread only.
  bool try_pop(T& out) {
    const uint64_t h = head_.load(std::memory_order_relaxed);
    if (h == tail_cache_) {
      tail_cache_ = tail_.load(std::memory_order_acquire);
      if (h == tail_cache_) return false;  // empty
    }
    out = slots_[static_cast<size_t>(h) & mask_];
    head_.store(h + 1, std::memory_order_release);
    return true;
  }

  // Either thread; exact only when the other side is quiescent.
  size_t size_approx() const {
    return static_cast<size_t>(tail_.load(std::memory_order_acquire) -
                               head_.load(std::memory_order_acquire));
  }

 private:
  // Consumer's line: its index and its cached view of the producer's.
  alignas(kCacheLine) std::atomic<uint64_t> head_{0};
  uint64_t tail_cache_ = 0;
  // Producer's line.
  alignas(kCacheLine) std::atomic<uint64_t> tail_{0};
  uint64_t head_cache_ = 0;
  // Read-only after construction.
  alignas(kCacheLine) size_t mask_;
  std::unique_ptr<T[]> slots_;
};

// A producer's order on its way to the matching thread. tag is the producer's
// own (its message index); the response echoes it.
struct HandoffRequest {
  uint64_t tag = 0;
  Message msg{};
};

// Events for one order, kInlineEvents at a time; `last` marks the final record
// of an order. An order with no events (never happens in this engine: every
// message emits at least one) would still get one record with n = 0.
struct HandoffResponse {
  static constexpr uint32_t kInlineEvents = 3;
  uint64_t tag = 0;
  uint32_t n = 0;
  uint32_t last = 0;
  Event events[kInlineEvents]{};
};

// Today's server path: lock, apply, copy the events, unlock.
template <class Eng>
class MutexHandoff {
 public:
  explicit MutexHandoff(Eng& eng) : eng_(eng) {}

  // Appends this message's events to `out`. Returns how long the caller waited
  // for the lock in ns, measured from `start` (the caller's submit timestamp)
  // when try_lock failed; 0 when the lock was free. The one clock read this
  // costs a contended caller sits inside its critical section.
  template <class Clock>
  uint64_t submit(const Message& m, std::vector<Event>& out, typename Clock::time_point start) {
    uint64_t waited = 0;
    if (!mu_.try_lock()) {
      mu_.lock();
      waited = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count());
    }
    sink_.clear();
    eng_.apply(m, sink_);
    out.insert(out.end(), sink_.events.begin(), sink_.events.end());
    mu_.unlock();
    return waited;
  }

  EventSink& sink() { return sink_; }

 private:
  Eng& eng_;
  std::mutex mu_;
  EventSink sink_;
};

// Rings to one dedicated matching thread. Producer i uses only the *_submit /
// *_poll calls with its own index; one thread runs consume() (or drain_once()).
template <class Eng>
class RingHandoff {
 public:
  static constexpr size_t kBatch = 32;  // requests taken from one ring per pass

  RingHandoff(Eng& eng, size_t producers, size_t capacity, Wait wait) : eng_(eng), wait_(wait) {
    lanes_.reserve(producers);
    for (size_t i = 0; i < producers; ++i) lanes_.push_back(std::make_unique<Lane>(capacity));
  }

  size_t producers() const { return lanes_.size(); }
  Wait wait() const { return wait_; }

  // ---- producer i ----
  bool try_submit(size_t i, const HandoffRequest& r) { return lanes_[i]->req.try_push(r); }
  bool try_poll(size_t i, HandoffResponse& r) { return lanes_[i]->resp.try_pop(r); }

  // ---- matching thread ----
  // One round-robin pass over every request ring. Returns requests applied.
  size_t drain_once() {
    size_t done = 0;
    HandoffRequest r;
    for (auto& lane : lanes_) {
      for (size_t k = 0; k < kBatch && lane->req.try_pop(r); ++k) {
        apply_one(*lane, r);
        ++done;
      }
    }
    return done;
  }

  // Runs until stop is set and every ring is empty.
  void consume(const std::atomic<bool>& stop) {
    Backoff b(wait_);
    for (;;) {
      if (drain_once() > 0) {
        b.reset();
        continue;
      }
      if (stop.load(std::memory_order_acquire)) {
        if (drain_once() == 0) return;
        continue;
      }
      b.pause();
    }
  }

  EventSink& sink() { return sink_; }

 private:
  struct Lane {
    explicit Lane(size_t cap) : req(cap), resp(cap) {}
    SpscRing<HandoffRequest> req;
    SpscRing<HandoffResponse> resp;
  };

  void apply_one(Lane& lane, const HandoffRequest& r) {
    sink_.clear();
    eng_.apply(r.msg, sink_);
    const size_t n = sink_.events.size();
    size_t i = 0;
    do {
      HandoffResponse out;
      out.tag = r.tag;
      const size_t k = std::min<size_t>(HandoffResponse::kInlineEvents, n - i);
      for (size_t j = 0; j < k; ++j) out.events[j] = sink_.events[i + j];
      out.n = static_cast<uint32_t>(k);
      i += k;
      out.last = i == n ? 1u : 0u;
      Backoff b(wait_);
      while (!lane.resp.try_push(out)) b.pause();  // the producer polls while it waits
    } while (i < n);
  }

  Eng& eng_;
  Wait wait_;
  EventSink sink_;
  std::vector<std::unique_ptr<Lane>> lanes_;
};

// Per-symbol FNV-1a hash of an event stream with the sequence numbers zeroed.
// Books are independent, so a symbol's events are the same whichever thread
// interleaving fed the engine; only the shard-wide seq differs. Equal hashes
// for every symbol = the same engine results.
inline std::vector<uint64_t> per_symbol_hashes(const std::vector<Event>& events, size_t symbols) {
  std::vector<uint64_t> h(symbols, 1469598103934665603ULL);
  for (Event e : events) {
    if (e.symbol >= symbols) continue;
    e.seq = 0;
    unsigned char b[sizeof(Event)];
    std::memcpy(b, &e, sizeof b);
    uint64_t& x = h[e.symbol];
    for (unsigned char c : b) x = (x ^ c) * 1099511628211ULL;
  }
  return h;
}

}  // namespace exchange
