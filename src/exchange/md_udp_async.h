// UDP market-data publishing off the order path: the caller (the shard's apply
// path, under the engine lock) copies each publish's updates into an SPSC ring
// and returns; one publisher thread encodes them and makes the sendto calls.
// On loopback multicast the kernel copies each packet to every joined socket
// inside sendto, so with N subscribers on the host that call is the expensive
// part (bench/predictions/2026-12-11-udp-cost.md); here it no longer delays the
// Submit that caused it. Packets are the same as UdpPublisher's inline path:
// one publish is encoded as one unit, in order, with the same packet sequence.
// The server uses it with --md-udp-publisher thread; inline stays its default,
// because the hand-over adds a thread wake to every feed update and the 1,000-copy
// sendto it moves is a loopback artifact (bench/predictions/2026-12-11-udp-publisher.md).
//
// Producers: one at a time. The ring is single-producer; callers that may run
// on different threads must be serialized by a lock (the server's mu_), which
// orders their accesses to the producer side.
// Never drops: a full ring makes the producer back off (counted in full_waits).
// The publisher thread spins briefly when the ring is empty, then sleeps on a
// condition variable. After its pushes a producer takes that mutex for an empty
// critical section and notifies: the thread checks the ring under the mutex
// before it waits, so it either sees the slots or is waiting when the notify
// comes. Uncontended lock plus a notify with no waiter costs no syscall; no
// fences, so ThreadSanitizer models it (GCC's -Wtsan rejects atomic_thread_fence).
#pragma once

#include <pthread.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "exchange/handoff.h"
#include "exchange/md_udp.h"

namespace exchange {

class AsyncUdpPublisher {
 public:
  // capacity: ring slots (power of two); each slot holds up to kMdMaxPerPacket
  // updates of one publish.
  AsyncUdpPublisher(const std::string& host, int port, size_t capacity = 1024)
      : pub_(host, port), ring_(capacity) {
    thread_ = std::thread([this] { run(); });
  }
  ~AsyncUdpPublisher() { stop(); }
  AsyncUdpPublisher(const AsyncUdpPublisher&) = delete;
  AsyncUdpPublisher& operator=(const AsyncUdpPublisher&) = delete;

  bool ok() const { return pub_.ok(); }
  // Diagnostics (UdpPublisher::trace_to): each row's t_enq_ns is the producer's
  // hand-over, so the queue wait shows apart from the sendto calls. Call before
  // the first publish (the ring's push/pop orders it before the thread's use).
  void trace_to(std::string path) { pub_.trace_to(std::move(path)); }
  // Test only (UdpPublisher::set_test_delay_us); the same ordering rule.
  void set_test_delay_us(int64_t us) { pub_.set_test_delay_us(us); }

  // Producer: copies the updates and returns; the publisher thread sends them.
  void publish(const MdUpdate* upd, size_t n) {
    if (n == 0 || !pub_.ok()) return;
    const int64_t t_enq = UdpPublisher::steady_ns();
    for (size_t off = 0; off < n; off += kMdMaxPerPacket) {
      Slot s;
      s.n = static_cast<uint32_t>(std::min(n - off, kMdMaxPerPacket));
      s.last = off + s.n == n;
      s.t_enq = t_enq;
      std::copy_n(upd + off, s.n, s.u.begin());
      if (!ring_.try_push(s)) {
        // Full with the publish's first slots: the thread may be asleep, waiting
        // for the wake that would only come after this publish. Wake it first.
        ++full_waits_;
        wake();
        Backoff b(Wait::SpinYield);
        while (!ring_.try_push(s)) b.pause();
      }
    }
    ++publishes_;
    wake();
  }
  void publish(const std::vector<MdUpdate>& v) { publish(v.data(), v.size()); }

  // Producer-side counters.
  uint64_t publishes() const { return publishes_; }
  uint64_t full_waits() const { return full_waits_; }

  // Sends everything queued, then stops the thread. Idempotent.
  void stop() {
    {
      std::lock_guard<std::mutex> g(m_);
      if (stopping_) return;
      stopping_ = true;
    }
    cv_.notify_one();
    if (thread_.joinable()) thread_.join();
  }

 private:
  struct Slot {
    uint32_t n = 0;
    bool last = false;
    int64_t t_enq = 0;
    std::array<MdUpdate, kMdMaxPerPacket> u{};
  };

  static constexpr int kSpinsBeforeSleep = 256;

  // After a push: the empty critical section orders the push before the
  // thread's check under m_ (or the thread is already waiting).
  void wake() {
    {
      std::lock_guard<std::mutex> g(m_);
    }
    cv_.notify_one();
  }

  void run() {
    // "md-udp-pub", so a profiler or top can tell it from the order path.
#if defined(__APPLE__)
    pthread_setname_np("md-udp-pub");
#elif defined(__linux__)
    pthread_setname_np(pthread_self(), "md-udp-pub");
#endif
    std::vector<MdUpdate> batch;
    batch.reserve(kMdMaxPerPacket);
    Slot s;
    for (;;) {
      if (ring_.try_pop(s)) {
        batch.insert(batch.end(), s.u.begin(), s.u.begin() + s.n);
        if (s.last) {
          pub_.publish(batch.data(), batch.size(), s.t_enq);
          batch.clear();
        }
        continue;
      }
      bool got = false;
      for (int i = 0; i < kSpinsBeforeSleep && !got; ++i) {
        cpu_relax();
        got = ring_.size_approx() > 0;
      }
      if (got) continue;
      std::unique_lock<std::mutex> lk(m_);
      cv_.wait(lk, [&] { return stopping_ || ring_.size_approx() > 0; });
      if (stopping_ && ring_.size_approx() == 0) break;
    }
    // stop() runs after the last publish() returned, and publish() pushes every
    // slot before it returns, so the ring is empty here and nothing is lost.
  }

  UdpPublisher pub_;  // used by the publisher thread only, after construction
  SpscRing<Slot> ring_;
  std::mutex m_;
  std::condition_variable cv_;
  bool stopping_ = false;                    // guarded by m_
  uint64_t publishes_ = 0, full_waits_ = 0;  // producer side
  std::thread thread_;
};

}  // namespace exchange
