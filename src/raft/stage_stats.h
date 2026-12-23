// How long one step of a loop takes, over many passes: a count, a total and a
// histogram of the durations. One thread adds (the Raft loop); any thread reads
// while it does. Diagnostics only: nothing here decides anything.
//
// Bucket 0 holds durations under 1 us, bucket b the ones in [2^(b-1), 2^b) us,
// and the last bucket everything from 2^(kBuckets-2) us (4.19 s) up.
#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>

namespace raft {

class StageStat {
 public:
  static constexpr std::size_t kBuckets = 24;

  static std::size_t bucket(uint64_t us) {
    std::size_t b = 0;
    while (us != 0 && b + 1 < kBuckets) {
      us >>= 1;
      ++b;
    }
    return b;
  }

  // The adding thread only. A negative duration counts as zero.
  void add(std::chrono::nanoseconds d) {
    const uint64_t ns = d.count() > 0 ? static_cast<uint64_t>(d.count()) : 0;
    bump(count_, 1);
    bump(sum_ns_, ns);
    bump(hist_[bucket(ns / 1000)], 1);
  }

  // Any number of threads at once (a locked add per field).
  void add_concurrent(std::chrono::nanoseconds d) {
    const uint64_t ns = d.count() > 0 ? static_cast<uint64_t>(d.count()) : 0;
    count_.fetch_add(1, std::memory_order_relaxed);
    sum_ns_.fetch_add(ns, std::memory_order_relaxed);
    hist_[bucket(ns / 1000)].fetch_add(1, std::memory_order_relaxed);
  }

  uint64_t count() const { return count_.load(std::memory_order_relaxed); }
  uint64_t sum_ns() const { return sum_ns_.load(std::memory_order_relaxed); }
  uint64_t in_bucket(std::size_t b) const { return hist_[b].load(std::memory_order_relaxed); }

 private:
  // One writer: a load and a store, no locked instruction.
  static void bump(std::atomic<uint64_t>& a, uint64_t by) {
    a.store(a.load(std::memory_order_relaxed) + by, std::memory_order_relaxed);
  }

  std::atomic<uint64_t> count_{0}, sum_ns_{0};
  std::array<std::atomic<uint64_t>, kBuckets> hist_{};
};

// The steps the Raft host times (server/replica.h), in the order Info lists them.
enum class Stage : std::size_t {
  Pass,     // one pass of the loop, from its wake to its next wait
  Step,     // inbound messages, ticks and new proposals through the node
  Append,   // LogStore::append of the pass's new entries
  Rewrite,  // LogStore::replace_log
  Send,     // outbound messages handed to the peer senders
  Apply,    // committed entries applied and their proposals answered
  Queue,    // per proposal: submit() to the pass that proposed it
  Commit,   // per proposal: proposed to the pass that applied it
  // Per Rewrite step: the loop thread's time runnable but not running (Linux's
  // run_delay, thread_run_delay_ns() in rewrite_profile.h), read just before the
  // step's start and after its end. Rewrite minus this is the step's time on the CPU
  // or blocked. Not counted where the kernel does not report it.
  RewriteQueued,
  kCount,
};

inline const char* stage_name(Stage s) {
  switch (s) {
    case Stage::Pass:
      return "pass";
    case Stage::Step:
      return "step";
    case Stage::Append:
      return "append";
    case Stage::Rewrite:
      return "rewrite";
    case Stage::Send:
      return "send";
    case Stage::Apply:
      return "apply";
    case Stage::Queue:
      return "queue";
    case Stage::Commit:
      return "commit";
    case Stage::RewriteQueued:
      return "rewrite_queued";
    case Stage::kCount:
      break;
  }
  return "?";
}

// What a file store's syncs and log extensions cost (raft::FileLogStore, v2
// files): exported in Info raft_stages under these names. Diagnostics only.
struct StoreSyncStats {
  // Each extension of raft.log (written zeros past the end, then fsync), on the
  // extender thread or on the loop; added under the store's append lock.
  StageStat extensions;
  // Each append that waited for an extension (the extender held the append lock,
  // or the entries did not fit and the loop extended the file itself): the time
  // from asking for the lock to holding it with room, the loop's own extension
  // included. Loop thread only.
  StageStat extension_stalls;
  // Each fdatasync the store issued (appends, the syncer thread, save_meta).
  StageStat fdatasyncs;

  template <class F>
  void each(F&& f) const {
    f("extensions", extensions);
    f("extension_stalls", extension_stalls);
    f("fdatasyncs", fdatasyncs);
  }
};

}  // namespace raft
