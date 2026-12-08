// The thread that fsyncs raft.log off the Raft loop (raft::Config::durable_acks,
// --raft-fsync-async), with the lock around its SyncLedger.
//
// The loop calls wrote(), replaced() and done(); the syncer thread calls the
// host's sync hook with no lock held and counts the result through the ledger.
// Nothing here touches a file or gRPC: the host supplies the fsync, so the two
// threads can be run against each other in a plain test, under ThreadSanitizer,
// with a hook that only waits.
#pragma once

#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

#include "raft/sync_ledger.h"

namespace raft {

class LogSyncer {
 public:
  // All three run on the syncer thread with no lock held.
  struct Hooks {
    // fsync the log file of generation `gen`. A generation the hook has not seen
    // is a new file under the same name: reopen it. False: the fsync failed.
    std::function<bool(uint64_t gen)> sync;
    // A sync of the current file returned and done() moved.
    std::function<void()> counted;
    // A sync failed, of the current file or of one replaced while it ran (the
    // hook may have opened the new file under the old generation). Nothing is
    // synced or counted after this; the host stops (a replica aborts).
    std::function<void()> failed;
  };

  explicit LogSyncer(Hooks hooks) : hooks_(std::move(hooks)) {}
  ~LogSyncer() { stop(); }
  LogSyncer(const LogSyncer&) = delete;
  LogSyncer& operator=(const LogSyncer&) = delete;

  // After a failed sync the thread has ended and nothing brings it back, not
  // start() and not stop() followed by start(): a syncer that failed stays
  // stopped.
  void start() {
    std::lock_guard<std::mutex> g(mu_);
    if (running_ || failed_) return;
    running_ = true;
    thread_ = std::thread([this] { run(); });
  }
  // Waits for a sync in flight to return.
  void stop() {
    {
      std::lock_guard<std::mutex> g(mu_);
      running_ = false;
    }
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
  }

  // The loop appended to the current file: everything up to `last` is written.
  void wrote(uint64_t last) {
    {
      std::lock_guard<std::mutex> g(mu_);
      ledger_.wrote(last);
    }
    cv_.notify_one();
  }
  // The loop replaced the file and synced the new one itself. A sync of the old
  // file that is in flight, or that returned earlier, counts for nothing now.
  void replaced() {
    std::lock_guard<std::mutex> g(mu_);
    ledger_.replaced();
  }
  // The last index a counted sync of the current file covers (0: none yet).
  uint64_t done() const {
    std::lock_guard<std::mutex> g(mu_);
    return ledger_.done();
  }

 private:
  void run() {
    std::unique_lock<std::mutex> lk(mu_);
    while (running_) {
      cv_.wait(lk, [&] { return !running_ || ledger_.pending(); });
      if (!running_) break;
      const SyncLedger::Ticket ticket = ledger_.begin();
      lk.unlock();
      const bool ok = hooks_.sync(ticket.gen);
      lk.lock();
      const SyncLedger::Result res = ledger_.finish(ticket, ok);
      if (res == SyncLedger::Result::Stale) continue;  // synced, but the file was replaced meanwhile
      if (res == SyncLedger::Result::Failed) failed_ = true;
      lk.unlock();
      if (res == SyncLedger::Result::Failed) {
        hooks_.failed();
        return;  // the kernel may have dropped the dirty pages: sync nothing more
      }
      hooks_.counted();
      lk.lock();
    }
  }

  Hooks hooks_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  SyncLedger ledger_;     // under mu_
  bool running_ = false;  // under mu_
  bool failed_ = false;   // under mu_; a sync failed, for good
  std::thread thread_;
};

}  // namespace raft
