// How a host's event loop feeds a raft::Node the messages that arrived and the
// passage of time, one pass at a time. Kept apart from the gRPC host
// (server/replica.h) so the order can be tested without sockets or threads.
#pragma once

#include <chrono>
#include <vector>

#include "raft/raft.h"

namespace raft {

class HostClock {
 public:
  using Clock = std::chrono::steady_clock;

  HostClock(Clock::time_point start, std::chrono::milliseconds tick) : tick_(tick), next_(start + tick) {}

  // When the loop should wake up for the next tick if nothing arrives first.
  Clock::time_point next_tick() const { return next_; }

  // One pass at time `now`: hand `inbound` to the node, then advance its clock
  // by at most one tick.
  //
  // Messages go first. They arrived while the loop waited (or was descheduled),
  // so they are older than any tick due now; ticking first would count the
  // gap as silence from a leader whose heartbeats are already in `inbound`.
  //
  // Ticks missed while the thread was descheduled are dropped, not replayed
  // (as Go's time.Ticker drops ticks for a slow receiver). Replaying them after
  // the heartbeat would still push the node past its election timeout, and it
  // would then grant the next pre-vote it sees. A stall says nothing about the
  // leader; the election timeout only counts ticks this loop actually ran.
  void pass(Node& node, std::vector<Message>& inbound, Clock::time_point now) {
    for (const auto& m : inbound) node.handle(m);
    inbound.clear();
    if (now < next_) return;
    node.tick();
    next_ += tick_;
    if (now >= next_) {
      const auto behind = static_cast<uint64_t>((now - next_) / tick_) + 1;
      dropped_ += behind;
      next_ += tick_ * static_cast<int64_t>(behind);
    }
  }

  uint64_t dropped_ticks() const { return dropped_; }

 private:
  std::chrono::milliseconds tick_;
  Clock::time_point next_;
  uint64_t dropped_ = 0;
};

}  // namespace raft
