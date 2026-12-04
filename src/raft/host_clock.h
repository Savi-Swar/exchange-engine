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

  // One pass at time `now`: hand `inbound` to the node, then advance its clock.
  //
  // Messages go first. They arrived while the loop waited (or was descheduled),
  // so they are older than any tick due now; ticking first would count the
  // gap as silence from a leader whose heartbeats are already in `inbound`.
  //
  // Ticks missed while the thread was descheduled are dropped, not replayed
  // (as Go's time.Ticker drops ticks for a slow receiver), and one tick runs.
  // Replaying them after the heartbeat would still push a follower past its
  // election timeout, and it would grant the next pre-vote it sees. A stall
  // says nothing about the leader; the election timeout only counts ticks this
  // loop actually ran.
  //
  // A leader that missed ticks heartbeats at once instead: it owes its
  // followers the heartbeat those ticks would have carried, and their clocks
  // kept running. So a leader whose loop wakes every k ticks still heartbeats
  // at least every max(k, heartbeat_interval) ticks of wall time.
  void pass(Node& node, std::vector<Message>& inbound, Clock::time_point now) {
    for (const auto& m : inbound) node.handle(m);
    inbound.clear();
    if (now < next_) return;
    const auto due = static_cast<uint64_t>((now - next_) / tick_) + 1;  // ticks due, >= 1
    next_ += tick_ * static_cast<int64_t>(due);
    if (due > 1) {
      dropped_ += due - 1;
      if (node.role() == Role::Leader) {
        node.heartbeat_now();
        return;
      }
    }
    node.tick();
  }

  uint64_t dropped_ticks() const { return dropped_; }

 private:
  std::chrono::milliseconds tick_;
  Clock::time_point next_;
  uint64_t dropped_ = 0;
};

}  // namespace raft
