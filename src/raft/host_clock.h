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
  void pass(Node& node, std::vector<Message>& inbound, Clock::time_point now) {
    while (now >= next_) {
      node.tick();
      next_ += tick_;
    }
    for (const auto& m : inbound) node.handle(m);
    inbound.clear();
  }

  uint64_t dropped_ticks() const { return dropped_; }

 private:
  std::chrono::milliseconds tick_;
  Clock::time_point next_;
  uint64_t dropped_ = 0;
};

}  // namespace raft
