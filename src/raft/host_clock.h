// How a host's event loop feeds a raft::Node the messages that arrived and the
// passage of time, one pass at a time. Kept apart from the gRPC host
// (server/replica.h) so the order can be tested without sockets or threads.
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <vector>

#include "raft/raft.h"

namespace raft {

class HostClock {
 public:
  using Clock = std::chrono::steady_clock;

  HostClock(Clock::time_point start, std::chrono::milliseconds tick) : tick_(tick), next_(start + tick) {}

  // When the loop should wake up for the next tick if nothing arrives first.
  Clock::time_point next_tick() const { return next_; }

  // An inbound message and when the handler thread received it.
  struct Inbound {
    Message msg;
    Clock::time_point at;
  };

  // One pass at time `now`. Time is wall time: the node is advanced to each
  // message's arrival, handed it, and finally advanced to now. So silence is
  // measured between arrivals, not in loop passes. A loop stalled while the
  // leader's heartbeats queued up sees each heartbeat at the time it came; a
  // loop that ran late with nothing from the leader counts all the time that
  // passed, and the node's adaptive timeout (raft::Config::adaptive_timeout)
  // keeps a host whose passes are uniformly late from timing out between two
  // of a live leader's heartbeats. A leader advanced by several ticks
  // heartbeats once (raft::Node::advance).
  void pass(Node& node, std::vector<Inbound>& inbound, Clock::time_point now) {
    for (const auto& in : inbound) {
      advance_to(node, std::min(in.at, now));
      node.handle(in.msg);
    }
    inbound.clear();
    advance_to(node, now);
  }

  // Ticks this clock fed in passes of more than one tick (the old "dropped"
  // count: ticks a once-per-pass clock would have lost).
  uint64_t dropped_ticks() const { return dropped_; }

 private:
  void advance_to(Node& node, Clock::time_point t) {
    if (t < next_) return;
    const auto due = static_cast<uint64_t>((t - next_) / tick_) + 1;  // ticks due, >= 1
    next_ += tick_ * static_cast<int64_t>(due);
    if (due > 1) dropped_ += due - 1;
    node.advance(static_cast<uint32_t>(std::min<uint64_t>(due, UINT32_MAX)));
  }

  std::chrono::milliseconds tick_;
  Clock::time_point next_;
  uint64_t dropped_ = 0;
};

}  // namespace raft
