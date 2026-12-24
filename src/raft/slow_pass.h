// One pass of a host's Raft loop split into its steps, written as one line when
// the pass ran long. Diagnostics only: nothing here decides anything.
//
// A pass is slow when the time from its wake-up deadline to its end is at least
// the threshold: `late` (woken after the deadline: the loop was still busy with
// the pass before, or the thread was not running) plus the pass itself. On by
// setting EXCHANGE_RAFT_SLOW_PASS_MS (server/replica.h reads it at start);
// off (the default) costs one branch per pass.
//
// The line carries the wake time on the steady clock (CLOCK_MONOTONIC on Linux,
// the clock Python's time.monotonic_ns reads), so the chaos harness can place
// each pass against its own kill times (exchange_sdk.chaos.slow_passes).
#pragma once

#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>

#include "raft/rewrite_profile.h"

namespace raft {

// The parts of a pass, in the order the line lists them.
enum class PassPart : std::size_t {
  Step,      // inbound messages, ticks and proposals through the node
  Meta,      // LogStore::save_meta (term or vote changed)
  Snapshot,  // LogStore::save_snapshot
  Rewrite,   // LogStore::replace_log
  Append,    // LogStore::append, less its Extend part
  Send,      // outbound messages handed to the peer senders
  Restore,   // a state image loaded into the state machine
  Apply,     // committed entries applied
  Image,     // the loop's own share of taking or adopting an image
  Extend,    // inside LogStore::append: waiting for a raft.log extension, or making one
  kCount,
};

inline const char* pass_part_name(PassPart p) {
  static constexpr std::array<const char*, static_cast<std::size_t>(PassPart::kCount)> names = {
      "step", "meta",    "snapshot", "rewrite", "append",
      "send", "restore", "apply",    "image",   "extend"};
  return names[static_cast<std::size_t>(p)];
}

class SlowPassLog {
 public:
  using Clock = std::chrono::steady_clock;

  explicit SlowPassLog(std::chrono::nanoseconds threshold = std::chrono::nanoseconds(0))
      : threshold_(threshold) {}

  // EXCHANGE_RAFT_SLOW_PASS_MS: a positive number of milliseconds, else off.
  static SlowPassLog from_env() {
    const char* v = std::getenv("EXCHANGE_RAFT_SLOW_PASS_MS");
    const double ms = v ? std::atof(v) : 0.0;
    return SlowPassLog(ms > 0 ? std::chrono::nanoseconds(static_cast<int64_t>(ms * 1e6))
                              : std::chrono::nanoseconds(0));
  }

  bool on() const { return threshold_.count() > 0; }

  // The pass woke at `wake`; it was due at `deadline` (the next tick, the latest
  // the loop would have slept to).
  void begin(Clock::time_point deadline, Clock::time_point wake) {
    deadline_ = deadline;
    wake_ = wake;
    parts_.fill(std::chrono::nanoseconds(0));
    u0_ = ThreadUsage::now();
  }

  void add(PassPart p, std::chrono::nanoseconds d) { parts_[static_cast<std::size_t>(p)] += d; }

  // At the pass's end: the line if the pass was slow, else empty.
  std::string end(Clock::time_point end, unsigned replica, char role, uint64_t term) const {
    const auto late = wake_ > deadline_ ? wake_ - deadline_ : Clock::duration(0);
    const auto pass = end - wake_;
    if (late + pass < threshold_) return {};
    const ThreadUsage u1 = ThreadUsage::now();
    auto us = [](auto d) {
      return static_cast<long long>(
          std::chrono::duration_cast<std::chrono::microseconds>(d).count());
    };
    std::string line =
        "raft-slow-pass replica=" + std::to_string(replica) + " t_ns=" +
        std::to_string(
            std::chrono::duration_cast<std::chrono::nanoseconds>(wake_.time_since_epoch())
                .count()) +
        " late_us=" + std::to_string(us(late)) + " pass_us=" + std::to_string(us(pass));
    for (std::size_t i = 0; i < parts_.size(); ++i)
      line += std::string(" ") + pass_part_name(static_cast<PassPart>(i)) +
              "_us=" + std::to_string(us(parts_[i]));
    line += " cpu_us=" + std::to_string(us(u1.cpu - u0_.cpu)) +
            " vcsw=" + std::to_string(u1.voluntary - u0_.voluntary) +
            " ivcsw=" + std::to_string(u1.involuntary - u0_.involuntary) + " role=" + role +
            " term=" + std::to_string(term) + "\n";
    return line;
  }

  // One write(2), so lines from a replica never interleave in an O_APPEND file.
  static void write_stderr(const std::string& line) {
    if (!line.empty()) (void)!::write(2, line.data(), line.size());
  }

 private:
  std::chrono::nanoseconds threshold_;
  Clock::time_point deadline_{}, wake_{};
  std::array<std::chrono::nanoseconds, static_cast<std::size_t>(PassPart::kCount)> parts_{};
  ThreadUsage u0_{};
};

}  // namespace raft
