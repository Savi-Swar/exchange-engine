// When a replica takes its state images (replica.h, DESIGN.md 17.3).
//
// Replicas of one group take theirs at different indexes: replica `id` of `n`
// at the indexes congruent to id * every / n modulo `every`. One replica then
// serializes and publishes at a time, and a commit waits only on the leader's
// own image, since the leader and the other followers are a quorum.
#pragma once

#include <cstdint>

namespace raft {

// The default phase of replica `id` in a group of `n`.
inline uint64_t default_image_phase(uint64_t id, uint64_t n, uint64_t every) {
  return n == 0 || every == 0 ? 0 : (id % n) * every / n;
}

// The first index past `after` that is congruent to `phase` modulo `every`
// (`every` > 0; a phase of `every` or more counts modulo `every`).
inline uint64_t next_image_index(uint64_t after, uint64_t every, uint64_t phase) {
  phase %= every;
  const uint64_t r = after % every;
  return after + (phase > r ? phase - r : every - r + phase);
}

}  // namespace raft
