// Cycle-counter stamps for the tick-to-trade harness (DESIGN.md 19.2, DECISIONS.md D14).
//
// stamp() reads the CPU's time-stamp counter: rdtsc behind an lfence on x86-64 (so
// earlier instructions retire before the read), the virtual counter cntvct_el0 behind
// an isb on arm64 (its rate comes from calibrate(); arm64 runs are for tests only, the
// scored figures are x86), steady_clock nanoseconds elsewhere.
//
// calibrate() converts ticks to nanoseconds against steady_clock: `windows` back-to-back
// windows of `window_ms` each, each giving ticks per ns; the rate is their mean and
// the residual the largest relative distance of any window from it. A run whose
// residual is above the prediction's bound is void (the counter is not steady enough
// to time against).
#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <vector>

#if defined(__x86_64__)
#include <x86intrin.h>
#endif

namespace itch {

inline uint64_t stamp() {
#if defined(__x86_64__)
  _mm_lfence();
  return __rdtsc();
#elif defined(__aarch64__)
  uint64_t v;
  asm volatile("isb\n\tmrs %0, cntvct_el0" : "=r"(v)::"memory");
  return v;
#else
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                   std::chrono::steady_clock::now().time_since_epoch())
                                   .count());
#endif
}

inline const char* stamp_source() {
#if defined(__x86_64__)
  return "rdtsc";
#elif defined(__aarch64__)
  return "cntvct_el0";
#else
  return "steady_clock";
#endif
}

struct TscRate {
  double ticks_per_ns = 1.0;
  double residual = 0.0;  // max |window - mean| / mean over the windows
  std::vector<double> windows;
  uint64_t to_ns(uint64_t ticks) const {
    return static_cast<uint64_t>(std::llround(static_cast<double>(ticks) / ticks_per_ns));
  }
};

// Ticks per ns from (tick, ns) pairs taken at window edges: pairs[i] = {ticks, ns}.
inline TscRate rate_from_edges(const std::vector<std::pair<uint64_t, uint64_t>>& edges) {
  TscRate r;
  for (size_t i = 1; i < edges.size(); ++i) {
    const double dt = static_cast<double>(edges[i].first - edges[i - 1].first);
    const double dn = static_cast<double>(edges[i].second - edges[i - 1].second);
    if (dn > 0) r.windows.push_back(dt / dn);
  }
  if (r.windows.empty()) return r;
  double sum = 0;
  for (double w : r.windows) sum += w;
  r.ticks_per_ns = sum / static_cast<double>(r.windows.size());
  for (double w : r.windows)
    r.residual = std::max(r.residual, std::fabs(w - r.ticks_per_ns) / r.ticks_per_ns);
  return r;
}

inline uint64_t steady_ns() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                   std::chrono::steady_clock::now().time_since_epoch())
                                   .count());
}

// Busy-waits through each window (no sleep, so the core stays awake and the counter
// is read at the edges without a scheduler wake-up in between).
inline TscRate calibrate(int windows = 5, int window_ms = 200) {
  std::vector<std::pair<uint64_t, uint64_t>> edges;
  edges.reserve(static_cast<size_t>(windows) + 1);
  edges.emplace_back(stamp(), steady_ns());
  for (int w = 0; w < windows; ++w) {
    const uint64_t until = edges.back().second + static_cast<uint64_t>(window_ms) * 1'000'000;
    uint64_t now;
    do {
      now = steady_ns();
    } while (now < until);
    edges.emplace_back(stamp(), steady_ns());
  }
  return rate_from_edges(edges);
}

}  // namespace itch
