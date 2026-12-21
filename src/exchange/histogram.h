// Log-linear latency histogram in nanoseconds (HDR-style): 16 sub-buckets per
// power of two, so values are resolved to within 6.25%. Fixed memory, O(1)
// record, no allocation on the hot path.
#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace exchange {

// Exact nearest-rank percentile of `v`: the smallest value with at least p% of `v` at or below
// it, p given in hundredths of a percent (9900 = p99, 9990 = p99.9). The rank is
// ceil(p_bp x N / 10000) in integers: floating point put p99.9 one rank high whenever N is a
// multiple of 1,000. Reorders `v`. 0 for an empty vector.
inline uint64_t nearest_rank(std::vector<uint64_t>& v, uint64_t p_bp) {
  if (v.empty()) return 0;
  const uint64_t n = v.size();
  uint64_t rank = (p_bp * n + 9999) / 10000;
  rank = std::clamp<uint64_t>(rank, 1, n);
  const auto at = v.begin() + static_cast<std::ptrdiff_t>(rank - 1);
  std::nth_element(v.begin(), at, v.end());
  return *at;
}

class LatencyHistogram {
 public:
  static constexpr int kSub = 16;
  static constexpr int kBuckets = 16 + (64 - 4) * kSub;

  void record(uint64_t ns) {
    ++counts_[static_cast<size_t>(bucket(ns))];
    ++total_;
    max_ = std::max(max_, ns);
    sum_ += ns;
  }

  uint64_t count() const { return total_; }
  uint64_t max() const { return max_; }
  double mean() const { return total_ ? static_cast<double>(sum_) / static_cast<double>(total_) : 0.0; }

  // Lower bound of the bucket containing the p-th percentile (0 < p <= 100).
  uint64_t percentile(double p) const {
    if (total_ == 0) return 0;
    uint64_t target = static_cast<uint64_t>(p / 100.0 * static_cast<double>(total_) + 0.5);
    if (target == 0) target = 1;
    uint64_t acc = 0;
    for (int b = 0; b < kBuckets; ++b) {
      acc += counts_[static_cast<size_t>(b)];
      if (acc >= target) return lower_bound(b);
    }
    return max_;
  }

  void merge(const LatencyHistogram& o) {
    for (size_t b = 0; b < kBuckets; ++b) counts_[b] += o.counts_[b];
    total_ += o.total_;
    sum_ += o.sum_;
    max_ = std::max(max_, o.max_);
  }

  static int bucket(uint64_t v) {
    if (v < 16) return static_cast<int>(v);
    int e = 63 - std::countl_zero(v);  // v >= 16 so e >= 4
    int sub = static_cast<int>((v >> (e - 4)) & 15);
    return 16 + (e - 4) * kSub + sub;
  }

  static uint64_t lower_bound(int b) {
    if (b < 16) return static_cast<uint64_t>(b);
    int e = (b - 16) / kSub + 4;
    int sub = (b - 16) % kSub;
    return static_cast<uint64_t>(16 + sub) << (e - 4);
  }

 private:
  std::array<uint64_t, kBuckets> counts_{};
  uint64_t total_ = 0;
  uint64_t max_ = 0;
  uint64_t sum_ = 0;
};

}  // namespace exchange
