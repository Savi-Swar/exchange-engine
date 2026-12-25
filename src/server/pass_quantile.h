// quant_us: the nearest-rank quantile of nanosecond samples, in microseconds, as
// md_ws_gateway's per-writer pass stats print it (0 when there are no samples). The rank
// is ceil(q * n), clamped to 1..n (q * n + 0.999999, truncated: a product within 1e-6
// above an integer stays on it). Sorts v. Tested in tests/pass_quantile_test.cpp.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace exchange::net {

inline double quant_us(std::vector<int64_t>& v, double q) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  size_t rank = static_cast<size_t>(q * static_cast<double>(v.size()) + 0.999999);
  rank = std::clamp<size_t>(rank, 1, v.size());
  return static_cast<double>(v[rank - 1]) / 1000.0;
}

}  // namespace exchange::net
