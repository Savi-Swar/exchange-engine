// Price-level containers for one side of a book. Two implementations with the
// same interface so the order book can be benchmarked with either:
//   MapLevels   - std::map<Price, Level>; the baseline.
//   ArrayLevels - dense array over the price band plus a two-level bitmap for
//                 O(1) best-price discovery; the fast path.
// A Level is an intrusive FIFO of order pool slots.
#pragma once

#include <bit>
#include <cstdint>
#include <map>
#include <vector>

#include "exchange/ablate.h"
#include "exchange/types.h"

namespace exchange {

constexpr uint32_t kNil = 0xFFFFFFFFu;

struct Level {
  uint32_t head = kNil;
  uint32_t tail = kNil;
  uint32_t count = 0;
  Qty total = 0;
};

class MapLevels {
 public:
  MapLevels(Side side, const BookConfig& cfg) : side_(side), cfg_(cfg) {}

  bool in_band(Price p) const { return p >= cfg_.min_price && p <= cfg_.max_price; }

  // Level for p, created if absent. Caller guarantees in_band(p).
  Level& get_or_create(Price p) { return levels_[p]; }

  bool empty() const { return levels_.empty(); }

  // Best level and price. Undefined if empty().
  Level& best() { return side_ == Side::Buy ? levels_.rbegin()->second : levels_.begin()->second; }
  Price best_price() const {
    return side_ == Side::Buy ? levels_.rbegin()->first : levels_.begin()->first;
  }

  void on_level_nonempty(Price) {}
  void on_level_empty(Price p) { levels_.erase(p); }

  size_t level_count() const { return levels_.size(); }

 private:
  Side side_;
  BookConfig cfg_;
  std::map<Price, Level> levels_;
};

class ArrayLevels {
 public:
  ArrayLevels(Side side, const BookConfig& cfg) : side_(side), cfg_(cfg) {
    n_ = static_cast<size_t>(cfg.max_price - cfg.min_price + 1);
    levels_.resize(n_);
    words_ = (n_ + 63) / 64;
    bits_.assign(words_, 0);
    summary_.assign((words_ + 63) / 64, 0);
  }

#if H2H_ABLATE & 4
  bool in_band(Price) const { return true; }  // ablation A3
#else
  bool in_band(Price p) const { return p >= cfg_.min_price && p <= cfg_.max_price; }
#endif

  Level& get_or_create(Price p) { return levels_[idx(p)]; }

  bool empty() const { return nonempty_ == 0; }

  Level& best() { return levels_[best_]; }
  Price best_price() const { return cfg_.min_price + static_cast<Price>(best_); }

  void on_level_nonempty(Price p) {
    size_t i = idx(p);
    bits_[i >> 6] |= (1ULL << (i & 63));
    summary_[i >> 12] |= (1ULL << ((i >> 6) & 63));
    if (nonempty_ == 0 || (side_ == Side::Buy ? i > best_ : i < best_)) best_ = i;
    ++nonempty_;
  }

  void on_level_empty(Price p) {
    size_t i = idx(p);
    bits_[i >> 6] &= ~(1ULL << (i & 63));
    if (bits_[i >> 6] == 0) summary_[i >> 12] &= ~(1ULL << ((i >> 6) & 63));
    --nonempty_;
    if (nonempty_ > 0 && i == best_) best_ = side_ == Side::Buy ? prev_set(i) : next_set(i);
  }

  size_t level_count() const { return nonempty_; }

 private:
  size_t idx(Price p) const { return static_cast<size_t>(p - cfg_.min_price); }

  // Highest set bit strictly below i. Caller guarantees one exists.
  size_t prev_set(size_t i) const {
    size_t w = i >> 6;
    uint64_t m = (i & 63) == 0 ? 0 : (bits_[w] & ((1ULL << (i & 63)) - 1));
    if (m) return (w << 6) + 63 - static_cast<size_t>(std::countl_zero(m));
    // Scan the summary for the previous nonempty word.
    size_t sw = w >> 6;
    uint64_t sm = (w & 63) == 0 ? 0 : (summary_[sw] & ((1ULL << (w & 63)) - 1));
    while (sm == 0) sm = summary_[--sw];
    size_t pw = (sw << 6) + 63 - static_cast<size_t>(std::countl_zero(sm));
    return (pw << 6) + 63 - static_cast<size_t>(std::countl_zero(bits_[pw]));
  }

  // Lowest set bit strictly above i. Caller guarantees one exists.
  size_t next_set(size_t i) const {
    size_t w = i >> 6;
    uint64_t m = (i & 63) == 63 ? 0 : (bits_[w] & ~((2ULL << (i & 63)) - 1));
    if (m) return (w << 6) + static_cast<size_t>(std::countr_zero(m));
    size_t sw = w >> 6;
    uint64_t sm = (w & 63) == 63 ? 0 : (summary_[sw] & ~((2ULL << (w & 63)) - 1));
    while (sm == 0) sm = summary_[++sw];
    size_t nw = (sw << 6) + static_cast<size_t>(std::countr_zero(sm));
    return (nw << 6) + static_cast<size_t>(std::countr_zero(bits_[nw]));
  }

  Side side_;
  BookConfig cfg_;
  size_t n_ = 0;
  size_t words_ = 0;
  std::vector<Level> levels_;
  std::vector<uint64_t> bits_;
  std::vector<uint64_t> summary_;
  size_t best_ = 0;
  size_t nonempty_ = 0;
};

}  // namespace exchange
