// Open-addressing hash map from OrderId (uint64, 0 = empty) to a uint32 pool
// slot. Linear probing with backward-shift deletion, so there are no
// tombstones and lookups stay O(1) expected after many cancels.
#pragma once

#include <cstdint>
#include <vector>

#include "exchange/ablate.h"
#include "exchange/types.h"

namespace exchange {

class IdMap {
 public:
  static constexpr uint32_t kNotFound = 0xFFFFFFFFu;

  size_t slots() const { return table_.size(); }  // grows (doubles) past half full
  explicit IdMap(size_t initial_capacity = 1024) {
    size_t cap = 16;
    while (cap < initial_capacity * 2) cap <<= 1;
    table_.assign(cap, Slot{});
    mask_ = cap - 1;
  }

  size_t size() const { return size_; }

  // Returns false if the key is already present.
  bool insert(OrderId key, uint32_t value) {
    if ((size_ + 1) * 2 > table_.size()) grow();
    size_t i = hash(key);
    while (table_[i].key != 0) {
      if (table_[i].key == key) return false;
      i = (i + 1) & mask_;
    }
    table_[i] = Slot{key, value};
    ++size_;
    return true;
  }

  uint32_t find(OrderId key) const {
    size_t i = hash(key);
    while (table_[i].key != 0) {
      if (table_[i].key == key) return table_[i].value;
      i = (i + 1) & mask_;
    }
    return kNotFound;
  }

#if H2H_ABLATE & 128
  void prefetch(OrderId key) const { __builtin_prefetch(&table_[hash(key)]); }  // ablation A8
#endif

  bool erase(OrderId key) {
    size_t i = hash(key);
    while (table_[i].key != key) {
      if (table_[i].key == 0) return false;
      i = (i + 1) & mask_;
    }
    // Backward-shift: pull later entries of the same cluster into the hole.
    size_t hole = i;
    size_t j = i;
    for (;;) {
      j = (j + 1) & mask_;
      if (table_[j].key == 0) break;
      size_t h = hash(table_[j].key);
      // Can entry j move to the hole? Only if its home h is not in (hole, j].
      bool between = hole <= j ? (h > hole && h <= j) : (h > hole || h <= j);
      if (!between) {
        table_[hole] = table_[j];
        hole = j;
      }
    }
    table_[hole] = Slot{};
    --size_;
    return true;
  }

 private:
  struct Slot {
    OrderId key = 0;
    uint32_t value = 0;
  };

  size_t hash(OrderId k) const {
    k ^= k >> 33;
    k *= 0xff51afd7ed558ccdULL;
    k ^= k >> 33;
    k *= 0xc4ceb9fe1a85ec53ULL;
    k ^= k >> 33;
    return static_cast<size_t>(k) & mask_;
  }

  void grow() {
    std::vector<Slot> old = std::move(table_);
    table_.assign(old.size() * 2, Slot{});
    mask_ = table_.size() - 1;
    size_ = 0;
    for (const Slot& s : old)
      if (s.key != 0) insert(s.key, s.value);
  }

  std::vector<Slot> table_;
  size_t mask_ = 0;
  size_t size_ = 0;
};

}  // namespace exchange
