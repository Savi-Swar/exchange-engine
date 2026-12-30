// Ablation A6 of the attribution plan (exchange/ablate.h, bit 32): the book's id index as one
// vector indexed by id, shared by every book of the process, the lookup the Liquibook adapter
// uses. Diagnostic only. It assumes what the head-to-head's streams give it and book_h2h
// checks before an A6 run: every id is at most 2^31 and unique across symbols (ids are issued
// by one counter), so one table serves every book. set_direct_ids(max_id) sizes it (the arm's
// reset, untimed).
#pragma once

#include <cstdint>
#include <vector>

#include "exchange/id_map.h"
#include "exchange/types.h"

namespace h2h {

inline std::vector<uint32_t>& direct_table() {
  static std::vector<uint32_t> t;
  return t;
}

inline void set_direct_ids(uint64_t max_id) {
  direct_table().assign(static_cast<size_t>(max_id) + 1, exchange::IdMap::kNotFound);
}

class DirectIdMap {
 public:
  static constexpr uint32_t kNotFound = exchange::IdMap::kNotFound;
  explicit DirectIdMap(size_t /*initial_capacity*/ = 0) {}

  size_t size() const { return size_; }
  size_t slots() const { return direct_table().size(); }

  bool insert(exchange::OrderId key, uint32_t value) {
    uint32_t& s = direct_table()[static_cast<size_t>(key)];
    if (s != kNotFound) return false;
    s = value;
    ++size_;
    return true;
  }
  uint32_t find(exchange::OrderId key) const {
    const std::vector<uint32_t>& t = direct_table();
    return key < t.size() ? t[static_cast<size_t>(key)] : kNotFound;
  }
  bool erase(exchange::OrderId key) {
    uint32_t& s = direct_table()[static_cast<size_t>(key)];
    if (s == kNotFound) return false;
    s = kNotFound;
    --size_;
    return true;
  }

 private:
  size_t size_ = 0;
};

}  // namespace h2h
