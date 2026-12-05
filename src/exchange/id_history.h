// The order ids one book has remembered (DESIGN.md section 14.2): every id the
// book accepted (a New's id, a Replace's new id) and every id a Status query
// fenced, each with the shard seq of the event that remembered it.
//
// A FIFO ring of N (id, seq) slots, an open-addressing index over the ring
// (2N slots, at most 50% full), and one fence bit per ring slot. Remembering
// the (N+1)-th id evicts the oldest. Memory comes from calloc, so the pages of
// a large ring that a small book never reaches are never committed.
//
// An index slot is 8 bytes: the ring position plus one (0 = empty) and 32 bits
// of the id's hash, so a probe compares the tag before it reads the ring.
#pragma once

#include <cstdint>
#include <cstdlib>
#include <memory>
#include <new>

#include "exchange/state_io.h"
#include "exchange/types.h"

namespace exchange {

class IdHistory {
 public:
  explicit IdHistory(size_t n) : n_(n == 0 ? 1 : n) {
    size_t cap = 16;
    while (cap < n_ * 2) cap <<= 1;
    mask_ = cap - 1;
    ring_.reset(zeroed<Entry>(n_));
    index_.reset(zeroed<Slot>(cap));
    fence_.reset(zeroed<uint64_t>((n_ + 63) / 64));
  }

  size_t capacity() const { return n_; }
  size_t size() const { return size_; }

  // Seq of the oldest id still remembered once the ring is full (the next id
  // evicts it); 0 before that, when nothing has been or is about to be evicted.
  SeqNo oldest_retained() const { return wrapped_ ? ring_[head_].seq : 0; }

  enum class Found : uint8_t { No, Accepted, Fenced };

  Found find(OrderId id) const {
    const uint32_t h = hash32(id);
    for (size_t i = h & mask_;; i = (i + 1) & mask_) {
      const Slot& s = index_[i];
      if (s.pos1 == 0) return Found::No;
      if (s.tag == h && ring_[s.pos1 - 1].id == id) return fenced(s.pos1 - 1) ? Found::Fenced : Found::Accepted;
    }
  }

  // The caller has checked that id is not 0 and not already remembered.
  void remember(OrderId id, SeqNo seq, bool fence) {
    if (wrapped_) erase_index(ring_[head_].id, head_);
    ring_[head_] = Entry{id, seq};
    set_fence(head_, fence);
    insert_index(id, head_);
    if (++head_ == n_) {
      head_ = 0;
      wrapped_ = true;
    }
    if (size_ < n_) ++size_;
  }

  // Oldest first: count, wrapped flag, then (id, seq, fenced) per id.
  void save(StateWriter& w) const {
    w.put<uint64_t>(size_);
    w.put<uint8_t>(wrapped_ ? 1 : 0);
    const size_t start = wrapped_ ? head_ : 0;
    for (size_t k = 0; k < size_; ++k) {
      const size_t p = (start + k) % n_;
      w.put(ring_[p].id);
      w.put(ring_[p].seq);
      w.put<uint8_t>(fenced(p) ? 1 : 0);
    }
  }

  // Into an empty history of the same N. Rebuilds the index from the ring.
  bool load(StateReader& r) {
    if (size_ != 0) return false;
    const uint64_t count = r.count(8 + 8 + 1);
    const uint8_t wrapped = r.get<uint8_t>();
    if (!r.ok() || count > n_ || wrapped != (count == n_ ? 1 : 0)) return false;
    SeqNo prev = 0;
    for (uint64_t k = 0; k < count; ++k) {
      const OrderId id = r.get<OrderId>();
      const SeqNo seq = r.get<SeqNo>();
      const uint8_t f = r.get<uint8_t>();
      if (!r.ok() || id == 0 || f > 1 || seq <= prev || find(id) != Found::No) return false;
      prev = seq;
      remember(id, seq, f == 1);  // a full ring ends with head_ 0: the oldest, next to go
    }
    return true;
  }

 private:
  struct Entry {
    OrderId id;
    SeqNo seq;
  };
  struct Slot {
    uint32_t pos1;  // ring position + 1; 0 = empty
    uint32_t tag;   // hash32 of the id
  };
  static_assert(sizeof(Entry) == 16 && sizeof(Slot) == 8);

  struct Free {
    void operator()(void* p) const { std::free(p); }
  };

  template <class T>
  static T* zeroed(size_t count) {
    void* p = std::calloc(count, sizeof(T));
    if (p == nullptr) throw std::bad_alloc();
    return static_cast<T*>(p);
  }

  static uint32_t hash32(OrderId k) {
    k ^= k >> 33;
    k *= 0xff51afd7ed558ccdULL;
    k ^= k >> 33;
    k *= 0xc4ceb9fe1a85ec53ULL;
    k ^= k >> 33;
    return static_cast<uint32_t>(k);
  }

  bool fenced(size_t p) const { return (fence_[p / 64] >> (p % 64)) & 1; }
  void set_fence(size_t p, bool on) {
    const uint64_t bit = uint64_t{1} << (p % 64);
    if (on)
      fence_[p / 64] |= bit;
    else
      fence_[p / 64] &= ~bit;
  }

  void insert_index(OrderId id, size_t pos) {
    const uint32_t h = hash32(id);
    size_t i = h & mask_;
    while (index_[i].pos1 != 0) i = (i + 1) & mask_;
    index_[i] = Slot{static_cast<uint32_t>(pos + 1), h};
  }

  // Backward-shift deletion, as in IdMap: no tombstones.
  void erase_index(OrderId id, size_t pos) {
    size_t i = hash32(id) & mask_;
    while (index_[i].pos1 != pos + 1) i = (i + 1) & mask_;
    size_t hole = i;
    for (size_t j = (i + 1) & mask_; index_[j].pos1 != 0; j = (j + 1) & mask_) {
      const size_t h = index_[j].tag & mask_;
      const bool between = hole <= j ? (h > hole && h <= j) : (h > hole || h <= j);
      if (!between) {
        index_[hole] = index_[j];
        hole = j;
      }
    }
    index_[hole] = Slot{};
  }

  size_t n_;
  size_t mask_ = 0;
  size_t head_ = 0;  // next ring position to write; the oldest once wrapped
  size_t size_ = 0;
  bool wrapped_ = false;  // the ring is full: the next id evicts ring_[head_]
  std::unique_ptr<Entry[], Free> ring_;
  std::unique_ptr<Slot[], Free> index_;
  std::unique_ptr<uint64_t[], Free> fence_;
};

}  // namespace exchange
