// The order ids one book has remembered (DESIGN.md section 14.2): every id the
// book accepted (a New's id, a Replace's new id) and every id a Status query
// fenced, each with the shard seq of the event that remembered it.
//
// Retention is by generation. Ids are appended to the current of two rings of
// N slots; when it is full, the other ring (the older generation) is dropped
// whole and becomes the current one. So an id is remembered until at least N
// and at most 2N - 1 newer ids have been remembered after it.
//
// The common case costs no hash table work. Clients issue ids in increasing
// order per prefix (`id >> 48`: an SDK account, a FIX gateway, gen-flow's 0),
// so a per-prefix watermark (the highest id remembered with that prefix) answers
// "never seen" for an id above it. Only an id at or below its watermark, or a
// Status, needs an exact lookup: each generation's open-addressing index is
// built lazily from its ring at that point, with prefetching, and a dropped
// generation's index is cleared with one memset. Memory comes from calloc, so
// an index that is never needed is never committed.
#pragma once

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <stdexcept>

#include "exchange/state_io.h"
#include "exchange/types.h"

namespace exchange {

class IdHistory {
 public:
  // Largest N: index slots hold ring positions as uint32, and the index has at
  // least 2N slots.
  static constexpr size_t kMaxN = size_t{1} << 30;

  explicit IdHistory(size_t n) : n_(n) {
    if (n_ == 0 || n_ > kMaxN) throw std::invalid_argument("IdHistory: N must be in 1..2^30");
    size_t cap = 16;
    while (cap < n_ * 2) cap <<= 1;
    mask_ = cap - 1;
    for (Gen& g : gens_) {
      g.ring.reset(zeroed<Entry>(n_));
      g.index.reset(zeroed<Slot>(cap));
      g.fence.reset(zeroed<uint64_t>(words()));
    }
    marks_.reset(zeroed<Mark>(kMarks));
  }

  size_t capacity() const { return n_; }  // the minimum retention, in ids
  size_t size() const { return gens_[0].count + gens_[1].count; }

  // Seq of the oldest id still remembered once a generation has been dropped
  // (everything at or after it is remembered); 0 while nothing has been evicted.
  SeqNo oldest_retained() const { return dropped_ ? older().first_seq : 0; }

  enum class Found : uint8_t { No, Accepted, Fenced };

  // True if id is above every id ever remembered with its prefix, so this book
  // never accepted or fenced it. Inline: one compare when the id's prefix is the
  // last one seen (runs of one client's ids).
  bool surely_new(OrderId id) {
    const Mark* m = last_;
    if (m != nullptr && m->prefix1 == prefix1_of(id)) [[likely]]
      return id > m->max;
    return surely_new_slow(id);
  }

  // Not const: it may build an index (lazily, see above).
  Found find(OrderId id) {
    if (surely_new(id)) return Found::No;
    return find_slow(id);
  }

  // The caller has checked that id is not 0 and not already remembered.
  // Inline: the common case is an accepted (unfenced) id, with the same prefix
  // as the last one, going into a generation that is neither empty nor full.
  void remember(OrderId id, SeqNo seq, bool fence) {
    Gen& g = cur();
    Mark* m = last_;
    if (!fence && g.count != 0 && g.count != n_ && m != nullptr && m->prefix1 == prefix1_of(id)) [[likely]] {
      g.ring[g.count++] = Entry{id, seq};
      if (id > m->max) m->max = id;
      return;
    }
    remember_slow(id, seq, fence);
  }

  // A resting id restored from an image: raise its prefix's watermark, so
  // surely_new() stays false for it.
  void note_resting(OrderId id) { raise_mark(id); }

  // N, then oldest first: the older and current generation sizes, the dropped
  // flag, then (id, seq, fenced) per id. Generation boundaries are kept, so a
  // restored book evicts at the same points as the original.
  void save(StateWriter& w) const {
    w.put<uint64_t>(n_);
    w.put<uint64_t>(older().count);
    w.put<uint64_t>(cur().count);
    w.put<uint8_t>(dropped_ ? 1 : 0);
    for (const Gen* g : {&older(), &cur()})
      for (size_t p = 0; p < g->count; ++p) {
        w.put(g->ring[p].id);
        w.put(g->ring[p].seq);
        w.put<uint8_t>(fenced(*g, p) ? 1 : 0);
      }
  }

  // Into an empty history of the same N: a history saved with another N would
  // evict at other points, so it is refused rather than diverging later.
  bool load(StateReader& r) {
    if (size() != 0) return false;
    if (r.get<uint64_t>() != n_ || !r.ok()) return false;
    const uint64_t old_n = r.get<uint64_t>(), cur_n = r.get<uint64_t>();
    const uint8_t dropped = r.get<uint8_t>();
    // Shapes a history can have: one partial generation and nothing dropped yet,
    // or a full older generation and a non-empty current one.
    const bool shape = old_n == 0 ? (cur_n <= n_ && dropped == 0) : (old_n == n_ && cur_n >= 1 && cur_n <= n_);
    if (!r.ok() || !shape || dropped > 1) return false;
    SeqNo prev = 0;
    for (uint64_t k = 0; k < old_n + cur_n; ++k) {
      const OrderId id = r.get<OrderId>();
      const SeqNo seq = r.get<SeqNo>();
      const uint8_t f = r.get<uint8_t>();
      if (!r.ok() || id == 0 || f > 1 || seq <= prev || find(id) != Found::No) return false;
      prev = seq;
      remember(id, seq, f == 1);
    }
    dropped_ = dropped == 1;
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
  struct Mark {
    uint64_t max;      // highest id remembered with this prefix
    uint32_t prefix1;  // prefix + 1; 0 = empty
    uint32_t pad;
  };
  static_assert(sizeof(Entry) == 16 && sizeof(Slot) == 8 && sizeof(Mark) == 16);
  static constexpr size_t kMarks = 1024;  // prefixes tracked per book; the rest always look up

  struct Free {
    void operator()(void* p) const { std::free(p); }
  };
  struct Gen {
    std::unique_ptr<Entry[], Free> ring;
    std::unique_ptr<Slot[], Free> index;
    std::unique_ptr<uint64_t[], Free> fence;
    size_t count = 0;    // ids in the ring
    size_t indexed = 0;  // ring[0, indexed) are in the index
    SeqNo first_seq = 0;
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

  size_t words() const { return (n_ + 63) / 64; }
  Gen& cur() { return gens_[cur_]; }
  const Gen& cur() const { return gens_[cur_]; }
  const Gen& older() const { return gens_[cur_ ^ 1]; }
  static bool fenced(const Gen& g, size_t p) { return (g.fence[p / 64] >> (p % 64)) & 1; }

  // The watermark slot for id's prefix, or nullptr if the table has no room for it.
  Mark* mark_for(OrderId id, bool create) {
    const uint32_t prefix1 = static_cast<uint32_t>(id >> 48) + 1;
    if (last_ != nullptr && last_->prefix1 == prefix1) return last_;  // runs of one client's ids
    size_t i = (prefix1 * 0x9E3779B1u) >> 22;  // 10 bits: kMarks = 1024
    for (size_t probes = 0; probes < 16; ++probes, i = (i + 1) & (kMarks - 1)) {
      Mark& m = marks_[i];
      if (m.prefix1 == prefix1) return last_ = &m;
      if (m.prefix1 == 0) {
        if (!create) return nullptr;
        m.prefix1 = prefix1;
        return last_ = &m;
      }
    }
    return nullptr;
  }
  static uint32_t prefix1_of(OrderId id) { return static_cast<uint32_t>(id >> 48) + 1; }
  [[gnu::noinline]] bool surely_new_slow(OrderId id) { return above_mark(id); }
  [[gnu::noinline]] Found find_slow(OrderId id) {
    for (Gen& g : gens_) {
      if (g.count == 0) continue;
      build_index(g);
      const uint32_t h = hash32(id);
      for (size_t i = h & mask_;; i = (i + 1) & mask_) {
        const Slot& s = g.index[i];
        if (s.pos1 == 0) break;
        if (s.tag == h && g.ring[s.pos1 - 1].id == id)
          return fenced(g, s.pos1 - 1) ? Found::Fenced : Found::Accepted;
      }
    }
    return Found::No;
  }

  [[gnu::cold, gnu::noinline]] void remember_slow(OrderId id, SeqNo seq, bool fence) {
    if (cur().count == n_) {
      cur_ ^= 1;
      Gen& g = cur();
      if (g.count > 0) {
        dropped_ = true;
        if (g.indexed > 0) std::memset(g.index.get(), 0, (mask_ + 1) * sizeof(Slot));
        std::memset(g.fence.get(), 0, words() * sizeof(uint64_t));
        g.count = g.indexed = 0;
      }
    }
    Gen& g = cur();
    if (g.count == 0) g.first_seq = seq;
    g.ring[g.count] = Entry{id, seq};
    if (fence) g.fence[g.count / 64] |= uint64_t{1} << (g.count % 64);
    ++g.count;
    raise_mark(id);
  }

  bool above_mark(OrderId id) {
    const Mark* m = mark_for(id, false);
    if (m != nullptr) return id > m->max;
    // No mark: nothing with this prefix was ever remembered, unless the table was
    // full when it was (then `overflow_` is set and we must look).
    return !overflow_;
  }
  void raise_mark(OrderId id) {
    Mark* m = mark_for(id, true);
    if (m == nullptr) {
      overflow_ = true;
      return;
    }
    if (id > m->max) m->max = id;
  }

  void build_index(Gen& g) {
    constexpr size_t kAhead = 8;
    for (size_t p = g.indexed; p < g.count; ++p) {
      if (p + kAhead < g.count) __builtin_prefetch(&g.index[hash32(g.ring[p + kAhead].id) & mask_], 1);
      const uint32_t h = hash32(g.ring[p].id);
      size_t i = h & mask_;
      while (g.index[i].pos1 != 0) i = (i + 1) & mask_;
      g.index[i] = Slot{static_cast<uint32_t>(p + 1), h};
    }
    g.indexed = g.count;
  }

  size_t n_;
  size_t mask_ = 0;
  Gen gens_[2];
  size_t cur_ = 0;
  bool dropped_ = false;   // a generation with ids in it has been dropped
  bool overflow_ = false;  // some prefix had no watermark slot: lookups cannot skip
  std::unique_ptr<Mark[], Free> marks_;
  Mark* last_ = nullptr;  // the slot mark_for found last
};

}  // namespace exchange
