// Order-by-order (L3) books built from ITCH, one per stock locate (DECISIONS.md D2-D4).
//
// Every live order is one 24-byte record in a pool (free list, stable indices).
// A level is a FIFO of orders, linked through prev/next, in the order Nasdaq
// queues them: an add goes to the back, a partial cancel or execution keeps the
// place, a replace is a new order at the back. So an order's exact queue position
// (orders and shares ahead of it at its price) is a walk to the level's head,
// which is what a fill-simulator study needs (queue_ahead()).
//
// The reference -> order table is open addressing with linear probing and
// backward-shift deletion, sized as a power of two and doubled at half load.
// ITCH references are unique for the day across stocks but neither dense nor
// increasing (BX 2019-12-30: 2 to 89,116,748, 14.0M orders, at most 76,126 live),
// so a direct array would be 2 GB for 2 MB of live orders.
//
// Price levels are indexed per side by a `Levels` container: SortedVecLevels
// (sorted vector of {price, level}, best at the back; the default) or MapLevels
// (std::map, the reference arm). Both map a price to a level index in one shared
// level pool, so the containers differ only in how a price is found.
#pragma once

#include <algorithm>
#include <cstdint>
#include <functional>
#include <iterator>
#include <map>
#include <type_traits>
#include <vector>

namespace itch {

inline constexpr uint32_t kNil = 0xFFFFFFFFu;

struct Order {
  uint32_t price;   // 1/10000 dollar, as on the wire
  uint32_t shares;  // displayed shares left
  uint32_t level;   // index in the level pool
  uint32_t prev;    // towards the front of the queue (kNil: first)
  uint32_t next;    // towards the back (kNil: last)
  uint16_t locate;
  uint8_t side;  // 0 buy, 1 sell
  uint8_t pad;
};
static_assert(sizeof(Order) == 24);

struct Level {
  uint32_t price;
  uint32_t head;    // first order in the queue
  uint32_t tail;    // last
  uint32_t orders;  // count
  uint64_t shares;  // total displayed
};
static_assert(sizeof(Level) == 24);

// A pool of T with a LIFO free list; indices stay valid until freed. Growth is
// a vector doubling, counted, so a run can show it never happened on the hot path.
template <class T>
class Pool {
 public:
  explicit Pool(uint32_t cap = 0) { items_.reserve(cap); }
  uint32_t alloc() {
    if (free_ != kNil) {
      const uint32_t i = free_;
      free_ = next_free(i);
      ++live_;
      return i;
    }
    if (items_.size() == items_.capacity()) ++growths_;
    items_.emplace_back();
    ++live_;
    return static_cast<uint32_t>(items_.size() - 1);
  }
  void release(uint32_t i) {
    next_free(i) = free_;
    free_ = i;
    --live_;
  }
  T& operator[](uint32_t i) { return items_[i]; }
  const T& operator[](uint32_t i) const { return items_[i]; }
  uint32_t live() const { return live_; }
  uint32_t high_water() const { return static_cast<uint32_t>(items_.size()); }
  uint32_t growths() const { return growths_; }

 private:
  // A freed item's first 4 bytes hold the next free index.
  uint32_t& next_free(uint32_t i) { return *reinterpret_cast<uint32_t*>(&items_[i]); }
  std::vector<T> items_;
  uint32_t free_ = kNil;
  uint32_t live_ = 0;
  uint32_t growths_ = 0;
};

// ITCH reference -> order index. Key 0 marks an empty slot (Nasdaq references
// start at 1; a reference of 0 is refused by insert() and counted by the handler).
class RefTable {
 public:
  explicit RefTable(uint32_t log2_slots = 18) { reset(log2_slots); }
  void reset(uint32_t log2_slots) {
    bits_ = log2_slots;
    mask_ = (uint64_t{1} << bits_) - 1;
    slots_.assign(size_t{1} << bits_, Slot{0, kNil});
    size_ = 0;
  }
  uint32_t find(uint64_t ref) const {
    if (ref == 0) return kNil;  // the empty key: never stored
    for (uint64_t i = home(ref);; i = (i + 1) & mask_) {
      const Slot& s = slots_[i];
      if (s.ref == ref) return s.order;
      if (s.ref == 0) return kNil;
    }
  }
  // The value slot for a new ref, or nullptr if ref is 0 or already present: one
  // probe for the duplicate check and the insert. Valid until the next insert.
  uint32_t* insert_slot(uint64_t ref) {
    if (ref == 0) return nullptr;
    if ((size_ + 1) * 2 > slots_.size()) grow();
    for (uint64_t i = home(ref);; i = (i + 1) & mask_) {
      Slot& s = slots_[i];
      if (s.ref == ref) return nullptr;
      if (s.ref == 0) {
        s.ref = ref;
        ++size_;
        return &s.order;
      }
    }
  }
  // False if ref is 0 or already present.
  bool insert(uint64_t ref, uint32_t order) {
    if (ref == 0) return false;
    if ((size_ + 1) * 2 > slots_.size()) grow();
    for (uint64_t i = home(ref);; i = (i + 1) & mask_) {
      Slot& s = slots_[i];
      if (s.ref == ref) return false;
      if (s.ref == 0) {
        s = Slot{ref, order};
        ++size_;
        return true;
      }
    }
  }
  // Removes ref (present or not); backward-shift keeps every probe chain whole.
  void erase(uint64_t ref) {
    if (ref == 0) return;  // the empty key: never stored (an empty slot would match)
    uint64_t i = home(ref);
    while (slots_[i].ref != ref) {
      if (slots_[i].ref == 0) return;
      i = (i + 1) & mask_;
    }
    for (uint64_t j = (i + 1) & mask_;; j = (j + 1) & mask_) {
      if (slots_[j].ref == 0) break;
      const uint64_t h = home(slots_[j].ref);
      // Move j into the hole at i unless j's home lies cyclically in (i, j].
      const bool stays = (i <= j) ? (i < h && h <= j) : (i < h || h <= j);
      if (!stays) {
        slots_[i] = slots_[j];
        i = j;
      }
    }
    slots_[i] = Slot{0, kNil};
    --size_;
  }
  size_t size() const { return size_; }
  size_t slots() const { return slots_.size(); }
  uint32_t growths() const { return growths_; }

 private:
  struct Slot {
    uint64_t ref;
    uint32_t order;
  };
  uint64_t home(uint64_t ref) const { return (ref * 0x9E3779B97F4A7C15ull) >> (64 - bits_); }
  void grow() {
    std::vector<Slot> old;
    old.swap(slots_);
    ++growths_;
    reset(bits_ + 1);
    for (const Slot& s : old)
      if (s.ref) insert(s.ref, s.order);
  }
  std::vector<Slot> slots_;
  uint64_t mask_ = 0;
  uint32_t bits_ = 0;
  size_t size_ = 0;
  uint32_t growths_ = 0;
};

// Price -> level index for one side; best() is the best price's level.
// kBid: higher is better; otherwise lower is better.
template <bool kBid>
class SortedVecLevels {
 public:
  static constexpr const char* kName = "sorted_vector";
  // Level index at `price`, or make(price)'s new index inserted there.
  template <class Make>
  uint32_t find_or_add(uint32_t price, Make&& make) {
    // Most adds land near the touch: scan from the best end, then bisect.
    size_t i = v_.size();
    size_t scanned = 0;
    while (i > 0 && scanned < 8) {
      const Entry& e = v_[i - 1];
      if (e.price == price) return e.level;
      if (!better(e.price, price)) break;  // e is worse than price: insert after it
      --i;
      ++scanned;
    }
    if (scanned == 8 && i > 0) {
      // Entries [0, i) are sorted worse..better; find the first that is better than price.
      auto it = std::partition_point(v_.begin(), v_.begin() + static_cast<std::ptrdiff_t>(i),
                                     [&](const Entry& e) { return !better(e.price, price); });
      if (it != v_.begin() && std::prev(it)->price == price) return std::prev(it)->level;
      i = static_cast<size_t>(it - v_.begin());
    }
    const uint32_t lvl = make(price);
    v_.insert(v_.begin() + static_cast<std::ptrdiff_t>(i), Entry{price, lvl});
    return lvl;
  }
  void erase(uint32_t price) {
    for (size_t i = v_.size(); i > 0; --i) {
      if (v_[i - 1].price == price) {
        v_.erase(v_.begin() + static_cast<std::ptrdiff_t>(i - 1));
        return;
      }
      if (i + 8 < v_.size()) break;  // deep: bisect instead
    }
    auto it = std::partition_point(v_.begin(), v_.end(), [&](const Entry& e) {
      return !better(e.price, price) && e.price != price;
    });
    if (it != v_.end() && it->price == price) v_.erase(it);
  }
  uint32_t best() const { return v_.empty() ? kNil : v_.back().level; }
  size_t size() const { return v_.size(); }
  // Levels best first.
  template <class F>
  void for_each(F&& f) const {
    for (size_t i = v_.size(); i > 0; --i) f(v_[i - 1].level);
  }

 private:
  struct Entry {
    uint32_t price;
    uint32_t level;
  };
  static bool better(uint32_t a, uint32_t b) { return kBid ? a > b : a < b; }
  std::vector<Entry> v_;  // worst .. best
};

template <bool kBid>
class MapLevels {
 public:
  static constexpr const char* kName = "std_map";
  template <class Make>
  uint32_t find_or_add(uint32_t price, Make&& make) {
    auto it = m_.lower_bound(price);
    if (it != m_.end() && it->first == price) return it->second;
    const uint32_t lvl = make(price);
    m_.emplace_hint(it, price, lvl);
    return lvl;
  }
  void erase(uint32_t price) { m_.erase(price); }
  uint32_t best() const { return m_.empty() ? kNil : m_.begin()->second; }
  size_t size() const { return m_.size(); }
  template <class F>
  void for_each(F&& f) const {
    for (const auto& [p, l] : m_) f(l);
  }

 private:
  using Cmp = std::conditional_t<kBid, std::greater<uint32_t>, std::less<uint32_t>>;
  std::map<uint32_t, uint32_t, Cmp> m_;  // best first
};

template <template <bool> class L>
struct Book {
  L<true> bids;
  L<false> asks;
  uint64_t messages = 0;      // A F E C X D U naming this locate
  uint64_t adds = 0;          // A F
  uint8_t trading_state = 0;  // last 'H' state byte; 0 = none seen
};

}  // namespace itch
