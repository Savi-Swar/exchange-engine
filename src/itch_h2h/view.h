// The ITCH head-to-head (bench/predictions/2026-12-31-itch-h2h.md): what "the same books"
// means, and the one untimed walk of the input every process does first.
//
// A Digest is an order-sensitive hash of every book plus plain totals. Every arm emits its
// books in one canonical order, so two arms hold the same books exactly when their digests
// are equal:
//   locates ascending, only locates with at least one price level;
//   bids, then asks; each side's levels best price first;
//   View::L3         per level: price, shares, order count; then every order front to
//                    back: reference, shares left (CppTrader's L3 MarketManager);
//   View::L2Counted  per level: price; the best level also: shares and order count
//                    (CppTrader's optimized L2 variant keeps both per level);
//   View::L2         per level: price; the best level also: shares (its aggressive variant
//                    keeps no order count).
// The L2 views are what those variants expose through their public members: every level's
// price, and the level record only at the best price. Their orders are checked one by one
// by reference instead (for_each_live_order).
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "itch/handler.h"
#include "itch/itch.h"

namespace itch_h2h {

enum class View : uint8_t { L3, L2Counted, L2 };
inline const char* view_name(View v) {
  return v == View::L3 ? "l3" : v == View::L2Counted ? "l2_counted" : "l2";
}

struct Digest {
  uint64_t hash = 0x9E3779B97F4A7C15ull;
  uint64_t books = 0, levels = 0, orders = 0, shares = 0;

  void mix(uint64_t v) {
    hash = (hash ^ v) * 0xFF51AFD7ED558CCDull;
    hash ^= hash >> 32;
  }
  void book(uint64_t locate) {
    ++books;
    mix(0x1000000000000000ull + locate);
  }
  void side(uint64_t s, uint64_t n_levels) {
    levels += n_levels;
    mix(0x2000000000000000ull + (s << 48) + n_levels);
  }
  void level(uint64_t price) { mix(0x3000000000000000ull + price); }
  void level_totals(uint64_t level_shares, uint64_t level_orders) {
    mix(0x4000000000000000ull + level_shares);
    mix(0x5000000000000000ull + level_orders);
  }
  void order(uint64_t ref, uint64_t order_shares) {
    ++orders;
    shares += order_shares;
    mix(ref);
    mix(0x6000000000000000ull + order_shares);
  }
  bool operator==(const Digest&) const = default;
};

// This repo's books in view v.
template <class H>
Digest digest_of(const H& h, View v) {
  Digest d;
  for (uint32_t loc = 0; loc < 65536; ++loc) {
    const auto& b = h.book(static_cast<uint16_t>(loc));
    if (b.bids.size() + b.asks.size() == 0) continue;
    d.book(loc);
    auto side = [&](uint64_t s, const auto& levels) {
      d.side(s, levels.size());
      bool best = true;
      levels.for_each([&](uint32_t l) {
        const itch::Level& lv = h.level(l);
        d.level(lv.price);
        if (v == View::L3) {
          d.level_totals(lv.shares, lv.orders);
          h.for_each_order(
              l, [&](uint32_t i, const itch::Order& o) { d.order(h.ref_of(i), o.shares); });
        } else if (best) {
          d.level_totals(lv.shares, v == View::L2Counted ? lv.orders : 0);
        }
        best = false;
      });
    };
    side(0, b.bids);
    side(1, b.asks);
  }
  return d;
}

// f(ref, locate, side, price, shares) for every live order of this repo's books.
template <class H, class F>
void for_each_live_order(const H& h, F&& f) {
  for (uint32_t loc = 0; loc < 65536; ++loc) {
    const auto& b = h.book(static_cast<uint16_t>(loc));
    auto side = [&](const auto& levels) {
      levels.for_each([&](uint32_t l) {
        h.for_each_order(l, [&](uint32_t i, const itch::Order& o) {
          f(h.ref_of(i), o.locate, o.side, o.price, o.shares);
        });
      });
    };
    side(b.bids);
    side(b.asks);
  }
}

// One walk of the framing: counts, the largest locate and reference any book message
// names (the L2 variants index fixed arrays by both), and the byte offset after every
// `every` messages, so each arm can be fed the same slices and compared between them.
struct Scan {
  itch::FrameStats frames;
  std::array<uint64_t, 256> by_type{};
  uint64_t max_locate = 0;      // R and A F E C X D U
  uint64_t max_ref = 0;         // A F E C X D U, and U's new reference
  uint64_t max_price = 0;       // A F U
  uint64_t zero_price = 0;      // A F U with price 0
  uint64_t trailing_bytes = 0;  // a partial frame at the end
  std::vector<size_t> cut;      // slice ends: after every `every` messages, then the end
};

inline Scan scan(const uint8_t* p, size_t n, uint64_t every) {
  Scan s;
  size_t pos = 0;
  while (pos + 2 <= n) {
    const size_t len = itch::be16(p + pos);
    const size_t end = pos + 2 + len;
    if (end > n) break;
    const uint8_t* m = p + pos + 2;
    const uint8_t t = len ? m[0] : uint8_t{0};
    ++s.frames.messages;
    if (itch::kLength[t] == len && len) {
      ++s.by_type[t];
      if (itch::kBookType[t] || t == 'R')
        s.max_locate = std::max<uint64_t>(s.max_locate, itch::be16(m + 1));
      if (itch::kBookType[t]) {
        s.max_ref = std::max(s.max_ref, itch::be64(m + 11));
        uint64_t price = 0;
        bool priced = false;
        if (t == 'A' || t == 'F') {
          price = itch::be32(m + 32);
          priced = true;
        } else if (t == 'U') {
          s.max_ref = std::max(s.max_ref, itch::be64(m + 19));
          price = itch::be32(m + 31);
          priced = true;
        }
        if (priced) {
          s.max_price = std::max(s.max_price, price);
          s.zero_price += price == 0;
        }
      }
    } else if (itch::kLength[t] == 0) {
      ++s.frames.unknown;
    } else {
      ++s.frames.bad_length;
    }
    pos = end;
    if (every != 0 && s.frames.messages % every == 0) s.cut.push_back(pos);
  }
  s.frames.bytes = pos;
  s.trailing_bytes = n - pos;
  if (s.cut.empty() || s.cut.back() != pos) s.cut.push_back(pos);
  return s;
}

// A 64-bit sum of the input, taken before and after a parity run: CppTrader's Process()
// takes a non-const buffer, and a parser that wrote into it would change what the next
// arm reads.
inline uint64_t input_sum(const uint8_t* p, size_t n) {
  uint64_t h = 0x9E3779B97F4A7C15ull;
  size_t i = 0;
  for (; i + 8 <= n; i += 8) {
    uint64_t v;
    std::memcpy(&v, p + i, 8);
    h = (h ^ v) * 0xFF51AFD7ED558CCDull;
    h ^= h >> 29;
  }
  for (; i < n; ++i) h = (h ^ p[i]) * 0x100000001B3ull;
  return h;
}

}  // namespace itch_h2h
