// The book head-to-head's op streams (bench/predictions/2026-12-30-book-h2h.md).
//
// An op is the engine's 48-byte Message. Both arms apply the same ops; what each op did
// is reported back as an OpResult (rejected or not, its fills, a user cancel's quantity)
// and folded into a class: add (a New that traded nothing), match (a New that traded),
// cancel, replace, reject.
//
// rewrite_common() turns a stream into one both books can express the same way:
//   * every New gets an account of its own, so self-trade prevention never fires
//     (the engine still makes the comparison; the other book has no such rule);
//   * a Replace at the same price to a smaller size, which the engine applies in place
//     (queue position kept), becomes Cancel + New under the Replace's new id, because
//     Liquibook's replace always sends the order to the back. The New's size is the
//     new total less what the order had filled, read from a shadow engine.
// Every other op passes through unchanged. Status ops are dropped (the other book has none).
//
// make_phases() builds the per-op-type benches: adds that rest, cancels of those orders
// in a shuffled order, and IOC takers into a seeded book. make_ptlike() is a stream
// shaped like Liquibook's own perf test (adds on 10 prices a side that cross).
#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "exchange/engine.h"
#include "exchange/types.h"

namespace h2h {

using exchange::Message;
using exchange::MsgKind;
using exchange::Side;
using exchange::TimeInForce;

struct Fill {
  uint64_t maker = 0;
  uint64_t taker = 0;
  int64_t price = 0;
  int64_t qty = 0;
  bool operator==(const Fill&) const = default;
};

struct OpResult {
  bool rejected = false;
  uint32_t fills = 0;
  int64_t cancel_qty = -1;  // a user Cancel's cancelled quantity; -1 for every other op
};

enum class OpClass : uint8_t { Add = 0, Match = 1, Cancel = 2, Replace = 3, Reject = 4 };
inline constexpr size_t kClasses = 5;
inline const char* class_name(size_t c) {
  static const char* const names[kClasses] = {"add", "match", "cancel", "replace", "reject"};
  return c < kClasses ? names[c] : "?";
}

inline OpClass classify(const Message& m, const OpResult& r) {
  if (r.rejected) return OpClass::Reject;
  switch (m.kind) {
    case MsgKind::New:
      return r.fills ? OpClass::Match : OpClass::Add;
    case MsgKind::Cancel:
      return OpClass::Cancel;
    case MsgKind::Replace:
      return OpClass::Replace;
    case MsgKind::Status:
      break;
  }
  return OpClass::Reject;
}

// One resting order as a book reports it at the end: books compare equal when these
// lists match after a stable sort by (symbol, side, price), which keeps queue order.
struct Resting {
  uint32_t symbol = 0;
  uint8_t side = 0;
  int64_t price = 0;
  uint64_t id = 0;
  int64_t open = 0;
  bool operator==(const Resting&) const = default;
};

inline void sort_resting(std::vector<Resting>& v) {
  std::stable_sort(v.begin(), v.end(), [](const Resting& a, const Resting& b) {
    if (a.symbol != b.symbol) return a.symbol < b.symbol;
    if (a.side != b.side) return a.side < b.side;
    return a.price < b.price;
  });
}

// FNV-1a over fixed-width fields (no padding bytes).
struct Fnv {
  uint64_t h = 1469598103934665603ull;
  void u64(uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      h ^= (v >> (8 * i)) & 0xff;
      h *= 1099511628211ull;
    }
  }
  void fill(const Fill& f) {
    u64(f.maker);
    u64(f.taker);
    u64(static_cast<uint64_t>(f.price));
    u64(static_cast<uint64_t>(f.qty));
  }
  void resting(const Resting& r) {
    u64(r.symbol);
    u64(r.side);
    u64(static_cast<uint64_t>(r.price));
    u64(r.id);
    u64(static_cast<uint64_t>(r.open));
  }
};

inline bool load_flow(const std::string& path, std::vector<Message>& out, std::string& err) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) {
    err = path + ": cannot open";
    return false;
  }
  std::fseek(f, 0, SEEK_END);
  const long size = std::ftell(f);
  std::fseek(f, 0, SEEK_SET);
  if (size < 0 || size % static_cast<long>(sizeof(Message)) != 0) {
    std::fclose(f);
    err = path + ": size is not a whole number of 48-byte records";
    return false;
  }
  out.resize(static_cast<size_t>(size) / sizeof(Message));
  const size_t got = out.empty() ? 0 : std::fread(out.data(), sizeof(Message), out.size(), f);
  std::fclose(f);
  if (got != out.size()) {
    err = path + ": short read";
    return false;
  }
  return true;
}

inline size_t symbols_of(const std::vector<Message>& ops) {
  uint32_t top = 0;
  for (const Message& m : ops) top = std::max(top, m.symbol);
  return ops.empty() ? 0 : static_cast<size_t>(top) + 1;
}

struct RewriteStats {
  uint64_t in = 0;
  uint64_t out = 0;
  uint64_t accounts = 0;         // News given an account of their own
  uint64_t reduce_rewrites = 0;  // same-price smaller Replaces written as Cancel + New
  uint64_t status_dropped = 0;
};

inline std::vector<Message> rewrite_common(const std::vector<Message>& in, RewriteStats& st) {
  st = RewriteStats{};
  st.in = in.size();
  std::vector<Message> out;
  out.reserve(in.size() + in.size() / 16);
  exchange::FastEngine shadow(symbols_of(in));
#if H2H_ABLATE & 32
  {
    // Ablation A6: the shadow book uses the shared id table too, so size it before the first
    // apply. Every id the rewrite writes is one of the input's (untimed; the arm resets it).
    uint64_t top = 0;
    for (const Message& m : in) top = std::max({top, m.order_id, m.orig_order_id});
    h2h::set_direct_ids(top);
  }
#endif
  exchange::EventSink sink;
  uint32_t account = 0;
  auto push = [&](const Message& m) {
    out.push_back(m);
    sink.events.clear();
    shadow.apply(m, sink);
  };
  for (Message m : in) {
    switch (m.kind) {
      case MsgKind::Status:
        ++st.status_dropped;
        continue;
      case MsgKind::New:
        m.account = ++account;
        ++st.accounts;
        push(m);
        continue;
      case MsgKind::Cancel:
        push(m);
        continue;
      case MsgKind::Replace: {
        if (m.symbol < shadow.num_symbols()) {
          const exchange::Order* o = shadow.book(m.symbol).find(m.orig_order_id);
          if (o != nullptr && m.price == o->price && m.qty > o->filled &&
              m.qty - o->filled < o->remaining) {
            Message c{};
            c.kind = MsgKind::Cancel;
            c.symbol = m.symbol;
            c.order_id = m.orig_order_id;
            Message n{};
            n.kind = MsgKind::New;
            n.side = o->side;
            n.tif = TimeInForce::GTC;
            n.symbol = m.symbol;
            n.order_id = m.order_id;
            n.account = ++account;
            n.price = m.price;
            n.qty = m.qty - o->filled;
            ++st.accounts;
            ++st.reduce_rewrites;
            push(c);
            push(n);
            continue;
          }
        }
        push(m);
        continue;
      }
    }
  }
  st.out = out.size();
  return out;
}

// splitmix64: a small seeded generator, so the phase streams are the same everywhere.
struct Rng {
  uint64_t s;
  explicit Rng(uint64_t seed) : s(seed) {}
  uint64_t next() {
    uint64_t z = (s += 0x9e3779b97f4a7c15ull);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
    return z ^ (z >> 31);
  }
  uint64_t below(uint64_t n) { return next() % n; }  // n small: the bias is negligible
};

// A named run of ops. `fresh` starts it on new books; `timed` marks it for the clock.
struct Segment {
  std::string name;
  std::vector<Message> ops;
  bool fresh = true;
  bool timed = true;
};

struct PhaseSpec {
  size_t symbols = 4;
  size_t orders = 200000;  // resting adds (and the cancels of them)
  size_t takers = 50000;   // IOC takers into a book seeded with the same adds
  int64_t mid = 10000;
  int64_t spread_ticks = 100;  // passive offsets uniform in [0, spread_ticks)
  int64_t max_qty = 100;
  uint64_t seed = 1;
};

inline Message new_order(uint32_t sym, uint64_t id, Side side, TimeInForce tif, uint32_t account,
                         int64_t price, int64_t qty) {
  Message m{};
  m.kind = MsgKind::New;
  m.side = side;
  m.tif = tif;
  m.symbol = sym;
  m.order_id = id;
  m.account = account;
  m.price = price;
  m.qty = qty;
  return m;
}

// Four segments: "add" (resting adds, fresh, timed), "cancel" (every one of them, shuffled,
// timed), "seed" (the same adds again on fresh books, untimed), "match" (IOC takers that
// reach through the whole depth on one side, timed). Ids increase within each fresh run.
inline std::vector<Segment> make_phases(const PhaseSpec& p) {
  Rng rng(p.seed);
  std::vector<Message> adds;
  adds.reserve(p.orders);
  for (size_t i = 0; i < p.orders; ++i) {
    const uint32_t sym = static_cast<uint32_t>(rng.below(p.symbols));
    const Side side = rng.below(2) ? Side::Sell : Side::Buy;
    const int64_t off = static_cast<int64_t>(rng.below(static_cast<uint64_t>(p.spread_ticks)));
    const int64_t px = side == Side::Buy ? p.mid - 1 - off : p.mid + 1 + off;
    const int64_t qty = 1 + static_cast<int64_t>(rng.below(static_cast<uint64_t>(p.max_qty)));
    adds.push_back(
        new_order(sym, i + 1, side, TimeInForce::GTC, static_cast<uint32_t>(i + 1), px, qty));
  }
  std::vector<Message> cancels;
  cancels.reserve(p.orders);
  std::vector<uint64_t> ids(p.orders);
  for (size_t i = 0; i < p.orders; ++i) ids[i] = i + 1;
  for (size_t i = p.orders; i > 1; --i) std::swap(ids[i - 1], ids[rng.below(i)]);
  for (uint64_t id : ids) {
    Message c{};
    c.kind = MsgKind::Cancel;
    c.symbol = adds[id - 1].symbol;
    c.order_id = id;
    cancels.push_back(c);
  }
  std::vector<Message> takers;
  takers.reserve(p.takers);
  for (size_t i = 0; i < p.takers; ++i) {
    const uint32_t sym = static_cast<uint32_t>(rng.below(p.symbols));
    const Side side = rng.below(2) ? Side::Sell : Side::Buy;
    const int64_t px = side == Side::Buy ? p.mid + p.spread_ticks + 1 : p.mid - p.spread_ticks - 1;
    const int64_t qty = 1 + static_cast<int64_t>(rng.below(static_cast<uint64_t>(p.max_qty)));
    takers.push_back(new_order(sym, p.orders + i + 1, side, TimeInForce::IOC,
                               static_cast<uint32_t>(p.orders + i + 1), px, qty));
  }
  std::vector<Segment> s;
  s.push_back({"add", adds, true, true});
  s.push_back({"cancel", std::move(cancels), false, true});
  s.push_back({"seed", std::move(adds), true, false});
  s.push_back({"match", std::move(takers), false, true});
  return s;
}

// Liquibook's perf test's shape (test/perf/pt_order_book.cpp at the pin): orders alternate
// buy and sell, buys at 1880 + r, sells at 1884 + r (r in 0..9), qty 100 x (1..10), GTC,
// one symbol, so most of them cross. Drawn here with splitmix64, not the C library's rand().
inline std::vector<Message> make_ptlike(size_t n, uint64_t seed) {
  Rng rng(seed);
  std::vector<Message> v;
  v.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    const bool buy = i % 2 == 0;
    const int64_t px = static_cast<int64_t>(rng.below(10)) + (buy ? 1880 : 1884);
    const int64_t qty = (static_cast<int64_t>(rng.below(10)) + 1) * 100;
    v.push_back(new_order(0, i + 1, buy ? Side::Buy : Side::Sell, TimeInForce::GTC,
                          static_cast<uint32_t>(i + 1), px, qty));
  }
  return v;
}

// The largest id any op names, and how many News a run applies (the pool an arm needs).
inline uint64_t max_id(const std::vector<Segment>& segs) {
  uint64_t top = 0;
  for (const Segment& s : segs)
    for (const Message& m : s.ops) top = std::max({top, m.order_id, m.orig_order_id});
  return top;
}
inline size_t news(const std::vector<Segment>& segs) {
  size_t n = 0;
  for (const Segment& s : segs)
    for (const Message& m : s.ops) n += m.kind == MsgKind::New;
  return n;
}

}  // namespace h2h
