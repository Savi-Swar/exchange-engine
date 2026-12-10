// A shard's whole state machine as one image (Raft snapshots, restart from the
// replica's own snapshot): the risk engine with its books, the market-data
// builder, and the event and log counters.
//
// Version 3 (magic "EEXIMAG3", written by default): the books hold everything
// per order; market data keeps only its last sequence number and the restorer
// rebuilds its levels from the books.
//
// Version 2 ("EEXIMAG2", builds before the per-order copies were folded into
// the book): market data stored every live order and the server stored an
// ownership record per resting order. It is still read, through a migration
// that checks those records against the restored books and fails on any
// difference, and still written with --image-version 2, from the books, for
// replicas not yet upgraded (an old build refuses a version 3 image and stops).
#pragma once

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "exchange/market_data.h"
#include "exchange/risk.h"
#include "exchange/state_io.h"

namespace exchange {

inline constexpr uint64_t kImageMagicV2 = 0x3247414D49584545ull;  // "EEXIMAG2"
inline constexpr uint64_t kImageMagicV3 = 0x3347414D49584545ull;  // "EEXIMAG3"

struct ShardLayout {
  uint32_t shard = 0, shards = 1, symbols = 0;
};

struct ShardCounters {
  SeqNo seq = 0;  // last event sequence number
  uint64_t messages = 0;
  uint64_t events = 0;
};

template <class Eng>
std::string write_shard_image(int version, const ShardLayout& layout, RiskEngine<Eng>& engine,
                              const MarketDataBuilder& md, const ShardCounters& c) {
  StateWriter w;
  w.put(version == 2 ? kImageMagicV2 : kImageMagicV3);
  w.put(layout.shard);
  w.put(layout.shards);
  w.put(layout.symbols);
  engine.save(w);
  auto resting = [&](SymbolId s) { return engine.engine().book(s).resting(); };
  if (version == 2)
    md.save_v2(w, resting);
  else
    md.save(w);
  w.put(c.seq);
  w.put(c.messages);
  w.put(c.events);
  if (version == 2) {
    // The ownership records: id, account, total, filled per resting order,
    // symbol by symbol, ids ascending.
    for (uint32_t s = 0; s < layout.symbols; ++s) {
      std::vector<Order> v = resting(static_cast<SymbolId>(s));
      std::sort(v.begin(), v.end(), [](const Order& a, const Order& b) { return a.id < b.id; });
      w.put<uint64_t>(v.size());
      for (const Order& o : v) {
        w.put(o.id);
        w.put(o.account);
        w.put(o.filled + o.remaining);
        w.put(o.filled);
      }
    }
  }
  return w.take();
}

// Reads an image into empty `engine` and `md`. False, with the reason in *why,
// on anything it cannot read or, for version 2, on any record that disagrees
// with the restored books.
template <class Eng>
bool read_shard_image(const std::string& image, const ShardLayout& layout, RiskEngine<Eng>& engine,
                      MarketDataBuilder& md, ShardCounters& c, std::string* why) {
  auto fail = [&](const char* reason) {
    if (why) *why = reason;
    return false;
  };
  StateReader r(image);
  const uint64_t magic = r.get<uint64_t>();
  if (magic != kImageMagicV2 && magic != kImageMagicV3)
    return fail("not a shard image of a version this build reads (2 or 3)");
  if (r.get<uint32_t>() != layout.shard || r.get<uint32_t>() != layout.shards ||
      r.get<uint32_t>() != layout.symbols)
    return fail("image of another shard layout");
  if (!engine.load(r)) return fail("engine section does not parse");
  std::vector<MarketDataBuilder::LiveV2> live;
  if (magic == kImageMagicV3 ? !md.load(r) : !md.load_v2(r, live))
    return fail("market-data section does not parse");
  c.seq = r.get<SeqNo>();
  c.messages = r.get<uint64_t>();
  c.events = r.get<uint64_t>();

  // The books' resting orders, by symbol and id.
  std::vector<std::unordered_map<OrderId, Order>> rest(layout.symbols);
  for (uint32_t s = 0; s < layout.symbols; ++s)
    for (const Order& o : engine.engine().book(static_cast<SymbolId>(s)).resting())
      rest[s].emplace(o.id, o);

  if (magic == kImageMagicV2) {
    // Market data's live orders: exactly the resting orders, field for field,
    // each once. Count and membership alone would pass one order recorded twice
    // in place of another; the old reader refused a repeated id, so this does.
    std::vector<size_t> seen(layout.symbols, 0);
    std::vector<std::unordered_set<OrderId>> ids(layout.symbols);
    for (const auto& l : live) {
      if (!ids[l.symbol].insert(l.id).second)
        return fail("v2 market data: the same live order twice");
      auto it = rest[l.symbol].find(l.id);
      if (it == rest[l.symbol].end())
        return fail("v2 market data: a live order that is not resting");
      const Order& o = it->second;
      if (o.side != l.side || o.price != l.price || o.remaining != l.remaining ||
          l.total - l.remaining != o.filled)
        return fail("v2 market data: a live order that differs from the book");
      ++seen[l.symbol];
    }
    for (uint32_t s = 0; s < layout.symbols; ++s)
      if (seen[s] != rest[s].size())
        return fail("v2 market data: a resting order with no live record");
    // Ownership records: exactly the resting orders, each once, same account
    // and fill.
    for (uint32_t s = 0; s < layout.symbols; ++s) {
      std::unordered_set<OrderId> own_ids;
      const uint64_t n = r.count(8 + 4 + 8 + 8);
      if (n != rest[s].size()) return fail("v2 ownership: not one record per resting order");
      for (uint64_t k = 0; k < n; ++k) {
        const OrderId id = r.get<OrderId>();
        const AccountId account = r.get<AccountId>();
        const Qty total = r.get<Qty>(), filled = r.get<Qty>();
        if (!r.ok()) return fail("v2 ownership section does not parse");
        if (!own_ids.insert(id).second) return fail("v2 ownership: the same order twice");
        auto it = rest[s].find(id);
        if (it == rest[s].end())
          return fail("v2 ownership: a record for an order that is not resting");
        const Order& o = it->second;
        if (o.account != account || o.filled != filled || total - filled != o.remaining)
          return fail("v2 ownership: a record that differs from the book");
      }
    }
  }
  if (!r.ok() || !r.done()) return fail("image is truncated or has trailing bytes");
  for (uint32_t s = 0; s < layout.symbols; ++s)
    for (const auto& kv : rest[s])
      md.add_resting(static_cast<SymbolId>(s), kv.second.side, kv.second.price,
                     kv.second.remaining);
  return true;
}

}  // namespace exchange
