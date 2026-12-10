// FROZEN copy of the version 2 shard image as the server wrote it at 5bafb78,
// before the per-order copies were folded into the book: the server's own_ map
// (tracked from the message and event stream exactly as route_executions did)
// and MarketDataBuilderV2's live orders. Test-only: the migration tests write
// genuine v2 images with it, optionally with records tampered, and check that
// the current reader migrates them or refuses them. Do not change.
#pragma once

#include <algorithm>
#include <string>
#include <unordered_map>
#include <vector>

#include "exchange/market_data.h"
#include "exchange/risk.h"
#include "exchange/shard_image.h"
#include "exchange/state_io.h"
#include "legacy/market_data_v2.h"

namespace exchange::legacy {

struct OwnV2 {
  AccountId account;
  Qty total;
  Qty filled;
};

// route_executions' own_ bookkeeping at 5bafb78, without the routing.
class OwnTrackerV2 {
 public:
  explicit OwnTrackerV2(size_t symbols) : own_(symbols) {}

  void track(const Message& m, const Event* ev, size_t n) {
    if (m.symbol >= own_.size()) return;
    auto& own = own_[m.symbol];
    for (size_t i = 0; i < n; ++i) {
      const Event& e = ev[i];
      switch (e.type) {
        case EventType::Accepted:
          own[e.id1] = OwnV2{m.account, e.qty, 0};
          break;
        case EventType::Trade:
          for (OrderId id : {e.id1, e.id2}) {
            auto it = own.find(id);
            if (it != own.end() && (it->second.filled += e.qty) >= it->second.total) own.erase(it);
          }
          break;
        case EventType::Cancelled: {
          auto it = own.find(e.id1);
          if (it != own.end()) own.erase(it);
          break;
        }
        case EventType::Replaced: {
          auto it = own.find(e.id1);
          if (it != own.end()) {
            own[e.id2] = OwnV2{it->second.account, e.qty, it->second.filled};
            own.erase(it);
          }
          break;
        }
        case EventType::Rejected:
        case EventType::Status:
          break;
      }
    }
  }
  std::vector<std::unordered_map<OrderId, OwnV2>>& maps() { return own_; }

 private:
  std::vector<std::unordered_map<OrderId, OwnV2>> own_;
};

// MarketDataBuilderV2::save() decoded into its records, so a test can tamper.
struct MdV2 {
  SeqNo last_seq = 0;
  std::vector<MarketDataBuilder::LiveV2> live;
};
inline MdV2 decode_md_v2(const MarketDataBuilderV2& md) {
  StateWriter w;
  md.save(w);
  const std::string s = w.take();
  StateReader r(s);
  MdV2 out;
  out.last_seq = r.get<SeqNo>();
  for (uint64_t n = r.count(8 + 4 + 1 + 8 + 8 + 8); n > 0; --n) {
    MarketDataBuilder::LiveV2 l{};
    l.id = r.get<OrderId>();
    l.symbol = r.get<SymbolId>();
    l.side = r.get<Side>();
    l.price = r.get<Price>();
    l.remaining = r.get<Qty>();
    l.total = r.get<Qty>();
    out.live.push_back(l);
  }
  return out;
}

// The server's snapshot() at 5bafb78, field for field.
template <class Eng>
std::string write_image_v2(const ShardLayout& layout, RiskEngine<Eng>& engine, const MdV2& md,
                           const ShardCounters& c,
                           const std::vector<std::unordered_map<OrderId, OwnV2>>& own) {
  StateWriter w;
  w.put(kImageMagicV2);
  w.put(layout.shard);
  w.put(layout.shards);
  w.put(layout.symbols);
  engine.save(w);
  w.put(md.last_seq);
  w.put<uint64_t>(md.live.size());
  for (const auto& l : md.live) {
    w.put(l.id);
    w.put(l.symbol);
    w.put(l.side);
    w.put(l.price);
    w.put(l.remaining);
    w.put(l.total);
  }
  w.put(c.seq);
  w.put(c.messages);
  w.put(c.events);
  for (const auto& m : own) {
    std::vector<OrderId> ids;
    for (const auto& kv : m) ids.push_back(kv.first);
    std::sort(ids.begin(), ids.end());
    w.put<uint64_t>(ids.size());
    for (OrderId id : ids) {
      const OwnV2& o = m.at(id);
      w.put(id);
      w.put(o.account);
      w.put(o.total);
      w.put(o.filled);
    }
  }
  return w.take();
}

}  // namespace exchange::legacy
