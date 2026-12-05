// Market data: level-2 book deltas and trade ticks derived from the event
// stream, outside the matching core (so the event log and its hashes are
// untouched). The builder consumes each (Message, events) pair the engine
// produced, keeps a shadow of live orders and per-level totals, and emits
// fixed-size binary updates that a UDP publisher or a gRPC stream fans out.
// It also serves a snapshot of the current levels for late subscribers.
#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <unordered_map>
#include <vector>

#include "exchange/state_io.h"
#include "exchange/types.h"

namespace exchange {

enum class MdType : uint8_t { Level = 0, Trade = 1, Snapshot = 2, Heartbeat = 3 };

// 32 bytes, little-endian, one per update.
struct MdUpdate {
  MdType type;
  uint8_t side;  // Level: Side; Trade: aggressor side
  uint16_t flags;
  SymbolId symbol;
  SeqNo seq;     // engine event sequence that caused this update
  Price price;
  Qty qty;       // Level: new total at that price (0 = level removed); Trade: size
};
static_assert(sizeof(MdUpdate) == 32);

class MarketDataBuilder {
 public:
  explicit MarketDataBuilder(size_t num_symbols) : books_(num_symbols), live_(num_symbols) {}

  // Consume the engine's events for one inbound message; appends updates.
  void on_events(const Message& m, const Event* ev, size_t n, std::vector<MdUpdate>& out) {
    for (size_t i = 0; i < n; ++i) {
      const Event& e = ev[i];
      switch (e.type) {
        case EventType::Accepted:
          // Register the taker; whether it rests is known after the trades and
          // cancels that follow in this batch, so we add it to a level only if
          // it is still live at the end (see flush below).
          pending_ = Live{e.symbol, m.side, m.price, e.qty, true, e.qty};
          pending_id_ = e.id1;
          break;
        case EventType::Trade: {
          // Maker (resting) side loses e.qty at e.price.
          auto& lv = live_[e.symbol];
          auto it = lv.find(e.id1);
          if (it != lv.end()) {
            it->second.remaining -= e.qty;
            change_level(e.symbol, it->second.side, e.price, -e.qty, e.seq, out);
            if (it->second.remaining <= 0) lv.erase(it);
          }
          if (pending_.valid && e.id2 == pending_id_) pending_.remaining -= e.qty;
          out.push_back(MdUpdate{MdType::Trade, e.aux, 0, e.symbol, e.seq, e.price, e.qty});
          break;
        }
        case EventType::Cancelled: {
          if (pending_.valid && e.id1 == pending_id_) {
            pending_.valid = false;  // IOC / market remainder never rested
            break;
          }
          auto& lv = live_[e.symbol];
          auto it = lv.find(e.id1);
          if (it != lv.end()) {
            change_level(e.symbol, it->second.side, it->second.price, -it->second.remaining, e.seq,
                         out);
            lv.erase(it);
          }
          break;
        }
        case EventType::Replaced: {
          auto& lv = live_[e.symbol];
          auto it = lv.find(e.id1);
          if (it == lv.end()) break;
          Live old = it->second;
          lv.erase(it);
          change_level(e.symbol, old.side, old.price, -old.remaining, e.seq, out);
          // The replaced order re-enters like a new order with the new id: its
          // remaining is new total minus what the old one had filled, which the
          // engine knows but we don't track; we only know old.remaining and the
          // new total. Filled so far = tracked_total - old.remaining.
          Qty filled = old.total - old.remaining;
          pending_ = Live{e.symbol, old.side, e.price, e.qty - filled, true, e.qty};
          pending_id_ = e.id2;
          break;
        }
        case EventType::Rejected:
        case EventType::Status:  // a query: the book did not change
          break;
      }
    }
    // Whatever is left of the inbound (or replaced) order rests.
    if (pending_.valid && pending_.remaining > 0 && pending_.price != 0) {
      Live l = pending_;
      live_[l.symbol][pending_id_] = l;
      change_level(l.symbol, l.side, l.price, l.remaining, n ? ev[n - 1].seq : 0, out);
    }
    pending_.valid = false;
  }

  // Current levels for a symbol, best first, as Level updates (type Snapshot).
  void snapshot(SymbolId sym, size_t depth, std::vector<MdUpdate>& out) const {
    if (sym >= books_.size()) return;
    const auto& b = books_[sym];
    size_t k = 0;
    for (auto it = b.bids.rbegin(); it != b.bids.rend() && k < depth; ++it, ++k)
      out.push_back(MdUpdate{MdType::Snapshot, static_cast<uint8_t>(Side::Buy), 0, sym, last_seq_,
                             it->first, it->second});
    k = 0;
    for (auto it = b.asks.begin(); it != b.asks.end() && k < depth; ++it, ++k)
      out.push_back(MdUpdate{MdType::Snapshot, static_cast<uint8_t>(Side::Sell), 0, sym, last_seq_,
                             it->first, it->second});
  }

  // Test helpers.
  Qty level(SymbolId sym, Side side, Price p) const {
    const auto& m = side == Side::Buy ? books_[sym].bids : books_[sym].asks;
    auto it = m.find(p);
    return it == m.end() ? 0 : it->second;
  }
  size_t live_orders() const {
    size_t n = 0;
    for (const auto& lv : live_) n += lv.size();
    return n;
  }

  // ---- state image (Raft snapshots) ----
  // The L2 totals are the sums of the live orders' remaining quantities, so
  // only the live orders and the last sequence number are stored.
  // Records go symbol by symbol, ids ascending within a symbol, so equal
  // states give equal bytes.
  void save(StateWriter& w) const {
    w.put(last_seq_);
    w.put<uint64_t>(live_orders());
    std::vector<OrderId> ids;
    for (const auto& lv : live_) {
      ids.clear();
      for (const auto& kv : lv) ids.push_back(kv.first);
      std::sort(ids.begin(), ids.end());
      for (OrderId id : ids) {
        const Live& l = lv.at(id);
        w.put(id);
        w.put(l.symbol);
        w.put(l.side);
        w.put(l.price);
        w.put(l.remaining);
        w.put(l.total);
      }
    }
  }

  bool load(StateReader& r) {
    if (live_orders() != 0) return false;
    last_seq_ = r.get<SeqNo>();
    for (uint64_t n = r.count(8 + 4 + 1 + 8 + 8 + 8); n > 0; --n) {
      const OrderId id = r.get<OrderId>();
      Live l{};
      l.symbol = r.get<SymbolId>();
      l.side = r.get<Side>();
      l.price = r.get<Price>();
      l.remaining = r.get<Qty>();
      l.total = r.get<Qty>();
      l.valid = true;
      if (!r.ok() || l.symbol >= books_.size()) return false;
      if (!live_[l.symbol].emplace(id, l).second) return false;  // the same order twice
      auto& m = l.side == Side::Buy ? books_[l.symbol].bids : books_[l.symbol].asks;
      m[l.price] += l.remaining;
    }
    return r.ok();
  }

 private:
  struct Live {
    SymbolId symbol = 0;
    Side side = Side::Buy;
    Price price = 0;
    Qty remaining = 0;
    bool valid = false;
    Qty total = 0;  // original total qty (for replace bookkeeping)
  };
  struct L2 {
    std::map<Price, Qty> bids, asks;
  };


  void change_level(SymbolId sym, Side side, Price p, Qty delta, SeqNo seq,
                    std::vector<MdUpdate>& out) {
    auto& m = side == Side::Buy ? books_[sym].bids : books_[sym].asks;
    Qty& total = m[p];
    total += delta;
    Qty now = total;
    if (total <= 0) m.erase(p);
    last_seq_ = std::max(last_seq_, seq);
    out.push_back(MdUpdate{MdType::Level, static_cast<uint8_t>(side), 0, sym, seq, p,
                           now < 0 ? 0 : now});
  }

  std::vector<L2> books_;
  // Live orders per symbol, by order id (ids are unique per symbol only; SDK
  // ids repeat across symbols, so a combined key would collide).
  std::vector<std::unordered_map<OrderId, Live>> live_;
  Live pending_;
  OrderId pending_id_ = 0;
  SeqNo last_seq_ = 0;
};

}  // namespace exchange
