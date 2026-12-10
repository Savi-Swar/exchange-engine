// Market data: level-2 book deltas and trade ticks derived from the event
// stream, outside the matching core (so the event log and its hashes are
// untouched). The builder consumes each (Message, events) pair the engine
// produced, keeps per-level totals (the order an event is about comes from the
// book's per-event Owner, not from a copy kept here), and emits
// fixed-size binary updates that a UDP publisher or a gRPC stream fans out.
// It also serves a snapshot of the current levels for late subscribers.
#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <vector>

#include "exchange/event_sink.h"
#include "exchange/order_book.h"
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
  explicit MarketDataBuilder(size_t num_symbols) : books_(num_symbols) {}

  // Consume the engine's events for one inbound message; appends updates.
  // `owners` is the book's owner of each event (EventSink::owners, through
  // RiskEngine::owners()), indexed like `ev`: it gives the side, price and
  // remaining of the order an event is about, so the builder keeps no per-order
  // state of its own, only the per-level totals.
  void on_events(const Message& m, const Event* ev, size_t n, OwnerSpan owners,
                 std::vector<MdUpdate>& out) {
    for (size_t i = 0; i < n; ++i) {
      const Event& e = ev[i];
      const Owner* w = owners.at(i);
      switch (e.type) {
        case EventType::Accepted:
          // Register the taker; whether it rests is known after the trades and
          // cancels that follow in this batch, so it is added to a level only if
          // it is still live at the end (see below).
          pending_ = Pending{e.symbol, m.side, m.price, e.qty, true};
          pending_id_ = e.id1;
          break;
        case EventType::Trade:
          // The maker (resting) side loses e.qty at e.price.
          if (w) change_level(e.symbol, w->side, e.price, -e.qty, e.seq, out);
          if (pending_.valid && e.id2 == pending_id_) pending_.remaining -= e.qty;
          out.push_back(MdUpdate{MdType::Trade, e.aux, 0, e.symbol, e.seq, e.price, e.qty});
          break;
        case EventType::Cancelled:
          if (pending_.valid && e.id1 == pending_id_) {
            pending_.valid = false;  // IOC / market remainder never rested
            break;
          }
          if (w) change_level(e.symbol, w->side, w->price, -e.qty, e.seq, out);
          break;
        case EventType::Replaced:
          if (!w) break;
          // The original leaves its level; the replacement re-enters like a new
          // order with the new id: new total minus what the original had filled.
          change_level(e.symbol, w->side, w->price, -w->remaining, e.seq, out);
          pending_ = Pending{e.symbol, w->side, e.price, e.qty - w->filled, true};
          pending_id_ = e.id2;
          break;
        case EventType::Rejected:
        case EventType::Status:  // a query: the book did not change
          break;
      }
    }
    // Whatever is left of the inbound (or replaced) order rests.
    if (pending_.valid && pending_.remaining > 0 && pending_.price != 0)
      change_level(pending_.symbol, pending_.side, pending_.price, pending_.remaining,
                   n ? ev[n - 1].seq : 0, out);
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

  Qty level(SymbolId sym, Side side, Price p) const {
    const auto& m = side == Side::Buy ? books_[sym].bids : books_[sym].asks;
    auto it = m.find(p);
    return it == m.end() ? 0 : it->second;
  }
  size_t levels() const {
    size_t n = 0;
    for (const auto& b : books_) n += b.bids.size() + b.asks.size();
    return n;
  }
  bool operator==(const MarketDataBuilder& o) const {
    if (last_seq_ != o.last_seq_ || books_.size() != o.books_.size()) return false;
    for (size_t s = 0; s < books_.size(); ++s)
      if (books_[s].bids != o.books_[s].bids || books_[s].asks != o.books_[s].asks) return false;
    return true;
  }

  // ---- state image (Raft snapshots) ----
  // The levels are the sums of the resting orders' remaining quantities, which
  // the engine's image already holds, so the image keeps only the last sequence
  // number; the restorer rebuilds the levels from the restored books with
  // add_resting(), one call per resting order.
  void save(StateWriter& w) const { w.put(last_seq_); }
  bool load(StateReader& r) {
    if (levels() != 0) return false;
    last_seq_ = r.get<SeqNo>();
    return r.ok();
  }
  void add_resting(SymbolId sym, Side side, Price p, Qty remaining) {
    auto& m = side == Side::Buy ? books_[sym].bids : books_[sym].asks;
    m[p] += remaining;
  }

  // The version 2 image (one record per live order) for replicas not yet
  // upgraded, written from the resting orders the caller passes symbol by
  // symbol; and its reader, which only returns the records so the restorer can
  // check them against the books (a v2 image was written from the builder's own
  // per-order map, which had to agree with the book).
  struct LiveV2 {
    OrderId id;
    SymbolId symbol;
    Side side;
    Price price;
    Qty remaining;
    Qty total;
  };
  template <class RestingBySymbol>  // f(sym) -> std::vector<Order>
  void save_v2(StateWriter& w, RestingBySymbol f) const {
    std::vector<std::vector<Order>> by(books_.size());
    uint64_t n = 0;
    for (size_t s = 0; s < books_.size(); ++s) {
      by[s] = f(static_cast<SymbolId>(s));
      std::sort(by[s].begin(), by[s].end(),
                [](const Order& a, const Order& b) { return a.id < b.id; });
      n += by[s].size();
    }
    w.put(last_seq_);
    w.put<uint64_t>(n);
    for (size_t s = 0; s < books_.size(); ++s)
      for (const Order& o : by[s]) {
        w.put(o.id);
        w.put(static_cast<SymbolId>(s));
        w.put(o.side);
        w.put(o.price);
        w.put(o.remaining);
        w.put(o.filled + o.remaining);
      }
  }
  bool load_v2(StateReader& r, std::vector<LiveV2>& live) {
    if (levels() != 0) return false;
    last_seq_ = r.get<SeqNo>();
    for (uint64_t n = r.count(8 + 4 + 1 + 8 + 8 + 8); n > 0; --n) {
      LiveV2 l{};
      l.id = r.get<OrderId>();
      l.symbol = r.get<SymbolId>();
      l.side = r.get<Side>();
      l.price = r.get<Price>();
      l.remaining = r.get<Qty>();
      l.total = r.get<Qty>();
      if (!r.ok() || l.symbol >= books_.size() || static_cast<uint8_t>(l.side) > 1) return false;
      live.push_back(l);
    }
    return r.ok();
  }

 private:
  struct Pending {
    SymbolId symbol = 0;
    Side side = Side::Buy;
    Price price = 0;
    Qty remaining = 0;
    bool valid = false;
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
  Pending pending_;
  OrderId pending_id_ = 0;
  SeqNo last_seq_ = 0;
};

}  // namespace exchange
