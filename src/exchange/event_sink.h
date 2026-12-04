#pragma once

#include <vector>

#include "exchange/types.h"

namespace exchange {

// Collects events for one apply() call or one whole replay. Stamps the shard
// sequence number so the event log is totally ordered.
class EventSink {
 public:
  std::vector<Event> events;

  SeqNo next_seq() const { return seq_ + 1; }
  void set_last_seq(SeqNo s) { seq_ = s; }  // restoring a state image

  void push(Event e) {
    e.seq = ++seq_;
    events.push_back(e);
  }

  void accepted(SymbolId sym, OrderId id, Price price, Qty qty) {
    push(Event{EventType::Accepted, 0, 0, sym, 0, id, 0, price, qty});
  }
  void rejected(SymbolId sym, OrderId id, RejectReason r) {
    push(Event{EventType::Rejected, static_cast<uint8_t>(r), 0, sym, 0, id, 0, 0, 0});
  }
  void trade(SymbolId sym, OrderId maker, OrderId taker, Price price, Qty qty, Side aggressor) {
    push(Event{EventType::Trade, static_cast<uint8_t>(aggressor), 0, sym, 0, maker, taker, price,
               qty});
  }
  void cancelled(SymbolId sym, OrderId id, Qty remaining, CancelReason r) {
    push(Event{EventType::Cancelled, static_cast<uint8_t>(r), 0, sym, 0, id, 0, 0, remaining});
  }
  void replaced(SymbolId sym, OrderId orig, OrderId now, Price price, Qty qty) {
    push(Event{EventType::Replaced, 0, 0, sym, 0, orig, now, price, qty});
  }

  void clear() { events.clear(); }

 private:
  SeqNo seq_ = 0;
};

}  // namespace exchange
