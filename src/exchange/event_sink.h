#pragma once

#include <vector>

#include "exchange/ablate.h"
#include "exchange/types.h"

namespace exchange {

// Who owned the order an event is about, as the book knew it when it emitted
// the event. Not part of the 48-byte event log: a consumer that needs it (the
// risk layer) points EventSink::owners at a vector for one apply() call, and
// gets one Owner per event, so it never has to keep its own per-order index.
//   Accepted:  the taker; remaining = its qty.
//   Trade:     the maker; remaining = what is left of it after this fill.
//   Cancelled: the cancelled order (or the taker's remainder).
//   Replaced:  the original order; remaining, filled and price from before the replace.
//   Rejected:  for a Replace, the order it names when that order rests; otherwise
//              none (known = false: an unknown id, a New, a Cancel).
// The server routes executions and the market-data builder keeps its levels from
// these, so neither keeps a per-order index of its own.
struct Owner {
  AccountId account = 0;
  Side side = Side::Buy;
  Qty remaining = 0;
  Qty filled = 0;
  Price price = 0;
  bool known = false;  // false: no order (Owner{} default), true: every own() call
};

// The owners of a contiguous run of events: owners[k] belongs to
// events[begin + k]. at(i) is null for an event outside the run or with no owner.
struct OwnerSpan {
  const Owner* owners = nullptr;
  size_t begin = 0;
  size_t n = 0;
  bool covers(size_t i) const { return i >= begin && i - begin < n; }
  const Owner* at(size_t i) const {
    if (!covers(i)) return nullptr;
    const Owner* w = owners + (i - begin);
    return w->known ? w : nullptr;
  }
};

// Collects events for one apply() call or one whole replay. Stamps the shard
// sequence number so the event log is totally ordered.
class EventSink {
 public:
  std::vector<Event> events;
  std::vector<Owner>* owners = nullptr;  // see Owner; null (the default) costs one branch

  SeqNo next_seq() const { return seq_ + 1; }
  void set_last_seq(SeqNo s) { seq_ = s; }  // restoring a state image

#if H2H_ABLATE & 16
  bool drop = false;  // ablation A5: stamp the seq, keep no event
#endif
  void push(Event e) {
    e.seq = ++seq_;
#if H2H_ABLATE & 16
    if (drop) return;
#endif
    events.push_back(e);
    if (owners != nullptr) owners->push_back(Owner{});
  }
  // The book calls this right after an emit when tracking(); building the
  // Owner only then keeps the untracked path as cheap as before.
  bool tracking() const { return owners != nullptr; }
  void own(Owner who) { owners->back() = who; }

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

  void status(SymbolId sym, OrderId id, OrderState st, Price price, Qty remaining,
              SeqNo oldest_retained) {
    push(Event{EventType::Status, static_cast<uint8_t>(st), 0, sym, 0, id, oldest_retained, price,
               remaining});
  }

  void clear() { events.clear(); }

 private:
  SeqNo seq_ = 0;
};

}  // namespace exchange
