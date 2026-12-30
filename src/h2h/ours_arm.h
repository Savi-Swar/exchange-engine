// This repo's matching core as one arm of the book head-to-head: an Engine (books by
// symbol) and its EventSink, unchanged. apply() is the timed path; apply_checked() also
// reads back what the op did from the events, for the parity gate.
#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include "exchange/engine.h"
#include "h2h/stream.h"

namespace h2h {

template <class EngineT>
class OursArm {
 public:
  // The sink's events are dropped every kFlush ops on the timed path (a server writes
  // them out; here they are only counted), so its vector stays in cache.
  static constexpr size_t kFlush = 4096;

  void reset(size_t symbols, uint64_t /*max_id*/, size_t /*news*/) {
    engine_ = std::make_unique<EngineT>(symbols);
    sink_ = exchange::EventSink{};
    sink_.events.reserve(2 * kFlush);
    events_ = 0;
  }

  void apply(const Message& m) {
    engine_->apply(m, sink_);
    if (sink_.events.size() >= kFlush) {
      events_ += sink_.events.size();
      sink_.events.clear();
    }
  }

  OpResult apply_checked(const Message& m, std::vector<Fill>* fills) {
    const size_t mark = sink_.events.size();
    engine_->apply(m, sink_);
    OpResult r;
    for (size_t i = mark; i < sink_.events.size(); ++i) {
      const exchange::Event& e = sink_.events[i];
      switch (e.type) {
        case exchange::EventType::Trade:
          ++r.fills;
          if (fills) fills->push_back(Fill{e.id1, e.id2, e.price, e.qty});
          break;
        case exchange::EventType::Rejected:
          r.rejected = true;
          break;
        case exchange::EventType::Cancelled:
          if (e.aux == static_cast<uint8_t>(exchange::CancelReason::User)) r.cancel_qty = e.qty;
          break;
        default:
          break;
      }
    }
    if (sink_.events.size() >= kFlush) {
      events_ += sink_.events.size();
      sink_.events.clear();
    }
    return r;
  }

  std::vector<Resting> book() {
    std::vector<Resting> v;
    for (size_t s = 0; s < engine_->num_symbols(); ++s) {
      for (const exchange::Order& o : engine_->book(static_cast<exchange::SymbolId>(s)).resting())
        v.push_back(Resting{static_cast<uint32_t>(s), static_cast<uint8_t>(o.side), o.price, o.id,
                            o.remaining});
    }
    sort_resting(v);
    return v;
  }

  uint64_t events() const { return events_ + sink_.events.size(); }

 private:
  std::unique_ptr<EngineT> engine_;
  exchange::EventSink sink_;
  uint64_t events_ = 0;
};

}  // namespace h2h
