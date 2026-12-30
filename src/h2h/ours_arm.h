// This repo's matching core as one arm of the book head-to-head: an Engine (books by
// symbol) and its EventSink, unchanged. apply() is the timed path; apply_checked() also
// reads back what the op did from the events, for the parity gate.
#pragma once

#include <cstddef>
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

  void reset(size_t symbols, [[maybe_unused]] uint64_t max_id, size_t /*news*/) {
#if H2H_ABLATE & 32
    h2h::set_direct_ids(max_id);  // ablation A6: one table for every book, sized here
#endif
#if H2H_ABLATE & 64
    exchange::BookConfig cfg;
    // ablation A7: a small id map and order pool to start. Since 2026-12-30 the id map's
    // 1,024 start is the default (BookConfig::initial_ids), so on this build A7 differs
    // from the base build in the pool only; at the attribution's pin it set both.
    cfg.initial_orders = 1024;
    engine_ = std::make_unique<EngineT>(symbols, cfg);
#else
    engine_ = std::make_unique<EngineT>(symbols);
#endif
    sink_ = exchange::EventSink{};
    sink_.events.reserve(2 * kFlush);
    events_ = 0;
  }

#if H2H_ABLATE & 128
  // Ablation A8: the harness names the segment it is applying, and apply() prefetches the
  // id-map slot of the op kPrefetchAhead later (an oracle no live book has).
  static constexpr size_t kPrefetchAhead = 8;
  void segment(const std::vector<Message>& ops) {
    seg_ = ops.data();
    seg_end_ = ops.data() + ops.size();
  }
#endif

  void apply(const Message& m) {
#if H2H_ABLATE & 16
    sink_.drop = true;  // ablation A5: the timed path keeps no event
#endif
#if H2H_ABLATE & 128
    if (&m >= seg_ && &m < seg_end_ && seg_end_ - &m > static_cast<ptrdiff_t>(kPrefetchAhead)) {
      const Message& f = (&m)[kPrefetchAhead];
      // order_id: a New's or Replace's fresh id (the duplicate check's probe), a Cancel's own
      if (f.symbol < engine_->num_symbols()) engine_->book(f.symbol).prefetch_id(f.order_id);
    }
#endif
    engine_->apply(m, sink_);
    if (sink_.events.size() >= kFlush) {
      events_ += sink_.events.size();
      sink_.events.clear();
    }
  }

  OpResult apply_checked(const Message& m, std::vector<Fill>* fills) {
#if H2H_ABLATE & 16
    sink_.drop = false;  // the hash pass sees every event
#endif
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
#if H2H_ABLATE & 128
  const Message* seg_ = nullptr;
  const Message* seg_end_ = nullptr;
#endif
};

}  // namespace h2h
