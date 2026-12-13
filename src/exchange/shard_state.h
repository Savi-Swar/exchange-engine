// A shard's state machine step, and a second copy of the state machine that a
// replicated server keeps on its image thread (replica.h, DESIGN.md 17.3).
//
// `apply_state` is the part of the server's apply that changes state: the risk
// engine and its books, the event sequence and the market-data builder. The
// server calls it for every message and then does its side effects (logs, feeds,
// drop copy) from the sink and the updates it leaves. `ShardCopy` calls the same
// function, so a copy fed the same committed messages holds the same state, and
// its image is the image the server itself would write at that index.
#pragma once

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "exchange/market_data.h"
#include "exchange/risk.h"
#include "exchange/shard_image.h"
#include "exchange/types.h"

namespace exchange {

// One message against the state machine. Leaves the message's events in `sink`
// and its market-data updates in `upd` (both cleared first).
template <class Eng>
void apply_state(const ShardLayout& layout, RiskEngine<Eng>& engine, MarketDataBuilder& md,
                 EventSink& sink, std::vector<MdUpdate>& upd, const Message& m) {
  sink.clear();
  engine.clear_owners(0);  // apply() refills it; a message it never sees has none
  if (!shard_owns(m.symbol, layout.shard, layout.shards, layout.symbols)) {
    sink.rejected(m.symbol, m.order_id, RejectReason::UnknownSymbol);
  } else {
    engine.apply(m, sink);
  }
  upd.clear();
  md.on_events(m, sink.events.data(), sink.events.size(), engine.owners(), upd);
}

// The state machine alone: no logs, feeds or subscribers. Owned by one thread.
template <class Eng>
class ShardCopy {
 public:
  ShardCopy(const ShardLayout& layout, RiskLimits risk, const BookConfig& book, int image_version)
      : layout_(layout),
        risk_(risk),
        book_(book),
        image_version_(image_version),
        engine_(layout.symbols, risk, book),
        md_(layout.symbols) {}

  void apply(const Message& m) {
    apply_state(layout_, engine_, md_, sink_, upd_, m);
    ++messages_;
    events_ += sink_.events.size();
  }

  // The image the server writes (Service::snapshot) for the same state.
  std::string image() {
    return write_shard_image(image_version_, layout_, engine_, md_,
                             ShardCounters{sink_.next_seq() - 1, messages_, events_});
  }

  // Replaces the state with an image; on failure the state is unchanged.
  bool restore(const std::string& image, std::string* why) {
    RiskEngine<Eng> engine(layout_.symbols, risk_, book_);
    MarketDataBuilder md(layout_.symbols);
    ShardCounters c;
    if (!read_shard_image(image, layout_, engine, md, c, why)) return false;
    engine_ = std::move(engine);
    md_ = std::move(md);
    sink_ = EventSink{};
    sink_.set_last_seq(c.seq);
    messages_ = c.messages;
    events_ = c.events;
    return true;
  }

  uint64_t messages() const { return messages_; }

 private:
  ShardLayout layout_;
  RiskLimits risk_;
  BookConfig book_;
  int image_version_;
  RiskEngine<Eng> engine_;
  MarketDataBuilder md_;
  EventSink sink_;
  std::vector<MdUpdate> upd_;
  uint64_t messages_ = 0, events_ = 0;
};

}  // namespace exchange
