// A shard: a table of order books indexed by SymbolId, one sequence counter.
#pragma once

#include <memory>
#include <vector>

#include "exchange/event_sink.h"
#include "exchange/order_book.h"

namespace exchange {

template <class Book>
class Engine {
 public:
  Engine(size_t num_symbols, const BookConfig& cfg = BookConfig{}) {
    books_.reserve(num_symbols);
    for (size_t i = 0; i < num_symbols; ++i)
      books_.push_back(std::make_unique<Book>(static_cast<SymbolId>(i), cfg));
  }

  size_t num_symbols() const { return books_.size(); }
  Book& book(SymbolId s) { return *books_[s]; }

  void apply(const Message& m, EventSink& out) {
    if (m.symbol >= books_.size()) {
      out.rejected(m.symbol, m.order_id, RejectReason::UnknownSymbol);
      return;
    }
    books_[m.symbol]->apply(m, out);
  }

 private:
  std::vector<std::unique_ptr<Book>> books_;
};

using MapEngine = Engine<MapBook>;
using FastEngine = Engine<FastBook>;

}  // namespace exchange
