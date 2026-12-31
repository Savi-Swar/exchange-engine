// ITCH 5.0 -> engine Messages, in C++, for the book head-to-head (bench/predictions/
// 2026-12-30-book-h2h.md). A port of the mapping in tools/exchange_tools/itch.py
// (DESIGN.md 5.6), because D17 lets only the C++ harness read the BX day on a runner.
//
// map_itch() takes the decompressed day in memory (2-byte length before each message),
// picks the `top` stocks with the most add orders (A + F; ties by ticker, byte order),
// and writes the same 48-byte records as the converter, record for record:
//   A, F -> New GTC limit at price/tick, account 1 + reference % 1000
//   E, C -> New IOC from the opposite side at the resting order's price, account 0
//   X    -> Replace down to the remaining size (qty = remaining + executed), new id;
//           an X that removes every share is a Cancel
//   D    -> Cancel
//   U    -> Replace with a new id (qty = new shares + executed), except same price and a
//           smaller size, written as Cancel + New; an unrepresentable new price is a Cancel
// Engine ids come from one counter starting at 1. Prices off the tick or outside
// [kMinPrice, kMaxPrice] are skipped and the order tracked without an id. The converter's
// byte-equality on the real day is checked on the Mac (scripts/book_h2h_native_check.sh);
// the unit tests build every message by hand.
//
// Only aggregates leave this file's caller: the record vector stays in memory.
#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <deque>
#include <string>
#include <unordered_map>
#include <vector>

#include "exchange/types.h"
#include "itch/itch.h"
#include "itch/load.h"

namespace h2h {

inline constexpr int64_t kMinPrice = 1;
inline constexpr int64_t kMaxPrice = int64_t{1} << 16;
inline constexpr uint64_t kMaxEngineId = (uint64_t{1} << 48) - 1;
inline constexpr uint32_t kTakerAccount = 0;

// Aggregate counts of one mapping (no per-stock or per-order data).
struct ItchMapStats {
  uint64_t messages = 0;
  uint64_t records = 0;
  uint64_t news = 0, cancels = 0, replaces = 0, takers = 0;
  uint64_t other_symbol = 0;
  uint64_t unknown_ref = 0, duplicate_ref = 0, zero_shares = 0;
  uint64_t price_off_tick = 0, price_out_of_range = 0, not_represented = 0;
  uint64_t replace_as_cancel = 0, replace_as_new = 0, replace_as_cancel_new = 0;
  uint64_t cancel_to_zero = 0, exec_exceeds_remaining = 0, add_without_directory = 0;
  uint64_t peak_live = 0, live_at_end = 0, engine_ids_used = 0;
  size_t symbols = 0;
};

namespace detail {

inline std::string ticker(const uint8_t* raw) {
  size_t n = 8;
  while (n > 0 && raw[n - 1] == ' ') --n;
  return std::string(reinterpret_cast<const char*>(raw), n);
}

// Locate code -> ticker, from R messages and the stock field of add orders.
class Directory {
 public:
  Directory() : ticker_of_(65536), known_(65536, 0) {}
  // False on a conflict (a locate with two tickers, or a ticker with two locates).
  bool learn(uint16_t locate, const uint8_t* raw, std::string& err) {
    const std::string t = ticker(raw);
    if (!known_[locate] && !locate_of_.count(t)) {
      ticker_of_[locate] = t;
      known_[locate] = 1;
      locate_of_[t] = locate;
      return true;
    }
    if (!known_[locate] || ticker_of_[locate] != t) {
      err = "stock locate " + std::to_string(locate) + " has two tickers, or a ticker two locates";
      return false;
    }
    return true;
  }
  bool known(uint16_t locate) const { return known_[locate] != 0; }
  const std::string& ticker_of(uint16_t locate) const { return ticker_of_[locate]; }

 private:
  std::deque<std::string> ticker_of_;
  std::vector<uint8_t> known_;
  std::unordered_map<std::string, uint16_t> locate_of_;
};

struct Counter {
  Directory dir;
  std::vector<uint64_t> adds = std::vector<uint64_t>(65536, 0);
  std::string err;
  bool ok = true;
  void on(itch::View v) {
    if (!ok) return;
    const uint8_t t = v.type();
    if (t == 'A' || t == 'F') {
      const uint16_t loc = v.locate();
      if (!dir.known(loc)) ok = dir.learn(loc, itch::AddOrder{v.p}.stock(), err);
      ++adds[loc];
    } else if (t == 'R') {
      ok = dir.learn(v.locate(), itch::StockDirectory{v.p}.stock(), err);
    }
  }
  void on_unknown(uint8_t) { ok = false, err = "unknown message type"; }
  void on_bad_length(uint8_t) { ok = false, err = "message length not the spec's"; }
};

// One live order: side, price in ticks (0: not represented), shares left, engine id
// (0: not represented), shares executed so far.
struct Live {
  uint8_t side = 0;
  int64_t px = 0;
  uint64_t rem = 0;
  uint64_t id = 0;
  uint64_t ex = 0;
};

constexpr int kUnseen = -2, kNotChosen = -1;

struct Converter {
  std::unordered_map<std::string, int> index;  // ticker -> symbol
  uint32_t tick = 100;
  Directory dir;
  std::vector<int> sel = std::vector<int>(65536, kUnseen);
  std::unordered_map<uint64_t, Live> orders;
  uint64_t next_id = 1;
  std::vector<exchange::Message>* out = nullptr;
  ItchMapStats* st = nullptr;
  std::string err;
  bool ok = true;

  int learn(uint16_t loc, const uint8_t* raw) {
    if (!dir.learn(loc, raw, err)) {
      ok = false;
      return kNotChosen;
    }
    const auto it = index.find(dir.ticker_of(loc));
    sel[loc] = it == index.end() ? kNotChosen : it->second;
    return sel[loc];
  }

  void emit(exchange::MsgKind k, uint8_t side, exchange::TimeInForce tif, int s, uint64_t id,
            uint64_t orig, uint32_t account, int64_t price, int64_t qty) {
    exchange::Message m{};
    m.kind = k;
    m.side = static_cast<exchange::Side>(side);
    m.tif = tif;
    m.symbol = static_cast<exchange::SymbolId>(s);
    m.order_id = id;
    m.orig_order_id = orig;
    m.account = account;
    m.price = price;
    m.qty = qty;
    out->push_back(m);
    ++st->records;
  }
  void cancel(int s, uint64_t id) {
    emit(exchange::MsgKind::Cancel, 0, exchange::TimeInForce::GTC, s, id, 0, 0, 0, 0);
    ++st->cancels;
  }
  void add(int s, uint8_t side, uint64_t ref_for_account, int64_t px, uint64_t shares) {
    emit(exchange::MsgKind::New, side, exchange::TimeInForce::GTC, s, next_id, 0,
         static_cast<uint32_t>(1 + ref_for_account % 1000), px, static_cast<int64_t>(shares));
    ++st->news;
  }
  void peak() { st->peak_live = std::max<uint64_t>(st->peak_live, orders.size()); }

  void on(itch::View v) {
    if (!ok) return;
    const uint8_t t = v.type();
    switch (t) {
      case 'A':
      case 'F': {
        const uint16_t loc = v.locate();
        const itch::AddOrder a{v.p};
        int s = sel[loc];
        if (s < 0) {
          if (s == kUnseen) {
            s = learn(loc, a.stock());
            ++st->add_without_directory;
            if (!ok) return;
          }
          if (s < 0) {
            ++st->other_symbol;
            return;
          }
        }
        const uint8_t sb = a.side();
        if (sb != 'B' && sb != 'S') {
          ok = false;
          err = "add order with an unknown buy/sell indicator";
          return;
        }
        const uint8_t side = sb == 'B' ? 0 : 1;
        const uint64_t ref = a.ref();
        const uint32_t shares = a.shares();
        if (orders.count(ref)) {
          ++st->duplicate_ref;
          return;
        }
        if (shares == 0) {
          ++st->zero_shares;
          return;
        }
        const uint32_t price = a.price();
        const int64_t px = price / tick;
        Live o;
        o.side = side;
        o.rem = shares;
        if (price % tick) {
          ++st->price_off_tick;
        } else if (px < kMinPrice || px > kMaxPrice) {
          ++st->price_out_of_range;
        } else {
          add(s, side, ref, px, shares);
          o.px = px;
          o.id = next_id++;
        }
        orders[ref] = o;
        peak();
        return;
      }
      case 'D': {
        const int s = sel[v.locate()];
        if (s < 0) {
          ++st->other_symbol;
          return;
        }
        const auto it = orders.find(itch::OrderDelete{v.p}.ref());
        if (it == orders.end()) {
          ++st->unknown_ref;
          return;
        }
        const uint64_t eid = it->second.id;
        orders.erase(it);
        if (!eid) {
          ++st->not_represented;
          return;
        }
        cancel(s, eid);
        return;
      }
      case 'U': {
        const int s = sel[v.locate()];
        if (s < 0) {
          ++st->other_symbol;
          return;
        }
        const itch::OrderReplace u{v.p};
        const uint64_t orig = u.orig_ref(), nref = u.new_ref();
        const uint32_t shares = u.shares(), price = u.price();
        const auto it = orders.find(orig);
        if (it == orders.end()) {
          ++st->unknown_ref;
          return;
        }
        if (nref != orig && orders.count(nref)) {
          ++st->duplicate_ref;
          return;
        }
        const Live was = it->second;
        orders.erase(it);
        if (shares == 0) {
          if (was.id) {
            cancel(s, was.id);
            ++st->replace_as_cancel;
          } else {
            ++st->zero_shares;
          }
          return;
        }
        const int64_t px = price / tick;
        const bool off = price % tick != 0;
        if (off || px < kMinPrice || px > kMaxPrice) {
          if (was.id) {
            cancel(s, was.id);
            ++st->replace_as_cancel;
          } else if (off) {
            ++st->price_off_tick;
          } else {
            ++st->price_out_of_range;
          }
          Live o;
          o.side = was.side;
          o.rem = shares;
          orders[nref] = o;
          return;
        }
        uint64_t ex = was.ex;
        if (!was.id) {
          add(s, was.side, nref, px, shares);
          ++st->replace_as_new;
          ex = 0;
        } else if (px == was.px && shares < was.rem) {
          cancel(s, was.id);
          add(s, was.side, nref, px, shares);
          ++st->replace_as_cancel_new;
          ex = 0;
        } else {
          emit(exchange::MsgKind::Replace, 0, exchange::TimeInForce::GTC, s, next_id, was.id, 0, px,
               static_cast<int64_t>(shares + ex));
          ++st->replaces;
        }
        Live o;
        o.side = was.side;
        o.px = px;
        o.rem = shares;
        o.id = next_id++;
        o.ex = ex;
        orders[nref] = o;
        return;
      }
      case 'E':
      case 'C': {
        const int s = sel[v.locate()];
        if (s < 0) {
          ++st->other_symbol;
          return;
        }
        uint64_t ref;
        uint32_t shares;
        if (t == 'E') {
          const itch::OrderExecuted e{v.p};
          ref = e.ref();
          shares = e.shares();
        } else {
          const itch::OrderExecutedWithPrice c{v.p};
          ref = c.ref();
          shares = c.shares();
        }
        const auto it = orders.find(ref);
        if (it == orders.end()) {
          ++st->unknown_ref;
          return;
        }
        if (shares == 0) {
          ++st->zero_shares;
          return;
        }
        Live& o = it->second;
        uint64_t sh = shares;
        if (sh > o.rem) {
          ++st->exec_exceeds_remaining;
          sh = o.rem;
        }
        if (o.id) {
          emit(exchange::MsgKind::New, static_cast<uint8_t>(o.side ^ 1), exchange::TimeInForce::IOC,
               s, next_id++, 0, kTakerAccount, o.px, static_cast<int64_t>(sh));
          ++st->takers;
        } else {
          ++st->not_represented;
        }
        if (sh == o.rem) {
          orders.erase(it);
        } else {
          o.rem -= sh;
          o.ex += sh;
        }
        return;
      }
      case 'X': {
        const int s = sel[v.locate()];
        if (s < 0) {
          ++st->other_symbol;
          return;
        }
        const itch::OrderCancel x{v.p};
        const auto it = orders.find(x.ref());
        if (it == orders.end()) {
          ++st->unknown_ref;
          return;
        }
        const uint32_t shares = x.shares();
        if (shares == 0) {
          ++st->zero_shares;
          return;
        }
        Live& o = it->second;
        if (shares >= o.rem) {
          const uint64_t eid = o.id;
          orders.erase(it);
          if (eid) {
            cancel(s, eid);
            ++st->cancel_to_zero;
          } else {
            ++st->not_represented;
          }
          return;
        }
        o.rem -= shares;
        if (!o.id) {
          ++st->not_represented;
          o.ex = 0;  // as the converter: an unrepresented order keeps side, price, shares left
          return;
        }
        emit(exchange::MsgKind::Replace, 0, exchange::TimeInForce::GTC, s, next_id, o.id, 0, o.px,
             static_cast<int64_t>(o.rem + o.ex));
        ++st->replaces;
        o.id = next_id++;
        return;
      }
      case 'R':
        learn(v.locate(), itch::StockDirectory{v.p}.stock());
        return;
      default:
        return;
    }
  }
  void on_unknown(uint8_t) { ok = false, err = "unknown message type"; }
  void on_bad_length(uint8_t) { ok = false, err = "message length not the spec's"; }
};

}  // namespace detail

namespace detail {

// The `top` tickers of a finished counting pass, by add orders (A + F), ties by ticker in
// byte order.
inline bool rank_top(const Counter& c, size_t top, std::deque<std::string>& out, std::string& err) {
  std::vector<std::pair<uint64_t, std::string>> ranked;
  for (size_t loc = 0; loc < 65536; ++loc)
    if (c.adds[loc]) ranked.emplace_back(c.adds[loc], c.dir.ticker_of(static_cast<uint16_t>(loc)));
  std::sort(ranked.begin(), ranked.end(), [](const auto& a, const auto& b) {
    return a.first != b.first ? a.first > b.first : a.second < b.second;
  });
  if (top < 1 || top > ranked.size()) {
    err = "top " + std::to_string(top) + ": the file has add orders for " +
          std::to_string(ranked.size()) + " ticker(s)";
    return false;
  }
  out.clear();
  for (size_t i = 0; i < top; ++i) out.push_back(ranked[i].second);
  return true;
}

}  // namespace detail

// The `top` tickers by add orders (A + F), ties by ticker in byte order: one counting pass.
inline bool top_tickers(const uint8_t* buf, size_t n, size_t top, std::deque<std::string>& out,
                        std::string& err) {
  detail::Counter c;
  itch::FrameStats fs;
  const size_t used = itch::parse(buf, n, c, fs);
  if (!c.ok) {
    err = c.err;
    return false;
  }
  if (used != n) {
    err = "the input ends inside a message";
    return false;
  }
  return detail::rank_top(c, top, out, err);
}

namespace detail {

inline bool start_conversion(Converter& c, const std::deque<std::string>& tickers, uint32_t tick,
                             std::vector<exchange::Message>& out, ItchMapStats& st,
                             std::string& err) {
  if (tickers.empty() || tick < 1) {
    err = "no tickers, or a tick below 1";
    return false;
  }
  for (size_t i = 0; i < tickers.size(); ++i) {
    if (!c.index.emplace(tickers[i], static_cast<int>(i)).second) {
      err = "a ticker is listed twice";
      return false;
    }
  }
  c.tick = tick;
  c.out = &out;
  c.st = &st;
  st = ItchMapStats{};
  st.symbols = tickers.size();
  out.clear();
  return true;
}

inline bool finish_conversion(Converter& c, ItchMapStats& st, uint64_t messages, bool whole,
                              std::string& err) {
  st.messages = messages;
  if (!c.ok) {
    err = c.err;
    return false;
  }
  if (!whole) {
    err = "the input ends inside a message";
    return false;
  }
  if (c.next_id - 1 > kMaxEngineId) {
    err = "ran out of engine ids below 2^48";
    return false;
  }
  st.live_at_end = c.orders.size();
  st.engine_ids_used = c.next_id - 1;
  return true;
}

}  // namespace detail

// The conversion pass for the given tickers (symbols 0..k-1 in that order).
inline bool map_itch_tickers(const uint8_t* buf, size_t n, const std::deque<std::string>& tickers,
                             uint32_t tick, std::vector<exchange::Message>& out, ItchMapStats& st,
                             std::string& err) {
  detail::Converter c;
  if (!detail::start_conversion(c, tickers, tick, out, st, err)) return false;
  itch::FrameStats fs;
  const size_t used = itch::parse(buf, n, c, fs);
  return detail::finish_conversion(c, st, fs.messages, used == n, err);
}

inline bool map_itch(const uint8_t* buf, size_t n, size_t top, uint32_t tick,
                     std::vector<exchange::Message>& out, ItchMapStats& st, std::string& err) {
  std::deque<std::string> tickers;
  if (!top_tickers(buf, n, top, tickers, err)) return false;
  return map_itch_tickers(buf, n, tickers, tick, out, st, err);
}

// The same two passes over a file streamed in chunks of `chunk` bytes (itch::stream_file), so
// a day too large to hold in memory (the Nasdaq day, D30) is never loaded whole: the counting
// pass, then the conversion of the chosen tickers. `tickers` gets the chosen tickers in symbol
// order. A test checks it writes what map_itch writes from the whole buffer.
inline bool map_itch_file(const std::string& path, size_t top, uint32_t tick,
                          std::vector<exchange::Message>& out, ItchMapStats& st,
                          std::deque<std::string>& tickers, std::string& err,
                          size_t chunk = size_t{1} << 24) {
  detail::Counter count;
  itch::FrameStats fs1;
  size_t left = 0;
  if (!itch::stream_file(
          path, chunk, [&](const uint8_t* p, size_t n) { return itch::parse(p, n, count, fs1); },
          &left, err))
    return false;
  if (!count.ok) {
    err = count.err;
    return false;
  }
  if (left != 0) {
    err = "the input ends inside a message";
    return false;
  }
  if (!detail::rank_top(count, top, tickers, err)) return false;
  detail::Converter c;
  if (!detail::start_conversion(c, tickers, tick, out, st, err)) return false;
  itch::FrameStats fs2;
  if (!itch::stream_file(
          path, chunk, [&](const uint8_t* p, size_t n) { return itch::parse(p, n, c, fs2); }, &left,
          err))
    return false;
  return detail::finish_conversion(c, st, fs2.messages, left == 0, err);
}

}  // namespace h2h
