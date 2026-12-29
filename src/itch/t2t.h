// Tick-to-trade harness pieces (DECISIONS.md D13 to D18 and D31; README "Tick to trade"): the toy
// strategy, the order it sends, the per-packet work of the handler thread with its
// stamps, CPU placement from the SMT topology, the round schedule, and a synthetic
// feed for tests and the dry run. itch_t2t (t2t_main.cpp) adds the sockets and threads.
//
// The six stamps, in the order a triggering message passes them:
//   1 packet received  recv() returned the MoldUDP64 packet holding the message
//   2 message start    the handler thread is about to decode the message
//   3 book updated     the handler has applied it to the book
//   4 decision made    the strategy has decided its order (in the strategy thread for
//                      the ring arm, after the hop; in the handler thread inline)
//   5 order encoded    the order's bytes are ready to send
//   6 order sent       sendto() returned
// In-process figures (handler and strategy cost) use stamps 1 to 5. 5 to 6 is the
// kernel's send path, and the loopback figure (the sender's stamp before it sent the
// packet, to the order receiver's stamp after recv() of the order) is kernel context.
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <random>
#include <string>
#include <vector>

#include "exchange/handoff.h"
#include "itch/handler.h"
#include "itch/itch.h"
#include "itch/mold.h"

namespace itch {

// ---------------------------------------------------------------- the order out

// A toy order (not OUCH): 32 bytes, big-endian, so the strategy pays for an encode.
//   0 kind ('O' new, 'U' replace), 1 side ('B'), 2 locate (2), 4 price (4),
//   8 shares (4), 12 order id (8), 20 packet sequence that triggered it (8), 28 zero (4)
inline constexpr size_t kOrderBytes = 32;

struct OrderOut {
  uint8_t kind = 'O';
  uint8_t side = 'B';
  uint16_t locate = 0;
  uint32_t price = 0;
  uint32_t shares = 0;
  uint64_t id = 0;
  uint64_t pkt_seq = 0;
  bool operator==(const OrderOut&) const = default;
};

inline void encode_order(const OrderOut& o, uint8_t* p) {
  p[0] = o.kind;
  p[1] = o.side;
  put_be16(p + 2, o.locate);
  for (int i = 0; i < 4; ++i) p[4 + i] = static_cast<uint8_t>(o.price >> (24 - 8 * i));
  for (int i = 0; i < 4; ++i) p[8 + i] = static_cast<uint8_t>(o.shares >> (24 - 8 * i));
  put_be64(p + 12, o.id);
  put_be64(p + 20, o.pkt_seq);
  std::memset(p + 28, 0, 4);
}

inline OrderOut decode_order(const uint8_t* p) {
  OrderOut o;
  o.kind = p[0];
  o.side = p[1];
  o.locate = be16(p + 2);
  o.price = be32(p + 4);
  o.shares = be32(p + 8);
  o.id = be64(p + 12);
  o.pkt_seq = be64(p + 20);
  return o;
}

// ---------------------------------------------------------------- the strategy

// What the handler thread hands the strategy when the watched stock's touch moves.
struct Signal {
  uint64_t t_packet = 0;  // stamp 1
  uint64_t t_start = 0;   // stamp 2
  uint64_t t_book = 0;    // stamp 3
  uint64_t pkt_seq = 0;
  uint32_t bid = 0;  // 0: no bid
  uint32_t ask = 0;  // 0: no ask
  uint16_t locate = 0;
};

// Quote one tick (one cent, 100 in ITCH price units) inside the best bid when the spread
// is at least two ticks, else join the best bid; 100 shares; a replace of the live quote
// after the first. No bid: no order. The decision is deliberately cheap next to decode
// and book (D15).
struct Strategy {
  static constexpr uint32_t kTick = 100;
  bool live = false;
  uint64_t next_id = 1;
  bool decide(const Signal& s, OrderOut& o) {
    if (s.bid == 0) return false;
    uint32_t px = s.bid;
    if (s.ask && s.ask >= s.bid + 2 * kTick) px = s.bid + kTick;
    o = OrderOut{
        static_cast<uint8_t>(live ? 'U' : 'O'), 'B', s.locate, px, 100, next_id++, s.pkt_seq};
    live = true;
    return true;
  }
};

// Watches one stock's touch in the handler's book; fires when the best bid or ask price
// changes (a size change at the same prices does not fire).
template <class H>
struct TouchWatch {
  uint16_t locate = 0;
  uint32_t bid = 0, ask = 0;
  bool check(const H& h, uint32_t& b, uint32_t& a) {
    const auto& book = h.book(locate);
    const uint32_t lb = book.bids.best(), la = book.asks.best();
    b = lb == kNil ? 0 : h.level(lb).price;
    a = la == kNil ? 0 : h.level(la).price;
    if (b == bid && a == ask) return false;
    bid = b;
    ask = a;
    return true;
  }
};

// ---------------------------------------------------------------- the handler thread's work

// Applies one packet's message blocks to `h`, stamping each message before and after
// the handler (stamps 2 and 3, `clock()` returns ticks) and recording the difference in
// `per_msg`; when a book message of the watched stock moves its touch, calls
// emit(Signal). Returns the messages applied, or -1 if the blocks do not fit the packet.
template <class H, class Clock, class Hist, class Emit>
long apply_packet(H& h, const uint8_t* p, size_t n, uint16_t count, uint64_t t_packet,
                  uint64_t pkt_seq, TouchWatch<H>& w, Clock&& clock, Hist& per_msg, Emit&& emit) {
  size_t pos = 0;
  for (uint16_t k = 0; k < count; ++k) {
    if (pos + 2 > n) return -1;
    const size_t len = be16(p + pos);
    if (pos + 2 + len > n) return -1;
    const uint8_t* m = p + pos + 2;
    pos += 2 + len;
    const uint8_t t = len ? m[0] : uint8_t{0};
    if (kLength[t] != len || !len) {
      len ? h.on_bad_length(t) : h.on_unknown(t);
      continue;
    }
    const uint64_t t2 = clock();
    h.on(View{m});
    const uint64_t t3 = clock();
    per_msg.record(t3 - t2);
    if (kBookType[t] && be16(m + 1) == w.locate) {
      uint32_t b, a;
      if (w.check(h, b, a)) emit(Signal{t_packet, t2, t3, pkt_seq + k, b, a, w.locate});
    }
  }
  return count;
}

// ---------------------------------------------------------------- CPU placement

// "0,2" or "0-1" or "0-1,4" -> {0, 2} etc. (the kernel's cpulist format).
inline std::vector<int> parse_cpulist(const std::string& s) {
  std::vector<int> out;
  size_t i = 0;
  while (i < s.size()) {
    size_t j = s.find(',', i);
    if (j == std::string::npos) j = s.size();
    const std::string part = s.substr(i, j - i);
    const size_t dash = part.find('-');
    if (!part.empty() && part.find_first_not_of("0123456789-\n ") == std::string::npos) {
      if (dash == std::string::npos) {
        out.push_back(std::stoi(part));
      } else {
        const int a = std::stoi(part.substr(0, dash)), b = std::stoi(part.substr(dash + 1));
        for (int c = a; c <= b; ++c) out.push_back(c);
      }
    }
    i = j + 1;
  }
  std::sort(out.begin(), out.end());
  out.erase(std::unique(out.begin(), out.end()), out.end());
  return out;
}

// Where each thread runs. The scored pairing (the prediction): handler and strategy on
// different physical cores; the sender and the order receiver on the handler core's
// SMT sibling, or on a third core when the CPUs have no siblings. ok = false when the
// topology cannot give that (one physical core, or no CPU left for the sender).
// `send` is the ring_send arm's send thread: the strategy core's SMT sibling, -1 when
// that core has no sibling (the ring_send arm then has no valid placement, send_ok).
struct Placement {
  bool ok = false;
  int handler = -1, strategy = -1, sender = -1, send = -1;
  bool send_ok = false;
  std::string why;
};

// `siblings[c]` is CPU c's thread_siblings_list (CPUs sharing its physical core),
// for each online CPU c in `cpus`.
inline Placement place(const std::vector<int>& cpus,
                       const std::vector<std::vector<int>>& siblings) {
  Placement p;
  std::vector<std::vector<int>> cores;  // each physical core's CPUs, first seen first
  for (size_t i = 0; i < cpus.size(); ++i) {
    std::vector<int> s = siblings[i];
    if (s.empty()) s = {cpus[i]};
    if (std::find(cores.begin(), cores.end(), s) == cores.end()) cores.push_back(s);
  }
  if (cores.size() < 2) {
    p.why = "fewer than 2 physical cores";
    return p;
  }
  p.handler = cores[0][0];
  p.strategy = cores[1][0];
  if (cores[1].size() > 1) p.send = cores[1][1];
  if (cores[0].size() > 1) {
    p.sender = cores[0][1];
  } else if (cores.size() > 2) {
    p.sender = cores[2][0];
  } else {
    p.why = "no CPU left for the sender";
    return p;
  }
  p.ok = true;
  p.send_ok = p.send >= 0;
  return p;
}

// ---------------------------------------------------------------- the schedule

// kRing: the strategy thread decides, encodes and sends. kRingSend (prediction 3, a
// changed ring arm): the strategy thread decides and encodes, then hands the order's
// bytes through a second ring to a send thread, which sends it.
enum class Arm : uint8_t { kInline, kRing, kRingSend };
inline const char* arm_name(Arm a) {
  return a == Arm::kInline ? "inline" : a == Arm::kRing ? "ring" : "ring_send";
}

struct Pass {
  Arm arm;
  int round;          // -2 warm-up (not recorded), -1 the A/A round, 0.. scored rounds
  bool inline_first;  // the round's order: inline, ring, ring, inline (else the mirror)
};

// Warm-up (one inline pass), the A/A round (inline twice), then `rounds` ABBA rounds,
// even rounds inline first and odd rounds ring first. `ring` is the ring arm the rounds
// use (kRing, or kRingSend for prediction 3).
inline std::vector<Pass> schedule(int rounds, Arm ring = Arm::kRing) {
  std::vector<Pass> out{
      {Arm::kInline, -2, true}, {Arm::kInline, -1, true}, {Arm::kInline, -1, true}};
  for (int r = 0; r < rounds; ++r) {
    const bool f = r % 2 == 0;
    const Arm a = f ? Arm::kInline : ring, b = f ? ring : Arm::kInline;
    for (Arm x : {a, b, b, a}) out.push_back({x, r, f});
  }
  return out;
}

// ---------------------------------------------------------------- sender pacing

// The sender's schedule: packet i is due at start + shift + i * gap (ticks). Without a
// stall, shift stays 0 and the schedule is start + i * gap exactly. After waiting for
// packet i's due time, the sender calls sent(i, now): a packet more than one gap late is
// counted late (as before), and one more than `threshold` late (a VM stall) moves the
// rest of the schedule back by its lateness, so the next packet is due one gap after
// now instead of the backlog going out back to back (a catch-up burst that can overflow
// the receiver's socket buffer). Each re-anchor is counted with the time it shifted, and
// the late counter still counts the packets the stall held back (lateness / gap in all,
// the stalled packet included), as many as it counted before re-anchoring existed; those
// are also `held`, the packets a stall re-timed. A packet late by more than one gap but
// not past the threshold is `late_under`: its backlog still goes out back to back.
struct Pacer {
  uint64_t start = 0, gap = 0, threshold = 0;
  uint64_t shift = 0, max_shift = 0;
  uint64_t late = 0, late_under = 0, held = 0, reanchors = 0;
  uint64_t due(size_t i) const { return start + shift + static_cast<uint64_t>(i) * gap; }
  void sent(size_t i, uint64_t now) {
    const uint64_t d = due(i);
    const uint64_t lateness = now > d ? now - d : 0;
    if (lateness > gap) ++late;
    if (lateness > threshold) {
      late += lateness / gap - 1;
      held += lateness / gap;
      shift += lateness;
      if (lateness > max_shift) max_shift = lateness;
      ++reanchors;
    } else if (lateness > gap) {
      ++late_under;
    }
  }
};

// A stall longer than this many packet gaps re-anchors the schedule (50 x 20 us = 1 ms).
constexpr uint64_t kReanchorGaps = 50;

// ---------------------------------------------------------------- ring_send: spin, then park

// The ring_send arm's send thread busy-polls its ring while orders come, and parks on a
// futex (C++20 atomic wait) once the ring has been empty this long, so its CPU is free
// between clusters (DECISIONS.md D31; fixed before prediction 3's second dry run).
constexpr uint64_t kSendParkUs = 50;

// The park handshake. The consumer stores parked = 1, then looks at the ring once more,
// and waits only if it is still empty; the producer, after each push, looks at parked
// and wakes the consumer only if it is 1 (one compare-exchange and one notify, the only
// syscall on its side, at the start of a burst). The seq_cst fences on both sides make
// sure at least one of them sees the other's store, so no push is missed.
// Each park attempt's 1 is cleared exactly once, by the consumer (cancels) or the
// producer (wakes): at quiescence attempts == cancels + wakes, and waits <= wakes.
struct ParkGate {
  std::atomic<uint32_t> parked{0};
  uint64_t attempts = 0, cancels = 0, waits = 0;  // the consumer's counts
  uint64_t wakes = 0;                             // the producer's count

  // Producer, after every successful push.
  void after_push() {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (parked.load(std::memory_order_relaxed) == 0) return;
    uint32_t one = 1;
    if (parked.compare_exchange_strong(one, 0, std::memory_order_seq_cst)) {
      ++wakes;
      parked.notify_one();
    }
  }

  // Consumer, once its ring has been empty for the threshold. `try_again` pops into the
  // consumer's slot; returns true when it found an item (no wait), false after a wake.
  template <class F>
  bool park(F&& try_again) {
    ++attempts;
    parked.store(1, std::memory_order_seq_cst);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    if (try_again()) {
      uint32_t one = 1;
      if (parked.compare_exchange_strong(one, 0, std::memory_order_seq_cst)) ++cancels;
      return true;
    }
    ++waits;
    parked.wait(1, std::memory_order_seq_cst);  // until the producer stores 0
    return false;
  }
};

// The send thread's loop: pop, hand each item to `handle`, stop after the item `is_end`
// accepts; spin on an empty ring until `now()` has moved `park_after` past the first empty
// look, then park on `gate`. `now` and `park_after` share a unit (TSC ticks in the harness).
template <class T, class Now, class End, class Handle>
void consume_spin_park(exchange::SpscRing<T>& ring, ParkGate& gate, uint64_t park_after, Now&& now,
                       End&& is_end, Handle&& handle) {
  T item;
  uint64_t idle_from = 0;
  bool idle = false;
  for (;;) {
    if (!ring.try_pop(item)) {
      const uint64_t t = now();
      if (!idle) {
        idle = true;
        idle_from = t;
        continue;
      }
      if (t - idle_from < park_after) {
        exchange::cpu_relax();
        continue;
      }
      idle = false;
      if (!gate.park([&] { return ring.try_pop(item); })) continue;
    }
    idle = false;
    if (is_end(item)) return;
    handle(item);
  }
}

// ---------------------------------------------------------------- queue model (no timing)

// A deterministic model of the two arms' queues (prediction 3's queue model): the feed's
// packet plan, where its orders fall, and fixed costs in ns; no clock is read. Packet i
// arrives at i x gap. The handler thread starts a packet at max(arrival, when it is
// free), spends `recv` on it, then `handler` per message; an order from the packet's
// message k (0-based) is ready after k + 1 messages.
//  - ring arm: the handler never waits for the strategy. The strategy thread takes each
//    order at max(ready, when it is free) and is then busy `decide + send`. The model's
//    `wait` is take - ready: the queueing part of book-to-decision.
//  - inline arm: the handler thread spends `decide + send` per order before its next
//    message. The model's feed wait is a packet's start - arrival (the time it sat in the
//    feed socket), once per order of that packet.
struct ModelCosts {
  uint64_t gap = 20'000, recv = 0, handler = 150, decide = 80, send = 5'931;
};
struct ModelFeed {
  std::vector<uint16_t> count;    // messages per packet
  std::vector<size_t> first;      // packets + 1 entries: packet i's orders are
                                  // order_k[first[i] .. first[i + 1])
  std::vector<uint16_t> order_k;  // per order: its message's index in its packet
};

inline std::vector<uint64_t> model_ring_wait(const ModelFeed& f, const ModelCosts& c) {
  std::vector<uint64_t> wait;
  wait.reserve(f.order_k.size());
  uint64_t hfree = 0, sfree = 0;
  for (size_t i = 0; i < f.count.size(); ++i) {
    const uint64_t start = std::max<uint64_t>(i * c.gap, hfree) + c.recv;
    hfree = start + f.count[i] * c.handler;
    for (size_t j = f.first[i]; j < f.first[i + 1]; ++j) {
      const uint64_t ready = start + (f.order_k[j] + uint64_t{1}) * c.handler;
      const uint64_t take = std::max(ready, sfree);
      wait.push_back(take - ready);
      sfree = take + c.decide + c.send;
    }
  }
  return wait;
}

inline std::vector<uint64_t> model_inline_feed_wait(const ModelFeed& f, const ModelCosts& c) {
  std::vector<uint64_t> out;
  out.reserve(f.order_k.size());
  uint64_t free = 0;
  for (size_t i = 0; i < f.count.size(); ++i) {
    const uint64_t arrival = i * c.gap;
    const uint64_t start = std::max(arrival, free);
    const uint64_t orders = f.first[i + 1] - f.first[i];
    free = start + c.recv + f.count[i] * c.handler + orders * (c.decide + c.send);
    for (uint64_t j = 0; j < orders; ++j) out.push_back(start - arrival);
  }
  return out;
}

// ---------------------------------------------------------------- synthetic feed

// A valid ITCH 5.0 frame stream from a seed: a directory message per stock, then adds,
// executions, cancels, deletes and replaces on live orders around a drifting price.
// For tests and the dry run (which must not touch the real day).
constexpr size_t kSyntheticMaxLive = 80'000;

inline std::vector<uint8_t> synthetic_feed(uint64_t messages, uint16_t stocks, uint64_t seed) {
  std::vector<uint8_t> out;
  std::mt19937_64 rng(seed);
  uint64_t ts = 34'200'000'000'000ull;
  auto frame = [&](char t, uint16_t loc) -> uint8_t* {
    const size_t len = kLength[static_cast<uint8_t>(t)];
    const size_t at = out.size();
    out.resize(at + 2 + len, 0);
    put_be16(out.data() + at, static_cast<uint16_t>(len));
    uint8_t* m = out.data() + at + 2;
    m[0] = static_cast<uint8_t>(t);
    put_be16(m + 1, loc);
    for (int i = 0; i < 6; ++i) m[5 + i] = static_cast<uint8_t>(ts >> (40 - 8 * i));
    ts += 1000;
    return m;
  };
  auto be32w = [](uint8_t* p, uint32_t v) {
    for (int i = 0; i < 4; ++i) p[i] = static_cast<uint8_t>(v >> (24 - 8 * i));
  };
  struct Live {
    uint64_t ref;
    uint16_t loc;
    uint32_t shares;
    bool buy;
  };
  std::vector<Live> live;
  std::vector<uint32_t> mid(stocks + 1u, 0);
  uint64_t next_ref = 1, n = 0;
  for (uint16_t l = 1; l <= stocks && n < messages; ++l, ++n) {
    uint8_t* m = frame('R', l);
    std::memcpy(m + 11, "SYN     ", 8);
    mid[l] = 100'000 + 100u * static_cast<uint32_t>(rng() % 1000);
  }
  while (n < messages) {
    const uint64_t r = rng() % 100;
    // Adds outnumber removals, so live orders are capped near the BX day's peak (76,126):
    // an uncapped run of 29M messages reaches 6.4M live orders and grows the handler's
    // pools mid-pass.
    if (live.empty() || (r < 45 && live.size() < kSyntheticMaxLive)) {
      const uint16_t l = static_cast<uint16_t>(1 + rng() % stocks);
      const bool buy = rng() % 2;
      const uint32_t off = 100u * static_cast<uint32_t>(1 + rng() % 5);
      const uint32_t px = buy ? mid[l] - off : mid[l] + off;
      uint8_t* m = frame('A', l);
      put_be64(m + 11, next_ref);
      m[19] = buy ? 'B' : 'S';
      const uint32_t sh = 100u * static_cast<uint32_t>(1 + rng() % 10);
      be32w(m + 20, sh);
      std::memcpy(m + 24, "SYN     ", 8);
      be32w(m + 32, px);
      live.push_back({next_ref++, l, sh, buy});
      if (rng() % 10 == 0) {
        if (rng() % 2)
          mid[l] += 100;
        else
          mid[l] -= 100;
      }
    } else {
      const size_t i = static_cast<size_t>(rng() % live.size());
      Live& o = live[i];
      if (r < 65) {  // execute part or all
        uint8_t* m = frame('E', o.loc);
        put_be64(m + 11, o.ref);
        const uint32_t sh = std::min<uint32_t>(o.shares, 100);
        be32w(m + 19, sh);
        put_be64(m + 23, n);
        o.shares -= sh;
      } else if (r < 75) {  // cancel part
        uint8_t* m = frame('X', o.loc);
        put_be64(m + 11, o.ref);
        const uint32_t sh = std::min<uint32_t>(o.shares, 100);
        be32w(m + 19, sh);
        o.shares -= sh;
      } else if (r < 92) {  // delete
        uint8_t* m = frame('D', o.loc);
        put_be64(m + 11, o.ref);
        o.shares = 0;
      } else {  // replace at a new price
        uint8_t* m = frame('U', o.loc);
        put_be64(m + 11, o.ref);
        put_be64(m + 19, next_ref);
        be32w(m + 27, 100);
        const uint32_t off = 100u * static_cast<uint32_t>(1 + rng() % 3);
        be32w(m + 31, o.buy ? mid[o.loc] - off : mid[o.loc] + off);
        o.ref = next_ref++;
        o.shares = 100;
      }
      if (o.shares == 0) {
        live[i] = live.back();
        live.pop_back();
      }
    }
    ++n;
  }
  return out;
}

}  // namespace itch
