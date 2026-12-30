// The book head-to-head's passes, generic over an arm (OursArm, LiquibookArm): the parity
// gate (two arms in lockstep), a hash pass, the per-op classes, a wall-clock throughput
// pass and a per-op latency pass. Arms are duck typed: reset(symbols, max_id, news),
// apply(m), apply_checked(m, fills*), book().
//
// A run is a list of Segments. A segment marked `fresh` starts on new books (the previous
// run's books are compared, in parity, before they go); untimed segments (a seed) are
// applied outside the clock. Every timed figure covers the timed segments only.
#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <string>
#include <vector>

#include "h2h/stream.h"
#include "itch/tsc.h"

namespace h2h {

struct Shape {
  size_t symbols = 0;
  uint64_t max_id = 0;
  size_t news = 0;
};

inline Shape shape_of(const std::vector<Segment>& segs) {
  Shape s;
  for (const Segment& g : segs) s.symbols = std::max(s.symbols, symbols_of(g.ops));
  s.max_id = max_id(segs);
  s.news = news(segs);
  return s;
}

struct ParityReport {
  bool equal = true;
  uint64_t ops = 0;
  uint64_t first_op = 0;  // index over all segments of the first difference
  std::string field;      // what differed there
  uint64_t books_compared = 0;
  uint64_t fills = 0, rejects = 0, user_cancels = 0;
  uint64_t resting_at_end = 0;
};

// Both arms apply every op; each op's rejected flag, fill list and user-cancel quantity
// must agree, and the whole book (every resting order, queue order within a price) at
// every `book_every` ops, at the end of each fresh run and at the end.
template <class A, class B>
ParityReport parity(A& a, B& b, const std::vector<Segment>& segs, uint64_t book_every) {
  ParityReport rep;
  const Shape sh = shape_of(segs);
  std::vector<Fill> fa, fb;
  auto books_equal = [&](uint64_t at) {
    ++rep.books_compared;
    const std::vector<Resting> ra = a.book(), rb = b.book();
    rep.resting_at_end = ra.size();
    if (ra != rb) {
      rep.equal = false;
      rep.first_op = at;
      rep.field = ra.size() != rb.size() ? "book size" : "book contents";
      return false;
    }
    return true;
  };
  bool started = false;
  for (const Segment& g : segs) {
    if (g.fresh) {
      if (started && !books_equal(rep.ops)) return rep;
      a.reset(sh.symbols, sh.max_id, sh.news);
      b.reset(sh.symbols, sh.max_id, sh.news);
      started = true;
    }
    for (const Message& m : g.ops) {
      fa.clear();
      fb.clear();
      const OpResult x = a.apply_checked(m, &fa);
      const OpResult y = b.apply_checked(m, &fb);
      const char* bad = nullptr;
      if (x.rejected != y.rejected)
        bad = "rejected";
      else if (x.fills != y.fills || fa.size() != fb.size())
        bad = "fill count";
      else if (fa != fb)
        bad = "fills";
      else if (x.cancel_qty != y.cancel_qty)
        bad = "cancel qty";
      if (bad) {
        rep.equal = false;
        rep.first_op = rep.ops;
        rep.field = bad;
        return rep;
      }
      rep.fills += x.fills;
      rep.rejects += x.rejected;
      rep.user_cancels += x.cancel_qty >= 0;
      ++rep.ops;
      if (book_every && rep.ops % book_every == 0 && !books_equal(rep.ops)) return rep;
    }
  }
  if (started) books_equal(rep.ops);
  return rep;
}

struct RunHash {
  uint64_t fills = 0;  // FNV-1a over every fill, in order
  uint64_t book = 0;   // FNV-1a over each fresh run's final book
  uint64_t n_fills = 0;
  uint64_t resting = 0;                          // resting orders at the end of the last run
  uint64_t classes[kClasses] = {0, 0, 0, 0, 0};  // timed ops by class
};

// One untimed pass that hashes what the arm did; also the per-op classes of the timed ops.
template <class A>
RunHash hash_run(A& arm, const std::vector<Segment>& segs, std::vector<uint8_t>* classes) {
  RunHash h;
  Fnv ff, fbk;
  const Shape sh = shape_of(segs);
  std::vector<Fill> fills;
  bool started = false;
  auto end_run = [&]() {
    const std::vector<Resting> r = arm.book();
    for (const Resting& x : r) fbk.resting(x);
    h.resting = r.size();
  };
  if (classes) classes->clear();
  for (const Segment& g : segs) {
    if (g.fresh) {
      if (started) end_run();
      arm.reset(sh.symbols, sh.max_id, sh.news);
      started = true;
    }
    for (const Message& m : g.ops) {
      fills.clear();
      const OpResult r = arm.apply_checked(m, &fills);
      for (const Fill& f : fills) ff.fill(f);
      h.n_fills += fills.size();
      if (g.timed) {
        const OpClass c = classify(m, r);
        ++h.classes[static_cast<size_t>(c)];
        if (classes) classes->push_back(static_cast<uint8_t>(c));
      }
    }
  }
  if (started) end_run();
  h.fills = ff.h;
  h.book = fbk.h;
  return h;
}

struct WallPass {
  uint64_t ns = 0;                   // all timed segments
  std::vector<uint64_t> segment_ns;  // per segment (0 for untimed ones)
  uint64_t ops = 0;
};

inline uint64_t wall_ns() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                   std::chrono::steady_clock::now().time_since_epoch())
                                   .count());
}

// Fresh books, then every timed segment under steady_clock (one read before, one after).
template <class A>
WallPass wall_pass(A& arm, const std::vector<Segment>& segs) {
  WallPass p;
  const Shape sh = shape_of(segs);
  p.segment_ns.assign(segs.size(), 0);
  for (size_t i = 0; i < segs.size(); ++i) {
    const Segment& g = segs[i];
    if (g.fresh) arm.reset(sh.symbols, sh.max_id, sh.news);
    if (!g.timed) {
      for (const Message& m : g.ops) arm.apply(m);
      continue;
    }
    if constexpr (requires { arm.segment(g.ops); }) arm.segment(g.ops);  // ablation A8 only
    const uint64_t t0 = wall_ns();
    for (const Message& m : g.ops) arm.apply(m);
    const uint64_t t1 = wall_ns();
    p.segment_ns[i] = t1 - t0;
    p.ns += t1 - t0;
    p.ops += g.ops.size();
  }
  return p;
}

// Fresh books, then each timed op between two counter stamps (lfence + rdtsc on x86-64).
// ticks gets one entry per timed op, in order; a delta over 2^32 - 1 is clamped there.
template <class A>
void latency_pass(A& arm, const std::vector<Segment>& segs, std::vector<uint32_t>& ticks) {
  const Shape sh = shape_of(segs);
  ticks.clear();
  for (const Segment& g : segs) {
    if (g.fresh) arm.reset(sh.symbols, sh.max_id, sh.news);
    if (!g.timed) {
      for (const Message& m : g.ops) arm.apply(m);
      continue;
    }
    if constexpr (requires { arm.segment(g.ops); }) arm.segment(g.ops);  // ablation A8 only
    for (const Message& m : g.ops) {
      const uint64_t t0 = itch::stamp();
      arm.apply(m);
      const uint64_t t1 = itch::stamp();
      const uint64_t d = t1 - t0;
      ticks.push_back(d > 0xffffffffull ? 0xffffffffu : static_cast<uint32_t>(d));
    }
  }
}

// The cost of the two stamps alone: the median of n empty pairs, in ticks.
inline uint64_t stamp_overhead(size_t n = 1000000) {
  std::vector<uint32_t> v(n);
  for (size_t i = 0; i < n; ++i) {
    const uint64_t t0 = itch::stamp();
    const uint64_t t1 = itch::stamp();
    v[i] = static_cast<uint32_t>(std::min<uint64_t>(t1 - t0, 0xffffffffull));
  }
  std::nth_element(v.begin(), v.begin() + static_cast<long>(n / 2), v.end());
  return v[n / 2];
}

struct Quantiles {
  uint64_t n = 0;
  uint64_t p50 = 0, p90 = 0, p99 = 0, p999 = 0, max = 0;  // ticks
  double mean = 0;
  uint64_t sum = 0;
};

// Exact order statistics: the value at rank ceil(q * n) (1-based), as the repo's other
// exact quantiles. Reorders v.
inline Quantiles exact_quantiles(std::vector<uint32_t>& v) {
  Quantiles q;
  q.n = v.size();
  if (v.empty()) return q;
  for (uint32_t x : v) q.sum += x;
  q.mean = static_cast<double>(q.sum) / static_cast<double>(q.n);
  auto at = [&](double p) {
    size_t rank = static_cast<size_t>(std::ceil(p * static_cast<double>(q.n)));
    rank = std::clamp<size_t>(rank, 1, q.n);
    std::nth_element(v.begin(), v.begin() + static_cast<long>(rank - 1), v.end());
    return static_cast<uint64_t>(v[rank - 1]);
  };
  q.p50 = at(0.50);
  q.p90 = at(0.90);
  q.p99 = at(0.99);
  q.p999 = at(0.999);
  q.max = *std::max_element(v.begin(), v.end());
  return q;
}

// Per-class quantiles of one latency pass: classes[i] is the class of ticks[i].
inline std::vector<Quantiles> class_quantiles(const std::vector<uint32_t>& ticks,
                                              const std::vector<uint8_t>& classes) {
  std::vector<std::vector<uint32_t>> by(kClasses);
  for (size_t i = 0; i < ticks.size() && i < classes.size(); ++i)
    by[classes[i]].push_back(ticks[i]);
  std::vector<Quantiles> out;
  for (auto& v : by) out.push_back(exact_quantiles(v));
  return out;
}

}  // namespace h2h
