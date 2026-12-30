// Diagnostic ablations for the book head-to-head's attribution plan
// (bench/predictions/2026-12-30-book-h2h-attribution-plan.md). H2H_ABLATE is a bitmask that
// only the diagnostic targets book_h2h_ablate_<mask> set (EXCHANGE_H2H_ABLATE_BUILDS, offload
// jobs only). Undefined, it is 0 and every hook compiles out: the default build carries no
// ablation (tests/ablate_default_test.cpp). Each bit switches one check or cost off to
// measure it; none is ever a proposed change.
//   1   A1  duplicate(): no IdMap find (the id-history check stays)
//   2   A2  IdHistory: find answers No, remember keeps nothing
//   4   A3  ArrayLevels::in_band always true
//   8   A4  match(): no self-trade comparison
//   16  A5  EventSink::drop: stamp the seq, keep no event (set on the timed path only)
//   32  A6  the id index is h2h::DirectIdMap (a vector indexed by id) instead of IdMap
//   64  A7  (harness only) BookConfig::initial_orders and initial_ids 1024 (ids: default now)
//   128 A8  IdMap::prefetch / OrderBook::prefetch_id, called by the harness 8 ops ahead
#pragma once

#ifndef H2H_ABLATE
#define H2H_ABLATE 0
#endif

namespace exchange {
inline constexpr unsigned kAblate = H2H_ABLATE;
}  // namespace exchange
