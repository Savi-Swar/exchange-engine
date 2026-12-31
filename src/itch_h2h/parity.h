// The parity gate of the ITCH head-to-head: the same bytes to both arms, slice by slice,
// and the books compared after every slice (view.h says what is compared). A baseline that
// can be recycled is run through the day twice with --reuse, so the recycled manager's
// books are checked as well as the fresh one's.
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "itch_h2h/ours_arm.h"
#include "itch_h2h/view.h"

namespace itch_h2h {

struct ParityRound {
  uint64_t checkpoints = 0;
  uint64_t mismatched = 0;        // checkpoints whose digests differ
  int64_t first_mismatch = -1;    // its index
  uint64_t order_mismatches = 0;  // L2 arms: live orders whose record differs
  uint64_t nonempty = 0;          // checkpoints with at least one live order
  uint64_t peak_orders = 0, peak_levels = 0, peak_books = 0;  // over checkpoints (ours)
  uint64_t ours_messages = 0, base_messages = 0, base_errors = 0;
  bool recycled = false;  // this round ran on a recycled baseline
  bool recycle_ok = true;
  Digest ours_end, base_end;
  Digest ours_at_first, base_at_first;  // both sides at the first mismatch (totals only)
};

struct ParityReport {
  std::vector<ParityRound> rounds;
  uint64_t expected_base_errors = 0;  // frames CppTrader's parser has no type for
  bool input_unchanged = true;
  bool ok = false;
};

// Frames this repo's parser types and CppTrader's does not ('h', 'O'), plus the frames
// neither types: its glue counts each as an error and applies nothing.
inline uint64_t expected_base_errors(const Scan& s) {
  return s.by_type['h'] + s.by_type['O'] + s.frames.unknown;
}

template <class Base>
ParityReport parity_run(const uint8_t* data, const Scan& sc, const itch::Config& cfg, bool reuse) {
  ParityReport rep;
  rep.expected_base_errors = expected_base_errors(sc);
  const size_t n = sc.cut.back();
  const uint64_t sum0 = input_sum(data, n);
  OursArm ours(cfg);
  Base base;
  base.fresh();
  bool ok = !(reuse && !Base::kCanReuse) && sc.frames.bad_length == 0;
  const int rounds = reuse ? 2 : 1;
  for (int r = 0; r < rounds; ++r) {
    ParityRound pr;
    if (r > 0) {
      pr.recycled = true;
      pr.recycle_ok = base.recycle();
      ok = ok && pr.recycle_ok;
    }
    ours.fresh();
    size_t pos = 0;
    for (size_t k = 0; k < sc.cut.size(); ++k) {
      ours.feed(data + pos, sc.cut[k] - pos);
      base.feed(data + pos, sc.cut[k] - pos);
      pos = sc.cut[k];
      const Digest full = digest_of(ours.handler(), View::L3);
      const Digest mine = Base::kView == View::L3 ? full : digest_of(ours.handler(), Base::kView);
      const Digest theirs = base.digest();
      ++pr.checkpoints;
      if (mine != theirs) {
        ++pr.mismatched;
        if (pr.first_mismatch < 0) {
          pr.first_mismatch = static_cast<int64_t>(k);
          pr.ours_at_first = mine;
          pr.base_at_first = theirs;
        }
      }
      pr.order_mismatches += base.order_mismatches(ours.handler());
      pr.nonempty += full.orders != 0;
      pr.peak_orders = std::max(pr.peak_orders, full.orders);
      pr.peak_levels = std::max(pr.peak_levels, full.levels);
      pr.peak_books = std::max(pr.peak_books, full.books);
      pr.ours_end = mine;
      pr.base_end = theirs;
    }
    pr.ours_messages = ours.messages();
    pr.base_messages = base.messages();
    pr.base_errors = base.errors();
    ok = ok && pr.mismatched == 0 && pr.order_mismatches == 0 && pr.nonempty != 0 &&
         pr.ours_messages == sc.frames.messages &&
         pr.base_messages + pr.base_errors == sc.frames.messages &&
         pr.base_errors == rep.expected_base_errors;
    rep.rounds.push_back(pr);
  }
  rep.input_unchanged = input_sum(data, n) == sum0;
  rep.ok = ok && rep.input_unchanged;
  return rep;
}

}  // namespace itch_h2h
