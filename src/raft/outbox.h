// What a host's sender found queued for one peer, merged before it goes onto an
// ordered stream (server/replica.h, the pipelined path). Only neighbours merge,
// so the order of everything else is kept.
//
//  * AppendEntries that follow one another (the second starts at the entry after
//    the first's last, same term) become one message with the later commit index.
//    An empty one, a heartbeat, merges into the entries before it.
//  * Successful answers of one term become one that states the most any of them
//    did. Each said "my log matches the leader's of this term up to here", and a
//    follower never drops such entries while the term lasts, so the largest
//    match_index and hint_index among them are still true.
//  * Rejections of one term: the newest, which reflects the latest log.
//  * InstallSnapshot: the newest image subsumes the ones before it.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <iterator>
#include <utility>

#include "raft/raft.h"

namespace raft {

// A message for a peer and when the loop produced it (steady_clock ns). A merged
// message keeps the earliest time of its parts: that part waited the longest.
struct Outbound {
  Message m;
  uint64_t produced_ns = 0;
};

struct Merged {
  std::size_t appends = 0;  // AppendEntries and InstallSnapshot merged away
  std::size_t answers = 0;  // AppendEntriesResp merged away
};

inline bool follows(const Message& first, const Message& next) {
  return first.type == MsgType::AppendEntries && next.type == MsgType::AppendEntries &&
         first.term == next.term &&
         next.prev_log_index == first.prev_log_index + first.entries.size() &&
         next.prev_log_term ==
             (first.entries.empty() ? first.prev_log_term : first.entries.back().term);
}

// The most entries merge_for_stream puts in one AppendEntries (raft_tcp.h sizes its
// frame limit from it).
inline constexpr std::size_t kMaxMergedEntries = 1024;

inline Merged merge_for_stream(std::deque<Outbound>& q,
                               std::size_t max_entries = kMaxMergedEntries) {
  Merged n;
  std::deque<Outbound> out;
  for (Outbound& x : q) {
    if (out.empty()) {
      out.push_back(std::move(x));
      continue;
    }
    Message& y = out.back().m;
    Message& m = x.m;
    if (follows(y, m) && y.entries.size() + m.entries.size() <= max_entries) {
      y.entries.insert(y.entries.end(), std::make_move_iterator(m.entries.begin()),
                       std::make_move_iterator(m.entries.end()));
      y.leader_commit = std::max(y.leader_commit, m.leader_commit);
      ++n.appends;
    } else if (y.type == MsgType::AppendEntriesResp && m.type == MsgType::AppendEntriesResp &&
               y.term == m.term && y.ok == m.ok) {
      if (m.ok) {
        y.match_index = std::max(y.match_index, m.match_index);
        y.hint_index = std::max(y.hint_index, m.hint_index);
      } else {
        y = std::move(m);
      }
      ++n.answers;
    } else if (y.type == MsgType::InstallSnapshot && m.type == MsgType::InstallSnapshot) {
      y = std::move(m);
      ++n.appends;
    } else {
      out.push_back(std::move(x));
    }
  }
  q.swap(out);
  return n;
}

}  // namespace raft
