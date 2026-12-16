#include "raft/raft.h"

#include <algorithm>

namespace raft {

Node::Node(NodeId id, std::vector<NodeId> peers, Config cfg, uint64_t seed)
    : id_(id), peers_(std::move(peers)), cfg_(cfg), rng_state_(seed * 0x9e3779b97f4a7c15ULL + id + 1) {
  peers_.erase(std::remove(peers_.begin(), peers_.end(), id_), peers_.end());
  next_index_.assign(peers_.size(), 1);
  match_index_.assign(peers_.size(), 0);
  probing_.assign(peers_.size(), 1);
  probe_sent_.assign(peers_.size(), 0);
  held_index_.assign(peers_.size(), 0);
  reserve_log(ps_.log);
  reset_election_timer();
}

void Node::reserve_log(EntryLog& log) const {
#ifdef EXCHANGE_RAFT_LOG_DEQUE
  (void)log;  // a deque grows by blocks: nothing to reserve
#else
  if (cfg_.log_reserve > log.capacity()) log.reserve(cfg_.log_reserve);
#endif
}

uint64_t Node::rng() {
  // splitmix64
  uint64_t z = (rng_state_ += 0x9e3779b97f4a7c15ULL);
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
  z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
  return z ^ (z >> 31);
}

void Node::restore(PersistentState s) {
  ps_ = std::move(s);
  reserve_log(ps_.log);
  dirty_ = false;
  durable_index_ = last_log_index();  // it came from disk
  matched_ = 0;
  matched_term_ = 0;
  acked_ = 0;
  role_ = Role::Follower;
  leader_.reset();
  // Everything in the snapshot was committed and applied before it was taken.
  commit_index_ = ps_.snapshot_index;
  last_applied_ = ps_.snapshot_index;
  pending_snapshot_.reset();
  if (ps_.snapshot_index > 0)
    pending_snapshot_ = Snapshot{ps_.snapshot_index, ps_.snapshot_term, ps_.snapshot};
  votes_ = 0;
  voters_.clear();
  pre_voting_ = false;
  ticks_since_heard_ = 0;
  out_.clear();
  reset_election_timer();
}

void Node::reset_election_timer() {
  ticks_since_heard_ = 0;
  uint32_t span = cfg_.election_timeout_max - cfg_.election_timeout_min + 1;
  election_timeout_ = cfg_.election_timeout_min + static_cast<uint32_t>(rng() % span);
}

// The current pass, or the second-widest of the last 32, whichever is wider. The
// current pass counts in full: a stall is the only evidence of a late host while
// it is being fed. Afterwards one outlier does not stretch the next 32 passes;
// two or more (a host that is late repeatedly) do.
uint32_t Node::observed_gap() const {
  uint32_t first = 0, second = 0;
  for (uint32_t x : pass_gaps_) {
    if (x > first) {
      second = first;
      first = x;
    } else if (x > second) {
      second = x;
    }
  }
  const uint32_t current = pass_gaps_[(pass_pos_ + pass_gaps_.size() - 1) % pass_gaps_.size()];
  return std::max(current, second);
}

uint32_t Node::effective_timeout() const {
  const uint64_t two_g = 2ull * observed_gap();
  if (!cfg_.adaptive_timeout || two_g <= cfg_.election_timeout_min) return election_timeout_;
  // Scale the drawn timeout, so the spread between replicas scales with it.
  const uint64_t scaled = static_cast<uint64_t>(election_timeout_) * two_g / cfg_.election_timeout_min;
  return static_cast<uint32_t>(std::min<uint64_t>(scaled, std::max(cfg_.adaptive_cap, election_timeout_)));
}

uint32_t Node::alive_window() const {
  if (!cfg_.adaptive_timeout) return cfg_.election_timeout_min;
  return std::max(cfg_.election_timeout_min, std::min(2 * observed_gap(), cfg_.adaptive_cap));
}

void Node::advance(uint32_t ticks) {
  if (ticks == 0) return;
  pass_gaps_[pass_pos_++ % pass_gaps_.size()] = ticks;
  if (role_ == Role::Leader) {
    if (ticks > 1) {
      broadcast_heartbeat();
    } else {
      tick();
    }
    return;
  }
  for (uint32_t i = 0; i < ticks; ++i) tick();
}

void Node::become_follower(Term t, std::optional<NodeId> leader) {
  if (t > ps_.current_term) {
    ps_.current_term = t;
    ps_.voted_for.reset();
    dirty_ = true;
  }
  role_ = Role::Follower;
  leader_ = leader;
  votes_ = 0;
  voters_.clear();
  pre_voting_ = false;
  reset_election_timer();
}

void Node::start_pre_vote() {
  // Nothing here is persisted: the term, vote and log stay as they are.
  ++counters_.pre_vote_rounds;
  pre_voting_ = true;
  leader_.reset();
  votes_ = 1;
  voters_.assign(1, id_);
  reset_election_timer();
  for (NodeId p : peers_) {
    Message m;
    m.type = MsgType::PreVote;
    m.from = id_;
    m.to = p;
    m.term = ps_.current_term + 1;
    m.last_log_index = last_log_index();
    m.last_log_term = last_log_term();
    out_.push_back(std::move(m));
  }
  if (votes_ >= quorum()) become_candidate();  // single-node cluster
}

void Node::become_candidate() {
  pre_voting_ = false;
  role_ = Role::Candidate;
  leader_.reset();
  ++ps_.current_term;
  ps_.voted_for = id_;
  dirty_ = true;
  votes_ = 1;
  voters_.assign(1, id_);
  reset_election_timer();
  for (NodeId p : peers_) {
    Message m;
    m.type = MsgType::RequestVote;
    m.from = id_;
    m.to = p;
    m.term = ps_.current_term;
    m.last_log_index = last_log_index();
    m.last_log_term = last_log_term();
    out_.push_back(std::move(m));
  }
  if (votes_ >= quorum()) become_leader();  // single-node cluster
}

void Node::become_leader() {
  role_ = Role::Leader;
  leader_ = id_;
  next_index_.assign(peers_.size(), last_log_index() + 1);
  match_index_.assign(peers_.size(), 0);
  // pipeline: nothing is known about any peer's log yet, so one message each.
  probing_.assign(peers_.size(), 1);
  probe_sent_.assign(peers_.size(), 0);
  held_index_.assign(peers_.size(), 0);
  ticks_since_heartbeat_ = 0;
  // Append a no-op in the new term (Raft section 8): committing it commits
  // every earlier entry already on a majority, which advance_commit() will
  // not do by counting alone. Hosts skip entries with an empty payload.
  propose(std::string());
}

void Node::tick() {
  reasked_this_tick_ = false;
  if (role_ == Role::Leader) {
    if (++ticks_since_heartbeat_ >= cfg_.heartbeat_interval) broadcast_heartbeat();
    return;
  }
  if (const uint32_t timeout = effective_timeout(); ++ticks_since_heard_ >= timeout) {
    counters_.last_fired_timeout = timeout;
    // A candidate whose election failed goes back through pre-vote too, so a
    // candidate cut off mid-election cannot keep inflating its term.
    if (cfg_.pre_vote) {
      role_ = Role::Follower;
      start_pre_vote();
    } else {
      become_candidate();
    }
  }
}

void Node::broadcast_heartbeat() {
  ticks_since_heartbeat_ = 0;
  if (!cfg_.pipeline) {
    for (NodeId p : peers_) send_append(p, true);
    return;
  }
  for (size_t k = 0; k < peers_.size(); ++k) {
    if (probing_[k]) {
      // Again, whether or not the last one is still unanswered: it may be lost.
      probe_sent_[k] = 1;
      send_append(peers_[k], true);
    } else if (!replicate_peer(k)) {
      // Nothing new for it (or its window is full): the entry before its
      // next_index, which a follower that missed a message does not hold.
      out_.push_back(append_to(k));
    }
  }
}

Message Node::append_to(size_t k) const {
  Message m;
  m.type = MsgType::AppendEntries;
  m.from = id_;
  m.to = peers_[k];
  m.term = ps_.current_term;
  m.prev_log_index = next_index_[k] - 1;
  m.prev_log_term = term_at(next_index_[k] - 1);
  m.leader_commit = commit_index_;
  return m;
}

void Node::replicate() {
  if (role_ != Role::Leader) return;
  for (size_t k = 0; k < peers_.size(); ++k) replicate_peer(k);
}

bool Node::replicate_peer(size_t k) {
  // The entries it needs were compacted away: the image, then its answer.
  if (next_index_[k] <= ps_.snapshot_index) probing_[k] = 1;
  if (probing_[k]) {
    if (probe_sent_[k]) return false;
    probe_sent_[k] = 1;
    send_append(peers_[k], false);
    return true;
  }
  bool built = false;
  while (next_index_[k] <= last_log_index()) {
    const Index sent = next_index_[k] - 1;
    const Index outstanding = sent > held_index_[k] ? sent - held_index_[k] : 0;
    if (outstanding >= cfg_.pipeline_window) break;
    const Index room =
        std::min<Index>(cfg_.pipeline_window - outstanding, cfg_.max_entries_per_append);
    const Index end = std::min<Index>(last_log_index(), next_index_[k] + room - 1);
    Message m = append_to(k);
    m.entries.reserve(static_cast<size_t>(end - next_index_[k] + 1));
    for (Index i = next_index_[k]; i <= end; ++i) m.entries.push_back(entry(i));
    out_.push_back(std::move(m));
    next_index_[k] = end + 1;
    built = true;
  }
  return built;
}

void Node::send_append(NodeId to, bool heartbeat) {
  size_t k = static_cast<size_t>(std::find(peers_.begin(), peers_.end(), to) - peers_.begin());
  Index next = next_index_[k];
  if (next <= ps_.snapshot_index) {  // the entries it needs were compacted away
    Message m;
    m.type = MsgType::InstallSnapshot;
    m.from = id_;
    m.to = to;
    m.term = ps_.current_term;
    m.prev_log_index = ps_.snapshot_index;
    m.prev_log_term = ps_.snapshot_term;
    m.leader_commit = commit_index_;
    m.snapshot = ps_.snapshot;
    out_.push_back(std::move(m));
    return;
  }
  Message m;
  m.type = MsgType::AppendEntries;
  m.from = id_;
  m.to = to;
  m.term = ps_.current_term;
  m.prev_log_index = next - 1;
  m.prev_log_term = term_at(next - 1);
  m.leader_commit = commit_index_;
  if (!heartbeat || next <= last_log_index()) {
    Index end = std::min<Index>(last_log_index(), next + cfg_.max_entries_per_append - 1);
    for (Index i = next; i <= end; ++i) m.entries.push_back(entry(i));
  }
  out_.push_back(std::move(m));
}

std::optional<Index> Node::propose(std::string payload) {
  if (role_ != Role::Leader) return std::nullopt;
  Entry e;
  e.term = ps_.current_term;
  e.index = last_log_index() + 1;
  e.payload = std::move(payload);
  ps_.log.push_back(std::move(e));
  dirty_ = true;
  if (peers_.empty()) advance_commit();
  // pipeline: replicate() sends it, once per take_outbound() however many were
  // proposed; heartbeats keep their own schedule.
  if (cfg_.pipeline) return last_log_index();
  ticks_since_heartbeat_ = 0;
  for (NodeId p : peers_) send_append(p, false);
  return last_log_index();
}

void Node::handle_vote_request(const Message& m, bool pre) {
  Message r;
  r.type = pre ? MsgType::PreVoteResp : MsgType::RequestVoteResp;
  r.from = id_;
  r.to = m.from;
  r.term = ps_.current_term;
  const bool up_to_date = m.last_log_term > last_log_term() ||
                          (m.last_log_term == last_log_term() && m.last_log_index >= last_log_index());
  if (pre) {
    // Grant only if a real vote in m.term could succeed here and no leader
    // is known to be alive: a leader refuses, and so does a follower that
    // heard from one within the minimum election timeout. Nothing changes.
    const bool leader_alive =
        role_ == Role::Leader ||
        (leader_.has_value() && ticks_since_heard_ < alive_window());
    r.ok = m.term > ps_.current_term && up_to_date && !leader_alive;
    if (leader_alive && m.term > ps_.current_term && up_to_date) ++counters_.pre_votes_refused_leader_alive;
    if (pre_voting_ && cfg_.pre_vote_yield && m.term == ps_.current_term + 1) {
      // Both of us are campaigning for the same term: exactly one goes on.
      const bool theirs_ahead =
          m.last_log_term > last_log_term() ||
          (m.last_log_term == last_log_term() &&
           (m.last_log_index > last_log_index() || (m.last_log_index == last_log_index() && m.from > id_)));
      if (theirs_ahead) {
        if (r.ok) {
          pre_voting_ = false;
          votes_ = 0;
          voters_.clear();
          reset_election_timer();
        }
      } else {
        // Refuse, and ask again now: the peer is campaigning, so it no longer
        // counts a leader alive, and our own pre-vote may be one it refused
        // earlier (pre_voting_ outlives a round that failed). At most once per
        // tick, so no exchange of pre-votes can outrun the timers.
        r.ok = false;
        if (!reasked_this_tick_) {
          reasked_this_tick_ = true;
          start_pre_vote();
        }
      }
    }
    if (r.ok) r.term = m.term;  // echo the proposed term so the sender can match it
  } else {
    const bool can_vote = !ps_.voted_for.has_value() || *ps_.voted_for == m.from;
    r.ok = m.term == ps_.current_term && can_vote && up_to_date;
    if (r.ok) {
      ps_.voted_for = m.from;
      dirty_ = true;
      reset_election_timer();
    }
  }
  out_.push_back(std::move(r));
}

void Node::handle(const Message& m) {
  // A pre-vote carries a proposed term, not one anyone holds yet, so it never
  // moves our term; a granted pre-vote response echoes that proposed term. A
  // refusal carries the responder's real term, which we adopt if it is ahead.
  const bool proposed_term =
      m.type == MsgType::PreVote || (m.type == MsgType::PreVoteResp && m.ok);
  if (!proposed_term && m.term > ps_.current_term) {
    const bool from_leader = m.type == MsgType::AppendEntries || m.type == MsgType::InstallSnapshot;
    become_follower(m.term, from_leader ? std::optional<NodeId>(m.from) : std::nullopt);
  }
  switch (m.type) {
    case MsgType::PreVote:
      handle_vote_request(m, true);
      break;
    case MsgType::PreVoteResp: {
      if (!pre_voting_ || !m.ok || m.term != ps_.current_term + 1) break;
      if (std::find(voters_.begin(), voters_.end(), m.from) != voters_.end()) break;
      voters_.push_back(m.from);
      if (++votes_ >= quorum()) become_candidate();
      break;
    }
    case MsgType::RequestVote:
      handle_vote_request(m, false);
      break;
    case MsgType::RequestVoteResp: {
      if (role_ != Role::Candidate || m.term != ps_.current_term || !m.ok) break;
      if (std::find(voters_.begin(), voters_.end(), m.from) != voters_.end()) break;
      voters_.push_back(m.from);
      if (++votes_ >= quorum()) become_leader();
      break;
    }
    case MsgType::AppendEntries: {
      Message r;
      r.type = MsgType::AppendEntriesResp;
      r.from = id_;
      r.to = m.from;
      r.term = ps_.current_term;
      if (m.term < ps_.current_term) {
        r.ok = false;
        out_.push_back(std::move(r));
        break;
      }
      // Valid leader for this term.
      if (role_ != Role::Follower) become_follower(m.term, m.from);
      leader_ = m.from;
      pre_voting_ = false;
      ticks_since_heard_ = 0;
      // Log consistency check. Below our snapshot everything is committed, so it
      // matches the leader by the Log Matching property; check from there.
      const Index base = ps_.snapshot_index;
      if (m.prev_log_index > last_log_index() ||
          (m.prev_log_index >= base && term_at(m.prev_log_index) != m.prev_log_term)) {
        r.ok = false;
        // Hint: the follower's last index (or the start of the conflicting term).
        if (m.prev_log_index > last_log_index()) {
          r.hint_index = last_log_index() + 1;
        } else {
          Term bad = term_at(m.prev_log_index);
          Index i = m.prev_log_index;
          while (i > base + 1 && term_at(i - 1) == bad) --i;
          r.hint_index = i;
        }
        out_.push_back(std::move(r));
        break;
      }
      // Append new entries, truncating any conflict.
      Index idx = m.prev_log_index;
      bool truncated = false;
      for (const Entry& e : m.entries) {
        ++idx;
        if (idx <= base) continue;  // already in our snapshot
        if (idx <= last_log_index()) {
          if (entry(idx).term == e.term) continue;
          ps_.log.resize(idx - base - 1);
          dirty_ = true;
          truncated = true;
          durable_index_ = std::min(durable_index_, idx - 1);  // what the disk holds past here is stale
        }
        ps_.log.push_back(e);
        dirty_ = true;
      }
      Index last_new = m.prev_log_index + m.entries.size();
      if (m.leader_commit > commit_index_)
        commit_index_ = std::min<Index>(m.leader_commit, std::max(last_new, commit_index_));
      r.ok = true;
      if (!cfg_.durable_acks) {
        r.match_index = last_new;
      } else {
        // Everything up to last_new matches this leader's log. So does what an
        // earlier AppendEntries of the same term confirmed beyond it (a reordered
        // or repeated message), unless this one truncated the log.
        if (matched_term_ != ps_.current_term || truncated) {
          matched_ = last_new;
          acked_ = 0;
        } else {
          matched_ = std::max(matched_, last_new);
        }
        matched_term_ = ps_.current_term;
        r.match_index = std::min(matched_, durable_index_);
        r.hint_index = matched_;
        acked_ = std::max(acked_, r.match_index);
      }
      out_.push_back(std::move(r));
      break;
    }
    case MsgType::InstallSnapshot:
      install_snapshot(m);
      break;
    case MsgType::AppendEntriesResp: {
      if (role_ != Role::Leader || m.term != ps_.current_term) break;
      auto it = std::find(peers_.begin(), peers_.end(), m.from);
      if (it == peers_.end()) break;
      size_t k = static_cast<size_t>(it - peers_.begin());
      if (m.ok) {
        if (m.match_index > match_index_[k]) match_index_[k] = m.match_index;
        // hint_index: what the follower holds beyond what it has made durable.
        const Index held = std::max(m.match_index, m.hint_index);
        next_index_[k] = std::max(next_index_[k], held + 1);
        advance_commit();
        if (cfg_.pipeline) {
          // Its log agrees with ours up to `held`: from here on it gets entries
          // as they come. replicate() sends what it is owed.
          held_index_[k] = std::max(held_index_[k], held);
          probing_[k] = 0;
          probe_sent_[k] = 0;
        } else if (next_index_[k] <= last_log_index()) {
          send_append(m.from, false);
        }
      } else {
        // pipeline: every message sent names an entry before next_index, and a
        // rejection suggests an index at or below the one named. One that does
        // not answers a message from before next_index last moved back: the peer
        // is being probed from an earlier index already.
        if (cfg_.pipeline && m.hint_index >= next_index_[k]) break;
        next_index_[k] = std::max<Index>(1, std::min(m.hint_index ? m.hint_index : next_index_[k] - 1,
                                                     next_index_[k] - 1));
        probing_[k] = 1;
        probe_sent_[k] = 1;
        held_index_[k] = std::min(held_index_[k], next_index_[k] - 1);
        send_append(m.from, false);
      }
      break;
    }
  }
}

void Node::advance_commit() {
  // Highest N > commit_index with a quorum of match_index >= N and log[N].term == current.
  for (Index n = last_log_index(); n > commit_index_; --n) {
    if (term_at(n) != ps_.current_term) break;  // only commit current-term entries by counting
    size_t count = durable_index() >= n ? 1 : 0;  // self, once n is on our own disk
    for (Index mi : match_index_)
      if (mi >= n) ++count;
    if (count >= quorum()) {
      commit_index_ = n;
      break;
    }
  }
}

void Node::set_durable(Index i) {
  i = std::min(i, last_log_index());
  if (i <= durable_index_) return;
  durable_index_ = i;
  if (!cfg_.durable_acks) return;
  if (role_ == Role::Leader) {
    advance_commit();
    return;
  }
  // Tell the leader what the disk now holds of the entries it sent.
  if (role_ != Role::Follower || !leader_ || matched_term_ != ps_.current_term) return;
  const Index upto = std::min(matched_, durable_index_);
  if (upto <= acked_) return;
  Message r;
  r.type = MsgType::AppendEntriesResp;
  r.from = id_;
  r.to = *leader_;
  r.term = ps_.current_term;
  r.ok = true;
  r.match_index = upto;
  r.hint_index = matched_;
  acked_ = upto;
  out_.push_back(std::move(r));
}

std::vector<Entry> Node::take_committed() {
  std::vector<Entry> out;
  while (last_applied_ < commit_index_) {
    ++last_applied_;
    out.push_back(entry(last_applied_));
  }
  return out;
}

void Node::install_snapshot(const Message& m) {
  Message r;
  r.type = MsgType::AppendEntriesResp;
  r.from = id_;
  r.to = m.from;
  r.term = ps_.current_term;
  if (m.term < ps_.current_term) {
    out_.push_back(std::move(r));
    return;
  }
  if (role_ != Role::Follower) become_follower(m.term, m.from);
  leader_ = m.from;
  pre_voting_ = false;
  ticks_since_heard_ = 0;
  const Index idx = m.prev_log_index;
  r.ok = true;
  r.match_index = idx;
  if (idx <= commit_index_) {  // nothing new: we already hold everything it covers
    // Not capped at the durable index, unlike an AppendEntries ack: everything
    // up to commit_index_ is on a quorum of disks already, so this adds no commit.
    r.match_index = std::max(idx, std::min(commit_index_, last_log_index()));
    out_.push_back(std::move(r));
    return;
  }
  // Keep our entries after the snapshot only if the log agrees at its last entry.
  EntryLog tail;
  reserve_log(tail);
  if (idx < last_log_index() && term_at(idx) == m.prev_log_term)
    tail.assign(ps_.log.begin() + static_cast<std::ptrdiff_t>(idx - ps_.snapshot_index),
                ps_.log.end());
  ps_.log = std::move(tail);
  ps_.snapshot_index = idx;
  ps_.snapshot_term = m.prev_log_term;
  ps_.snapshot = m.snapshot;
  dirty_ = true;
  // The host writes a snapshot and the log after it synchronously, before this
  // answer leaves; the image itself matches the leader up to idx.
  durable_index_ = std::max(std::min(durable_index_, last_log_index()), idx);
  matched_ = idx;
  matched_term_ = ps_.current_term;
  acked_ = idx;
  commit_index_ = idx;
  last_applied_ = idx;
  pending_snapshot_ = Snapshot{idx, m.prev_log_term, m.snapshot};
  // The commit index stops at the snapshot, whatever the leader's is. The tail
  // kept above agrees with the leader at idx and nowhere else that anyone has
  // checked: it can hold entries of an old term that reached nobody. The next
  // AppendEntries checks it, replaces what differs and moves the commit index.
  out_.push_back(std::move(r));
}

void Node::compact(Index upto, std::string data, EntryLog* erased) {
  if (upto <= ps_.snapshot_index || upto > last_applied_) return;
  const Term t = term_at(upto);
  const auto first_kept = ps_.log.begin() + static_cast<std::ptrdiff_t>(upto - ps_.snapshot_index);
  if (erased) {
    EntryLog kept;
    reserve_log(kept);
    kept.insert(kept.end(), std::make_move_iterator(first_kept),
                std::make_move_iterator(ps_.log.end()));
    ps_.log.swap(kept);
    *erased = std::move(kept);
  } else {
    ps_.log.erase(ps_.log.begin(), first_kept);
  }
  ps_.snapshot_index = upto;
  ps_.snapshot_term = t;
  ps_.snapshot = std::move(data);
  dirty_ = true;
  durable_index_ = std::max(durable_index_, upto);  // the host writes the image synchronously
}

}  // namespace raft
