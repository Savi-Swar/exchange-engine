#include "raft/raft.h"

#include <algorithm>

namespace raft {

Node::Node(NodeId id, std::vector<NodeId> peers, Config cfg, uint64_t seed)
    : id_(id), peers_(std::move(peers)), cfg_(cfg), rng_state_(seed * 0x9e3779b97f4a7c15ULL + id + 1) {
  peers_.erase(std::remove(peers_.begin(), peers_.end(), id_), peers_.end());
  next_index_.assign(peers_.size(), 1);
  match_index_.assign(peers_.size(), 0);
  reset_election_timer();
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
  dirty_ = false;
  role_ = Role::Follower;
  leader_.reset();
  commit_index_ = 0;
  last_applied_ = 0;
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
  ticks_since_heartbeat_ = 0;
  // Append a no-op in the new term (Raft section 8): committing it commits
  // every earlier entry already on a majority, which advance_commit() will
  // not do by counting alone. Hosts skip entries with an empty payload.
  propose(std::string());
}

void Node::tick() {
  if (role_ == Role::Leader) {
    if (++ticks_since_heartbeat_ >= cfg_.heartbeat_interval) broadcast_heartbeat();
    return;
  }
  if (++ticks_since_heard_ >= election_timeout_) {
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
  for (NodeId p : peers_) send_append(p, true);
}

void Node::send_append(NodeId to, bool heartbeat) {
  size_t k = static_cast<size_t>(std::find(peers_.begin(), peers_.end(), to) - peers_.begin());
  Index next = next_index_[k];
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
    for (Index i = next; i <= end; ++i) m.entries.push_back(ps_.log[i - 1]);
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
        (leader_.has_value() && ticks_since_heard_ < cfg_.election_timeout_min);
    r.ok = m.term > ps_.current_term && up_to_date && !leader_alive;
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
    become_follower(m.term, m.type == MsgType::AppendEntries ? std::optional<NodeId>(m.from)
                                                             : std::nullopt);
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
      // Log consistency check.
      if (m.prev_log_index > last_log_index() || term_at(m.prev_log_index) != m.prev_log_term) {
        r.ok = false;
        // Hint: the follower's last index (or the start of the conflicting term).
        if (m.prev_log_index > last_log_index()) {
          r.hint_index = last_log_index() + 1;
        } else {
          Term bad = term_at(m.prev_log_index);
          Index i = m.prev_log_index;
          while (i > 1 && term_at(i - 1) == bad) --i;
          r.hint_index = i;
        }
        out_.push_back(std::move(r));
        break;
      }
      // Append new entries, truncating any conflict.
      Index idx = m.prev_log_index;
      for (const Entry& e : m.entries) {
        ++idx;
        if (idx <= last_log_index()) {
          if (ps_.log[idx - 1].term == e.term) continue;
          ps_.log.resize(idx - 1);
          dirty_ = true;
        }
        ps_.log.push_back(e);
        dirty_ = true;
      }
      Index last_new = m.prev_log_index + m.entries.size();
      if (m.leader_commit > commit_index_)
        commit_index_ = std::min<Index>(m.leader_commit, std::max(last_new, commit_index_));
      r.ok = true;
      r.match_index = last_new;
      out_.push_back(std::move(r));
      break;
    }
    case MsgType::AppendEntriesResp: {
      if (role_ != Role::Leader || m.term != ps_.current_term) break;
      auto it = std::find(peers_.begin(), peers_.end(), m.from);
      if (it == peers_.end()) break;
      size_t k = static_cast<size_t>(it - peers_.begin());
      if (m.ok) {
        if (m.match_index > match_index_[k]) match_index_[k] = m.match_index;
        next_index_[k] = std::max(next_index_[k], m.match_index + 1);
        advance_commit();
        if (next_index_[k] <= last_log_index()) send_append(m.from, false);
      } else {
        next_index_[k] = std::max<Index>(1, std::min(m.hint_index ? m.hint_index : next_index_[k] - 1,
                                                     next_index_[k] - 1));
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
    size_t count = 1;  // self
    for (Index mi : match_index_)
      if (mi >= n) ++count;
    if (count >= quorum()) {
      commit_index_ = n;
      break;
    }
  }
}

std::vector<Entry> Node::take_committed() {
  std::vector<Entry> out;
  while (last_applied_ < commit_index_) {
    ++last_applied_;
    out.push_back(ps_.log[last_applied_ - 1]);
  }
  return out;
}

}  // namespace raft
