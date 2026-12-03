// Deterministic cluster simulator for the Raft core: simulated network with
// per-message delay and loss, partitions, crashes with persistent-state
// restore, and the safety invariants a Jepsen-style harness would check:
//   * election safety: at most one leader per term
//   * state machine safety: every node's applied sequence is a prefix of the
//     longest one (same payload at the same index everywhere)
//   * leader completeness: nothing a node applied is ever lost
#pragma once

#include <algorithm>
#include <deque>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "raft/raft.h"

namespace raftsim {

struct Params {
  size_t nodes = 3;
  uint64_t seed = 1;
  uint32_t min_delay = 1;
  uint32_t max_delay = 3;
  double drop_prob = 0.0;
  raft::Config cfg{};
};

class Sim {
 public:
  explicit Sim(Params p) : p_(p), rng_(p.seed * 7919 + 17) {
    std::vector<raft::NodeId> ids;
    for (size_t i = 0; i < p.nodes; ++i) ids.push_back(static_cast<raft::NodeId>(i));
    for (size_t i = 0; i < p.nodes; ++i) {
      nodes_.push_back(std::make_unique<raft::Node>(ids[i], ids, p.cfg, p.seed + i * 1000));
      alive_.push_back(true);
      disk_.emplace_back();
      applied_.emplace_back();
      applied_index_.emplace_back();
      applied_last_index_.push_back(0);
      group_.push_back(0);
    }
  }

  raft::Node& node(size_t i) { return *nodes_[i]; }
  bool alive(size_t i) const { return alive_[i]; }
  uint64_t now() const { return tick_; }
  const std::vector<std::string>& applied(size_t i) const { return applied_[i]; }

  // Returns the index of the unique alive leader with the highest term, or -1.
  int leader() const {
    int best = -1;
    raft::Term best_term = 0;
    for (size_t i = 0; i < nodes_.size(); ++i) {
      if (!alive_[i] || nodes_[i]->role() != raft::Role::Leader) continue;
      if (best < 0 || nodes_[i]->term() > best_term) {
        best = static_cast<int>(i);
        best_term = nodes_[i]->term();
      }
    }
    return best;
  }

  void crash(size_t i) {
    alive_[i] = false;
    // In-flight messages to a crashed node are dropped on delivery.
  }
  void restart(size_t i) {
    std::vector<raft::NodeId> ids;
    for (size_t k = 0; k < nodes_.size(); ++k) ids.push_back(static_cast<raft::NodeId>(k));
    nodes_[i] = std::make_unique<raft::Node>(static_cast<raft::NodeId>(i), ids, p_.cfg,
                                             p_.seed + i * 1000 + tick_);
    nodes_[i]->restore(disk_[i]);
    alive_[i] = true;
    // The node re-applies from index 1 (no snapshots yet); drain() checks that
    // what it re-applies equals what it applied before the crash.
  }
  void partition(const std::vector<int>& groups) { group_ = groups; }
  void heal() { std::fill(group_.begin(), group_.end(), 0); }
  void set_drop(double p) { p_.drop_prob = p; }

  // Propose through the current leader; returns false if there is none.
  bool propose(const std::string& payload) {
    int l = leader();
    if (l < 0) return false;
    bool ok = nodes_[static_cast<size_t>(l)]->propose(payload).has_value();
    if (ok) proposed_.push_back(payload);
    return ok;
  }

  void step(size_t ticks = 1) {
    for (size_t t = 0; t < ticks; ++t) {
      ++tick_;
      for (size_t i = 0; i < nodes_.size(); ++i)
        if (alive_[i]) nodes_[i]->tick();
      drain();
      deliver();
      drain();
      check();
    }
  }

  // Run until the cluster is quiet and all alive nodes agree, or max ticks.
  void settle(size_t max_ticks = 500) {
    for (size_t t = 0; t < max_ticks; ++t) {
      step();
      if (net_.empty() && converged()) return;
    }
  }

  bool converged() const {
    size_t n = 0;
    for (size_t i = 0; i < nodes_.size(); ++i)
      if (alive_[i]) n = std::max(n, applied_[i].size());
    for (size_t i = 0; i < nodes_.size(); ++i)
      if (alive_[i] && applied_[i].size() != n) return false;
    return true;
  }

  const std::vector<std::string>& longest_applied() const {
    size_t best = 0;
    for (size_t i = 1; i < nodes_.size(); ++i)
      if (applied_[i].size() > applied_[best].size()) best = i;
    return applied_[best];
  }

  size_t violations() const { return violations_; }
  const std::string& first_violation() const { return first_violation_; }

 private:
  struct Packet {
    uint64_t at;
    raft::Message m;
  };

  uint64_t rnd() {
    uint64_t z = (rng_ += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
  }

  void drain() {
    for (size_t i = 0; i < nodes_.size(); ++i) {
      if (!alive_[i]) continue;
      for (raft::Message& m : nodes_[i]->take_outbound()) {
        if (p_.drop_prob > 0 && (rnd() % 10000) < static_cast<uint64_t>(p_.drop_prob * 10000)) continue;
        uint32_t d = p_.min_delay + static_cast<uint32_t>(rnd() % (p_.max_delay - p_.min_delay + 1));
        net_.push_back(Packet{tick_ + d, std::move(m)});
      }
      for (raft::Entry& e : nodes_[i]->take_committed()) {
        if (e.payload.empty()) continue;  // leader no-op
        auto& idx = applied_index_[i];
        if (e.index <= applied_last_index_[i]) {
          // Re-applied after a restart: must be identical to what was applied before.
          auto it = std::lower_bound(idx.begin(), idx.end(), e.index);
          if (it == idx.end() || *it != e.index ||
              applied_[i][static_cast<size_t>(it - idx.begin())] != e.payload)
            violate("node " + std::to_string(i) + " re-applied a different entry at " +
                    std::to_string(e.index));
        } else {
          applied_[i].push_back(e.payload);
          idx.push_back(e.index);
          applied_last_index_[i] = e.index;
        }
      }
      if (nodes_[i]->persist_dirty()) {
        disk_[i] = nodes_[i]->persistent();
        nodes_[i]->clear_dirty();
      }
    }
  }

  void deliver() {
    std::deque<Packet> later;
    while (!net_.empty()) {
      Packet p = std::move(net_.front());
      net_.pop_front();
      if (p.at > tick_) {
        later.push_back(std::move(p));
        continue;
      }
      size_t to = p.m.to, from = p.m.from;
      if (!alive_[to] || group_[to] != group_[from]) continue;
      nodes_[to]->handle(p.m);
    }
    net_ = std::move(later);
  }

  void check() {
    // Election safety.
    for (size_t i = 0; i < nodes_.size(); ++i) {
      if (!alive_[i] || nodes_[i]->role() != raft::Role::Leader) continue;
      raft::Term t = nodes_[i]->term();
      auto it = leader_of_term_.find(t);
      if (it != leader_of_term_.end() && it->second != i)
        violate("two leaders in term " + std::to_string(t));
      leader_of_term_[t] = i;
    }
    // State machine safety and leader completeness.
    const auto& ref = longest_applied();
    for (size_t i = 0; i < nodes_.size(); ++i) {
      const auto& a = applied_[i];
      for (size_t k = 0; k < a.size(); ++k)
        if (a[k] != ref[k]) violate("node " + std::to_string(i) + " diverges at index " + std::to_string(k + 1));
      // Nothing once applied may be lost: a node's applied list never shrinks.
      if (a.size() < applied_high_[i]) violate("node " + std::to_string(i) + " lost applied entries");
      applied_high_[i] = std::max(applied_high_[i], a.size());
    }
  }

  void violate(const std::string& what) {
    if (violations_++ == 0) first_violation_ = "tick " + std::to_string(tick_) + ": " + what;
  }

  Params p_;
  uint64_t rng_;
  uint64_t tick_ = 0;
  std::vector<std::unique_ptr<raft::Node>> nodes_;
  std::vector<bool> alive_;
  std::vector<raft::PersistentState> disk_;
  std::vector<std::vector<std::string>> applied_;
  std::vector<std::vector<raft::Index>> applied_index_;
  std::vector<raft::Index> applied_last_index_;
  std::vector<int> group_;
  std::deque<Packet> net_;
  std::vector<std::string> proposed_;
  std::map<raft::Term, size_t> leader_of_term_;
  std::map<size_t, size_t> applied_high_;
  size_t violations_ = 0;
  std::string first_violation_;
};

}  // namespace raftsim
