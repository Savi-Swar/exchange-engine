// Deterministic cluster simulator for the Raft core: simulated network with
// per-message delay and loss, partitions, crashes with persistent-state
// restore, and the safety invariants a Jepsen-style harness would check:
//   * election safety: at most one leader per term
//   * state machine safety: every node's applied sequence is a prefix of the
//     longest one (same payload at the same index everywhere)
//   * leader completeness: nothing a node applied is ever lost
#pragma once

#include <algorithm>
#include <cstdlib>
#include <deque>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "raft/raft.h"

namespace raftsim {

// RAFT_SIM_PIPELINE=1: every simulation that does not say otherwise runs with
// raft::Config::pipeline on. ctest runs the simulator tests both ways
// (tests/CMakeLists.txt); the zone study runs with it unset.
inline raft::Config default_config() {
  raft::Config cfg;
  const char* e = std::getenv("RAFT_SIM_PIPELINE");
  cfg.pipeline = e != nullptr && *e == '1';
  return cfg;
}

struct Params {
  size_t nodes = 3;
  uint64_t seed = 1;
  uint32_t min_delay = 1;
  uint32_t max_delay = 3;
  double drop_prob = 0.0;
  raft::Config cfg = default_config();
  // Each node compacts its log into a snapshot every this many applied entries
  // (0 = never). The snapshot is the applied (index, payload) list, serialized.
  size_t snapshot_every = 0;
  // Zones: zone[i] is node i's zone (empty = one zone). A message between zones
  // takes cross_min..cross_max extra ticks on top of min_delay..max_delay.
  std::vector<int> zone;
  uint32_t cross_min = 0;
  uint32_t cross_max = 0;
  // Each node's Raft clock ticks once every node_period simulator ticks, at its
  // own phase (a server's loop ticks every --raft-tick-ms on its own schedule,
  // while messages are handled as they arrive). 1: every node ticks every tick.
  uint32_t node_period = 1;
  // With cfg.durable_acks: a node's appended entries reach its disk this many
  // ticks at most after they are written (drawn per sync, at least 1), and a
  // crash loses whatever had not (a power loss, stricter than a killed process).
  // The term, the vote, a snapshot and a rewritten log are written at once, as
  // the server's host does. Sim::set_sync_lag overrides it per node.
  uint32_t sync_lag_max = 1;
};

class Sim {
 public:
  explicit Sim(Params p) : p_(p), rng_(p.seed * 7919 + 17) {
    if (p.node_period == 0) throw std::invalid_argument("raftsim: node_period must be at least 1");
    std::vector<raft::NodeId> ids;
    for (size_t i = 0; i < p.nodes; ++i) ids.push_back(static_cast<raft::NodeId>(i));
    for (size_t i = 0; i < p.nodes; ++i) {
      nodes_.push_back(std::make_unique<raft::Node>(ids[i], ids, p.cfg, p.seed + i * 1000));
      alive_.push_back(true);
      disk_.emplace_back();
      synced_.emplace_back();
      sync_due_.push_back(0);
      sync_target_.push_back(0);
      sync_image_.emplace_back();
      sync_lag_.push_back(p.sync_lag_max);
      written_.emplace_back();
      applied_.emplace_back();
      applied_index_.emplace_back();
      applied_last_index_.push_back(0);
      installed_.push_back(0);
      restored_from_.push_back(0);
      group_.push_back(0);
      // Spread phases without drawing from rng_, so period 1 replays as before.
      phase_.push_back(static_cast<uint32_t>((p.seed * 2654435761ULL + i * 40503ULL) % p.node_period));
    }
  }

  raft::Node& node(size_t i) { return *nodes_[i]; }
  bool alive(size_t i) const { return alive_[i]; }
  uint64_t now() const { return tick_; }
  const std::vector<std::string>& applied(size_t i) const { return applied_[i]; }
  // Snapshots a node loaded from a leader (not from its own disk on restart).
  size_t snapshots_installed(size_t i) const { return installed_[i]; }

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
    sync_due_[i] = 0;  // an fsync in flight never returns
    // In-flight messages to a crashed node are dropped on delivery.
  }
  // durable_acks: how long node i's fsyncs take from now on, in ticks at most
  // (kStalled: they never return, a disk that accepts writes and syncs nothing).
  static constexpr uint32_t kStalled = UINT32_MAX;
  void set_sync_lag(size_t i, uint32_t ticks) { sync_lag_[i] = ticks; }
  void restart(size_t i) {
    std::vector<raft::NodeId> ids;
    for (size_t k = 0; k < nodes_.size(); ++k) ids.push_back(static_cast<raft::NodeId>(k));
    nodes_[i] = std::make_unique<raft::Node>(static_cast<raft::NodeId>(i), ids, p_.cfg,
                                             p_.seed + i * 1000 + tick_);
    if (p_.cfg.durable_acks) {  // what had been synced, under the latest term and vote
      raft::PersistentState s = synced_[i];
      s.current_term = disk_[i].current_term;
      s.voted_for = disk_[i].voted_for;
      disk_[i] = std::move(s);
    }
    nodes_[i]->restore(disk_[i]);
    synced_[i] = disk_[i];
    sync_due_[i] = 0;
    written_[i] = Written{disk_[i].snapshot_index, disk_[i].log.size(),
                          disk_[i].log.empty() ? 0 : disk_[i].log.back().term};
    restored_from_[i] = disk_[i].snapshot_index;
    alive_[i] = true;
    // The node re-applies from index 1 (no snapshots yet); drain() checks that
    // what it re-applies equals what it applied before the crash.
  }
  void partition(const std::vector<int>& groups) { group_ = groups; }
  void heal() { std::fill(group_.begin(), group_.end(), 0); }
  void set_drop(double p) { p_.drop_prob = p; }

  // Propose through the current leader; returns false if there is none.
  bool propose(const std::string& payload) { return propose_index(payload).has_value(); }
  std::optional<raft::Index> propose_index(const std::string& payload) {
    int l = leader();
    if (l < 0) return std::nullopt;
    auto idx = nodes_[static_cast<size_t>(l)]->propose(payload);
    if (idx) proposed_.push_back(payload);
    return idx;
  }

  void step(size_t ticks = 1) {
    for (size_t t = 0; t < ticks; ++t) {
      ++tick_;
      for (size_t i = 0; i < nodes_.size(); ++i)
        if (alive_[i] && (tick_ + phase_[i]) % p_.node_period == 0) nodes_[i]->tick();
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
        if (!p_.zone.empty() && p_.zone[i] != p_.zone[m.to])
          d += p_.cross_min + static_cast<uint32_t>(rnd() % (p_.cross_max - p_.cross_min + 1));
        net_.push_back(Packet{tick_ + d, std::move(m)});
      }
      if (auto snap = nodes_[i]->take_snapshot()) {
        if (snap->index == restored_from_[i])
          restored_from_[i] = 0;  // its own snapshot, loaded on restart
        else
          ++installed_[i];
        for (auto& [index, payload] : decode(snap->data)) apply(i, index, payload);
        applied_last_index_[i] = std::max(applied_last_index_[i], snap->index);
      }
      for (raft::Entry& e : nodes_[i]->take_committed()) {
        if (e.payload.empty()) continue;  // leader no-op
        apply(i, e.index, e.payload);
      }
      if (p_.snapshot_every > 0) {
        raft::Node& n = *nodes_[i];
        if (n.last_applied() >= n.snapshot_index() + p_.snapshot_every)
          n.compact(n.last_applied(), encode(i, n.last_applied()));
      }
      if (nodes_[i]->persist_dirty()) {
        disk_[i] = nodes_[i]->persistent();
        nodes_[i]->clear_dirty();
      }
      if (p_.cfg.durable_acks) sync(i);
    }
  }

  // The host's durability, as server/replica.h does it: appended entries are
  // written at once and synced later; a new snapshot or a log that is no longer
  // an extension of what was written is rewritten and synced on the spot.
  void sync(size_t i) {
    raft::Node& n = *nodes_[i];
    const raft::PersistentState& ps = n.persistent();
    // The host's append-only test (RaftHost::persist): same snapshot, and the
    // last entry written is still in place (same index and term: same entry
    // and same log before it).
    Written& w = written_[i];
    const bool extends = ps.snapshot_index == w.snapshot_index && ps.log.size() >= w.entries &&
                         (w.entries == 0 || ps.log[w.entries - 1].term == w.last_term);
    w = Written{ps.snapshot_index, ps.log.size(), ps.log.empty() ? 0 : ps.log.back().term};
    if (!extends) {
      synced_[i] = ps;
      sync_due_[i] = 0;
      n.set_durable(n.last_log_index());
      return;
    }
    if (sync_due_[i] != 0 && tick_ >= sync_due_[i]) {  // the fsync in flight returned
      synced_[i] = std::move(sync_image_[i]);
      sync_due_[i] = 0;
      n.set_durable(sync_target_[i]);
    }
    if (sync_due_[i] == 0 && sync_lag_[i] != kStalled && n.last_log_index() > n.durable_index()) {
      sync_image_[i] = ps;  // what is written when the fsync starts
      sync_target_[i] = n.last_log_index();
      sync_due_[i] = tick_ + 1 + (sync_lag_[i] > 1 ? rnd() % sync_lag_[i] : 0);
    }
  }

  // The state machine: the applied (index, payload) list. Applying an index at or
  // below what was applied before (a restart re-applying, or a snapshot covering
  // it) must reproduce exactly what was applied then.
  void apply(size_t i, raft::Index index, const std::string& payload) {
    auto& idx = applied_index_[i];
    if (index <= applied_last_index_[i]) {
      auto it = std::lower_bound(idx.begin(), idx.end(), index);
      if (it == idx.end() || *it != index || applied_[i][static_cast<size_t>(it - idx.begin())] != payload)
        violate("node " + std::to_string(i) + " re-applied a different entry at " + std::to_string(index));
      return;
    }
    applied_[i].push_back(payload);
    idx.push_back(index);
    applied_last_index_[i] = index;
  }

  std::string encode(size_t i, raft::Index upto) const {
    std::string out;
    for (size_t k = 0; k < applied_index_[i].size() && applied_index_[i][k] <= upto; ++k)
      out += std::to_string(applied_index_[i][k]) + ":" + std::to_string(applied_[i][k].size()) + ":" +
             applied_[i][k];
    return out;
  }

  static std::vector<std::pair<raft::Index, std::string>> decode(const std::string& s) {
    std::vector<std::pair<raft::Index, std::string>> out;
    size_t p = 0;
    while (p < s.size()) {
      size_t a = s.find(':', p), b = s.find(':', a + 1);
      raft::Index index = std::stoull(s.substr(p, a - p));
      size_t len = std::stoull(s.substr(a + 1, b - a - 1));
      out.emplace_back(index, s.substr(b + 1, len));
      p = b + 1 + len;
    }
    return out;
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
    // State machine safety: the first value applied at an index anywhere is
    // canonical, and every node must apply exactly that value there. Checked
    // incrementally (each applied entry once), which is as strict as comparing
    // every node with the longest sequence on every tick.
    for (size_t i = 0; i < nodes_.size(); ++i) {
      const auto& a = applied_[i];
      size_t& done = checked_[i];
      if (done > a.size()) done = a.size();  // shrinking is reported below
      for (size_t k = done; k < a.size(); ++k) {
        if (k == canonical_.size())
          canonical_.push_back(a[k]);
        else if (a[k] != canonical_[k])
          violate("node " + std::to_string(i) + " diverges at index " + std::to_string(k + 1));
      }
      done = a.size();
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
  std::vector<uint32_t> phase_;
  uint64_t tick_ = 0;
  std::vector<std::unique_ptr<raft::Node>> nodes_;
  std::vector<bool> alive_;
  std::vector<raft::PersistentState> disk_;
  // durable_acks: what node i's disk holds after its last completed sync, the
  // fsync in flight (0 = none; when it returns, up to which index, the bytes it covers),
  // and how long its fsyncs take.
  std::vector<raft::PersistentState> synced_;
  std::vector<uint64_t> sync_due_;
  std::vector<raft::Index> sync_target_;
  std::vector<raft::PersistentState> sync_image_;
  std::vector<uint32_t> sync_lag_;
  struct Written {
    raft::Index snapshot_index = 0;
    size_t entries = 0;
    raft::Term last_term = 0;
  };
  std::vector<Written> written_;
  std::vector<std::vector<std::string>> applied_;
  std::vector<std::vector<raft::Index>> applied_index_;
  std::vector<raft::Index> applied_last_index_;
  std::vector<size_t> installed_;
  std::vector<raft::Index> restored_from_;
  std::vector<int> group_;
  std::deque<Packet> net_;
  std::vector<std::string> proposed_;
  std::map<raft::Term, size_t> leader_of_term_;
  std::map<size_t, size_t> applied_high_;
  std::map<size_t, size_t> checked_;
  std::vector<std::string> canonical_;
  size_t violations_ = 0;
  std::string first_violation_;
};

}  // namespace raftsim
