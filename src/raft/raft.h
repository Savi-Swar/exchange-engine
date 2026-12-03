// Raft consensus core (Ongaro & Ousterhout 2014), written as a pure state
// machine: no threads, no clocks, no sockets. The host calls tick() once per
// time unit, feeds inbound messages to handle(), drains outbound messages
// with take_outbound(), and drains committed entries with take_committed().
// All randomness comes from a seeded generator, so a simulated cluster is
// fully deterministic and every test is reproducible from its seed.
//
// Scope (quarter 3 of the roadmap, started early): leader election, log
// replication, commit, follower catch-up, term handling, persistent-state
// hooks, pre-vote (thesis section 9.6). Not yet: snapshots/log compaction,
// membership changes, leadership transfer.
#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace raft {

using NodeId = uint32_t;
using Term = uint64_t;
using Index = uint64_t;

struct Entry {
  Term term = 0;
  Index index = 0;
  std::string payload;  // opaque to Raft; empty = leader no-op (hosts skip it)
};

enum class MsgType : uint8_t {
  RequestVote,
  RequestVoteResp,
  AppendEntries,
  AppendEntriesResp,
  // Pre-vote: same fields as RequestVote, but `term` is the term the sender
  // would campaign in and nobody persists anything. Appended last so the
  // numeric values of the first four (on the wire as uint32) never change.
  PreVote,
  PreVoteResp,
};

struct Message {
  MsgType type = MsgType::RequestVote;
  NodeId from = 0;
  NodeId to = 0;
  Term term = 0;
  // RequestVote
  Index last_log_index = 0;
  Term last_log_term = 0;
  // RequestVoteResp / AppendEntriesResp
  bool ok = false;
  // AppendEntries
  Index prev_log_index = 0;
  Term prev_log_term = 0;
  Index leader_commit = 0;
  std::vector<Entry> entries;
  // AppendEntriesResp
  Index match_index = 0;  // on success: last index now replicated
  Index hint_index = 0;   // on failure: follower's suggested next_index
};

enum class Role : uint8_t { Follower, Candidate, Leader };

struct Config {
  uint32_t election_timeout_min = 10;  // ticks
  uint32_t election_timeout_max = 20;
  uint32_t heartbeat_interval = 3;
  size_t max_entries_per_append = 64;
  // A timed-out follower first asks for pre-votes and only bumps its term
  // once a quorum would vote for it. Peers refuse while they still hear from
  // a leader, so a node that was partitioned or restarted cannot depose a
  // healthy leader by arriving with an inflated term.
  bool pre_vote = true;
};

// What must survive a crash. The host persists this when persist_dirty() is
// true (after every handle()/propose() that changes it) and restores it on
// restart. Kept simple: whole-state persistence; a real store appends.
struct PersistentState {
  Term current_term = 0;
  std::optional<NodeId> voted_for;
  std::vector<Entry> log;  // log[i].index == i + 1
};

class Node {
 public:
  Node(NodeId id, std::vector<NodeId> peers, Config cfg, uint64_t seed);

  // Restore after a crash: persistent state back, volatile state fresh.
  void restore(PersistentState s);
  const PersistentState& persistent() const { return ps_; }
  bool persist_dirty() const { return dirty_; }
  void clear_dirty() { dirty_ = false; }

  NodeId id() const { return id_; }
  Role role() const { return role_; }
  Term term() const { return ps_.current_term; }
  std::optional<NodeId> leader() const { return leader_; }
  Index commit_index() const { return commit_index_; }
  Index last_log_index() const { return ps_.log.size(); }
  Term last_log_term() const { return ps_.log.empty() ? 0 : ps_.log.back().term; }

  // Advance time by one tick: election timeouts and heartbeats.
  void tick();
  // Handle one inbound message.
  void handle(const Message& m);
  // Leader only: append a client command. Returns its index, or nullopt if
  // this node is not the leader (the host should redirect to leader()).
  std::optional<Index> propose(std::string payload);

  std::vector<Message> take_outbound() { return std::move(out_); }
  // Entries committed since the last call, in index order. Includes the
  // leader no-ops (empty payload); hosts skip those.
  std::vector<Entry> take_committed();

  // For tests and metrics.
  size_t peers() const { return peers_.size(); }

 private:
  size_t quorum() const { return (peers_.size() + 1) / 2 + 1; }
  void become_follower(Term t, std::optional<NodeId> leader);
  void become_candidate();
  void start_pre_vote();
  void handle_vote_request(const Message& m, bool pre);
  void become_leader();
  void reset_election_timer();
  void send_append(NodeId to, bool heartbeat);
  void broadcast_heartbeat();
  void advance_commit();
  Term term_at(Index i) const { return i == 0 ? 0 : ps_.log[i - 1].term; }
  uint64_t rng();

  NodeId id_;
  std::vector<NodeId> peers_;
  Config cfg_;
  uint64_t rng_state_;

  PersistentState ps_;
  bool dirty_ = false;

  Role role_ = Role::Follower;
  std::optional<NodeId> leader_;
  Index commit_index_ = 0;
  Index last_applied_ = 0;
  uint32_t ticks_since_heard_ = 0;
  uint32_t election_timeout_ = 0;
  uint32_t ticks_since_heartbeat_ = 0;
  size_t votes_ = 0;
  std::vector<NodeId> voters_;
  bool pre_voting_ = false;  // follower collecting pre-votes for term + 1

  // Leader state, indexed like peers_.
  std::vector<Index> next_index_;
  std::vector<Index> match_index_;

  std::vector<Message> out_;
};

}  // namespace raft
