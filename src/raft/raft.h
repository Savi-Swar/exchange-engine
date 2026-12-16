// Raft consensus core (Ongaro & Ousterhout 2014), written as a pure state
// machine: no threads, no clocks, no sockets. The host calls tick() once per
// time unit, feeds inbound messages to handle(), drains outbound messages
// with take_outbound(), and drains committed entries with take_committed().
// All randomness comes from a seeded generator, so a simulated cluster is
// fully deterministic and every test is reproducible from its seed.
//
// Scope (quarter 3 of the roadmap, started early): leader election, log
// replication, commit, follower catch-up, term handling, persistent-state
// hooks, pre-vote (thesis section 9.6), snapshots and log compaction (paper
// section 7). Not yet: membership changes, leadership transfer, chunked
// snapshot transfer.
#pragma once

#include <array>
#include <cstdint>
#include <deque>
#include <optional>
#include <string>
#include <utility>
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
  // Leader to a follower whose next entry was compacted away: prev_log_index /
  // prev_log_term name the snapshot's last included entry, `snapshot` is the
  // state machine image. Answered with AppendEntriesResp (match_index = index).
  InstallSnapshot,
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
  Index match_index = 0;  // on success: last index now replicated (and durable, see durable_acks)
  // On failure: the follower's suggested next_index. On success: the last index
  // it holds that matches the leader's log, durable or not (0 from a node that
  // does not say), so the leader sends what follows without waiting for the disk.
  Index hint_index = 0;
  // InstallSnapshot
  std::string snapshot;
};

// A state machine image covering every entry up to `index` (whose term is `term`).
struct Snapshot {
  Index index = 0;
  Term term = 0;
  std::string data;
};

enum class Role : uint8_t { Follower, Candidate, Leader };

struct Config {
  uint32_t election_timeout_min = 10;  // ticks
  // 10 to 17 ticks: with the server's 5 ms tick, 50 to 85 ms. The maximum bounds
  // a clean election after a leader crash (the minimum, which sets how long a
  // silent leader still counts as alive, stays at 50 ms). It was 20 (100 ms) until
  // bench/predictions/2026-12-06-failover-tail.md.
  uint32_t election_timeout_max = 17;
  uint32_t heartbeat_interval = 3;
  size_t max_entries_per_append = 64;
  // A timed-out follower first asks for pre-votes and only bumps its term
  // once a quorum would vote for it. Peers refuse while they still hear from
  // a leader, so a node that was partitioned or restarted cannot depose a
  // healthy leader by arriving with an inflated term.
  bool pre_vote = true;
  // Two followers that time out within a round trip of each other both pass
  // pre-vote, both become candidates of the same term, vote for themselves and
  // split; the next round waits a whole election timeout again. With this on, a
  // node still pre-voting that is asked for a pre-vote by a peer campaigning for
  // the same term lets exactly one of them go on: the one with the more
  // up-to-date log, and on equal logs the higher id. It grants and drops its own
  // pre-vote, or refuses and asks again at once. Pre-vote changes no term, vote or log,
  // so this affects only who stands, never what a real vote decides.
  bool pre_vote_yield = true;
  // Timeouts follow this node's own loop (DESIGN.md section 9, timing): with g
  // the current pass (advance()) or the second-widest of the last 32, whichever
  // is larger, in ticks, the drawn election timeout is scaled by
  // max(1, 2g / election_timeout_min), capped at adaptive_cap ticks, and it
  // counts a leader alive for max(min, 2g). While every pass is at most half
  // the minimum timeout nothing changes.
  bool adaptive_timeout = true;
  uint32_t adaptive_cap = 200;
  // The host makes appended entries durable (fsync) off its loop and reports how
  // far with set_durable(). Until then a follower's acknowledgement stops at its
  // durable index, and a leader does not count itself toward a commit beyond its
  // own; nothing else waits, so heartbeats keep their schedule while a disk is
  // slow and a leader with a slow disk commits through its followers (Ongaro's
  // thesis, 10.2.1). The host still persists the term, the vote, a snapshot and
  // a rewritten log before anything leaves it. Off: every entry counts as
  // durable as soon as it is in the log (the host persists before it sends).
  bool durable_acks = false;
  // Pipelined replication (bench/predictions/2026-12-14-pipelined-appends.md).
  // Off: propose() sends every peer everything from its next_index, and
  // next_index moves when the peer answers, so each proposal copies the whole
  // unanswered window again. On: propose() sends nothing; replicate(), which
  // take_outbound() calls, sends each peer only the entries from its next_index
  // on and moves next_index past them without waiting for the answer. A peer of
  // a new leader, and a peer that rejected, gets one message at a time (as with
  // this off, but one per answer, not one per proposal) until it answers a
  // message with success. At most pipeline_window entries are outstanding to
  // one peer. Followers behave the same either way.
  bool pipeline = false;
  size_t pipeline_window = 4096;
  // Room for this many entries is reserved in the log at the start, after a
  // restore, a compaction and an image install, so a log that stays under it
  // never doubles (vector log only; 0 = none; --raft-log-reserve).
  size_t log_reserve = 0;
};

// What must survive a crash. The host persists this when persist_dirty() is
// true (after every handle()/propose() that changes it) and restores it on
// restart. Kept simple: whole-state persistence; a real store appends.
// The in-memory log. A std::vector by default: it doubles when full, moving every
// entry in one loop pass (DESIGN.md 17.8). With -DEXCHANGE_RAFT_LOG_DEQUE=ON (the
// A/B of bench/predictions/2026-12-16-raft-log-growth.md) a std::deque, which
// grows by blocks and never moves an entry.
#ifdef EXCHANGE_RAFT_LOG_DEQUE
using EntryLog = std::deque<Entry>;
inline constexpr bool kEntryLogIsDeque = true;
#else
using EntryLog = std::vector<Entry>;
inline constexpr bool kEntryLogIsDeque = false;
#endif

struct PersistentState {
  Term current_term = 0;
  std::optional<NodeId> voted_for;
  // Entries up to snapshot_index live only in `snapshot` (opaque to Raft).
  Index snapshot_index = 0;
  Term snapshot_term = 0;
  std::string snapshot;
  EntryLog log;  // log[i].index == snapshot_index + i + 1
};

class Node {
 public:
  Node(NodeId id, std::vector<NodeId> peers, Config cfg, uint64_t seed);

  // Restore after a crash: persistent state back, volatile state fresh.
  void restore(PersistentState s);
  const PersistentState& persistent() const { return ps_; }
  bool persist_dirty() const { return dirty_; }
  void clear_dirty() { dirty_ = false; }
  // durable_acks: every entry up to `i` is on stable storage (an fsync that
  // started after they were written has returned, or the host just wrote the
  // whole log synchronously). Never moves backwards except when a conflict
  // truncates the log below it. A follower then acknowledges what this
  // uncovered; a leader re-counts its commit.
  void set_durable(Index i);
  Index durable_index() const { return cfg_.durable_acks ? durable_index_ : last_log_index(); }

  NodeId id() const { return id_; }
  Role role() const { return role_; }
  Term term() const { return ps_.current_term; }
  std::optional<NodeId> leader() const { return leader_; }
  Index commit_index() const { return commit_index_; }
  Index last_applied() const { return last_applied_; }
  Index snapshot_index() const { return ps_.snapshot_index; }
  Index last_log_index() const { return ps_.snapshot_index + ps_.log.size(); }
  Term last_log_term() const { return ps_.log.empty() ? ps_.snapshot_term : ps_.log.back().term; }

  // Advance time by one tick: election timeouts and heartbeats.
  void tick();
  // Advance time by `ticks` at once: one host pass that covered that much wall
  // time. A follower or candidate counts every tick; a leader late by more than
  // one tick heartbeats at once (its followers' clocks kept running). The pass
  // width feeds the adaptive timeout.
  void advance(uint32_t ticks);
  // The election timeout in force now, in ticks (for tests and metrics).
  uint32_t effective_timeout() const;
  // Election diagnostics, cumulative since start; they change no behaviour.
  // A host reports them so a slow failover can be traced to its cause: a
  // pre-vote round that failed (each round started counts), a refusal because
  // a leader still counted alive, or a timeout the adaptive rule stretched
  // (the effective timeout in force when this node's timer last fired).
  struct ElectionCounters {
    uint64_t pre_vote_rounds = 0;
    uint64_t pre_votes_refused_leader_alive = 0;
    uint32_t last_fired_timeout = 0;  // ticks
  };
  const ElectionCounters& election_counters() const { return counters_; }
  // Leader only (otherwise a no-op): heartbeat now, as if heartbeat_interval
  // ticks had passed. For hosts that drop missed ticks (raft/host_clock.h).
  void heartbeat_now() {
    if (role_ == Role::Leader) broadcast_heartbeat();
  }
  // Handle one inbound message.
  void handle(const Message& m);
  // Leader only: append a client command. Returns its index, or nullopt if
  // this node is not the leader (the host should redirect to leader()).
  std::optional<Index> propose(std::string payload);

  // pipeline: build what each peer is owed now. Leader only; otherwise a no-op.
  void replicate();
  std::vector<Message> take_outbound() {
    if (cfg_.pipeline) replicate();
    return std::move(out_);
  }
  // Entries committed since the last call, in index order. Includes the
  // leader no-ops (empty payload); hosts skip those. Call take_snapshot() first:
  // after a restore or an InstallSnapshot the state machine must load the image
  // before applying the entries that follow it.
  std::vector<Entry> take_committed();
  // A snapshot the host must load into its state machine, replacing it (after
  // restore() from a persisted snapshot, or after a leader sent one).
  std::optional<Snapshot> take_snapshot() { return std::exchange(pending_snapshot_, std::nullopt); }
  // Log compaction: the host has applied everything up to `upto` and `data` is
  // its state machine image at that point. Entries up to `upto` are dropped.
  // Ignored unless snapshot_index() < upto <= last_applied(). With `erased` the
  // dropped entries are not freed here: they are left in it (with the hollow
  // remains of the kept ones) for the caller to free on another thread, and the
  // call costs a move of the kept entries.
  void compact(Index upto, std::string data, EntryLog* erased = nullptr);
  // The log's capacity (entries; the vector log only, else 0), for tests.
  size_t log_capacity() const {
#ifdef EXCHANGE_RAFT_LOG_DEQUE
    return 0;
#else
    return ps_.log.capacity();
#endif
  }

  // For tests and metrics.
  size_t peers() const { return peers_.size(); }

 private:
  void reserve_log(EntryLog& log) const;
  size_t quorum() const { return (peers_.size() + 1) / 2 + 1; }
  void become_follower(Term t, std::optional<NodeId> leader);
  void become_candidate();
  void start_pre_vote();
  void handle_vote_request(const Message& m, bool pre);
  void become_leader();
  void reset_election_timer();
  void send_append(NodeId to, bool heartbeat);
  Message append_to(size_t k) const;  // an empty AppendEntries at peer k's next_index
  bool replicate_peer(size_t k);      // pipeline: true if it built a message
  void broadcast_heartbeat();
  void advance_commit();
  // Valid for i == 0, i == snapshot_index and i in (snapshot_index, last_log_index].
  Term term_at(Index i) const {
    if (i == 0) return 0;
    if (i <= ps_.snapshot_index) return i == ps_.snapshot_index ? ps_.snapshot_term : 0;
    return ps_.log[i - ps_.snapshot_index - 1].term;
  }
  const Entry& entry(Index i) const { return ps_.log[i - ps_.snapshot_index - 1]; }
  void install_snapshot(const Message& m);
  uint64_t rng();

  NodeId id_;
  std::vector<NodeId> peers_;
  Config cfg_;
  uint64_t rng_state_;

  PersistentState ps_;
  bool dirty_ = false;
  // durable_acks. matched_: the last index known to match the leader of
  // matched_term_ (what its AppendEntries confirmed); acked_: the match_index
  // last sent to it.
  Index durable_index_ = 0;
  Index matched_ = 0;
  Term matched_term_ = 0;
  Index acked_ = 0;

  Role role_ = Role::Follower;
  std::optional<NodeId> leader_;
  Index commit_index_ = 0;
  Index last_applied_ = 0;
  uint32_t ticks_since_heard_ = 0;
  uint32_t election_timeout_ = 0;
  std::array<uint32_t, 32> pass_gaps_{};  // widths of recent advance() passes, in ticks
  size_t pass_pos_ = 0;
  uint32_t observed_gap() const;
  uint32_t alive_window() const;
  uint32_t ticks_since_heartbeat_ = 0;
  bool reasked_this_tick_ = false;  // pre_vote_yield: asked again this tick
  size_t votes_ = 0;
  std::vector<NodeId> voters_;
  bool pre_voting_ = false;  // follower collecting pre-votes for term + 1
  ElectionCounters counters_;
  std::optional<Snapshot> pending_snapshot_;

  // Leader state, indexed like peers_.
  std::vector<Index> next_index_;
  std::vector<Index> match_index_;
  // pipeline. probing_: the peer gets one message at a time; probe_sent_: that
  // message is out and unanswered (a heartbeat sends it again); held_index_: the
  // last index a successful answer said the peer holds, durable or not.
  std::vector<uint8_t> probing_;
  std::vector<uint8_t> probe_sent_;
  std::vector<Index> held_index_;

  std::vector<Message> out_;
};

}  // namespace raft
