#include "raft/raft.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdio>

#include "raft/image_schedule.h"
#include "raft_sim.h"

using raftsim::Params;
using raftsim::Sim;

namespace {

std::string pay(int i) { return "cmd" + std::to_string(i); }

TEST(Raft, SingleNodeIsLeaderAndCommitsImmediately) {
  Params p;
  p.nodes = 1;
  Sim s(p);
  s.step(30);
  ASSERT_EQ(s.leader(), 0);
  ASSERT_TRUE(s.propose("a"));
  s.step(2);
  ASSERT_EQ(s.applied(0).size(), 1u);
  EXPECT_EQ(s.applied(0)[0], "a");
}

TEST(Raft, ElectsExactlyOneLeader) {
  for (uint64_t seed = 1; seed <= 20; ++seed) {
    Params p;
    p.seed = seed;
    Sim s(p);
    s.step(100);
    ASSERT_GE(s.leader(), 0) << "seed " << seed;
    int leaders = 0;
    for (size_t i = 0; i < 3; ++i) leaders += s.node(i).role() == raft::Role::Leader;
    EXPECT_EQ(leaders, 1) << "seed " << seed;
    EXPECT_EQ(s.violations(), 0u) << s.first_violation();
  }
}

TEST(Raft, ReplicatesInOrderToAllNodes) {
  Params p;
  p.nodes = 5;
  Sim s(p);
  s.step(100);
  ASSERT_GE(s.leader(), 0);
  for (int i = 0; i < 1000; ++i) {
    ASSERT_TRUE(s.propose(pay(i)));
    if (i % 10 == 0) s.step();
  }
  s.settle(2000);
  ASSERT_TRUE(s.converged());
  ASSERT_EQ(s.applied(0).size(), 1000u);
  for (int i = 0; i < 1000; ++i) EXPECT_EQ(s.applied(0)[static_cast<size_t>(i)], pay(i));
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

TEST(Raft, LeaderCrashLosesNothingCommitted) {
  Params p;
  p.nodes = 3;
  Sim s(p);
  s.step(100);
  int l = s.leader();
  ASSERT_GE(l, 0);
  for (int i = 0; i < 200; ++i) s.propose(pay(i));
  s.settle(500);
  size_t committed = s.applied(static_cast<size_t>(l)).size();
  EXPECT_EQ(committed, 200u);
  s.crash(static_cast<size_t>(l));
  s.step(100);
  int l2 = s.leader();
  ASSERT_GE(l2, 0);
  ASSERT_NE(l2, l);
  for (int i = 200; i < 400; ++i) s.propose(pay(i));
  s.settle(500);
  s.restart(static_cast<size_t>(l));
  s.settle(1000);
  ASSERT_TRUE(s.converged());
  const auto& a = s.longest_applied();
  ASSERT_EQ(a.size(), 400u);
  for (int i = 0; i < 400; ++i) EXPECT_EQ(a[static_cast<size_t>(i)], pay(i));
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

TEST(Raft, PartitionedLeaderCannotCommitAndIsOverwritten) {
  Params p;
  p.nodes = 5;
  Sim s(p);
  s.step(100);
  int l = s.leader();
  ASSERT_GE(l, 0);
  for (int i = 0; i < 50; ++i) s.propose(pay(i));
  s.settle(500);
  // Isolate the leader with one follower (minority).
  std::vector<int> groups(5, 0);
  groups[static_cast<size_t>(l)] = 1;
  groups[static_cast<size_t>((l + 1) % 5)] = 1;
  s.partition(groups);
  // Old leader keeps accepting proposals it can never commit.
  for (int i = 0; i < 20; ++i) s.node(static_cast<size_t>(l)).propose("orphan" + std::to_string(i));
  s.step(100);
  int l2 = s.leader();  // majority side elects a new leader with a higher term
  ASSERT_GE(l2, 0);
  ASSERT_NE(l2, l);
  for (int i = 50; i < 100; ++i) s.node(static_cast<size_t>(l2)).propose(pay(i));
  s.settle(500);
  EXPECT_EQ(s.applied(static_cast<size_t>(l)).size(), 50u);  // orphans never applied
  s.heal();
  s.settle(1000);
  ASSERT_TRUE(s.converged());
  const auto& a = s.longest_applied();
  ASSERT_EQ(a.size(), 100u);
  for (int i = 0; i < 100; ++i) EXPECT_EQ(a[static_cast<size_t>(i)], pay(i));
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

TEST(Raft, ConvergesUnderMessageLoss) {
  Params p;
  p.nodes = 3;
  p.drop_prob = 0.2;
  p.max_delay = 5;
  Sim s(p);
  s.step(300);
  int proposed = 0;
  for (int t = 0; t < 3000; ++t) {
    if (t % 3 == 0 && s.propose(pay(proposed))) ++proposed;
    s.step();
  }
  s.set_drop(0.0);
  s.settle(2000);
  ASSERT_TRUE(s.converged());
  EXPECT_GT(proposed, 500);
  // Everything committed is a prefix of what was proposed, in order.
  const auto& a = s.longest_applied();
  EXPECT_GT(a.size(), 400u);
  for (size_t i = 0; i < a.size(); ++i) EXPECT_EQ(a[i], pay(static_cast<int>(i)));
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

// durable_acks: an entry commits once a quorum of DISKS holds it, whoever's they
// are. Nothing commits while fewer than a quorum have synced it; a leader whose
// own disk syncs nothing still commits through its two followers.
TEST(RaftDurable, CommitNeedsAQuorumOfDisksNotTheLeaders) {
  Params p;
  p.nodes = 3;
  p.cfg.durable_acks = true;
  Sim s(p);
  s.step(100);
  const int l = s.leader();
  ASSERT_GE(l, 0);
  const size_t f1 = static_cast<size_t>((l + 1) % 3), f2 = static_cast<size_t>((l + 2) % 3);
  for (size_t i = 0; i < 3; ++i) s.set_sync_lag(i, Sim::kStalled);
  for (int i = 0; i < 20; ++i) ASSERT_TRUE(s.propose(pay(i)));
  s.step(200);
  ASSERT_EQ(s.leader(), l) << "heartbeats do not wait for a disk";
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(s.applied(i).size(), 0u) << "node " << i;  // on no disk yet
  s.set_sync_lag(f1, 1);
  s.step(200);
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(s.applied(i).size(), 0u) << "node " << i;  // on one disk of three
  s.set_sync_lag(f2, 1);  // the leader's own disk still syncs nothing
  s.step(200);
  ASSERT_EQ(s.leader(), l);
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(s.applied(i).size(), 20u) << "node " << i;
  EXPECT_LT(s.node(static_cast<size_t>(l)).durable_index(), s.node(static_cast<size_t>(l)).last_log_index());
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

// durable_acks: the leader counts itself as soon as its own disk holds the entry.
TEST(RaftDurable, TheLeadersDiskAndOneFollowersCommit) {
  Params p;
  p.nodes = 3;
  p.cfg.durable_acks = true;
  Sim s(p);
  s.step(100);
  const int l = s.leader();
  ASSERT_GE(l, 0);
  const size_t f1 = static_cast<size_t>((l + 1) % 3), f2 = static_cast<size_t>((l + 2) % 3);
  s.set_sync_lag(f1, Sim::kStalled);
  s.set_sync_lag(f2, Sim::kStalled);
  s.set_sync_lag(static_cast<size_t>(l), 1);
  for (int i = 0; i < 20; ++i) ASSERT_TRUE(s.propose(pay(i)));
  s.step(200);
  EXPECT_EQ(s.applied(static_cast<size_t>(l)).size(), 0u);  // its own disk only: one of three
  s.set_sync_lag(f1, 3);
  s.step(200);
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(s.applied(i).size(), 20u) << "node " << i;
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

// durable_acks: a power loss on every node at once keeps everything that was
// acknowledged (applied by the leader) and may lose the rest. Without the rule
// (acknowledging what is only written) the applied entries would be gone.
TEST(RaftDurable, AWholeClusterPowerLossKeepsWhatWasApplied) {
  for (uint64_t seed = 1; seed <= 20; ++seed) {
    Params p;
    p.nodes = 3;
    p.seed = seed;
    p.cfg.durable_acks = true;
    p.sync_lag_max = 12;
    Sim s(p);
    s.step(100);
    ASSERT_GE(s.leader(), 0);
    int proposed = 0;
    for (int t = 0; t < 150 + static_cast<int>(seed) * 7; ++t) {
      if (s.propose(pay(proposed))) ++proposed;
      s.step();
    }
    size_t applied = 0;
    for (size_t i = 0; i < 3; ++i) applied = std::max(applied, s.applied(i).size());
    ASSERT_GT(applied, 20u) << "seed " << seed;
    ASSERT_LT(applied, static_cast<size_t>(proposed)) << "seed " << seed << ": cut mid-stream";
    for (size_t i = 0; i < 3; ++i) s.crash(i);
    for (size_t i = 0; i < 3; ++i) s.restart(i);
    // settle() stops at the first tick with an empty network and equal applied
    // counts. Three restarted followers waiting out their election timeouts
    // are that, and so is a leader waiting for a disk, so step first.
    s.step(300);
    ASSERT_GE(s.leader(), 0) << "seed " << seed;
    ASSERT_TRUE(s.propose("after"));
    s.step(300);
    s.settle(2000);
    EXPECT_EQ(s.violations(), 0u) << "seed " << seed << ": " << s.first_violation();
    const auto& a = s.longest_applied();
    ASSERT_GE(a.size(), applied + 1) << "seed " << seed;
    for (size_t k = 0; k < applied; ++k) EXPECT_EQ(a[k], pay(static_cast<int>(k))) << "seed " << seed;
  }
}

// -- durable_acks: what one follower may acknowledge, message by message --------
//
// The chaos passes do not reach these histories (the verifier's seven mutants of
// the rules below all survived them, run 48081754934), so each is scripted: one
// real Node, and AppendEntries written by hand as a leader would send them.

raft::Message append_from(raft::NodeId leader, raft::Term term, raft::Index prev, raft::Term prev_term,
                          std::vector<raft::Entry> entries) {
  raft::Message m;
  m.type = raft::MsgType::AppendEntries;
  m.from = leader;
  m.to = 0;
  m.term = term;
  m.prev_log_index = prev;
  m.prev_log_term = prev_term;
  m.entries = std::move(entries);
  return m;
}

std::vector<raft::Entry> entries_of(raft::Term term, raft::Index first, raft::Index last) {
  std::vector<raft::Entry> v;
  for (raft::Index i = first; i <= last; ++i) v.push_back({term, i, "t" + std::to_string(term)});
  return v;
}

// The node's answers to AppendEntries (and to InstallSnapshot, which is answered
// the same way) since the last call.
std::vector<raft::Message> acks(raft::Node& n) {
  std::vector<raft::Message> v;
  for (raft::Message& m : n.take_outbound())
    if (m.type == raft::MsgType::AppendEntriesResp) v.push_back(std::move(m));
  return v;
}

raft::Node durable_follower() {
  raft::Config cfg;
  cfg.durable_acks = true;
  return raft::Node(0, {0, 1, 2}, cfg, 7);
}

// What an earlier leader confirmed says nothing about the next leader's log. The
// follower holds 1..5 of term 1, all on disk and all acknowledged to node 1. Node
// 2 wins term 2 with a log that shares only 1..3, and its first AppendEntries
// carries 2..3: nothing conflicts, so nothing is truncated, and 4..5 are still
// the old leader's.
TEST(RaftDurable, AFollowerAcknowledgesANewLeaderOnlyWhatThatLeaderSent) {
  raft::Node f = durable_follower();
  f.handle(append_from(1, 1, 0, 0, entries_of(1, 1, 5)));
  f.set_durable(5);
  auto first = acks(f);
  ASSERT_FALSE(first.empty());
  EXPECT_EQ(first.back().match_index, 5u);

  f.handle(append_from(2, 2, 1, 1, entries_of(1, 2, 3)));
  auto a = acks(f);
  ASSERT_EQ(a.size(), 1u);
  EXPECT_TRUE(a[0].ok);
  EXPECT_EQ(a[0].to, 2u);
  EXPECT_EQ(a[0].match_index, 3u);  // not 5
  EXPECT_EQ(a[0].hint_index, 3u);
  EXPECT_EQ(f.last_log_index(), 5u);  // the stale tail is still there, unconfirmed
}

// An fsync that returns after the term changed acknowledges nothing: the entries
// it covers were confirmed by the old leader, and the new one has so far only
// been refused.
TEST(RaftDurable, AnFsyncThatReturnsUnderANewLeaderAcknowledgesNothingOfTheOldOnes) {
  raft::Node f = durable_follower();
  f.handle(append_from(1, 1, 0, 0, entries_of(1, 1, 5)));
  f.set_durable(2);
  auto first = acks(f);
  ASSERT_FALSE(first.empty());
  EXPECT_EQ(first.back().match_index, 2u);

  // The new leader holds 1..8 of term 1 and appended 9 in its own term 2. The
  // follower has nothing at 8, so it refuses.
  f.handle(append_from(2, 2, 8, 1, entries_of(2, 9, 9)));
  auto refused = acks(f);
  ASSERT_EQ(refused.size(), 1u);
  EXPECT_FALSE(refused[0].ok);
  EXPECT_EQ(f.term(), 2u);

  f.set_durable(5);  // the sync started in term 1 returns
  EXPECT_EQ(f.durable_index(), 5u);
  EXPECT_TRUE(acks(f).empty());
}

// The entries kept after an installed snapshot agree with the leader at the
// snapshot's last entry and nowhere else. The follower holds 1..10 of term 1,
// four of them on disk; node 2 of term 2 installs a snapshot at 5. When the old
// sync returns, 6..10 are on disk and still not this leader's.
TEST(RaftDurable, AfterAnInstalledSnapshotOnlyTheSnapshotIsAcknowledged) {
  raft::Node f = durable_follower();
  f.handle(append_from(1, 1, 0, 0, entries_of(1, 1, 10)));
  f.set_durable(4);
  (void)acks(f);

  raft::Message snap;
  snap.type = raft::MsgType::InstallSnapshot;
  snap.from = 2;
  snap.to = 0;
  snap.term = 2;
  snap.prev_log_index = 5;
  snap.prev_log_term = 1;
  snap.snapshot = "image of 1..5";
  snap.leader_commit = 5;
  f.handle(snap);
  auto a = acks(f);
  ASSERT_EQ(a.size(), 1u);
  EXPECT_TRUE(a[0].ok);
  EXPECT_EQ(a[0].match_index, 5u);
  EXPECT_EQ(f.last_log_index(), 10u);  // the tail is kept

  f.set_durable(10);
  for (const raft::Message& m : acks(f)) EXPECT_LE(m.match_index, 5u) << "acknowledged the unchecked tail";
}

// A truncation takes the durable index back with it: what the disk holds past
// the conflict is the old entry, and the new one in its place is not synced yet.
TEST(RaftDurable, ATruncationTakesTheDurableIndexBackWithIt) {
  raft::Node f = durable_follower();
  f.handle(append_from(1, 1, 0, 0, entries_of(1, 1, 5)));
  f.set_durable(5);
  (void)acks(f);

  f.handle(append_from(2, 2, 2, 1, entries_of(2, 3, 3)));  // 3 of term 2 replaces 3..5 of term 1
  EXPECT_EQ(f.last_log_index(), 3u);
  EXPECT_EQ(f.durable_index(), 2u);
  auto a = acks(f);
  ASSERT_EQ(a.size(), 1u);
  EXPECT_EQ(a[0].match_index, 2u);  // the new 3 is held (hint) and not yet on disk
  EXPECT_EQ(a[0].hint_index, 3u);

  f.set_durable(3);
  auto b = acks(f);
  ASSERT_EQ(b.size(), 1u);
  EXPECT_EQ(b[0].match_index, 3u);
}

// What a node restores came from its disk, so it counts as durable at once: a
// restarted follower acknowledges a leader's check of its log without waiting
// for a sync it has no reason to start.
TEST(RaftDurable, ARestoredLogIsDurable) {
  raft::Node f = durable_follower();
  raft::PersistentState ps;
  ps.current_term = 1;
  {
    auto v = entries_of(1, 1, 5);
    ps.log.assign(v.begin(), v.end());
  }
  f.restore(ps);
  EXPECT_EQ(f.durable_index(), 5u);
  f.handle(append_from(1, 1, 5, 1, {}));
  auto a = acks(f);
  ASSERT_EQ(a.size(), 1u);
  EXPECT_TRUE(a[0].ok);
  EXPECT_EQ(a[0].match_index, 5u);
}

// Random chaos: crashes, restarts, partitions, loss. Safety must hold at
// every tick; after the chaos stops the cluster must converge.
// Run twice: plain logs, and with every node compacting its log into a snapshot
// every 40 applied entries (so restarts restore from snapshots and lagging nodes
// catch up through InstallSnapshot while the chaos runs).
TEST(Raft, ChaosKeepsSafetyInvariants) {
  size_t installs = 0;  // over all seeds of the snapshot pass
  // And a third time with durable_acks: entries reach a node's disk up to 8 ticks
  // after they are written, and a crash is a power loss that drops the rest.
  for (bool durable : {false, true})
  for (size_t snapshot_every : {size_t{0}, size_t{40}})
  for (uint64_t seed = 1; seed <= 12; ++seed) {
    SCOPED_TRACE("snapshot_every " + std::to_string(snapshot_every) + (durable ? ", durable_acks" : ""));
    Params p;
    p.nodes = 5;
    p.seed = seed;
    p.max_delay = 4;
    p.snapshot_every = snapshot_every;
    p.cfg.durable_acks = durable;
    p.sync_lag_max = 8;
    Sim s(p);
    uint64_t r = seed * 1234567;
    auto rnd = [&] {
      r ^= r << 13;
      r ^= r >> 7;
      r ^= r << 17;
      return r;
    };
    int proposed = 0;
    for (int t = 0; t < 6000; ++t) {
      if (t % 4 == 0 && s.propose(pay(proposed))) ++proposed;
      if (t % 97 == 0) {
        size_t victim = rnd() % 5;
        size_t alive = 0;
        for (size_t i = 0; i < 5; ++i) alive += s.alive(i);
        if (s.alive(victim) && alive > 3)
          s.crash(victim);
        else if (!s.alive(victim))
          s.restart(victim);
      }
      if (t % 211 == 0) {
        std::vector<int> g(5);
        for (auto& x : g) x = static_cast<int>(rnd() % 2);
        s.partition(g);
      }
      if (t % 211 == 150) s.heal();
      if (t % 300 == 0) s.set_drop(static_cast<double>(rnd() % 30) / 100.0);
      s.step();
      ASSERT_EQ(s.violations(), 0u) << "seed " << seed << ": " << s.first_violation();
    }
    s.heal();
    s.set_drop(0.0);
    for (size_t i = 0; i < 5; ++i)
      if (!s.alive(i)) s.restart(i);
    s.settle(3000);
    EXPECT_TRUE(s.converged()) << "seed " << seed;
    EXPECT_GT(s.longest_applied().size(), 400u) << "seed " << seed;
    // A proposal accepted by a leader that then lost its majority may never
    // commit, so the applied sequence is an ordered subsequence of proposals
    // with no duplicates and no reordering.
    const auto& a = s.longest_applied();
    int prev = -1;
    for (size_t i = 0; i < a.size(); ++i) {
      int n = std::stoi(a[i].substr(3));
      ASSERT_GT(n, prev) << "seed " << seed << " at index " << i + 1;
      prev = n;
    }
    EXPECT_EQ(s.violations(), 0u) << "seed " << seed << ": " << s.first_violation();
    for (size_t i = 0; i < 5; ++i) {
      if (snapshot_every == 0) {
        EXPECT_EQ(s.snapshots_installed(i), 0u);
      }
      installs += s.snapshots_installed(i);
    }
  }
  // The snapshot pass must actually send InstallSnapshot, or it tests nothing new.
  EXPECT_GE(installs, 12u);
  std::printf("chaos: %zu snapshots installed over 12 seeds\n", installs);
}

// Pre-vote (Raft thesis section 9.6). A node cut off from the leader keeps
// timing out; without pre-vote each timeout bumps its term, and on rejoining
// that higher term forces the healthy leader to step down. With pre-vote it
// must first win a round that changes no state, which it cannot while the
// rest of the cluster still hears from the leader.
struct Rejoin {
  int leader_before = -1;
  int leader_after = -1;
  raft::Term term_before = 0;
  raft::Term max_term_after = 0;
  raft::Term isolated_term = 0;
  size_t applied = 0;
  size_t violations = 0;
};

Rejoin isolate_follower_then_heal(bool pre_vote, uint64_t seed) {
  Params p;
  p.nodes = 3;
  p.seed = seed;
  p.cfg.pre_vote = pre_vote;
  Sim s(p);
  s.step(100);
  Rejoin r;
  r.leader_before = s.leader();
  if (r.leader_before < 0) return r;
  const auto l = static_cast<size_t>(r.leader_before);
  r.term_before = s.node(l).term();
  for (int i = 0; i < 20; ++i) s.propose(pay(i));
  s.settle(300);
  const size_t f = (l + 1) % 3;
  std::vector<int> groups(3, 0);
  groups[f] = 1;
  s.partition(groups);
  s.step(400);  // about 25 election timeouts on the isolated side
  r.isolated_term = s.node(f).term();
  s.heal();
  s.step(200);
  for (int i = 20; i < 40; ++i) s.propose(pay(i));
  s.settle(500);
  r.leader_after = s.leader();
  for (size_t i = 0; i < 3; ++i) r.max_term_after = std::max(r.max_term_after, s.node(i).term());
  r.applied = s.longest_applied().size();
  r.violations = s.violations();
  return r;
}

TEST(Raft, PreVoteIsolatedFollowerRejoinsWithoutDisruptingLeader) {
  for (uint64_t seed = 1; seed <= 20; ++seed) {
    Rejoin r = isolate_follower_then_heal(true, seed);
    ASSERT_GE(r.leader_before, 0) << "seed " << seed;
    EXPECT_EQ(r.isolated_term, r.term_before) << "seed " << seed << ": pre-votes must not bump the term";
    EXPECT_EQ(r.leader_after, r.leader_before) << "seed " << seed;
    EXPECT_EQ(r.max_term_after, r.term_before) << "seed " << seed;
    EXPECT_EQ(r.applied, 40u) << "seed " << seed;
    EXPECT_EQ(r.violations, 0u) << "seed " << seed;
  }
}

TEST(Raft, WithoutPreVoteIsolatedFollowerForcesNewTerm) {
  // The control: the same scenario with pre-vote off disrupts the leader.
  for (uint64_t seed = 1; seed <= 20; ++seed) {
    Rejoin r = isolate_follower_then_heal(false, seed);
    ASSERT_GE(r.leader_before, 0) << "seed " << seed;
    EXPECT_GT(r.isolated_term, r.term_before + 10) << "seed " << seed;
    EXPECT_GT(r.max_term_after, r.term_before) << "seed " << seed;
    EXPECT_EQ(r.applied, 40u) << "seed " << seed;  // still safe, just disruptive
    EXPECT_EQ(r.violations, 0u) << "seed " << seed;
  }
}

TEST(Raft, PreVoteRoundChangesNoPersistentState) {
  raft::Config cfg;
  raft::Node n(0, {0, 1, 2}, cfg, 7);
  std::vector<raft::Message> out;
  for (int t = 0; t < 100 && out.empty(); ++t) {
    n.tick();
    out = n.take_outbound();
  }
  ASSERT_EQ(out.size(), 2u);
  for (const auto& m : out) {
    EXPECT_EQ(m.type, raft::MsgType::PreVote);
    EXPECT_EQ(m.term, 1u);  // the term it would campaign in
  }
  EXPECT_EQ(n.term(), 0u);
  EXPECT_FALSE(n.persistent().voted_for.has_value());
  EXPECT_EQ(n.role(), raft::Role::Follower);
  // One grant plus its own makes a quorum of three: now it campaigns for real.
  raft::Message grant;
  grant.type = raft::MsgType::PreVoteResp;
  grant.from = 1;
  grant.to = 0;
  grant.term = 1;
  grant.ok = true;
  n.handle(grant);
  EXPECT_EQ(n.role(), raft::Role::Candidate);
  EXPECT_EQ(n.term(), 1u);
  out = n.take_outbound();
  ASSERT_EQ(out.size(), 2u);
  EXPECT_EQ(out[0].type, raft::MsgType::RequestVote);
}

TEST(Raft, FollowerThatHearsALeaderRejectsPreVote) {
  raft::Config cfg;
  raft::Node n(1, {0, 1, 2}, cfg, 7);
  raft::Message hb;  // heartbeat from leader 0 in term 3
  hb.type = raft::MsgType::AppendEntries;
  hb.from = 0;
  hb.to = 1;
  hb.term = 3;
  n.handle(hb);
  (void)n.take_outbound();
  raft::Message pv;  // node 2 wants to campaign in term 4 with an equal log
  pv.type = raft::MsgType::PreVote;
  pv.from = 2;
  pv.to = 1;
  pv.term = 4;
  n.handle(pv);
  auto out = n.take_outbound();
  ASSERT_EQ(out.size(), 1u);
  EXPECT_EQ(out[0].type, raft::MsgType::PreVoteResp);
  EXPECT_FALSE(out[0].ok);
  EXPECT_EQ(n.term(), 3u);
  // Once the leader has been silent for a full minimum election timeout, grant.
  for (uint32_t t = 0; t < cfg.election_timeout_min; ++t) n.tick();
  (void)n.take_outbound();
  n.handle(pv);
  out = n.take_outbound();
  ASSERT_FALSE(out.empty());
  EXPECT_EQ(out.back().type, raft::MsgType::PreVoteResp);
  EXPECT_TRUE(out.back().ok);
  EXPECT_EQ(n.term(), 3u);  // granting a pre-vote changes nothing
  EXPECT_FALSE(n.persistent().voted_for.has_value());
}


// Two followers that time out within a round trip of each other (pre_vote_yield).
// A node that heard leader 0 in term 3 (optionally with one entry), then ticks
// until it starts its own pre-vote for term 4.
raft::Node pre_voting_node(raft::NodeId id, bool with_entry, bool yield = true) {
  raft::Config cfg;
  cfg.pre_vote_yield = yield;
  raft::Node n(id, {0, 1, 2}, cfg, 11 + id);
  raft::Message hb;
  hb.type = raft::MsgType::AppendEntries;
  hb.from = 0;
  hb.to = id;
  hb.term = 3;
  if (with_entry) hb.entries.push_back(raft::Entry{3, 1, "x"});
  n.handle(hb);
  (void)n.take_outbound();
  std::vector<raft::Message> out;
  for (uint32_t t = 0; t <= cfg.election_timeout_max + 1 && out.empty(); ++t) {
    n.tick();
    out = n.take_outbound();
  }
  EXPECT_FALSE(out.empty());
  EXPECT_EQ(out.front().type, raft::MsgType::PreVote);
  return n;
}

raft::Message pre_vote(raft::NodeId from, raft::NodeId to, raft::Index last_index) {
  raft::Message m;
  m.type = raft::MsgType::PreVote;
  m.from = from;
  m.to = to;
  m.term = 4;
  m.last_log_index = last_index;
  m.last_log_term = last_index ? 3 : 0;
  return m;
}

raft::Message pre_vote_grant(raft::NodeId from, raft::NodeId to) {
  raft::Message m;
  m.type = raft::MsgType::PreVoteResp;
  m.from = from;
  m.to = to;
  m.term = 4;
  m.ok = true;
  return m;
}

TEST(Raft, APreVotingNodeYieldsToAHigherIdPeerWithAnEqualLog) {
  raft::Node n = pre_voting_node(1, false);
  n.handle(pre_vote(2, 1, 0));
  auto out = n.take_outbound();
  ASSERT_EQ(out.size(), 1u);
  EXPECT_EQ(out[0].type, raft::MsgType::PreVoteResp);
  EXPECT_TRUE(out[0].ok);
  // Its own round is dropped: a late grant from node 2 does not make it stand.
  n.handle(pre_vote_grant(2, 1));
  EXPECT_EQ(n.role(), raft::Role::Follower);
  EXPECT_EQ(n.term(), 3u);
}

TEST(Raft, APreVotingNodeAheadRefusesAndAsksAgain) {
  raft::Node n = pre_voting_node(2, false);
  n.handle(pre_vote(1, 2, 0));
  auto out = n.take_outbound();
  ASSERT_EQ(out.size(), 3u);  // a fresh PreVote to 0 and 1, then the refusal
  EXPECT_EQ(out[0].type, raft::MsgType::PreVote);
  EXPECT_EQ(out[1].type, raft::MsgType::PreVote);
  EXPECT_EQ(out[2].type, raft::MsgType::PreVoteResp);
  EXPECT_FALSE(out[2].ok);
  n.handle(pre_vote_grant(1, 2));  // node 1 yields and grants: node 2 stands
  EXPECT_EQ(n.role(), raft::Role::Candidate);
  EXPECT_EQ(n.term(), 4u);
}

TEST(Raft, APreVotingNodeAsksAgainAtMostOncePerTick) {
  raft::Node n = pre_voting_node(2, false);
  n.handle(pre_vote(1, 2, 0));
  EXPECT_EQ(n.take_outbound().size(), 3u);  // asked again
  n.handle(pre_vote(1, 2, 0));
  auto out = n.take_outbound();
  ASSERT_EQ(out.size(), 1u);  // only the refusal: once per tick
  EXPECT_FALSE(out[0].ok);
  n.tick();
  (void)n.take_outbound();
  n.handle(pre_vote(1, 2, 0));
  EXPECT_EQ(n.take_outbound().size(), 3u);  // a new tick may ask again
}

TEST(Raft, AMoreUpToDateLogGoesOnWhateverTheIds) {
  raft::Node n = pre_voting_node(1, true);  // holds entry 1 of term 3
  n.handle(pre_vote(2, 1, 0));             // node 2 has nothing
  auto out = n.take_outbound();
  ASSERT_EQ(out.size(), 3u);  // refuses and asks again, though node 2's id is higher
  EXPECT_EQ(out[0].type, raft::MsgType::PreVote);
  EXPECT_EQ(out.back().type, raft::MsgType::PreVoteResp);
  EXPECT_FALSE(out.back().ok);
  n.handle(pre_vote_grant(2, 1));
  EXPECT_EQ(n.role(), raft::Role::Candidate);
}

TEST(Raft, APreVotingNodeThatHearsALeaderRefusesWithoutAskingAgain) {
  // A heartbeat ends the node's own round, so the yield does not apply: it
  // refuses the campaigning peer because its leader is alive, and sends nothing else.
  raft::Node n = pre_voting_node(1, false);
  raft::Message hb;
  hb.type = raft::MsgType::AppendEntries;
  hb.from = 0;
  hb.to = 1;
  hb.term = 3;
  n.handle(hb);
  (void)n.take_outbound();
  n.handle(pre_vote(2, 1, 0));
  auto out = n.take_outbound();
  ASSERT_EQ(out.size(), 1u);
  EXPECT_EQ(out[0].type, raft::MsgType::PreVoteResp);
  EXPECT_FALSE(out[0].ok);
  EXPECT_EQ(n.role(), raft::Role::Follower);
  EXPECT_EQ(n.term(), 3u);
}

TEST(Raft, YieldAppliesOnlyToAPreVoteForTheNextTerm) {
  // A pre-vote two terms ahead is granted by the usual rule, and the node's own
  // round for term 4 goes on.
  raft::Node ahead = pre_voting_node(1, false);
  raft::Message m = pre_vote(2, 1, 0);
  m.term = 5;
  ahead.handle(m);
  auto out = ahead.take_outbound();
  ASSERT_EQ(out.size(), 1u);
  EXPECT_TRUE(out[0].ok);
  ahead.handle(pre_vote_grant(2, 1));
  EXPECT_EQ(ahead.role(), raft::Role::Candidate);
  EXPECT_EQ(ahead.term(), 4u);
  // A pre-vote for the current term is refused, with no re-ask.
  raft::Node stale = pre_voting_node(2, false);
  m = pre_vote(1, 2, 0);
  m.term = 3;
  stale.handle(m);
  out = stale.take_outbound();
  ASSERT_EQ(out.size(), 1u);
  EXPECT_FALSE(out[0].ok);
}

TEST(Raft, ElectionCountersRecordRoundsRefusalsAndTheTimeoutThatFired) {
  raft::Node n = pre_voting_node(1, false);  // its timer fired once
  const auto& c = n.election_counters();
  EXPECT_EQ(c.pre_vote_rounds, 1u);
  EXPECT_GE(c.last_fired_timeout, raft::Config{}.election_timeout_min);
  EXPECT_LE(c.last_fired_timeout, raft::Config{}.election_timeout_max);
  // A heartbeat makes the leader alive again: a campaigning peer is refused, and counted.
  raft::Message hb;
  hb.type = raft::MsgType::AppendEntries;
  hb.from = 0;
  hb.to = 1;
  hb.term = 3;
  n.handle(hb);
  n.handle(pre_vote(2, 1, 0));
  EXPECT_EQ(c.pre_votes_refused_leader_alive, 1u);
  EXPECT_EQ(c.pre_vote_rounds, 1u);
}

TEST(Raft, WithoutYieldBothPreVotingNodesGrantEachOther) {
  raft::Node lo = pre_voting_node(1, false, false);
  raft::Node hi = pre_voting_node(2, false, false);
  lo.handle(pre_vote(2, 1, 0));
  hi.handle(pre_vote(1, 2, 0));
  EXPECT_TRUE(lo.take_outbound().back().ok);
  EXPECT_TRUE(hi.take_outbound().back().ok);
  lo.handle(pre_vote_grant(2, 1));
  hi.handle(pre_vote_grant(1, 2));
  EXPECT_EQ(lo.role(), raft::Role::Candidate);  // both stand in term 4: a split vote
  EXPECT_EQ(hi.role(), raft::Role::Candidate);
}

// Timed like the server (5 ms node ticks at their own phases, 0.5 to 2 ms one-way
// delay, 0.1 ms simulator ticks): leader crashes, counting elections beyond the
// one each failover needs. Split votes are common without yield, absent with it,
// and the safety invariants hold either way.
int extra_elections_over_crashes(bool yield, int crashes) {
  Params p;
  p.nodes = 3;
  p.seed = 5;
  p.min_delay = 5;
  p.max_delay = 20;
  p.node_period = 50;
  p.cfg.pre_vote_yield = yield;
  Sim s(p);
  s.settle(20000);
  int extra = 0;
  for (int c = 0; c < crashes; ++c) {
    s.step(static_cast<size_t>((c * 37) % 150));
    const int old = s.leader();
    if (old < 0) {
      s.settle(20000);
      continue;
    }
    const raft::Term before = s.node(static_cast<size_t>(old)).term();
    s.crash(static_cast<size_t>(old));
    int ld = -1;
    for (int t = 0; t < 20000 && ld < 0; ++t) {
      s.step();
      ld = s.leader();
    }
    if (ld >= 0) extra += static_cast<int>(s.node(static_cast<size_t>(ld)).term() - before) - 1;
    s.restart(static_cast<size_t>(old));
    s.settle(20000);
  }
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
  return extra;
}

TEST(Raft, PreVoteYieldRemovesSplitVotesAfterALeaderCrash) {
  EXPECT_GT(extra_elections_over_crashes(false, 300), 5);
  EXPECT_EQ(extra_elections_over_crashes(true, 300), 0);
}

// Snapshots (log compaction, Raft paper section 7).
TEST(Raft, LaggingFollowerCatchesUpThroughInstallSnapshot) {
  Params p;
  p.nodes = 3;
  p.snapshot_every = 50;
  Sim s(p);
  s.step(100);
  const int l = s.leader();
  ASSERT_GE(l, 0);
  const size_t lagger = (static_cast<size_t>(l) + 1) % 3;
  for (int i = 0; i < 20; ++i) s.propose(pay(i));
  s.settle(300);
  s.crash(lagger);
  for (int i = 20; i < 300; ++i) s.propose(pay(i));
  s.settle(1000);
  // The leader compacted past everything the lagger has.
  EXPECT_GT(s.node(static_cast<size_t>(l)).snapshot_index(), 200u);
  EXPECT_LT(s.node(static_cast<size_t>(l)).persistent().log.size(), 60u);
  s.restart(lagger);
  s.settle(1000);
  ASSERT_TRUE(s.converged());
  EXPECT_GE(s.snapshots_installed(lagger), 1u);
  const auto& a = s.applied(lagger);
  ASSERT_EQ(a.size(), 300u);
  for (int i = 0; i < 300; ++i) EXPECT_EQ(a[static_cast<size_t>(i)], pay(i));
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

TEST(Raft, RestartRestoresFromOwnSnapshotThenReplaysTheRest) {
  Params p;
  p.nodes = 3;
  p.snapshot_every = 30;
  Sim s(p);
  s.step(100);
  for (int i = 0; i < 100; ++i) s.propose(pay(i));
  s.settle(500);
  const int l = s.leader();
  const size_t f = (static_cast<size_t>(l) + 2) % 3;
  const auto snap = s.node(f).snapshot_index();
  EXPECT_GT(snap, 60u);
  s.crash(f);
  s.restart(f);
  // Restored straight from its own disk: snapshot first, then the log tail.
  EXPECT_EQ(s.node(f).snapshot_index(), snap);
  EXPECT_EQ(s.node(f).commit_index(), snap);
  s.settle(500);
  ASSERT_TRUE(s.converged());
  EXPECT_EQ(s.applied(f).size(), 100u);
  EXPECT_EQ(s.violations(), 0u) << s.first_violation();
}

TEST(Raft, CompactKeepsTermsAndRefusesUnappliedEntries) {
  raft::Node n(0, {0}, raft::Config{}, 1);
  for (int t = 0; t < 30 && n.role() != raft::Role::Leader; ++t) n.tick();
  ASSERT_EQ(n.role(), raft::Role::Leader);
  for (int i = 0; i < 10; ++i) n.propose(pay(i));
  (void)n.take_committed();  // single node: everything committed and applied
  const auto last = n.last_log_index();
  const auto term = n.last_log_term();
  n.compact(last + 5, "too far");  // beyond what was applied: ignored
  EXPECT_EQ(n.snapshot_index(), 0u);
  raft::EntryLog erased;  // handed back in place of being freed
  n.compact(6, "first six", &erased);
  ASSERT_GE(erased.size(), 6u);
  for (raft::Index i = 1; i <= 6; ++i) EXPECT_EQ(erased[i - 1].index, i);
  EXPECT_EQ(n.snapshot_index(), 6u);
  EXPECT_EQ(n.persistent().log.size(), last - 6);
  EXPECT_EQ(n.persistent().log.front().index, 7u);
  EXPECT_EQ(n.persistent().log.back().index, last);
  EXPECT_EQ(n.last_log_index(), last);
  EXPECT_EQ(n.last_log_term(), term);
  EXPECT_EQ(n.persistent().snapshot, "first six");
  EXPECT_EQ(n.persistent().snapshot_term, term);
  n.compact(last, "all");  // whole log: the last term now comes from the snapshot
  EXPECT_TRUE(n.persistent().log.empty());
  EXPECT_EQ(n.last_log_index(), last);
  EXPECT_EQ(n.last_log_term(), term);
  auto idx = n.propose("after");
  ASSERT_TRUE(idx.has_value());
  EXPECT_EQ(*idx, last + 1);
  auto c = n.take_committed();
  ASSERT_EQ(c.size(), 1u);
  EXPECT_EQ(c[0].payload, "after");
  EXPECT_EQ(c[0].index, last + 1);
}

// --raft-log-reserve (raft::Config::log_reserve): room for that many entries at
// the start, after a restore and after every compaction, so a log that stays
// under it never doubles (DESIGN.md 17.8: a doubling moves every entry in one loop
// pass). The deque log never moves an entry at all.
TEST(Raft, LogReserveKeepsTheLogFromMovingAfterCompaction) {
  if constexpr (raft::kEntryLogIsDeque) GTEST_SKIP() << "vector log only";
  raft::Config cfg;
  cfg.log_reserve = 1000;
  raft::Node n(0, {0}, cfg, 1);
  EXPECT_GE(n.log_capacity(), 1000u);
  for (int t = 0; t < 30 && n.role() != raft::Role::Leader; ++t) n.tick();
  ASSERT_EQ(n.role(), raft::Role::Leader);
  n.propose(pay(0));
  const raft::Entry* first = &n.persistent().log.front();
  for (int i = 1; i < 900; ++i) n.propose(pay(i));
  EXPECT_EQ(&n.persistent().log.front(), first);  // 900+ entries, never moved
  (void)n.take_committed();
  raft::EntryLog erased;
  n.compact(600, "image", &erased);
  EXPECT_GE(n.log_capacity(), 1000u);  // the kept tail starts with room again
  ASSERT_FALSE(n.persistent().log.empty());
  first = &n.persistent().log.front();
  for (int i = 0; i < 600; ++i) n.propose(pay(i));
  EXPECT_EQ(&n.persistent().log.front(), first);
  raft::Node m(0, {0}, cfg, 2);
  m.restore(n.persistent());
  EXPECT_GE(m.log_capacity(), 1000u);
  // Without it the kept tail is sized to itself, as before.
  raft::Node z(0, {0}, raft::Config{}, 1);
  for (int t = 0; t < 30 && z.role() != raft::Role::Leader; ++t) z.tick();
  for (int i = 0; i < 100; ++i) z.propose(pay(i));
  (void)z.take_committed();
  z.compact(90, "image", &erased);
  EXPECT_LT(z.log_capacity(), 100u);
}

TEST(Raft, DequeLogNeverMovesAnEntry) {
  if constexpr (!raft::kEntryLogIsDeque) GTEST_SKIP() << "deque log only";
  raft::Node n(0, {0}, raft::Config{}, 1);
  for (int t = 0; t < 30 && n.role() != raft::Role::Leader; ++t) n.tick();
  ASSERT_EQ(n.role(), raft::Role::Leader);
  for (int i = 0; i < 10; ++i) n.propose(pay(i));
  const raft::Index tenth_index = n.last_log_index();  // after the leader's no-op
  const raft::Entry* tenth = &n.persistent().log.back();
  for (int i = 0; i < 100000; ++i) n.propose(pay(i));  // past 2^16: a vector would have moved
  EXPECT_EQ(&n.persistent().log[tenth_index - 1], tenth);
  (void)n.take_committed();
  raft::EntryLog erased;
  n.compact(5, "image", &erased);
  // Compaction moves the kept tail (small) into a new deque and hands the old one,
  // with the erased entries, to the caller: the tail is the same entries.
  EXPECT_EQ(n.persistent().log[tenth_index - 6].index, tenth_index);
  EXPECT_EQ(n.persistent().log[tenth_index - 6].payload, pay(9));
}

// A follower's entries after an installed snapshot are its own until an
// AppendEntries has checked them. Node 0 led term 1, wrote 4 and 5 to itself
// alone and stopped; the others committed their own 4 and 5 in term 2 and
// compacted at 3. Node 0's first AppendEntries of term 3 is rejected with a hint
// below the leader's snapshot, so the leader sends the snapshot, with its commit
// index of 5. (Found by the verifier's probe on main ea7be0f, run 48083711262:
// node 0 applied its own 4 and 5.)
TEST(Raft, AnInstalledSnapshotDoesNotCommitTheEntriesKeptAfterIt) {
  raft::Node f(0, {0, 1, 2}, raft::Config{}, 7);
  raft::PersistentState fs;
  fs.current_term = 1;
  fs.voted_for = 0;
  for (raft::Index i = 1; i <= 5; ++i) fs.log.push_back({1, i, "old" + std::to_string(i)});
  f.restore(fs);

  raft::Message snap;
  snap.type = raft::MsgType::InstallSnapshot;
  snap.from = 1;
  snap.to = 0;
  snap.term = 3;
  snap.prev_log_index = 3;
  snap.prev_log_term = 1;
  snap.snapshot = "image of 1..3";
  snap.leader_commit = 5;
  f.handle(snap);
  auto image = f.take_snapshot();
  ASSERT_TRUE(image.has_value());
  EXPECT_EQ(image->index, 3u);
  EXPECT_EQ(f.last_log_index(), 5u);  // the tail is kept: the log agrees at 3
  EXPECT_EQ(f.commit_index(), 3u);
  EXPECT_TRUE(f.take_committed().empty());

  raft::Message app;
  app.type = raft::MsgType::AppendEntries;
  app.from = 1;
  app.to = 0;
  app.term = 3;
  app.prev_log_index = 3;
  app.prev_log_term = 1;
  app.entries = {{2, 4, ""}, {2, 5, "new5"}};
  app.leader_commit = 5;
  f.handle(app);
  EXPECT_EQ(f.commit_index(), 5u);
  auto applied = f.take_committed();
  ASSERT_EQ(applied.size(), 2u);
  EXPECT_EQ(applied[0].term, 2u);
  EXPECT_EQ(applied[1].payload, "new5");
}

}  // namespace

namespace {

// Deliver every queued message (and what the deliveries produce) with no tick
// between: only message handling and proposals advance the nodes.
void pump(std::vector<raft::Node>& ns) {
  for (bool any = true; any;) {
    any = false;
    for (auto& n : ns)
      for (auto& m : n.take_outbound()) {
        any = true;
        ns[m.to].handle(m);
      }
  }
}

}  // namespace

// DESIGN.md 17.2: the host's tick (--raft-tick-ms) drives heartbeats and election
// timers only. A proposal is sent at once and commits on the followers' answers, so
// a longer tick does not delay a commit.
TEST(Raft, CommitNeedsNoTickAfterTheLeaderIsElected) {
  std::vector<raft::Node> ns;
  for (raft::NodeId i = 0; i < 3; ++i) {
    std::vector<raft::NodeId> peers;
    for (raft::NodeId j = 0; j < 3; ++j)
      if (j != i) peers.push_back(j);
    ns.emplace_back(i, peers, raft::Config{}, 7 + i);
  }
  int lead = -1;
  for (int t = 0; t < 200 && lead < 0; ++t) {
    for (auto& n : ns) n.tick();
    pump(ns);
    for (size_t i = 0; i < ns.size(); ++i)
      if (ns[i].role() == raft::Role::Leader) lead = static_cast<int>(i);
  }
  ASSERT_GE(lead, 0);
  auto& l = ns[static_cast<size_t>(lead)];
  for (int k = 0; k < 50; ++k) {
    const auto idx = l.propose("order" + std::to_string(k));
    ASSERT_TRUE(idx);
    pump(ns);  // no tick
    ASSERT_EQ(l.commit_index(), *idx) << k;
    const auto c = l.take_committed();
    ASSERT_FALSE(c.empty());
    EXPECT_EQ(c.back().index, *idx);
  }
}

// Images are staggered across a group: replica i of n takes its images at the
// indexes congruent to i * every / n modulo every (raft/image_schedule.h).
TEST(ImageSchedule, ReplicasOfAGroupGetEvenlySpacedPhases) {
  EXPECT_EQ(raft::default_image_phase(0, 3, 100000), 0u);
  EXPECT_EQ(raft::default_image_phase(1, 3, 100000), 33333u);
  EXPECT_EQ(raft::default_image_phase(2, 3, 100000), 66666u);
  EXPECT_EQ(raft::default_image_phase(4, 5, 40), 32u);
  EXPECT_EQ(raft::default_image_phase(0, 1, 40), 0u);
  EXPECT_EQ(raft::default_image_phase(2, 0, 40), 0u);  // no group
  EXPECT_EQ(raft::default_image_phase(2, 3, 0), 0u);   // no images
}

TEST(ImageSchedule, TheNextImageIsTheFirstIndexAtThePhasePastTheLast) {
  EXPECT_EQ(raft::next_image_index(0, 40, 0), 40u);  // never index 0
  EXPECT_EQ(raft::next_image_index(40, 40, 0), 80u);
  EXPECT_EQ(raft::next_image_index(79, 40, 0), 80u);
  EXPECT_EQ(raft::next_image_index(0, 40, 13), 13u);
  EXPECT_EQ(raft::next_image_index(12, 40, 13), 13u);
  EXPECT_EQ(raft::next_image_index(13, 40, 13), 53u);  // strictly past the last one
  EXPECT_EQ(raft::next_image_index(14, 40, 13), 53u);
  EXPECT_EQ(raft::next_image_index(7, 40, 53), 13u);  // a phase counts modulo every
  for (uint64_t every : {1u, 7u, 40u})
    for (uint64_t phase = 0; phase < every; ++phase)
      for (uint64_t after = 0; after < 3 * every; ++after) {
        const uint64_t next = raft::next_image_index(after, every, phase);
        EXPECT_GT(next, after);
        EXPECT_LE(next - after, every);
        EXPECT_EQ(next % every, phase);
      }
}
