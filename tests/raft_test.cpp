#include "raft/raft.h"

#include <gtest/gtest.h>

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

// Random chaos: crashes, restarts, partitions, loss. Safety must hold at
// every tick; after the chaos stops the cluster must converge.
TEST(Raft, ChaosKeepsSafetyInvariants) {
  for (uint64_t seed = 1; seed <= 12; ++seed) {
    Params p;
    p.nodes = 5;
    p.seed = seed;
    p.max_delay = 4;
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
  }
}

}  // namespace
