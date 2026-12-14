// raft::Config::pipeline: the leader sends each peer only what is new, without
// waiting for the last answer (bench/predictions/2026-12-14-pipelined-appends.md).
// The node is driven by hand here; the simulator tests of raft_test.cpp run with
// it on as a second ctest entry (RAFT_SIM_PIPELINE=1, tests/CMakeLists.txt).
#include <gtest/gtest.h>

#include <map>
#include <string>
#include <vector>

#include "raft/raft.h"
#include "raft_sim.h"

namespace {

using raft::Index;
using raft::Message;
using raft::MsgType;
using raft::NodeId;

raft::Config pipelined() {
  raft::Config cfg;
  cfg.pipeline = true;
  return cfg;
}

// Node 0 of three, elected by node 1's votes. Nothing is taken from it after
// the election, so its first messages as leader are still to come.
raft::Node leader(const raft::Config& cfg) {
  raft::Node n(0, {0, 1, 2}, cfg, 7);
  for (int t = 0; t < 200 && n.role() != raft::Role::Leader; ++t) {
    n.tick();
    for (const Message& m : n.take_outbound()) {
      if (m.to != 1 || (m.type != MsgType::PreVote && m.type != MsgType::RequestVote)) continue;
      Message r;
      r.type = m.type == MsgType::PreVote ? MsgType::PreVoteResp : MsgType::RequestVoteResp;
      r.from = 1;
      r.to = 0;
      r.term = m.term;
      r.ok = true;
      n.handle(r);
      if (n.role() == raft::Role::Leader) break;  // what it built as leader stays queued
    }
  }
  EXPECT_EQ(n.role(), raft::Role::Leader);
  return n;
}

Message answer(const raft::Node& l, NodeId from, bool ok, Index match, Index hint) {
  Message r;
  r.type = MsgType::AppendEntriesResp;
  r.from = from;
  r.to = l.id();
  r.term = l.term();
  r.ok = ok;
  r.match_index = match;
  r.hint_index = hint;
  return r;
}
Message ok(const raft::Node& l, NodeId from, Index match, Index hint = 0) {
  return answer(l, from, true, match, hint);
}
Message reject(const raft::Node& l, NodeId from, Index hint) {
  return answer(l, from, false, 0, hint);
}

// What the node has for each peer now, by peer.
std::map<NodeId, std::vector<Message>> take(raft::Node& n) {
  std::map<NodeId, std::vector<Message>> by;
  for (Message& m : n.take_outbound()) by[m.to].push_back(std::move(m));
  return by;
}

// The indexes a peer's messages carry, in order; each message must start where
// the one before ended (prev_log_index is the entry before its first).
std::vector<Index> indexes(const std::vector<Message>& ms) {
  std::vector<Index> v;
  for (const Message& m : ms) {
    EXPECT_EQ(m.type, MsgType::AppendEntries);
    Index at = m.prev_log_index;
    for (const raft::Entry& e : m.entries) {
      EXPECT_EQ(e.index, ++at);
      v.push_back(e.index);
    }
  }
  return v;
}

std::vector<Index> range(Index first, Index last) {
  std::vector<Index> v;
  for (Index i = first; i <= last; ++i) v.push_back(i);
  return v;
}

// A leader both of whose followers have answered its first message (the no-op
// at index 1): from here on they get entries as they come.
raft::Node replicating(const raft::Config& cfg) {
  raft::Node l = leader(cfg);
  (void)l.take_outbound();
  l.handle(ok(l, 1, 1));
  l.handle(ok(l, 2, 1));
  EXPECT_TRUE(l.take_outbound().empty());
  return l;
}

void propose(raft::Node& l, int n) {
  for (int i = 0; i < n; ++i) ASSERT_TRUE(l.propose("x" + std::to_string(i)));
}

TEST(RaftPipeline, ANewLeaderSendsEachPeerOneMessageUntilItAnswers) {
  raft::Node l = leader(pipelined());
  auto first = take(l);
  ASSERT_EQ(first.size(), 2u);
  for (NodeId p : {1u, 2u}) {
    ASSERT_EQ(first[p].size(), 1u);
    EXPECT_EQ(first[p][0].prev_log_index, 0u);
    EXPECT_EQ(indexes(first[p]), range(1, 1));  // the new term's no-op
  }
  propose(l, 3);
  EXPECT_TRUE(l.take_outbound().empty());  // both still owe an answer

  l.handle(ok(l, 1, 1));
  auto next = take(l);
  ASSERT_EQ(next.size(), 1u);  // nothing for node 2
  ASSERT_EQ(next[1].size(), 1u);
  EXPECT_EQ(next[1][0].prev_log_index, 1u);
  EXPECT_EQ(next[1][0].prev_log_term, l.term());
  EXPECT_EQ(indexes(next[1]), range(2, 4));
  EXPECT_TRUE(l.take_outbound().empty());  // sent once: nothing to send again
}

TEST(RaftPipeline, AProposalBuildsNoMessageUntilTheHostAsks) {
  raft::Node l = replicating(pipelined());
  propose(l, 5);
  auto by = take(l);  // one message per peer for the five, not five
  ASSERT_EQ(by.size(), 2u);
  for (NodeId p : {1u, 2u}) {
    ASSERT_EQ(by[p].size(), 1u);
    EXPECT_EQ(indexes(by[p]), range(2, 6));
    EXPECT_EQ(by[p][0].leader_commit, l.commit_index());
  }
}

// The base path, for contrast: with nothing answered, every proposal copies
// everything from next_index again.
TEST(RaftPipeline, WithoutItEveryProposalCopiesTheUnansweredWindowAgain) {
  raft::Node l = replicating(raft::Config{});
  size_t copied = 0;
  for (int i = 0; i < 10; ++i) {
    propose(l, 1);
    for (const Message& m : l.take_outbound())
      if (m.to == 1) copied += m.entries.size();
  }
  EXPECT_EQ(copied, 55u);  // 1 + 2 + ... + 10
}

TEST(RaftPipeline, EachEntryIsCopiedOncePerPeerWhateverIsAnswered) {
  raft::Node l = replicating(pipelined());
  std::map<NodeId, std::vector<Message>> all;
  for (int i = 0; i < 100; ++i) {
    propose(l, 1);
    if (i % 3 != 0) continue;
    for (auto& [p, ms] : take(l))
      for (Message& m : ms) all[p].push_back(std::move(m));
    if (i == 30) l.handle(ok(l, 1, 20));  // node 1 answers some of it; node 2 nothing
  }
  for (auto& [p, ms] : take(l))
    for (Message& m : ms) all[p].push_back(std::move(m));
  EXPECT_EQ(indexes(all[1]), range(2, 101));
  EXPECT_EQ(indexes(all[2]), range(2, 101));
  EXPECT_EQ(l.commit_index(), 20u);
  l.handle(ok(l, 2, 101));
  EXPECT_EQ(l.commit_index(), 101u);
  EXPECT_TRUE(l.take_outbound().empty());
}

TEST(RaftPipeline, ABacklogGoesOutInOnePassInMessagesOfBoundedSize) {
  raft::Config cfg = pipelined();
  cfg.max_entries_per_append = 64;
  raft::Node l = replicating(cfg);
  propose(l, 150);
  auto by = take(l);
  ASSERT_EQ(by[1].size(), 3u);
  EXPECT_EQ(by[1][0].entries.size(), 64u);
  EXPECT_EQ(by[1][1].entries.size(), 64u);
  EXPECT_EQ(by[1][2].entries.size(), 22u);
  EXPECT_EQ(by[1][1].prev_log_index, 65u);
  EXPECT_EQ(by[1][1].prev_log_term, l.term());
  EXPECT_EQ(indexes(by[1]), range(2, 151));
  EXPECT_EQ(indexes(by[2]), range(2, 151));
}

TEST(RaftPipeline, TheWindowBoundsWhatIsOutstandingToOnePeer) {
  raft::Config cfg = pipelined();
  cfg.pipeline_window = 100;
  raft::Node l = replicating(cfg);
  propose(l, 300);  // 2..301
  auto by = take(l);
  EXPECT_EQ(indexes(by[1]), range(2, 101));  // 100 past the 1 it holds
  EXPECT_EQ(by[1].back().entries.size(), 36u);
  EXPECT_TRUE(l.take_outbound().empty());

  l.handle(ok(l, 1, 51));
  by = take(l);
  EXPECT_EQ(by.count(2), 0u);
  EXPECT_EQ(indexes(by[1]), range(102, 151));
  // What it holds counts, durable or not (hint_index, with durable_acks).
  l.handle(ok(l, 2, 1, 101));
  by = take(l);
  EXPECT_EQ(by.count(1), 0u);
  EXPECT_EQ(indexes(by[2]), range(102, 201));
  EXPECT_EQ(l.commit_index(), 51u);  // node 1's 51 and our own log
}

TEST(RaftPipeline, ARejectionGoesBackToOneMessageAtATime) {
  raft::Node l = replicating(pipelined());
  propose(l, 100);  // 2..101
  (void)l.take_outbound();

  l.handle(reject(l, 1, 40));
  auto by = take(l);
  ASSERT_EQ(by[1].size(), 1u);
  EXPECT_EQ(by[1][0].prev_log_index, 39u);
  EXPECT_EQ(indexes(by[1]), range(40, 101));  // at most max_entries_per_append (64)

  propose(l, 10);  // 102..111
  by = take(l);
  EXPECT_EQ(by.count(1), 0u);  // nothing more until it answers
  EXPECT_EQ(indexes(by[2]), range(102, 111));

  // The messages sent before the rejection are rejected too, with the same
  // suggestion or a later one: they change nothing and send nothing.
  l.handle(reject(l, 1, 40));
  l.handle(reject(l, 1, 77));
  EXPECT_TRUE(l.take_outbound().empty());

  // One that suggests an earlier index is news.
  l.handle(reject(l, 1, 30));
  by = take(l);
  ASSERT_EQ(by[1].size(), 1u);
  EXPECT_EQ(by[1][0].prev_log_index, 29u);
  EXPECT_EQ(by[1][0].entries.size(), 64u);

  l.handle(ok(l, 1, 93));
  by = take(l);
  EXPECT_EQ(indexes(by[1]), range(94, 111));
  EXPECT_TRUE(l.take_outbound().empty());
}

TEST(RaftPipeline, AHeartbeatNamesTheLastEntrySentAndCarriesWhatIsNew) {
  const raft::Config cfg = pipelined();
  raft::Node l = replicating(cfg);
  propose(l, 4);  // 2..5
  (void)l.take_outbound();
  for (uint32_t t = 0; t < cfg.heartbeat_interval; ++t) l.tick();
  auto by = take(l);
  for (NodeId p : {1u, 2u}) {
    ASSERT_EQ(by[p].size(), 1u);
    EXPECT_EQ(by[p][0].type, MsgType::AppendEntries);
    EXPECT_TRUE(by[p][0].entries.empty());
    EXPECT_EQ(by[p][0].prev_log_index, 5u);  // a follower that missed 2..5 rejects this
    EXPECT_EQ(by[p][0].prev_log_term, l.term());
  }
  // With something new, the entries are the heartbeat: no second, empty message.
  propose(l, 2);
  l.heartbeat_now();
  by = take(l);
  for (NodeId p : {1u, 2u}) {
    ASSERT_EQ(by[p].size(), 1u);
    EXPECT_EQ(indexes(by[p]), range(6, 7));
  }
}

TEST(RaftPipeline, AHeartbeatRepeatsAnUnansweredFirstMessage) {
  raft::Node l = leader(pipelined());
  (void)l.take_outbound();  // lost
  propose(l, 2);
  EXPECT_TRUE(l.take_outbound().empty());
  l.heartbeat_now();
  auto by = take(l);
  for (NodeId p : {1u, 2u}) {
    ASSERT_EQ(by[p].size(), 1u);
    EXPECT_EQ(by[p][0].prev_log_index, 0u);
    EXPECT_EQ(indexes(by[p]), range(1, 3));
  }
  EXPECT_TRUE(l.take_outbound().empty());  // and again one at a time
}

TEST(RaftPipeline, APeerBehindTheSnapshotGetsTheImageNotOncePerProposal) {
  raft::Config cfg = pipelined();
  cfg.pipeline_window = 10;
  raft::Node l = replicating(cfg);
  propose(l, 50);  // 2..51; node 2 is sent 2..11 and answers nothing
  (void)l.take_outbound();
  l.handle(ok(l, 1, 11));
  (void)l.take_outbound();
  l.handle(ok(l, 1, 51));
  (void)l.take_outbound();
  ASSERT_EQ(l.commit_index(), 51u);
  (void)l.take_committed();
  l.compact(51, "image");

  auto by = take(l);
  ASSERT_EQ(by[2].size(), 1u);
  EXPECT_EQ(by[2][0].type, MsgType::InstallSnapshot);
  EXPECT_EQ(by[2][0].prev_log_index, 51u);
  EXPECT_EQ(by[2][0].snapshot, "image");
  propose(l, 5);
  by = take(l);
  EXPECT_EQ(by.count(2), 0u);  // the image is out; its answer or a heartbeat is next
  l.heartbeat_now();
  by = take(l);
  ASSERT_EQ(by[2].size(), 1u);
  EXPECT_EQ(by[2][0].type, MsgType::InstallSnapshot);

  l.handle(ok(l, 2, 51));
  by = take(l);
  EXPECT_EQ(indexes(by[2]), range(52, 56));
}

// Entry 12 is the image's last: it is in the image, not in the log.
TEST(RaftPipeline, APeerWhoseNextEntryIsTheImagesLastGetsTheImage) {
  raft::Config cfg = pipelined();
  cfg.pipeline_window = 10;
  raft::Node l = replicating(cfg);
  propose(l, 50);
  (void)l.take_outbound();  // node 2 is sent 2..11: its next is 12
  l.handle(ok(l, 1, 51));
  (void)l.take_outbound();
  (void)l.take_committed();
  l.compact(12, "image");
  auto by = take(l);
  ASSERT_EQ(by[2].size(), 1u);
  EXPECT_EQ(by[2][0].type, MsgType::InstallSnapshot);
  EXPECT_EQ(by[2][0].prev_log_index, 12u);

  // One entry further along it would get entries. Node 1 was sent 2..51.
  raft::Node m = replicating(cfg);
  propose(m, 50);
  (void)m.take_outbound();
  m.handle(ok(m, 1, 51));
  m.handle(ok(m, 2, 2));  // node 2's next stays 12; it may be sent up to 12
  (void)m.take_outbound();
  (void)m.take_committed();
  m.compact(11, "image");
  m.heartbeat_now();
  by = take(m);
  ASSERT_EQ(by[2].size(), 1u);
  EXPECT_EQ(by[2][0].type, MsgType::AppendEntries);
  EXPECT_EQ(by[2][0].prev_log_index, 12u);
  EXPECT_TRUE(by[2][0].entries.empty());  // 12 went out before; the window is full
}

// A peer that rejects from an index below what it once said it held (it lost
// its disk) is counted from where it is now.
TEST(RaftPipeline, ARejectionForgetsWhatThePeerSaidItHeld) {
  raft::Config cfg = pipelined();
  cfg.pipeline_window = 10;
  raft::Node l = replicating(cfg);
  propose(l, 100);  // 2..101
  (void)l.take_outbound();
  l.handle(ok(l, 1, 51));
  (void)l.take_outbound();  // 52..61
  l.handle(reject(l, 1, 5));
  auto by = take(l);
  ASSERT_EQ(by[1].size(), 1u);
  EXPECT_EQ(by[1][0].prev_log_index, 4u);
  l.handle(ok(l, 1, 8));
  by = take(l);
  EXPECT_EQ(indexes(by[1]), range(9, 18));  // 10 past the 8 it holds, not past 51
}

// Elected again after losing its seat, a leader knows nothing of what its
// peers hold: the first message to each is a single one again.
TEST(RaftPipeline, ALeaderElectedAgainStartsEachPeerOver) {
  raft::Config cfg = pipelined();
  cfg.pipeline_window = 10;
  raft::Node l = replicating(cfg);
  propose(l, 20);  // 2..21
  (void)l.take_outbound();
  l.handle(ok(l, 1, 21));
  l.handle(reject(l, 2, 5));  // node 2 gets one message at a time and owes an answer
  (void)l.take_outbound();

  Message higher;  // node 2 claims a later term with a log no better than ours
  higher.type = MsgType::RequestVote;
  higher.from = 2;
  higher.to = 0;
  higher.term = l.term() + 1;
  l.handle(higher);
  ASSERT_EQ(l.role(), raft::Role::Follower);
  (void)l.take_outbound();
  for (int t = 0; t < 400 && l.role() != raft::Role::Leader; ++t) {
    l.tick();
    for (const Message& m : l.take_outbound()) {
      if (m.to != 1 || (m.type != MsgType::PreVote && m.type != MsgType::RequestVote)) continue;
      Message r;
      r.type = m.type == MsgType::PreVote ? MsgType::PreVoteResp : MsgType::RequestVoteResp;
      r.from = 1;
      r.to = 0;
      r.term = m.term;
      r.ok = true;
      l.handle(r);
      if (l.role() == raft::Role::Leader) break;
    }
  }
  ASSERT_EQ(l.role(), raft::Role::Leader);
  propose(l, 30);  // after the new term's no-op at 22: 23..52
  auto by = take(l);
  for (NodeId p : {1u, 2u}) {
    ASSERT_EQ(by[p].size(), 1u);  // one message, from the no-op on
    EXPECT_EQ(by[p][0].prev_log_index, 21u);
    EXPECT_EQ(indexes(by[p]), range(22, 52));
  }
  EXPECT_TRUE(l.take_outbound().empty());
  // The window counts from what a peer said in this term. (No real peer answers
  // 5 to a message that named 21; it shows the old term's 21 is forgotten.)
  l.handle(ok(l, 1, 5));
  EXPECT_TRUE(l.take_outbound().empty());  // 21 sent, 5 held: 16 outstanding of 10
  l.handle(ok(l, 1, 30));
  by = take(l);
  EXPECT_EQ(indexes(by[1]), range(31, 40));
}

// A heartbeat that comes before the first pass sends that first message; the
// pass then has nothing to add.
TEST(RaftPipeline, AHeartbeatBeforeTheFirstPassIsTheOneMessage) {
  raft::Node l = leader(pipelined());
  l.heartbeat_now();
  auto first = take(l);
  for (NodeId p : {1u, 2u}) {
    ASSERT_EQ(first[p].size(), 1u);
    EXPECT_EQ(indexes(first[p]), range(1, 1));
  }
  EXPECT_TRUE(l.take_outbound().empty());
}

TEST(RaftPipeline, AFollowerBuildsNothing) {
  raft::Node f(1, {0, 1, 2}, pipelined(), 7);
  f.replicate();
  EXPECT_TRUE(f.take_outbound().empty());
}

// Three nodes by hand, no ticks after the election. `lose` drops what the leader
// has for node 2 in one pass.
struct Trio {
  std::vector<raft::Node> ns;
  size_t lead = 0;
  explicit Trio(const raft::Config& cfg) {
    for (NodeId i = 0; i < 3; ++i) ns.emplace_back(i, std::vector<NodeId>{0, 1, 2}, cfg, 7 + i);
    for (int t = 0; t < 300; ++t) {
      for (auto& n : ns) n.tick();
      pump();
      for (size_t i = 0; i < 3; ++i)
        if (ns[i].role() == raft::Role::Leader) {
          lead = i;
          return;
        }
    }
    ADD_FAILURE() << "no leader";
  }
  size_t pump(bool lose = false) {
    size_t entries = 0;
    const NodeId lost = static_cast<NodeId>((lead + 2) % 3);
    for (bool any = true; any;) {
      any = false;
      for (auto& n : ns)
        for (auto& m : n.take_outbound()) {
          any = true;
          if (m.type == MsgType::AppendEntries) entries += m.entries.size();
          if (lose && m.from == lead && m.to == lost) continue;
          ns[m.to].handle(m);
        }
      lose = false;  // the first pass only
    }
    return entries;
  }
};

TEST(RaftPipeline, AFollowerThatMissedAMessageIsSentItAgainFromWhereItStopped) {
  Trio t(pipelined());
  raft::Node& l = t.ns[t.lead];
  const size_t behind = (t.lead + 2) % 3;
  for (int i = 0; i < 10; ++i) ASSERT_TRUE(l.propose("a" + std::to_string(i)));
  t.pump(/*lose=*/true);
  const Index before = t.ns[behind].last_log_index();
  EXPECT_EQ(l.last_log_index(), before + 10);
  EXPECT_EQ(l.commit_index(), l.last_log_index());  // the other follower is a quorum

  // The next entries reach it with a gap before them: it rejects, the leader
  // sends from its last entry on, and nothing is copied a third time.
  for (int i = 0; i < 5; ++i) ASSERT_TRUE(l.propose("b" + std::to_string(i)));
  const size_t copied = t.pump();
  for (auto& n : t.ns) EXPECT_EQ(n.last_log_index(), l.last_log_index());
  EXPECT_EQ(l.commit_index(), l.last_log_index());
  EXPECT_EQ(copied, 5u + 5u + 15u);  // 5 to each, then 15 again to the one behind
  l.heartbeat_now();                 // a follower learns the commit index from the next message
  EXPECT_EQ(t.pump(), 0u);
  for (auto& n : t.ns) EXPECT_EQ(n.commit_index(), l.commit_index());
}

TEST(RaftPipeline, AnIdleFollowerThatMissedAMessageIsCaughtUpByTheHeartbeat) {
  Trio t(pipelined());
  raft::Node& l = t.ns[t.lead];
  for (int i = 0; i < 10; ++i) ASSERT_TRUE(l.propose("a" + std::to_string(i)));
  t.pump(/*lose=*/true);
  l.heartbeat_now();
  t.pump();
  for (auto& n : t.ns) EXPECT_EQ(n.last_log_index(), l.last_log_index());
}

// The simulator delays each message 1 to 5 ticks on its own, so messages to one
// peer overtake each other, and drops one in five.
TEST(RaftPipeline, ConvergesWithMessagesLostAndOutOfOrder) {
  for (uint64_t seed = 1; seed <= 5; ++seed) {
    raftsim::Params p;
    p.seed = seed;
    p.cfg.pipeline = true;
    p.cfg.pipeline_window = 200;
    p.drop_prob = 0.2;
    p.max_delay = 5;
    raftsim::Sim s(p);
    s.step(300);
    int proposed = 0;
    for (int t = 0; t < 2000; ++t) {
      for (int k = 0; k < 3; ++k)
        if (s.propose("c" + std::to_string(proposed))) ++proposed;
      s.step();
    }
    s.set_drop(0.0);
    s.settle(3000);
    ASSERT_TRUE(s.converged()) << "seed " << seed;
    const auto& a = s.longest_applied();
    EXPECT_GT(a.size(), 2000u) << "seed " << seed;
    for (size_t i = 0; i < a.size(); ++i)
      ASSERT_EQ(a[i], "c" + std::to_string(i)) << "seed " << seed;
    EXPECT_EQ(s.violations(), 0u) << s.first_violation();
  }
}

}  // namespace
