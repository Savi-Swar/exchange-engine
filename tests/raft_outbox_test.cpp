// raft/outbox.h: what a sender merges before writing to a peer's stream.
#include <gtest/gtest.h>

#include <deque>
#include <vector>

#include "raft/outbox.h"

namespace {

using raft::Index;
using raft::Message;
using raft::MsgType;
using raft::Outbound;
using raft::Term;

Outbound append(Term term, Index prev, Term prev_term, std::vector<Term> terms, Index commit,
                uint64_t at) {
  Outbound o;
  o.m.type = MsgType::AppendEntries;
  o.m.from = 0;
  o.m.to = 1;
  o.m.term = term;
  o.m.prev_log_index = prev;
  o.m.prev_log_term = prev_term;
  o.m.leader_commit = commit;
  Index i = prev;
  for (Term t : terms) o.m.entries.push_back({t, ++i, "p" + std::to_string(i)});
  o.produced_ns = at;
  return o;
}

Outbound answer(Term term, bool ok, Index match, Index hint, uint64_t at) {
  Outbound o;
  o.m.type = MsgType::AppendEntriesResp;
  o.m.from = 1;
  o.m.to = 0;
  o.m.term = term;
  o.m.ok = ok;
  o.m.match_index = match;
  o.m.hint_index = hint;
  o.produced_ns = at;
  return o;
}

Outbound other(MsgType type, Term term) {
  Outbound o;
  o.m.type = type;
  o.m.term = term;
  return o;
}

TEST(RaftOutbox, AppendsThatFollowOneAnotherBecomeOne) {
  std::deque<Outbound> q;
  q.push_back(append(3, 10, 3, {3, 3}, 9, 100));   // 11, 12
  q.push_back(append(3, 12, 3, {3}, 11, 200));     // 13
  q.push_back(append(3, 13, 3, {}, 12, 300));      // a heartbeat after 13
  q.push_back(append(3, 13, 3, {3, 3}, 12, 400));  // 14, 15
  const raft::Merged n = raft::merge_for_stream(q);
  EXPECT_EQ(n.appends, 3u);
  EXPECT_EQ(n.answers, 0u);
  ASSERT_EQ(q.size(), 1u);
  const Message& m = q[0].m;
  EXPECT_EQ(m.prev_log_index, 10u);
  EXPECT_EQ(m.prev_log_term, 3u);
  ASSERT_EQ(m.entries.size(), 5u);
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(m.entries[i].index, 11 + i);
    EXPECT_EQ(m.entries[i].payload, "p" + std::to_string(11 + i));
  }
  EXPECT_EQ(m.leader_commit, 12u);
  EXPECT_EQ(q[0].produced_ns, 100u);  // the part that waited longest
}

TEST(RaftOutbox, TheLaterCommitIndexWinsEvenIfItCameFirst) {
  std::deque<Outbound> q;
  q.push_back(append(3, 10, 3, {3}, 9, 1));
  q.push_back(append(3, 11, 3, {3}, 7, 2));
  raft::merge_for_stream(q);
  ASSERT_EQ(q.size(), 1u);
  EXPECT_EQ(q[0].m.leader_commit, 9u);
}

TEST(RaftOutbox, AppendsThatDoNotFollowStayApart) {
  std::deque<Outbound> q;
  q.push_back(append(3, 10, 3, {3, 3}, 9, 1));  // 11, 12
  q.push_back(append(3, 10, 3, {3, 3}, 9, 2));  // the same window again: not a continuation
  q.push_back(append(3, 13, 3, {3}, 9, 3));     // a gap: 13 is not in it
  q.push_back(append(4, 14, 3, {4}, 9, 4));     // another term
  q.push_back(append(4, 15, 3, {4}, 9, 5));     // follows by index, but 15 was of term 4
  EXPECT_EQ(raft::merge_for_stream(q).appends, 0u);
  EXPECT_EQ(q.size(), 5u);
}

TEST(RaftOutbox, AMergedAppendStopsAtTheEntryLimit) {
  std::deque<Outbound> q;
  q.push_back(append(3, 0, 0, {3, 3}, 0, 1));
  q.push_back(append(3, 2, 3, {3, 3}, 0, 2));
  q.push_back(append(3, 4, 3, {3}, 0, 3));
  EXPECT_EQ(raft::merge_for_stream(q, 4).appends, 1u);
  ASSERT_EQ(q.size(), 2u);
  EXPECT_EQ(q[0].m.entries.size(), 4u);  // exactly the limit is allowed
  EXPECT_EQ(q[1].m.prev_log_index, 4u);
  EXPECT_EQ(q[1].m.entries.size(), 1u);
}

TEST(RaftOutbox, SuccessfulAnswersOfATermBecomeOneThatStatesTheMost) {
  std::deque<Outbound> q;
  q.push_back(answer(3, true, 20, 25, 100));
  q.push_back(answer(3, true, 22, 31, 200));  // each field's largest, wherever it is
  q.push_back(answer(3, true, 21, 30, 300));
  const raft::Merged n = raft::merge_for_stream(q);
  EXPECT_EQ(n.answers, 2u);
  EXPECT_EQ(n.appends, 0u);
  ASSERT_EQ(q.size(), 1u);
  EXPECT_TRUE(q[0].m.ok);
  EXPECT_EQ(q[0].m.match_index, 22u);
  EXPECT_EQ(q[0].m.hint_index, 31u);
  EXPECT_EQ(q[0].produced_ns, 100u);
}

TEST(RaftOutbox, OfSeveralRejectionsTheNewestIsKept) {
  std::deque<Outbound> q;
  q.push_back(answer(3, false, 0, 40, 100));
  q.push_back(answer(3, false, 0, 44, 200));
  EXPECT_EQ(raft::merge_for_stream(q).answers, 1u);
  ASSERT_EQ(q.size(), 1u);
  EXPECT_FALSE(q[0].m.ok);
  EXPECT_EQ(q[0].m.hint_index, 44u);
}

TEST(RaftOutbox, AnswersOfDifferentKindsOrTermsStayApartAndInOrder) {
  std::deque<Outbound> q;
  q.push_back(answer(3, true, 20, 0, 1));
  q.push_back(answer(3, false, 0, 21, 2));
  q.push_back(answer(3, true, 25, 0, 3));
  q.push_back(answer(4, true, 26, 0, 4));
  const raft::Merged n = raft::merge_for_stream(q);
  EXPECT_EQ(n.answers, 0u);
  ASSERT_EQ(q.size(), 4u);
  EXPECT_EQ(q[0].m.match_index, 20u);
  EXPECT_FALSE(q[1].m.ok);
  EXPECT_EQ(q[2].m.match_index, 25u);
  EXPECT_EQ(q[3].m.term, 4u);
}

TEST(RaftOutbox, OnlyNeighboursMergeSoVotesKeepTheirPlace) {
  std::deque<Outbound> q;
  q.push_back(answer(3, true, 20, 0, 1));
  q.push_back(other(MsgType::RequestVoteResp, 3));
  q.push_back(answer(3, true, 21, 0, 2));
  q.push_back(append(3, 10, 3, {3}, 0, 3));
  q.push_back(other(MsgType::PreVote, 4));
  q.push_back(append(3, 11, 3, {3}, 0, 4));
  const raft::Merged n = raft::merge_for_stream(q);
  EXPECT_EQ(n.answers + n.appends, 0u);
  ASSERT_EQ(q.size(), 6u);
  EXPECT_EQ(q[1].m.type, MsgType::RequestVoteResp);
  EXPECT_EQ(q[4].m.type, MsgType::PreVote);
}

TEST(RaftOutbox, TheNewestImageReplacesTheOnesBeforeIt) {
  std::deque<Outbound> q;
  Outbound a = other(MsgType::InstallSnapshot, 3), b = other(MsgType::InstallSnapshot, 3);
  a.m.prev_log_index = 100;
  a.m.snapshot = "old";
  b.m.prev_log_index = 200;
  b.m.snapshot = "new";
  q.push_back(std::move(a));
  q.push_back(std::move(b));
  EXPECT_EQ(raft::merge_for_stream(q).appends, 1u);
  ASSERT_EQ(q.size(), 1u);
  EXPECT_EQ(q[0].m.prev_log_index, 200u);
  EXPECT_EQ(q[0].m.snapshot, "new");
}

TEST(RaftOutbox, NothingQueuedIsNothing) {
  std::deque<Outbound> q;
  const raft::Merged n = raft::merge_for_stream(q);
  EXPECT_EQ(n.appends + n.answers, 0u);
  EXPECT_TRUE(q.empty());
}

// What a follower holds after the merged messages is what it holds after the
// originals, and the leader ends with the same match index.
TEST(RaftOutbox, AFollowerEndsTheSameWithTheMergedMessages) {
  auto run = [](bool merge) {
    raft::Node f(1, {0, 1, 2}, raft::Config{}, 7);
    std::deque<Outbound> q;
    q.push_back(append(1, 0, 0, {1, 1, 1}, 0, 1));
    q.push_back(append(1, 3, 1, {1, 1}, 2, 2));
    q.push_back(append(1, 5, 1, {}, 4, 3));
    q.push_back(append(1, 5, 1, {1}, 5, 4));
    if (merge) raft::merge_for_stream(q);
    std::deque<Outbound> answers;
    for (Outbound& o : q) {
      f.handle(o.m);
      for (Message& r : f.take_outbound()) answers.push_back({std::move(r), 0});
    }
    if (merge) raft::merge_for_stream(answers);
    Index match = 0;
    for (const Outbound& a : answers) {
      EXPECT_TRUE(a.m.ok);
      match = std::max(match, a.m.match_index);
    }
    return std::vector<Index>{f.last_log_index(), f.commit_index(), match, answers.size()};
  };
  const auto plain = run(false), merged = run(true);
  EXPECT_EQ(plain, (std::vector<Index>{6, 5, 6, 4}));
  EXPECT_EQ(merged, (std::vector<Index>{6, 5, 6, 1}));
}

}  // namespace
