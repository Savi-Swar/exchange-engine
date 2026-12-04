// The host loop's order (raft/host_clock.h): a follower whose loop thread was
// descheduled for longer than the election timeout must not treat the gap as
// silence from the leader. The leader's heartbeats were queued all along.
#include "raft/host_clock.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>

namespace {

using raft::HostClock;
using raft::Message;
using raft::MsgType;
using namespace std::chrono_literals;

constexpr auto kTick = 5ms;  // the server's default tick

Message heartbeat(raft::Term term) {
  Message m;
  m.type = MsgType::AppendEntries;
  m.from = 0;
  m.to = 1;
  m.term = term;
  return m;
}

Message pre_vote_from_2(raft::Term term) {  // node 2 restarted and would campaign in `term`
  Message m;
  m.type = MsgType::PreVote;
  m.from = 2;
  m.to = 1;
  m.term = term;
  return m;
}

struct Seen {
  bool granted_pre_vote = false;
  bool refused_pre_vote = false;
  bool campaigned = false;  // sent a PreVote or RequestVote of its own
};

Seen seen(raft::Node& n) {
  Seen s;
  for (const auto& m : n.take_outbound()) {
    if (m.type == MsgType::PreVoteResp) (m.ok ? s.granted_pre_vote : s.refused_pre_vote) = true;
    if (m.type == MsgType::PreVote || m.type == MsgType::RequestVote) s.campaigned = true;
  }
  return s;
}

// Follower 1 of leader 0 (term 1), election timeout 10-20 ticks. Its loop is
// stalled for `stall` while a pre-vote from node 2 and a heartbeat from the
// leader queue up, in that order. Then one more tick passes and node 2 asks
// again. Both pre-votes must be refused and the follower must not campaign.
void stalled_follower_keeps_the_leader(std::chrono::milliseconds stall) {
  raft::Config cfg;
  raft::Node f(1, {0, 2}, cfg, 7);
  auto t = HostClock::Clock::now();
  HostClock clock(t, kTick);
  std::vector<Message> in{heartbeat(1)};
  clock.pass(f, in, t);
  ASSERT_EQ(f.leader(), std::optional<raft::NodeId>(0));
  (void)f.take_outbound();

  t += stall;
  in = {pre_vote_from_2(2), heartbeat(1)};
  clock.pass(f, in, t);
  Seen a = seen(f);
  EXPECT_FALSE(a.granted_pre_vote) << "granted a pre-vote after a " << stall.count() << " ms stall";
  EXPECT_TRUE(a.refused_pre_vote);
  EXPECT_FALSE(a.campaigned) << "timed out on ticks that passed while heartbeats were queued";

  t += kTick;
  in = {pre_vote_from_2(2)};
  clock.pass(f, in, t);
  Seen b = seen(f);
  EXPECT_FALSE(b.granted_pre_vote) << "granted the pre-vote one tick after the stall";
  EXPECT_FALSE(b.campaigned);
  EXPECT_EQ(f.leader(), std::optional<raft::NodeId>(0));
  EXPECT_EQ(f.term(), 1u);
}

TEST(RaftHostClock, StalledFollowerRefusesPreVoteWithHeartbeatsQueued) {
  for (auto stall : {60ms, 150ms, 1000ms}) {
    SCOPED_TRACE(stall.count());
    stalled_follower_keeps_the_leader(stall);
  }
}

// Without a stall the clock still runs: a follower that hears nothing for
// longer than the election timeout campaigns (pre-vote first), one pass per tick.
TEST(RaftHostClock, SilentLeaderStillTimesOutTickByTick) {
  raft::Config cfg;
  raft::Node f(1, {0, 2}, cfg, 7);
  auto t = HostClock::Clock::now();
  HostClock clock(t, kTick);
  std::vector<Message> in{heartbeat(1)};
  clock.pass(f, in, t);
  (void)f.take_outbound();
  bool campaigned = false;
  for (uint32_t i = 0; i < cfg.election_timeout_max + 1 && !campaigned; ++i) {
    t += kTick;
    clock.pass(f, in, t);
    campaigned = seen(f).campaigned;
  }
  EXPECT_TRUE(campaigned);
  EXPECT_EQ(clock.dropped_ticks(), 0u);
}

// A stall drops the missed ticks instead of replaying them, and says how many.
TEST(RaftHostClock, StallDropsMissedTicks) {
  raft::Config cfg;
  raft::Node f(1, {0, 2}, cfg, 7);
  auto t = HostClock::Clock::now();
  HostClock clock(t, kTick);
  std::vector<Message> in;
  clock.pass(f, in, t + 100ms);
  EXPECT_EQ(clock.dropped_ticks(), 19u);  // 20 ticks were due; one ran
  EXPECT_GT(clock.next_tick(), t + 100ms);
}

}  // namespace
