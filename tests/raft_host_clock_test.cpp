// The host loop's timing (raft/host_clock.h): time is wall time, measured
// between message arrivals. A follower whose loop thread was descheduled while
// the leader's heartbeats queued up must not treat the gap as silence; a
// follower that really hears nothing times out on wall time, however late its
// loop runs; and replicas whose loops all wake late together (macOS timer
// coalescing) neither depose a live leader nor take seconds to replace a dead one.
#include "raft/host_clock.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <memory>
#include <optional>
#include <vector>

namespace {

using raft::HostClock;
using In = HostClock::Inbound;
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
// stalled for `stall` while a pre-vote from node 2 and the leader's heartbeats
// queue up. `handler_starved`: the handler threads were stalled too, so
// everything is stamped at the end of the stall (pre-vote, then one
// heartbeat); otherwise heartbeats arrive every 15 ms through the stall with
// the pre-vote in the middle. Then one more tick passes and node 2 asks again.
// Both pre-votes must be refused and the follower must not campaign.
void stalled_follower_keeps_the_leader(std::chrono::milliseconds stall, bool handler_starved) {
  raft::Config cfg;
  raft::Node f(1, {0, 2}, cfg, 7);
  auto t = HostClock::Clock::now();
  HostClock clock(t, kTick);
  std::vector<In> in{{heartbeat(1), t}};
  clock.pass(f, in, t);
  ASSERT_EQ(f.leader(), std::optional<raft::NodeId>(0));
  (void)f.take_outbound();

  const auto t0 = t;
  t += stall;
  if (handler_starved) {
    in = {{pre_vote_from_2(2), t}, {heartbeat(1), t}};
  } else {
    bool asked = false;
    for (auto at = t0 + 15ms; at <= t; at += 15ms) {
      if (!asked && at >= t0 + stall / 2) {
        in.push_back({pre_vote_from_2(2), at});
        asked = true;
      }
      in.push_back({heartbeat(1), at});
    }
  }
  clock.pass(f, in, t);
  Seen a = seen(f);
  EXPECT_FALSE(a.granted_pre_vote) << "granted a pre-vote after a " << stall.count() << " ms stall";
  EXPECT_TRUE(a.refused_pre_vote);
  EXPECT_FALSE(a.campaigned) << "timed out on ticks that passed while heartbeats were queued";

  t += kTick;
  in = {{pre_vote_from_2(2), t}};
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
    stalled_follower_keeps_the_leader(stall, false);
  }
}

// The handler threads stalled too: nothing arrived until the end of the stall.
// The pass that covered the stall is itself evidence of a late host, so the
// adaptive timeout covers it. (A 1 s pause with nothing queued is the paused
// node case below: it may ask for pre-votes, and they are refused.)
TEST(RaftHostClock, StalledFollowerWithStarvedHandlersKeepsTheLeader) {
  for (auto stall : {60ms, 150ms}) {
    SCOPED_TRACE(stall.count());
    stalled_follower_keeps_the_leader(stall, true);
  }
}

// Without a stall the clock still runs: a follower that hears nothing for
// longer than the election timeout campaigns (pre-vote first), one pass per tick.
TEST(RaftHostClock, SilentLeaderStillTimesOutTickByTick) {
  raft::Config cfg;
  raft::Node f(1, {0, 2}, cfg, 7);
  auto t = HostClock::Clock::now();
  HostClock clock(t, kTick);
  std::vector<In> in{{heartbeat(1), t}};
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

// One stall does not stretch the timeout for the next 32 passes. A stall with
// heartbeats queued is fed one arrival at a time (a few ticks per advance), so
// only a stall with nothing queued (handler threads starved too, here 150 ms,
// the heartbeat stamped at its end) is a wide pass. After one, a leader that then
// dies is replaced on the drawn timeout, not the stretched one (with the widest
// of 32 it was 6x, 60 to 120 ticks). Two in 32 passes are a host that is late
// repeatedly, and the timeout stays scaled.
TEST(RaftHostClock, OneStallDoesNotStretchLaterTimeouts) {
  for (int stalls : {1, 2}) {
    SCOPED_TRACE(stalls);
    raft::Config cfg;
    raft::Node f(1, {0, 2}, cfg, 7);
    auto t = HostClock::Clock::now();
    HostClock clock(t, kTick);
    std::vector<In> in{{heartbeat(1), t}};
    clock.pass(f, in, t);
    (void)f.take_outbound();
    for (int s = 0; s < stalls; ++s) {
      t += 150ms;
      in = {{heartbeat(1), t}};
      clock.pass(f, in, t);
      ASSERT_FALSE(seen(f).campaigned) << "campaigned on a stall the heartbeat ended";
      t += kTick;  // one ordinary pass between stalls
      in = {{heartbeat(1), t}};
      clock.pass(f, in, t);
      (void)f.take_outbound();
    }
    if (stalls == 1) {
      EXPECT_LE(f.effective_timeout(), cfg.election_timeout_max);
    } else {
      EXPECT_GT(f.effective_timeout(), cfg.election_timeout_max);
    }
    // The leader dies now. Ordinary 1-tick passes from here.
    uint32_t ticks = 0;
    bool campaigned = false;
    for (; ticks < cfg.adaptive_cap + 1 && !campaigned; ++ticks) {
      t += kTick;
      in.clear();
      clock.pass(f, in, t);
      campaigned = seen(f).campaigned;
    }
    EXPECT_TRUE(campaigned);
    if (stalls == 1) {
      EXPECT_LE(ticks, cfg.election_timeout_max + 1);
    }
  }
}

// A stall is fed to the node as the wall time it covered, in one pass, and the
// clock counts the ticks that came in passes wider than one.
TEST(RaftHostClock, StallFeedsWallTimeInOnePass) {
  raft::Config cfg;
  raft::Node f(1, {0, 2}, cfg, 7);
  auto t = HostClock::Clock::now();
  HostClock clock(t, kTick);
  std::vector<In> in;
  clock.pass(f, in, t + 100ms);
  EXPECT_EQ(clock.dropped_ticks(), 19u);  // 20 ticks were due, fed in one pass
  EXPECT_GT(clock.next_tick(), t + 100ms);
}

// Node 0 of {0, 1, 2} wins an election at term 1 (pre-vote, then vote, from 1).
void elect(raft::Node& n) {
  const raft::Config cfg;
  bool asked = false;
  for (uint32_t i = 0; i <= cfg.election_timeout_max && !asked; ++i) {
    n.tick();
    for (const auto& m : n.take_outbound()) asked |= m.type == MsgType::PreVote;
  }
  ASSERT_TRUE(asked);
  Message r;
  r.type = MsgType::PreVoteResp;
  r.from = 1;
  r.to = 0;
  r.term = n.term() + 1;
  r.ok = true;
  n.handle(r);
  r.type = MsgType::RequestVoteResp;
  r.term = n.term();
  n.handle(r);
  ASSERT_EQ(n.role(), raft::Role::Leader);
  (void)n.take_outbound();
}

bool heartbeat_sent(raft::Node& n) {
  bool to1 = false, to2 = false;
  for (const auto& m : n.take_outbound()) {
    if (m.type != MsgType::AppendEntries) continue;
    to1 |= m.to == 1;
    to2 |= m.to == 2;
  }
  return to1 && to2;
}

// The followers' clocks ran through the leader's stall, so the leader owes
// them a heartbeat on its first pass after it, not heartbeat_interval passes later.
TEST(RaftHostClock, StalledLeaderHeartbeatsInFirstPassAfterStall) {
  for (auto stall : {60ms, 150ms, 1000ms}) {
    SCOPED_TRACE(stall.count());
    raft::Node l(0, {1, 2}, raft::Config{}, 7);
    elect(l);
    auto t = HostClock::Clock::now();
    HostClock clock(t, kTick);
    std::vector<In> in;
    clock.pass(l, in, t);
    EXPECT_FALSE(heartbeat_sent(l));
    clock.pass(l, in, t + stall);
    EXPECT_TRUE(heartbeat_sent(l)) << "no heartbeat on the first pass after a " << stall.count()
                                   << " ms stall";
  }
}

// A leader whose loop only wakes every k ticks (background QoS stretching its
// waits) must keep heartbeating on wall time: the gap between heartbeats stays
// within max(k, heartbeat_interval) ticks and below the followers' minimum
// election timeout, so they never campaign against it.
TEST(RaftHostClock, LateLeaderKeepsWallClockHeartbeatCadence) {
  const raft::Config cfg;
  for (uint32_t k : {1u, 2u, 3u, 4u}) {
    SCOPED_TRACE(k);
    raft::Node l(0, {1, 2}, cfg, 7);
    elect(l);
    const auto t0 = HostClock::Clock::now();
    HostClock clock(t0, kTick);
    std::vector<In> in;
    auto last = t0;
    std::chrono::nanoseconds widest{0};
    for (auto t = t0 + k * kTick; t < t0 + 120 * kTick; t += k * kTick) {
      clock.pass(l, in, t);
      if (heartbeat_sent(l)) {
        widest = std::max<std::chrono::nanoseconds>(widest, t - last);
        last = t;
      }
    }
    const auto ticks = widest / kTick;
    EXPECT_LE(ticks, std::max<int64_t>(k, cfg.heartbeat_interval))
        << "widest heartbeat gap " << ticks << " ticks";
    EXPECT_LT(ticks, static_cast<int64_t>(cfg.election_timeout_min));
  }
}

// Three nodes, each driven by its own HostClock on simulated wall time. The
// leader's loop only wakes every k ticks (persistently late); the followers'
// loops wake every tick. Messages are delivered at the receiver's next pass.
// Across seeds (so the followers' election timeouts cover 10..20 ticks), no
// follower may ever ask for a pre-vote, and the leader keeps its term and seat.
TEST(RaftHostClock, PersistentlyLateLeaderIsNotDeposed) {
  const raft::Config cfg;
  for (uint32_t k : {1u, 2u, 3u, 4u, 5u, 6u}) {
    for (uint64_t seed = 1; seed <= 10; ++seed) {
      SCOPED_TRACE(testing::Message() << "leader wakes every " << k << " ticks, seed " << seed);
      raft::Node n0(0, {1, 2}, cfg, seed);
      raft::Node n1(1, {0, 2}, cfg, seed * 101 + 1);
      raft::Node n2(2, {0, 1}, cfg, seed * 101 + 2);
      elect(n0);
      raft::Node* nodes[3] = {&n0, &n1, &n2};
      std::vector<In> in[3];
      size_t campaigns = 0;
      const auto t0 = HostClock::Clock::now();
      auto sent_at = t0;
      auto route = [&](raft::Node& n) {
        for (auto& m : n.take_outbound()) {
          if (m.type == MsgType::PreVote || m.type == MsgType::RequestVote) ++campaigns;
          const auto to = m.to;
          in[to].push_back({std::move(m), sent_at});
        }
      };
      HostClock clocks[3] = {{t0, kTick}, {t0, kTick}, {t0, kTick}};
      n0.heartbeat_now();  // the followers learn the leader
      route(n0);
      for (uint32_t step = 1; step <= 400; ++step) {
        const auto t = t0 + step * kTick;
        sent_at = t;
        for (int f : {1, 2}) {
          clocks[f].pass(*nodes[f], in[f], t);
          route(*nodes[f]);
        }
        if (step % k == 0) {
          clocks[0].pass(n0, in[0], t);
          route(n0);
        }
      }
      EXPECT_EQ(campaigns, 0u) << "a follower campaigned against a live leader";
      EXPECT_EQ(n0.role(), raft::Role::Leader);
      for (raft::Node* n : nodes) EXPECT_EQ(n->term(), 1u);
      EXPECT_EQ(n1.leader(), std::optional<raft::NodeId>(0));
      EXPECT_EQ(n2.leader(), std::optional<raft::NodeId>(0));
    }
  }
}

// Three replicas on one coalescing host: every loop wakes only at the same
// instants, `k` ticks apart (k = 15 is 75 ms, the median wake measured under
// background QoS; 30 and 40 cover the tail). A message sent in one pass is
// stamped with that instant and handled at the receivers' next pass.
// `wall`: this host clock (wall time, adaptive timeouts). Otherwise the old
// clock is emulated: one tick per pass, a late leader heartbeats instead.
struct Coalesced {
  uint32_t k;
  bool wall;
  raft::Config cfg;
  std::vector<std::unique_ptr<raft::Node>> n;
  std::vector<HostClock> clocks;
  std::vector<std::vector<In>> in;
  std::vector<bool> up;
  std::vector<bool> stopped;  // paused: does not run, but messages to it queue
  HostClock::Clock::time_point t0 = HostClock::Clock::now(), t = t0;
  uint64_t ticks = 0;  // wall time so far, in ticks

  Coalesced(uint32_t k_, bool wall_, uint64_t seed) : k(k_), wall(wall_) {
    cfg.adaptive_timeout = wall;
    for (raft::NodeId i = 0; i < 3; ++i) {
      std::vector<raft::NodeId> peers;
      for (raft::NodeId j = 0; j < 3; ++j)
        if (j != i) peers.push_back(j);
      n.push_back(std::make_unique<raft::Node>(i, peers, cfg, seed * 101 + i));
      clocks.emplace_back(t0, kTick);
    }
    in.resize(3);
    up.assign(3, true);
    stopped.assign(3, false);
  }
  void step() {
    t += k * kTick;
    ticks += k;
    std::vector<std::vector<In>> next(3);
    for (size_t i = 0; i < 3; ++i) {
      if (!up[i] || stopped[i]) continue;
      raft::Node& node = *n[i];
      if (wall) {
        clocks[i].pass(node, in[i], t);
      } else {
        for (auto& m : in[i]) node.handle(m.msg);
        in[i].clear();
        if (node.role() == raft::Role::Leader) node.heartbeat_now();
        else node.tick();
      }
      for (auto& m : node.take_outbound()) {
        const auto to = m.to;
        if (up[to]) next[to].push_back({std::move(m), t});
      }
    }
    for (size_t i = 0; i < 3; ++i)
      for (auto& m : next[i]) in[i].push_back(std::move(m));
  }
  // The one leader every live replica follows, if there is exactly one.
  std::optional<raft::NodeId> single_leader() const {
    std::optional<raft::NodeId> l;
    for (size_t i = 0; i < 3; ++i) {
      if (!up[i] || n[i]->role() != raft::Role::Leader) continue;
      if (l) return std::nullopt;
      l = static_cast<raft::NodeId>(i);
    }
    if (!l) return std::nullopt;
    for (size_t i = 0; i < 3; ++i)
      if (up[i] && static_cast<raft::NodeId>(i) != *l && n[i]->leader() != l) return std::nullopt;
    return l;
  }
  // Steps until a single leader holds (and stays for 3 steps); ticks taken, or 0.
  uint64_t until_single_leader(uint64_t max_ticks) {
    const uint64_t start = ticks;
    int held = 0;
    while (ticks - start < max_ticks) {
      step();
      held = single_leader() ? held + 1 : 0;
      if (held == 3) return ticks - start - 2 * k;
    }
    return 0;
  }
};

uint64_t median(std::vector<uint64_t> v) {
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

// A fresh cluster on a coalescing host elects one leader, and once it has one
// nobody campaigns against it.
TEST(RaftHostClock, CoalescedReplicasElectOneLeaderAndKeepIt) {
  for (uint32_t k : {1u, 15u, 30u, 40u}) {
    for (uint64_t seed = 1; seed <= 20; ++seed) {
      SCOPED_TRACE(testing::Message() << "wake every " << k << " ticks, seed " << seed);
      Coalesced c(k, true, seed);
      const uint64_t took = c.until_single_leader(2000);  // 10 s
      ASSERT_GT(took, 0u) << "no single leader within 10 s";
      EXPECT_LE(took, 40u * k + 200u) << "slow first election: " << took << " ticks";
      const raft::Term term = c.n[*c.single_leader()]->term();
      for (int i = 0; i < 100; ++i) c.step();
      ASSERT_TRUE(c.single_leader().has_value()) << "lost its leader";
      EXPECT_EQ(c.n[*c.single_leader()]->term(), term) << "a live leader was deposed";
    }
  }
}

// Failover on a coalescing host, this clock against the old one-tick-per-pass
// clock. Medians over 20 seeds, in ticks (5 ms), are printed for the record;
// the assertion is that wall time replaces a dead leader within a few wakeups
// rather than tens of passes.
TEST(RaftHostClock, CoalescedFailoverOnWallTime) {
  for (uint32_t k : {1u, 15u, 30u}) {
    std::vector<uint64_t> took[2];
    for (bool wall : {false, true}) {
      for (uint64_t seed = 1; seed <= 20; ++seed) {
        SCOPED_TRACE(testing::Message() << "k " << k << " wall " << wall << " seed " << seed);
        Coalesced c(k, wall, seed);
        ASSERT_GT(c.until_single_leader(4000), 0u);
        c.up[*c.single_leader()] = false;  // the leader dies
        const uint64_t f = c.until_single_leader(8000);
        ASSERT_GT(f, 0u) << "no new leader within 40 s";
        took[wall].push_back(f);
      }
    }
    const uint64_t before = median(took[0]), after = median(took[1]);
    std::printf("[ coalesced failover ] wake every %u ticks: median %llu ticks before, %llu after\n", k,
                static_cast<unsigned long long>(before), static_cast<unsigned long long>(after));
    EXPECT_LE(after, 12u * k + 40u) << "failover " << after << " ticks";
    if (k > 1) {
      EXPECT_LT(after, before);
    }
  }
}

// A follower whose loop only runs every 200 ms, with a leader that died: it
// still campaigns on wall time (the old clock needed 10 to 20 of those passes,
// 2 to 4 s).
TEST(RaftHostClock, StalledLoopFollowerStillTimesOutOnWallTime) {
  raft::Config cfg;
  raft::Node f(1, {0, 2}, cfg, 7);
  auto t = HostClock::Clock::now();
  HostClock clock(t, kTick);
  std::vector<In> in{{heartbeat(1), t}};
  clock.pass(f, in, t);
  (void)f.take_outbound();
  auto waited = 0ms;
  bool campaigned = false;
  while (!campaigned && waited < 2000ms) {
    t += 200ms;
    waited += 200ms;
    clock.pass(f, in, t);
    campaigned = seen(f).campaigned;
  }
  EXPECT_TRUE(campaigned);
  EXPECT_LE(waited, 1000ms) << "took " << waited.count() << " ms of wall time";
}

// A node paused (SIGSTOP) for 2 s while the leader and the other follower kept
// going. On waking, everything queued is stamped at the wake instant, so it
// may time out before it reads the heartbeats and ask for pre-votes; both
// peers refuse, and nobody's term or leader moves.
TEST(RaftHostClock, PausedNodeWakingLateCannotDeposeTheLeader) {
  for (uint64_t seed = 1; seed <= 10; ++seed) {
    SCOPED_TRACE(seed);
    Coalesced c(1, true, seed);  // a healthy host: passes every tick
    ASSERT_GT(c.until_single_leader(2000), 0u);
    const raft::NodeId leader = *c.single_leader();
    const raft::Term term = c.n[leader]->term();
    const size_t paused = (leader + 1) % 3;
    // Pause: its loop and handler threads stop; messages to it wait in the
    // socket and get stamped when it wakes. Its clock is not driven meanwhile,
    // so its first pass after waking covers the whole 2 s.
    c.stopped[paused] = true;
    for (int i = 0; i < 400; ++i) c.step();  // 2 s
    for (auto& m : c.in[paused]) m.at = c.t;
    c.stopped[paused] = false;
    bool asked = false;
    for (int i = 0; i < 100; ++i) {
      c.step();
      for (const auto& q : c.in) {
        for (const auto& m : q) asked |= m.msg.type == MsgType::PreVote && m.msg.from == paused;
      }
    }
    std::printf("[ paused node ] seed %llu: asked for pre-votes on waking: %s\n",
                static_cast<unsigned long long>(seed), asked ? "yes" : "no");
    ASSERT_TRUE(c.single_leader().has_value());
    EXPECT_EQ(*c.single_leader(), leader);
    for (auto& node : c.n) EXPECT_EQ(node->term(), term) << "the paused node moved the term";
  }
}

}  // namespace
