// raft/slow_pass.h: when a pass counts as slow (late wake plus the pass itself
// against the threshold), what each field of the line carries, and the env switch.
#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <map>
#include <sstream>
#include <string>

#include "raft/slow_pass.h"

namespace {

using raft::PassPart;
using raft::SlowPassLog;
using std::chrono::microseconds;
using std::chrono::milliseconds;
using Clock = SlowPassLog::Clock;

// "k=v" fields after the "raft-slow-pass" tag.
std::map<std::string, std::string> fields(const std::string& line) {
  std::map<std::string, std::string> out;
  std::istringstream in(line);
  std::string tok;
  in >> tok;
  EXPECT_EQ(tok, "raft-slow-pass");
  while (in >> tok) {
    const auto eq = tok.find('=');
    EXPECT_NE(eq, std::string::npos) << tok;
    out[tok.substr(0, eq)] = tok.substr(eq + 1);
  }
  return out;
}

TEST(SlowPassLog, OffWithoutAThresholdAndFromAnUnsetOrZeroEnv) {
  EXPECT_FALSE(SlowPassLog().on());
  ::unsetenv("EXCHANGE_RAFT_SLOW_PASS_MS");
  EXPECT_FALSE(SlowPassLog::from_env().on());
  ::setenv("EXCHANGE_RAFT_SLOW_PASS_MS", "0", 1);
  EXPECT_FALSE(SlowPassLog::from_env().on());
  ::setenv("EXCHANGE_RAFT_SLOW_PASS_MS", "12.5", 1);
  SlowPassLog s = SlowPassLog::from_env();
  ::unsetenv("EXCHANGE_RAFT_SLOW_PASS_MS");
  ASSERT_TRUE(s.on());
  // 12.5 ms: a pass of 12.4 ms on time is not slow, 12.5 ms is.
  const auto t = Clock::now();
  s.begin(t, t);
  EXPECT_TRUE(s.end(t + microseconds(12499), 0, 'F', 1).empty());
  EXPECT_FALSE(s.end(t + microseconds(12500), 0, 'F', 1).empty());
}

TEST(SlowPassLog, LatenessCountsTowardTheThresholdAndAnEarlyWakeCountsNothing) {
  SlowPassLog s(milliseconds(10));
  const auto due = Clock::now();
  // Woke 8 ms after its deadline, then a 2 ms pass: slow.
  s.begin(due, due + milliseconds(8));
  const auto line = s.end(due + milliseconds(10), 1, 'L', 7);
  ASSERT_FALSE(line.empty());
  auto f = fields(line);
  EXPECT_EQ(f["late_us"], "8000");
  EXPECT_EQ(f["pass_us"], "2000");
  // t_ns is the wake (what chaos calls t_ms), not the deadline it was due at.
  const auto ns = [](Clock::time_point t) {
    return std::to_string(
        std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count());
  };
  EXPECT_EQ(f["t_ns"], ns(due + milliseconds(8)));
  // Woke 3 ms before its deadline (a message arrived): late is 0, and a 9 ms pass is not slow.
  s.begin(due, due - milliseconds(3));
  EXPECT_TRUE(s.end(due + milliseconds(6), 1, 'L', 7).empty());
  s.begin(due, due - milliseconds(3));
  f = fields(s.end(due + milliseconds(7), 1, 'L', 7));
  EXPECT_EQ(f["late_us"], "0");
  EXPECT_EQ(f["pass_us"], "10000");
  EXPECT_EQ(f["t_ns"], ns(due - milliseconds(3)));
}

TEST(SlowPassLog, TheLineCarriesEveryPartTheReplicaTheRoleAndTheWakeTime) {
  SlowPassLog s(milliseconds(1));
  const auto due = Clock::now();
  s.begin(due, due);
  s.add(PassPart::Append, microseconds(1500));
  s.add(PassPart::Append, microseconds(500));  // parts add up within a pass
  s.add(PassPart::Meta, microseconds(250));
  s.add(PassPart::Rewrite, microseconds(40));
  s.add(PassPart::Extend, microseconds(300));  // a raft.log extension stall (v2 files)
  const auto line = s.end(due + milliseconds(3), 2, 'C', 42);
  ASSERT_EQ(line.back(), '\n');
  auto f = fields(line);
  EXPECT_EQ(f["replica"], "2");
  EXPECT_EQ(f["role"], "C");
  EXPECT_EQ(f["term"], "42");
  EXPECT_EQ(
      f["t_ns"],
      std::to_string(
          std::chrono::duration_cast<std::chrono::nanoseconds>(due.time_since_epoch()).count()));
  EXPECT_EQ(f["append_us"], "2000");
  EXPECT_EQ(f["meta_us"], "250");
  EXPECT_EQ(f["rewrite_us"], "40");
  EXPECT_EQ(f["extend_us"], "300");
  for (const char* p : {"step", "snapshot", "send", "restore", "apply", "image"})
    EXPECT_EQ(f[std::string(p) + "_us"], "0") << p;
  for (const char* k : {"cpu_us", "vcsw", "ivcsw"}) EXPECT_EQ(f.count(k), 1u) << k;
  // begin() starts the next pass from nothing.
  s.begin(due, due);
  f = fields(s.end(due + milliseconds(3), 2, 'C', 42));
  EXPECT_EQ(f["append_us"], "0");
  EXPECT_EQ(f["meta_us"], "0");
}

}  // namespace
