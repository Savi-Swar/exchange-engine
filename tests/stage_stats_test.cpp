// raft/stage_stats.h: the histogram's bucket edges and what add() counts; and
// raft/rewrite_profile.h's run-queue wait reader.
#include "raft/stage_stats.h"

#include <gtest/gtest.h>
#include <time.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <optional>
#include <set>
#include <string>

#include "raft/rewrite_profile.h"

namespace {

using raft::Stage;
using raft::StageStat;
using std::chrono::nanoseconds;

TEST(StageStat, BucketEdgesArePowersOfTwoMicroseconds) {
  EXPECT_EQ(StageStat::bucket(0), 0u);
  EXPECT_EQ(StageStat::bucket(1), 1u);
  EXPECT_EQ(StageStat::bucket(2), 2u);
  EXPECT_EQ(StageStat::bucket(3), 2u);
  EXPECT_EQ(StageStat::bucket(4), 3u);
  EXPECT_EQ(StageStat::bucket(1023), 10u);
  EXPECT_EQ(StageStat::bucket(1024), 11u);
  // The last bucket starts at 2^22 us and takes everything above it.
  const uint64_t last = uint64_t{1} << (StageStat::kBuckets - 2);
  EXPECT_EQ(StageStat::bucket(last - 1), StageStat::kBuckets - 2);
  EXPECT_EQ(StageStat::bucket(last), StageStat::kBuckets - 1);
  EXPECT_EQ(StageStat::bucket(UINT64_MAX), StageStat::kBuckets - 1);
}

TEST(StageStat, AddCountsTheDurationOnceInItsBucket) {
  StageStat s;
  s.add(nanoseconds(999));        // under 1 us
  s.add(nanoseconds(1'000));      // 1 us
  s.add(nanoseconds(3'999'999));  // 3,999 us: [2048, 4096)
  s.add(nanoseconds(-5));         // a clock that went back counts as zero
  EXPECT_EQ(s.count(), 4u);
  EXPECT_EQ(s.sum_ns(), 999u + 1'000u + 3'999'999u);
  EXPECT_EQ(s.in_bucket(0), 2u);
  EXPECT_EQ(s.in_bucket(1), 1u);
  EXPECT_EQ(s.in_bucket(12), 1u);
  uint64_t total = 0;
  for (std::size_t b = 0; b < StageStat::kBuckets; ++b) total += s.in_bucket(b);
  EXPECT_EQ(total, s.count());
}

TEST(StageStat, EveryStageHasItsOwnName) {
  std::set<std::string> names;
  for (std::size_t i = 0; i < static_cast<std::size_t>(Stage::kCount); ++i) {
    names.insert(raft::stage_name(static_cast<Stage>(i)));
  }
  EXPECT_EQ(names.size(), static_cast<std::size_t>(Stage::kCount));
  EXPECT_EQ(names.count("?"), 0u);
  EXPECT_STREQ(raft::stage_name(Stage::Pass), "pass");
  EXPECT_STREQ(raft::stage_name(Stage::Commit), "commit");
  EXPECT_STREQ(raft::stage_name(Stage::RewriteQueued), "rewrite_queued");
}

#ifdef __linux__
int64_t thread_cpu_ns() {
  timespec ts{};
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
  return int64_t{ts.tv_sec} * 1'000'000'000 + ts.tv_nsec;
}

// The kernel keeps no scheduler info: the file reads all zeros (or is missing).
bool schedstat_off() {
  std::ifstream f("/proc/thread-self/schedstat");
  unsigned long long on_cpu = 0, delay = 0;
  return !(f >> on_cpu >> delay) || (on_cpu == 0 && delay == 0);
}
#endif

// The reading is the run-queue wait (field 2), not the time on the CPU (field 1).
// The thread spins 20 ms of its own CPU time with no blocking, so its wall time
// less its CPU time is all run-queue wait. A wait counts in the reading when it
// ends, and the thread is running at each read, so the reading's difference holds
// every wait inside the inner clock reads (around the spin) and none outside the
// outer ones (around the two reads): it lies between the two windows' off-CPU
// time (Verifier 1 measured the residual under 10 us, idle and loaded). Field 1
// would read the CPU time between the reads instead, which lies between the inner
// and outer windows' CPU time; a try where the two ranges meet (it waited about as
// long as it ran) cannot tell the fields apart and is taken again with a longer
// spin (to 160 ms), which spreads the two ranges apart under a steady load.
TEST(RunDelay, IsTheThreadsRunQueueWait) {
#ifdef __linux__
  if (schedstat_off()) GTEST_SKIP() << "no scheduler info: /proc/thread-self/schedstat reads zeros";
  using Clock = std::chrono::steady_clock;
  const auto ns = [](Clock::duration d) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
  };
  constexpr int64_t kTol = 1'000'000;
  for (int attempt = 0; attempt < 10; ++attempt) {
    const int64_t spin = int64_t{20'000'000} << std::min(attempt, 3);
    const auto out0 = Clock::now();
    const int64_t cpu_out0 = thread_cpu_ns();
    const std::optional<uint64_t> a = raft::thread_run_delay_ns();
    const int64_t c0 = thread_cpu_ns();
    const auto in0 = Clock::now();
    while (thread_cpu_ns() - c0 < spin) {
    }
    const auto in1 = Clock::now();
    const int64_t cpu = thread_cpu_ns() - c0;
    const std::optional<uint64_t> b = raft::thread_run_delay_ns();
    const int64_t cpu_out = thread_cpu_ns() - cpu_out0;
    const auto out1 = Clock::now();
    ASSERT_TRUE(a.has_value() && b.has_value());
    ASSERT_GE(*b, *a);  // the counter only grows
    const int64_t lo = ns(in1 - in0) - cpu - kTol, hi = ns(out1 - out0) - cpu + kTol;
    if (lo <= cpu_out + kTol && cpu - kTol <= hi) continue;  // either field would fit
    const auto got = static_cast<int64_t>(*b - *a);
    EXPECT_LE(lo, got) << "cpu " << cpu << " attempt " << attempt;
    EXPECT_LE(got, hi) << "cpu " << cpu << " attempt " << attempt;
    return;
  }
  FAIL() << "every try waited about as long as it ran";
#else
  EXPECT_FALSE(raft::thread_run_delay_ns().has_value());
#endif
}

}  // namespace
