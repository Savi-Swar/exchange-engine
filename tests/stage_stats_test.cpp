// raft/stage_stats.h: the histogram's bucket edges and what add() counts; and
// raft/rewrite_profile.h's run-queue wait reader.
#include "raft/stage_stats.h"

#include <gtest/gtest.h>
#include <time.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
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

// The reading is the run-queue wait (field 2), not the time on the CPU (field 1):
// over a spin of 20 ms of the thread's CPU time, with no blocking, the wall time
// less the CPU time is all run-queue wait, and the reading's difference matches it
// (the true residual is under 10 us idle and loaded). Field 1 would be off by the
// whole 20 ms, except in a try that waited about as long as it ran: such a try
// cannot tell the fields apart and is taken again.
TEST(RunDelay, IsTheThreadsRunQueueWait) {
#ifdef __linux__
  if (schedstat_off()) GTEST_SKIP() << "no scheduler info: /proc/thread-self/schedstat reads zeros";
  constexpr int64_t kSpin = 20'000'000, kTol = 2'000'000;
  for (int attempt = 0; attempt < 10; ++attempt) {
    const std::optional<uint64_t> a = raft::thread_run_delay_ns();
    const int64_t c0 = thread_cpu_ns();
    const auto w0 = std::chrono::steady_clock::now();
    while (thread_cpu_ns() - c0 < kSpin) {
    }
    const auto w1 = std::chrono::steady_clock::now();
    const int64_t cpu = thread_cpu_ns() - c0;
    const std::optional<uint64_t> b = raft::thread_run_delay_ns();
    ASSERT_TRUE(a.has_value() && b.has_value());
    ASSERT_GE(*b, *a);  // the counter only grows
    const int64_t wall = std::chrono::duration_cast<std::chrono::nanoseconds>(w1 - w0).count();
    const int64_t off_cpu = wall - cpu;
    if (std::llabs(cpu - off_cpu) <= 2 * kTol) continue;  // either field would fit
    EXPECT_NEAR(static_cast<double>(*b - *a), static_cast<double>(off_cpu),
                static_cast<double>(kTol))
        << "cpu " << cpu << " wall " << wall << " attempt " << attempt;
    return;
  }
  FAIL() << "every try waited about as long as it ran";
#else
  EXPECT_FALSE(raft::thread_run_delay_ns().has_value());
#endif
}

}  // namespace
