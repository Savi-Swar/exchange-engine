// raft/stage_stats.h: the histogram's bucket edges and what add() counts; and
// raft/rewrite_profile.h's run-queue wait reader.
#include "raft/stage_stats.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <thread>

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

TEST(RunDelay, ReportedOnLinuxAndNeverGoesBack) {
  const std::optional<uint64_t> a = raft::thread_run_delay_ns();
#ifdef __linux__
  ASSERT_TRUE(a.has_value());
  // Give the scheduler chances to queue this thread; the counter only grows.
  for (int i = 0; i < 200; ++i) std::this_thread::yield();
  const std::optional<uint64_t> b = raft::thread_run_delay_ns();
  ASSERT_TRUE(b.has_value());
  EXPECT_GE(*b, *a);
#else
  EXPECT_FALSE(a.has_value());
#endif
}

}  // namespace
