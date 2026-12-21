#include "exchange/histogram.h"

#include <gtest/gtest.h>

#include <vector>

using exchange::LatencyHistogram;

TEST(Histogram, BucketRoundTrip) {
  for (uint64_t v : {0ull, 1ull, 15ull, 16ull, 17ull, 31ull, 32ull, 1000ull, 123456789ull}) {
    int b = LatencyHistogram::bucket(v);
    uint64_t lo = LatencyHistogram::lower_bound(b);
    EXPECT_LE(lo, v);
    EXPECT_GT(LatencyHistogram::lower_bound(b + 1), v);
  }
}

TEST(Histogram, Percentiles) {
  LatencyHistogram h;
  for (uint64_t i = 1; i <= 1000; ++i) h.record(i);
  EXPECT_EQ(h.count(), 1000u);
  EXPECT_EQ(h.max(), 1000u);
  // Resolution is 6.25%, so check within one bucket.
  EXPECT_NEAR(static_cast<double>(h.percentile(50)), 500, 32);
  EXPECT_NEAR(static_cast<double>(h.percentile(99)), 990, 64);
  EXPECT_EQ(h.percentile(100), 992u);  // lower bound of the bucket holding 1000
}

namespace {
std::vector<uint64_t> one_to(uint64_t n) {
  std::vector<uint64_t> v;
  for (uint64_t i = n; i >= 1; --i) v.push_back(i);  // descending: nth_element must sort
  return v;
}
}  // namespace

TEST(NearestRank, OneToAThousand) {
  auto v = one_to(1000);
  EXPECT_EQ(exchange::nearest_rank(v, 9900), 990u);
  EXPECT_EQ(exchange::nearest_rank(v, 9990), 999u);  // ceil(99.9 / 100 * 1000.0) gave 1000
  EXPECT_EQ(exchange::nearest_rank(v, 10000), 1000u);
  EXPECT_EQ(exchange::nearest_rank(v, 5000), 500u);
}

TEST(NearestRank, RoundsTheRankUp) {
  auto v = one_to(1001);
  EXPECT_EQ(exchange::nearest_rank(v, 9900), 991u);   // 990.99 -> 991, not 990
  EXPECT_EQ(exchange::nearest_rank(v, 9990), 1000u);  // 999.999 -> 1000
  auto u = one_to(1051);
  EXPECT_EQ(exchange::nearest_rank(u, 9900),
            1041u);  // 1040.49 -> 1041 (rounding half up gives 1040)
  auto w = one_to(1);
  EXPECT_EQ(exchange::nearest_rank(w, 9900), 1u);
  EXPECT_EQ(exchange::nearest_rank(w, 1), 1u);
}

TEST(NearestRank, EmptyIsZero) {
  std::vector<uint64_t> v;
  EXPECT_EQ(exchange::nearest_rank(v, 9900), 0u);
}

TEST(NearestRank, TwoMillionDeliveries) {
  // A complete scored run: 1,000 subscribers x 2,000 orders.
  auto v = one_to(2000000);
  EXPECT_EQ(exchange::nearest_rank(v, 9990), 1998000u);
  EXPECT_EQ(exchange::nearest_rank(v, 9900), 1980000u);
}
