#include "exchange/histogram.h"

#include <gtest/gtest.h>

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
