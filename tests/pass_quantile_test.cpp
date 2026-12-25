#include "server/pass_quantile.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

namespace {

using exchange::net::quant_us;

// 1..n microseconds, shuffled: the k-th smallest is k us.
std::vector<int64_t> us(int n) {
  std::vector<int64_t> v;
  for (int i = n; i >= 1; --i) v.push_back(static_cast<int64_t>(i) * 1000);
  return v;
}

TEST(PassQuantile, NearestRankIsTheCeilingOfQTimesN) {
  auto v3 = us(3);
  EXPECT_DOUBLE_EQ(quant_us(v3, 0.5), 2.0);  // rank ceil(1.5) = 2; a floor would give 1
  auto v4 = us(4);
  EXPECT_DOUBLE_EQ(quant_us(v4, 0.5), 2.0);  // rank 2 exactly
  auto v10 = us(10);
  EXPECT_DOUBLE_EQ(quant_us(v10, 0.25), 3.0);  // ceil(2.5) = 3
  auto v200 = us(200);
  EXPECT_DOUBLE_EQ(quant_us(v200, 0.99), 198.0);
  auto v1000 = us(1000);
  EXPECT_DOUBLE_EQ(quant_us(v1000, 0.999), 999.0);
}

TEST(PassQuantile, AnIntegerProductIsItsOwnRank) {
  auto v100 = us(100);
  EXPECT_DOUBLE_EQ(quant_us(v100, 0.99), 99.0);
  auto v1000 = us(1000);
  EXPECT_DOUBLE_EQ(quant_us(v1000, 0.99), 990.0);
  auto v700 = us(700);
  EXPECT_DOUBLE_EQ(quant_us(v700, 0.7), 490.0);  // 0.7 * 700 is 489.99999999999994 in doubles
}

TEST(PassQuantile, EndsAreTheMinimumAndTheMaximum) {
  auto v = us(7);
  EXPECT_DOUBLE_EQ(quant_us(v, 0.0), 1.0);  // rank clamped up to 1
  EXPECT_DOUBLE_EQ(quant_us(v, 1.0), 7.0);
  std::vector<int64_t> one = {2500};
  EXPECT_DOUBLE_EQ(quant_us(one, 0.5), 2.5);
}

TEST(PassQuantile, NoSamplesIsZero) {
  std::vector<int64_t> none;
  EXPECT_DOUBLE_EQ(quant_us(none, 0.99), 0.0);
}

}  // namespace
