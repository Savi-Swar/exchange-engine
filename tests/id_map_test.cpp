#include "exchange/id_map.h"

#include <gtest/gtest.h>

#include <random>
#include <unordered_map>

using exchange::IdMap;

TEST(IdMap, InsertFindErase) {
  IdMap m(4);
  EXPECT_TRUE(m.insert(10, 1));
  EXPECT_TRUE(m.insert(20, 2));
  EXPECT_FALSE(m.insert(10, 3));
  EXPECT_EQ(m.find(10), 1u);
  EXPECT_EQ(m.find(20), 2u);
  EXPECT_EQ(m.find(30), IdMap::kNotFound);
  EXPECT_TRUE(m.erase(10));
  EXPECT_FALSE(m.erase(10));
  EXPECT_EQ(m.find(10), IdMap::kNotFound);
  EXPECT_EQ(m.find(20), 2u);
  EXPECT_EQ(m.size(), 1u);
}

TEST(IdMap, GrowsAndAgreesWithStdMap) {
  IdMap m(2);
  std::unordered_map<uint64_t, uint32_t> ref;
  std::mt19937_64 rng(42);
  for (int i = 0; i < 200000; ++i) {
    uint64_t k = 1 + rng() % 5000;
    int op = static_cast<int>(rng() % 3);
    if (op == 0) {
      bool a = m.insert(k, static_cast<uint32_t>(i));
      bool b = ref.emplace(k, static_cast<uint32_t>(i)).second;
      ASSERT_EQ(a, b);
    } else if (op == 1) {
      ASSERT_EQ(m.erase(k), ref.erase(k) == 1);
    } else {
      auto it = ref.find(k);
      ASSERT_EQ(m.find(k), it == ref.end() ? IdMap::kNotFound : it->second);
    }
    ASSERT_EQ(m.size(), ref.size());
  }
}
