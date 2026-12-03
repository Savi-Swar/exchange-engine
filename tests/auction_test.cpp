#include "auction/auction.h"

#include <gtest/gtest.h>

using namespace auction;

namespace {

PacerConfig no_pacing() {
  PacerConfig c;
  c.pacing_interval = 0;
  return c;
}

TEST(Auction, SecondPriceWithReserve) {
  Auctioneer a(no_pacing());
  auto x = a.add_advertiser(1'000'000);
  auto y = a.add_advertiser(1'000'000);
  auto z = a.add_advertiser(1'000'000);
  auto r = a.run({{x, 500}, {y, 900}, {z, 700}}, 100);
  EXPECT_TRUE(r.sold);
  EXPECT_EQ(r.winner, y);
  EXPECT_EQ(r.winning_bid, 900);
  EXPECT_EQ(r.clearing_price, 700);
  EXPECT_EQ(a.advertiser(y).spent, 700);
  EXPECT_EQ(a.advertiser(x).spent, 0);
}

TEST(Auction, ReserveBindsWhenSecondBidIsBelowIt) {
  Auctioneer a(no_pacing());
  auto x = a.add_advertiser(1'000'000);
  auto y = a.add_advertiser(1'000'000);
  auto r = a.run({{x, 500}, {y, 900}}, 600);
  EXPECT_TRUE(r.sold);
  EXPECT_EQ(r.clearing_price, 600);
  r = a.run({{x, 500}, {y, 550}}, 600);
  EXPECT_FALSE(r.sold);
  EXPECT_EQ(r.admitted, 2u);
}

TEST(Auction, SingleBidderPaysReserve) {
  Auctioneer a(no_pacing());
  auto x = a.add_advertiser(1'000'000);
  auto r = a.run({{x, 500}}, 100);
  EXPECT_TRUE(r.sold);
  EXPECT_EQ(r.clearing_price, 100);
}

TEST(Auction, TieGoesToFirstAndPaysTheTie) {
  Auctioneer a(no_pacing());
  auto x = a.add_advertiser(1'000'000);
  auto y = a.add_advertiser(1'000'000);
  auto r = a.run({{y, 500}, {x, 500}}, 0);
  EXPECT_EQ(r.winner, y);
  EXPECT_EQ(r.clearing_price, 500);
}

TEST(Auction, BudgetExhaustionDropsBidder) {
  Auctioneer a(no_pacing());
  auto x = a.add_advertiser(1000);
  auto y = a.add_advertiser(1'000'000);
  auto r = a.run({{x, 900}, {y, 800}}, 0);
  EXPECT_EQ(r.winner, x);
  EXPECT_EQ(a.advertiser(x).spent, 800);
  // x can afford at most 200 now; a 900 bid is not admitted.
  r = a.run({{x, 900}, {y, 800}}, 0);
  EXPECT_EQ(r.winner, y);
  EXPECT_EQ(r.admitted, 1u);
  r = a.run({{x, 150}}, 0);
  EXPECT_TRUE(r.sold);
  EXPECT_EQ(a.advertiser(x).spent, 800);  // paid reserve 0
}

TEST(Auction, EmptyAndUnknownBidders) {
  Auctioneer a(no_pacing());
  EXPECT_FALSE(a.run({}, 0).sold);
  EXPECT_FALSE(a.run({{42, 100}}, 0).sold);
  EXPECT_EQ(a.auctions_run(), 2u);
}

TEST(Auction, PacingKeepsSpendNearLinearTarget) {
  // An advertiser whose bids would spend 10x its budget should be throttled to
  // land near the budget over the day, not blow through it in the first 10%.
  PacerConfig c;
  c.auctions_per_day = 100'000;
  c.pacing_interval = 100;
  c.step_bp = 500;
  c.seed = 3;
  Auctioneer a(c);
  auto x = a.add_advertiser(100'000'000);  // budget 100M micros
  auto y = a.add_advertiser(1'000'000'000'000);
  // Each auction x bids 10,000 and would clear at 10,000 against y's 10,000 -> tie goes to x.
  Micros spent_at_half = 0;
  for (uint64_t i = 0; i < c.auctions_per_day; ++i) {
    a.run({{x, 10'000}, {y, 10'000}}, 0);
    if (i == c.auctions_per_day / 2 - 1) spent_at_half = a.advertiser(x).spent;
  }
  Micros budget = a.advertiser(x).daily_budget;
  EXPECT_LE(a.advertiser(x).spent, budget);
  EXPECT_GT(a.advertiser(x).spent, budget * 95 / 100);
  // At half-day it should have spent about half, within 10% of budget.
  EXPECT_NEAR(static_cast<double>(spent_at_half), static_cast<double>(budget) / 2,
              static_cast<double>(budget) * 0.10);
}

TEST(Auction, Deterministic) {
  auto run = [] {
    PacerConfig c;
    c.pacing_interval = 10;
    c.auctions_per_day = 1000;
    Auctioneer a(c);
    auto x = a.add_advertiser(50'000);
    auto y = a.add_advertiser(50'000);
    Micros total = 0;
    for (int i = 0; i < 1000; ++i) total += a.run({{x, 100 + i % 7}, {y, 100 + i % 5}}, 50).clearing_price;
    return total;
  };
  EXPECT_EQ(run(), run());
}

}  // namespace
