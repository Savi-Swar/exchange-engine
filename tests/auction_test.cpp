#include "auction/auction.h"
#include "auction/call_outcome.h"

#include <gtest/gtest.h>

#include <chrono>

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
  // x can afford at most 200 now: its 900 bid is capped to 200, so y wins and
  // pays x's capped bid as the second price.
  r = a.run({{x, 900}, {y, 800}}, 0);
  EXPECT_EQ(r.winner, y);
  EXPECT_EQ(r.admitted, 2u);
  EXPECT_EQ(r.clearing_price, 200);
  r = a.run({{x, 150}}, 0);
  EXPECT_TRUE(r.sold);
  EXPECT_EQ(a.advertiser(x).spent, 800);  // paid reserve 0
  // A capped bid can still win at an affordable second price and never overspends.
  r = a.run({{x, 900}, {y, 150}}, 0);
  EXPECT_EQ(r.winner, x);
  EXPECT_EQ(a.advertiser(x).spent, 950);
  r = a.run({{x, 900}, {y, 100}}, 0);
  EXPECT_EQ(r.winner, y);  // x has 50 left, bids 50, loses to 100
  EXPECT_EQ(r.clearing_price, 50);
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

TEST(Auction, PacingSurvivesDemandShockAndDayRollover) {
  // Demand jumps 20x at mid-day (competitor disappears) and the controller must
  // still land within 1% of budget; the next day starts from the learned state
  // and lands within 1% too.
  PacerConfig c;
  c.auctions_per_day = 200'000;
  c.pacing_interval = 1000;
  c.seed = 5;
  Auctioneer a(c);
  auto x = a.add_advertiser(400'000'000);  // 400M micros = 40k wins at 10k
  auto big = a.add_advertiser(1'000'000'000'000);
  auto run_day = [&] {
    a.start_day();
    for (uint64_t i = 0; i < c.auctions_per_day; ++i) {
      // First half: x's 10k bid loses to big's 20k nineteen times in twenty.
      // Second half: big is gone; every admitted x bid wins at the reserve 10k.
      if (i < c.auctions_per_day / 2 && i % 20 != 0) {
        a.run({{x, 10'000}, {big, 20'000}}, 10'000);
      } else {
        a.run({{x, 10'000}}, 10'000);
      }
    }
    return a.spent(x);
  };
  const double budget = static_cast<double>(a.advertiser(x).daily_budget);
  for (int day = 0; day < 2; ++day) {
    const double spent = static_cast<double>(run_day());
    EXPECT_LE(spent, budget);
    EXPECT_NEAR(spent, budget, budget * 0.01) << "day " << day;
  }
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

// RunAuction judges a bidder call by when its answer arrived, not by whether it
// is done when the (possibly late) wait ends: an OK answer after the deadline
// is a timeout. Fixed time points stand in for the clock.
TEST(CallOutcome, AnOkAnswerAfterTheDeadlineIsATimeout) {
  using auction::CallOutcome;
  using auction::classify_call;
  using TP = std::chrono::steady_clock::time_point;
  const TP deadline = TP{} + std::chrono::milliseconds(30);
  const TP early = TP{} + std::chrono::milliseconds(12);
  const TP late = TP{} + std::chrono::milliseconds(80);  // the always-late bidder of test_auction_service
  EXPECT_EQ(classify_call(true, true, false, early, deadline), CallOutcome::Answered);
  EXPECT_EQ(classify_call(true, true, false, deadline, deadline), CallOutcome::Answered);
  EXPECT_EQ(classify_call(true, true, false, deadline + std::chrono::nanoseconds(1), deadline),
            CallOutcome::TimedOut);
  EXPECT_EQ(classify_call(true, true, false, late, deadline), CallOutcome::TimedOut);
  EXPECT_EQ(classify_call(false, false, false, TP{}, deadline), CallOutcome::TimedOut);
  EXPECT_EQ(classify_call(true, false, true, early, deadline), CallOutcome::TimedOut);
  EXPECT_EQ(classify_call(true, false, false, early, deadline), CallOutcome::Failed);
}
