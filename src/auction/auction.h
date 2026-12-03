// Second-price (Vickrey) ad auction with a reserve price and per-advertiser
// budget pacing. Deterministic: fixed seed, integer money (micros), no clock.
//
// Pacing: each advertiser has a daily budget and a pacing multiplier in
// [0, 1]. A bid is admitted with probability equal to the multiplier. Every
// `pacing_interval` auctions the controller estimates the advertiser's
// unthrottled demand per interval and sets the multiplier so the remaining
// budget is spent evenly over the remaining auctions of the day:
// multiplier = desired rate / demand. Demand is measured, not inferred from
// the lottery: actual spend plus, for every bid that pacing held back, the
// counterfactual clearing price it would have paid had it been admitted (the
// auctioneer knows the admitted winner, so that is one comparison per bid).
// This is unbiased at any multiplier, including 0, so the controller cannot
// get stuck throttled; `step_bp` is only used to probe upward before any
// demand has been observed. Spend is deducted at the clearing price and can
// never exceed the budget.
#pragma once

#include <cstdint>
#include <vector>

namespace auction {

using Micros = int64_t;  // money in micro-units
using AdvertiserId = uint32_t;

struct Bid {
  AdvertiserId advertiser;
  Micros amount;
};

struct AuctionResult {
  bool sold = false;
  AdvertiserId winner = 0;
  Micros clearing_price = 0;  // max(second bid, reserve)
  Micros winning_bid = 0;
  uint32_t admitted = 0;  // bids that passed pacing and budget
};

struct Advertiser {
  Micros daily_budget = 0;
  Micros spent = 0;
  uint32_t pacing_bp = 10000;  // multiplier in basis points, 0..10000
  Micros spent_at_step = 0;    // spend at the last controller step
  Micros held_back = 0;        // counterfactual spend of paced-out bids since the last step
  Micros demand = 0;           // smoothed unthrottled spend per pacing interval
};

struct PacerConfig {
  uint64_t auctions_per_day = 1'000'000;  // the "day" in auctions, not seconds
  uint64_t pacing_interval = 1000;        // auctions between controller steps
  uint32_t step_bp = 500;                 // upward probe per step while demand is unknown
  uint32_t min_bp = 0;                    // multiplier floor (0 = may pause an advertiser)
  uint64_t seed = 1;
};

class Auctioneer {
 public:
  explicit Auctioneer(PacerConfig cfg = PacerConfig{});

  AdvertiserId add_advertiser(Micros daily_budget);
  const Advertiser& advertiser(AdvertiserId id) const { return advertisers_[id]; }

  // Runs one auction. `bids` may contain advertisers that are over budget or
  // paced out; they are skipped. Deterministic given the sequence of calls.
  AuctionResult run(const std::vector<Bid>& bids, Micros reserve);

  uint64_t auctions_run() const { return auctions_; }

  // Day rollover: spend resets, the pacing multipliers and demand estimates
  // carry over (they encode what the controller learned about each advertiser),
  // the day counter restarts so the linear target starts from zero.
  void start_day();
  // Spend of a given advertiser in the current day, for reporting.
  Micros spent(AdvertiserId id) const { return advertisers_[id].spent; }

 private:
  enum class Admit { Yes, Paced, Unaffordable };
  Admit admit(Advertiser& a, Micros amount);
  void pace_step();
  uint32_t rand_bp();

  PacerConfig cfg_;
  std::vector<Advertiser> advertisers_;
  uint64_t auctions_ = 0;
  uint64_t rng_;
  std::vector<uint32_t> paced_;  // scratch: indexes into `bids` held back by pacing
};

}  // namespace auction
