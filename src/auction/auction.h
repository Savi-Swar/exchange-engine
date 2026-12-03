// Second-price (Vickrey) ad auction with a reserve price and per-advertiser
// budget pacing. Deterministic: fixed seed, integer money (micros), no clock.
//
// Pacing: each advertiser has a daily budget and a pacing multiplier in
// [0, 1]. A bid is admitted with probability equal to the multiplier. Every
// `pacing_interval` auctions the controller compares spend so far with the
// linear target (budget * fraction_of_day_elapsed) and nudges the multiplier
// up or down by `step`, clamped. Spend is deducted at the clearing price.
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
};

struct PacerConfig {
  uint64_t auctions_per_day = 1'000'000;  // the "day" in auctions, not seconds
  uint64_t pacing_interval = 1000;        // auctions between controller steps
  uint32_t step_bp = 500;                 // multiplier nudge per step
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

 private:
  bool admit(Advertiser& a, Micros amount);
  void pace_step();
  uint32_t rand_bp();

  PacerConfig cfg_;
  std::vector<Advertiser> advertisers_;
  uint64_t auctions_ = 0;
  uint64_t rng_;
};

}  // namespace auction
