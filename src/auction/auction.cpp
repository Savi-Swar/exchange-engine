#include "auction/auction.h"

#include <algorithm>

namespace auction {

Auctioneer::Auctioneer(PacerConfig cfg) : cfg_(cfg), rng_(cfg.seed ? cfg.seed : 1) {}

AdvertiserId Auctioneer::add_advertiser(Micros daily_budget) {
  advertisers_.push_back(Advertiser{daily_budget, 0, 10000});
  return static_cast<AdvertiserId>(advertisers_.size() - 1);
}

// splitmix64: small, fast, and the sequence is fixed by the seed.
uint32_t Auctioneer::rand_bp() {
  uint64_t z = (rng_ += 0x9e3779b97f4a7c15ULL);
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
  z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
  z ^= z >> 31;
  return static_cast<uint32_t>(z % 10000);
}

bool Auctioneer::admit(Advertiser& a, Micros amount) {
  if (amount <= 0) return false;
  if (a.spent + amount > a.daily_budget) return false;  // cannot afford its own bid
  if (a.pacing_bp >= 10000) return true;
  return rand_bp() < a.pacing_bp;
}

void Auctioneer::pace_step() {
  // Linear spend target: budget * (auctions so far / auctions per day).
  for (Advertiser& a : advertisers_) {
    if (a.daily_budget <= 0) continue;
    // target = budget * auctions_ / per_day, split as (budget / per_day) *
    // auctions_ + (budget % per_day) * auctions_ / per_day so neither product
    // overflows int64 while auctions_ <= per_day <= ~3e9.
    const Micros per_day = static_cast<Micros>(cfg_.auctions_per_day);
    const Micros n = static_cast<Micros>(auctions_);
    Micros target = (a.daily_budget / per_day) * n + ((a.daily_budget % per_day) * n) / per_day;
    if (a.spent > target) {
      a.pacing_bp = a.pacing_bp > cfg_.step_bp ? a.pacing_bp - cfg_.step_bp : 0;
    } else if (a.spent < target) {
      a.pacing_bp = std::min<uint32_t>(10000, a.pacing_bp + cfg_.step_bp);
    }
  }
}

AuctionResult Auctioneer::run(const std::vector<Bid>& bids, Micros reserve) {
  AuctionResult r;
  Micros best = 0, second = 0;
  AdvertiserId best_id = 0;
  bool have_best = false;
  for (const Bid& b : bids) {
    if (b.advertiser >= advertisers_.size()) continue;
    Advertiser& a = advertisers_[b.advertiser];
    if (!admit(a, b.amount)) continue;
    ++r.admitted;
    // Strict > keeps the first of equal bids as winner (deterministic tie-break
    // by position in the request).
    if (!have_best || b.amount > best) {
      second = have_best ? best : second;
      best = b.amount;
      best_id = b.advertiser;
      have_best = true;
    } else if (b.amount > second) {
      second = b.amount;
    }
  }
  if (have_best && best >= reserve) {
    r.sold = true;
    r.winner = best_id;
    r.winning_bid = best;
    r.clearing_price = std::max(second, reserve);
    advertisers_[best_id].spent += r.clearing_price;
  }
  ++auctions_;
  if (cfg_.pacing_interval && auctions_ % cfg_.pacing_interval == 0) pace_step();
  return r;
}

}  // namespace auction
