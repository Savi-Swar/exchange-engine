#include "auction/auction.h"

#include <algorithm>

namespace auction {

Auctioneer::Auctioneer(PacerConfig cfg) : cfg_(cfg), rng_(cfg.seed ? cfg.seed : 1) {}

AdvertiserId Auctioneer::add_advertiser(Micros daily_budget) {
  advertisers_.push_back(Advertiser{daily_budget, 0, 10000, 0, 0, 0});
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

Auctioneer::Admit Auctioneer::admit(Advertiser& a, Micros amount) {
  if (amount <= 0) return Admit::Unaffordable;  // nothing left to spend (bids are capped at the remainder)
  if (a.pacing_bp >= 10000) return Admit::Yes;
  if (a.pacing_bp == 0) return Admit::Paced;
  return rand_bp() < a.pacing_bp ? Admit::Yes : Admit::Paced;
}

void Auctioneer::pace_step() {
  const Micros interval = static_cast<Micros>(cfg_.pacing_interval);
  const Micros per_day = static_cast<Micros>(cfg_.auctions_per_day);
  const Micros n = static_cast<Micros>(auctions_);
  for (Advertiser& a : advertisers_) {
    if (a.daily_budget <= 0) continue;
    // 1. Observe: what this advertiser spent plus what it would have spent had
    //    pacing admitted every bid. Unbiased at any multiplier.
    const Micros est = (a.spent - a.spent_at_step) + a.held_back;
    a.spent_at_step = a.spent;
    a.held_back = 0;
    a.demand = a.demand > 0 ? (a.demand + est) / 2 : est;
    // 2. Decide: spend what is left evenly over the auctions that are left.
    const Micros remaining_budget = a.daily_budget - a.spent;
    const Micros remaining_auctions = per_day - n;
    if (remaining_budget <= 0) {
      a.pacing_bp = cfg_.min_bp;
      continue;
    }
    if (remaining_auctions <= 0) continue;  // day over; start_day() resets
    const Micros desired = remaining_budget * interval / remaining_auctions;  // per interval
    if (a.demand <= 0) {  // nothing observed yet: probe upward
      a.pacing_bp = std::min<uint32_t>(10000, a.pacing_bp + cfg_.step_bp);
      continue;
    }
    const Micros bp = desired * 10000 / a.demand;
    a.pacing_bp = static_cast<uint32_t>(std::clamp<Micros>(bp, cfg_.min_bp, 10000));
  }
}

void Auctioneer::start_day() {
  for (Advertiser& a : advertisers_) {
    a.spent = 0;
    a.spent_at_step = 0;
    a.held_back = 0;
  }
  auctions_ = 0;
}

AuctionResult Auctioneer::run(const std::vector<Bid>& bids, Micros reserve) {
  AuctionResult r;
  Micros best = 0, second = 0;
  AdvertiserId best_id = 0;
  uint32_t best_idx = 0;
  bool have_best = false;
  paced_.clear();
  for (uint32_t i = 0; i < bids.size(); ++i) {
    const Bid& b = bids[i];
    if (b.advertiser >= advertisers_.size()) continue;
    Advertiser& a = advertisers_[b.advertiser];
    // A bid is capped at the advertiser's remaining budget: it can still win
    // at a second price it can afford, and spend can never exceed the budget.
    const Micros amount = std::min(b.amount, a.daily_budget - a.spent);
    const Admit verdict = admit(a, amount);
    if (verdict == Admit::Paced) paced_.push_back(i);
    if (verdict != Admit::Yes) continue;
    ++r.admitted;
    // Strict > keeps the first of equal bids as winner (deterministic tie-break
    // by position in the request).
    if (!have_best || amount > best) {
      second = have_best ? best : second;
      best = amount;
      best_id = b.advertiser;
      best_idx = i;
      have_best = true;
    } else if (amount > second) {
      second = amount;
    }
  }
  if (have_best && best >= reserve) {
    r.sold = true;
    r.winner = best_id;
    r.winning_bid = best;
    r.clearing_price = std::max(second, reserve);
    advertisers_[best_id].spent += r.clearing_price;
  }
  // Counterfactual for held-back bids: admitted alone on top of the admitted
  // set, it wins iff it beats the admitted best under the same rule as above
  // (higher amount, or equal amount and earlier position) and clears the
  // reserve, paying max(admitted best, reserve). Second-order effects (two
  // held-back bids competing) are ignored; the controller needs an unbiased
  // rate, not an exact replay.
  for (uint32_t i : paced_) {
    const Bid& b = bids[i];
    Advertiser& a = advertisers_[b.advertiser];
    const Micros amount = std::min(b.amount, a.daily_budget - a.spent);
    const bool beats = !have_best || amount > best || (amount == best && i < best_idx);
    if (amount >= reserve && beats) a.held_back += std::max(best, reserve);
  }
  ++auctions_;
  if (cfg_.pacing_interval && auctions_ % cfg_.pacing_interval == 0) pace_step();
  return r;
}

}  // namespace auction
