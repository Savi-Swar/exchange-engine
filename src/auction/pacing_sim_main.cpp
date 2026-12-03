// pacing_sim: does budget pacing land within 1% of the daily target over a
// 7-day run with non-stationary traffic?
//
//   pacing_sim [--days 7] [--per-day 1000000] [--advertisers 20] [--seed 1]
//              [--interval 1000] [--step-bp 500] [--json out.json]
//
// Model: every auction has a context value v drawn from an intraday curve
// (prices peak mid-day: 0.5x at the day's edges, 1.5x in the middle) times a
// lognormal noise. Each advertiser i bids beta_i * v * its own lognormal
// private-value noise, with probability p_i, so every advertiser wins
// sometimes and no budget is degenerate.
// Budgets are set to a fraction f_i of what the advertiser would spend
// unthrottled on day 0 (measured in a calibration pass), so every target is
// reachable and pacing is the only thing standing between the advertiser and
// overspend. Deterministic given --seed.
//
// Output: per advertiser per day spend/budget; the headline is the share of
// advertiser-days within 1% of budget and the worst deviation.
#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <string>
#include <vector>

#include "auction/auction.h"

using namespace auction;

namespace {

struct Rng {  // splitmix64 + helpers, independent of the auctioneer's stream
  uint64_t s;
  uint64_t next() {
    uint64_t z = (s += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
  }
  double uniform() { return static_cast<double>(next() >> 11) * (1.0 / 9007199254740992.0); }
  double normal() {
    double u1 = std::max(uniform(), 1e-12), u2 = uniform();
    return std::sqrt(-2.0 * std::log(u1)) * std::cos(6.283185307179586 * u2);
  }
};

struct Adv {
  double beta;         // bid = beta * value
  double p;            // participation probability
  double frac;         // budget as a fraction of unthrottled day-0 spend
  Micros budget = 0;
  double impressions = 0;  // budget / mean clearing price in calibration: granularity of the target
};

Micros value_at(uint64_t i, uint64_t per_day, Rng& rng) {
  double t = static_cast<double>(i) / static_cast<double>(per_day);  // 0..1 through the day
  double curve = 1.0 + 0.5 * std::sin(3.141592653589793 * t);        // 1.0 at edges, 1.5 mid-day
  double v = 1'000'000.0 * curve * std::exp(0.4 * rng.normal());    // ~1.0 unit CPM-ish, lognormal
  return static_cast<Micros>(v);
}

Micros bid_of(const Adv& a, Micros v, Rng& rng) {
  return static_cast<Micros>(a.beta * static_cast<double>(v) * std::exp(0.5 * rng.normal()));
}

}  // namespace

int main(int argc, char** argv) {
  int days = 7;
  uint64_t per_day = 1'000'000, interval = 1000;
  uint32_t step_bp = 500, n_adv = 20;
  uint64_t seed = 1;
  std::string json;
  int trace = -1;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i], v = argv[i + 1];
    if (k == "--days") days = std::atoi(v.c_str());
    else if (k == "--per-day") per_day = std::strtoull(v.c_str(), nullptr, 10);
    else if (k == "--advertisers") n_adv = static_cast<uint32_t>(std::atoi(v.c_str()));
    else if (k == "--seed") seed = std::strtoull(v.c_str(), nullptr, 10);
    else if (k == "--interval") interval = std::strtoull(v.c_str(), nullptr, 10);
    else if (k == "--step-bp") step_bp = static_cast<uint32_t>(std::atoi(v.c_str()));
    else if (k == "--json") json = v;
    else if (k == "--trace") trace = std::atoi(v.c_str());
    else {
      std::fprintf(stderr, "unknown arg %s\n", k.c_str());
      return 2;
    }
  }
  Rng rng{seed * 7919 + 17};
  std::vector<Adv> advs;
  for (uint32_t i = 0; i < n_adv; ++i) {
    Adv a;
    a.beta = 0.6 + 1.0 * rng.uniform();
    a.p = 0.2 + 0.8 * rng.uniform();
    a.frac = 0.2 + 0.6 * rng.uniform();  // budget is 20..80% of what it could spend
    advs.push_back(a);
  }
  const Micros reserve = 200'000;

  // Calibration: unthrottled spend on one day with infinite budgets.
  {
    PacerConfig c;
    c.auctions_per_day = per_day;
    c.pacing_interval = 0;  // no pacing
    c.seed = seed;
    Auctioneer calib(c);
    for (size_t k = 0; k < advs.size(); ++k) calib.add_advertiser(INT64_MAX / 4);
    Rng day_rng{seed};
    std::vector<Bid> bids;
    std::vector<uint64_t> wins(n_adv, 0);
    for (uint64_t i = 0; i < per_day; ++i) {
      Micros v = value_at(i, per_day, day_rng);
      bids.clear();
      for (uint32_t k = 0; k < n_adv; ++k)
        if (day_rng.uniform() < advs[k].p) bids.push_back({k, bid_of(advs[k], v, day_rng)});
      AuctionResult r = calib.run(bids, reserve);
      if (r.sold) ++wins[r.winner];
    }
    for (uint32_t k = 0; k < n_adv; ++k) {
      Micros unthrottled = calib.spent(k);
      advs[k].budget = std::max<Micros>(1, static_cast<Micros>(static_cast<double>(unthrottled) * advs[k].frac));
      advs[k].impressions = wins[k] ? static_cast<double>(wins[k]) * advs[k].frac : 0.0;
    }
  }

  PacerConfig c;
  c.auctions_per_day = per_day;
  c.pacing_interval = interval;
  c.step_bp = step_bp;
  c.seed = seed;
  Auctioneer ax(c);
  for (auto& a : advs) ax.add_advertiser(a.budget);

  std::vector<std::vector<double>> ratio(static_cast<size_t>(days), std::vector<double>(n_adv));
  std::vector<std::vector<double>> half(static_cast<size_t>(days), std::vector<double>(n_adv));
  uint64_t sold = 0;
  Micros revenue = 0;
  std::vector<Bid> bids;
  for (int d = 0; d < days; ++d) {
    ax.start_day();
    Rng day_rng{seed + static_cast<uint64_t>(d) * uint64_t{1000003}};
    for (uint64_t i = 0; i < per_day; ++i) {
      Micros v = value_at(i, per_day, day_rng);
      bids.clear();
      for (uint32_t k = 0; k < n_adv; ++k)
        if (day_rng.uniform() < advs[k].p) bids.push_back({k, bid_of(advs[k], v, day_rng)});
      AuctionResult r = ax.run(bids, reserve);
      if (r.sold) {
        ++sold;
        revenue += r.clearing_price;
      }
      if (trace >= 0 && d == 0 && i % (interval * 10) == 0)
        std::fprintf(stderr, "i=%llu spent/budget=%.3f bp=%u\n", static_cast<unsigned long long>(i),
                     static_cast<double>(ax.spent(static_cast<AdvertiserId>(trace))) / static_cast<double>(advs[static_cast<size_t>(trace)].budget),
                     ax.advertiser(static_cast<AdvertiserId>(trace)).pacing_bp);
      if (i == per_day / 2)
        for (uint32_t k = 0; k < n_adv; ++k)
          half[static_cast<size_t>(d)][k] = static_cast<double>(ax.spent(k)) / static_cast<double>(advs[k].budget);
    }
    for (uint32_t k = 0; k < n_adv; ++k)
      ratio[static_cast<size_t>(d)][k] = static_cast<double>(ax.spent(k)) / static_cast<double>(advs[k].budget);
  }

  // Headline stats.
  size_t within1 = 0, within2 = 0, within5 = 0, total = 0, over = 0, worst_k = 0;
  double worst = 0, sum_abs = 0, min_impr = 1e300;
  for (auto& day : ratio)
    for (size_t k = 0; k < day.size(); ++k) {
      double r = day[k];
      double dev = std::fabs(r - 1.0);
      ++total;
      if (dev <= 0.01) ++within1;
      if (dev <= 0.02) ++within2;
      if (dev <= 0.05) ++within5;
      if (r > 1.0) ++over;
      if (dev > worst) {
        worst = dev;
        worst_k = k;
      }
      sum_abs += dev;
    }
  for (auto& a : advs) min_impr = std::min(min_impr, a.impressions);
  std::printf("pacing_sim: %d days x %llu auctions, %u advertisers, interval %llu, step %u bp\n", days,
              static_cast<unsigned long long>(per_day), n_adv, static_cast<unsigned long long>(interval),
              step_bp);
  std::printf("advertiser-days within 1%%: %zu/%zu (%.1f%%), within 2%%: %.1f%%, within 5%%: %.1f%%\n",
              within1, total, 100.0 * static_cast<double>(within1) / static_cast<double>(total),
              100.0 * static_cast<double>(within2) / static_cast<double>(total),
              100.0 * static_cast<double>(within5) / static_cast<double>(total));
  std::printf("worst deviation %.2f%% (advertiser %zu, budget worth %.0f impressions; smallest budget %.0f), "
              "mean |dev| %.2f%%, overspent advertiser-days %zu, sold %llu, revenue %lld\n",
              100 * worst, worst_k, advs[worst_k].impressions, min_impr, 100 * sum_abs / static_cast<double>(total),
              over, static_cast<unsigned long long>(sold), static_cast<long long>(revenue));
  if (!json.empty()) {
    double load[3] = {0, 0, 0};
    getloadavg(load, 3);
    std::time_t now = std::time(nullptr);
    char ts[32];
    std::strftime(ts, sizeof ts, "%Y-%m-%dT%H:%M:%SZ", std::gmtime(&now));
    std::ofstream f(json);
    f << "{\"timestamp\": \"" << ts << "\", \"load_avg\": [" << load[0] << ", " << load[1] << ", " << load[2]
      << "], \"days\": " << days << ", \"per_day\": " << per_day << ", \"advertisers\": " << n_adv
      << ", \"interval\": " << interval << ", \"step_bp\": " << step_bp << ", \"seed\": " << seed
      << ", \"within_1pct\": " << within1 << ", \"within_2pct\": " << within2 << ", \"within_5pct\": " << within5
      << ", \"total\": " << total << ", \"worst_dev\": " << worst << ", \"mean_abs_dev\": " << sum_abs / static_cast<double>(total)
      << ", \"worst_advertiser\": " << worst_k << ", \"overspent\": " << over << ", \"sold\": " << sold
      << ", \"revenue\": " << revenue << ", \"budget_impressions\": [";
    for (size_t k = 0; k < advs.size(); ++k) f << (k ? "," : "") << advs[k].impressions;
    f << "], \"days_detail\": [";
    for (size_t d = 0; d < ratio.size(); ++d) {
      f << (d ? "," : "") << "{\"ratio\": [";
      for (size_t k = 0; k < ratio[d].size(); ++k) f << (k ? "," : "") << ratio[d][k];
      f << "], \"half_day\": [";
      for (size_t k = 0; k < half[d].size(); ++k) f << (k ? "," : "") << half[d][k];
      f << "]}";
    }
    f << "]}\n";
  }
  return 0;
}
