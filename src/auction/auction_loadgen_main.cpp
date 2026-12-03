// auction_loadgen: drives the auction exchange and checks its log.
//
//   auction_loadgen --target h:p [--rate R] [--count N] [--threads T] [--tmax-ms M]
//                   [--floor-micros F] [--json out.json]
//   auction_loadgen --verify-log DIR/auctions.bin [--seed S] [--auctions-per-day N] [--pacing-interval N]
//   auction_loadgen --inproc K --count N [--seed S]
//
// Load mode: T threads send N auctions in all at a paced rate R (open loop:
// each request has an intended send time; RTT is request to response and
// response time is measured from the intended send time, so it includes
// queueing when the exchange cannot keep up). Reports auctions/s, sold share,
// bidder timeouts, RTT percentiles, then the exchange's Stats.
//
// Verify mode: replays the exchange's log through a fresh Auctioneer with the
// same configuration and compares every outcome. Identical means the service's
// auction is a pure function of the bids it recorded.
//
// In-process mode: K synthetic bidders feed the Auctioneer directly, no gRPC:
// the core's own auctions/s, the number the service rate is compared against.
#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "auction.grpc.pb.h"
#include "auction/auction.h"
#include "exchange/histogram.h"

namespace av1 = auction::v1;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string target, json, verify_log;
  double rate = 1000;
  uint64_t count = 10000;
  int threads = 4;
  uint32_t tmax_ms = 0;
  int64_t floor = 200'000;
  int inproc = 0;
  uint64_t seed = 1;
  uint64_t auctions_per_day = 1'000'000, pacing_interval = 1000;
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: auction_loadgen --target h:p [--rate R] [--count N] [--threads T] [--tmax-ms M] "
               "[--floor-micros F] [--json out]\n       auction_loadgen --verify-log auctions.bin [--seed S] "
               "[--auctions-per-day N] [--pacing-interval N]\n       auction_loadgen --inproc K --count N\n");
  std::exit(2);
}

Args parse(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    auto next = [&] {
      if (i + 1 >= argc) usage();
      return std::string(argv[++i]);
    };
    if (s == "--target") a.target = next();
    else if (s == "--json") a.json = next();
    else if (s == "--verify-log") a.verify_log = next();
    else if (s == "--rate") a.rate = std::atof(next().c_str());
    else if (s == "--count") a.count = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--threads") a.threads = std::atoi(next().c_str());
    else if (s == "--tmax-ms") a.tmax_ms = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--floor-micros") a.floor = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--inproc") a.inproc = std::atoi(next().c_str());
    else if (s == "--seed") a.seed = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--auctions-per-day") a.auctions_per_day = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--pacing-interval") a.pacing_interval = std::strtoull(next().c_str(), nullptr, 10);
    else usage();
  }
  if (a.target.empty() && a.verify_log.empty() && a.inproc == 0) usage();
  return a;
}

struct Rng {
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

double load_avg_1m() {
  double l[3] = {0, 0, 0};
  getloadavg(l, 3);
  return l[0];
}

// ---------------------------------------------------------------- verify
int verify(const Args& a) {
  std::ifstream f(a.verify_log, std::ios::binary);
  if (!f) {
    std::fprintf(stderr, "cannot open %s\n", a.verify_log.c_str());
    return 1;
  }
  auction::Auctioneer ax(auction::PacerConfig{a.auctions_per_day, a.pacing_interval, 500, 0, a.seed});
  auto get = [&](auto& v) {
    f.read(reinterpret_cast<char*>(&v), sizeof v);
    return static_cast<bool>(f);
  };
  uint64_t auctions = 0, mismatches = 0, registered = 0;
  std::vector<auction::Bid> bids;
  for (;;) {
    char type;
    if (!get(type)) break;
    if (type == 'R') {
      uint32_t id;
      int64_t budget;
      if (!get(id) || !get(budget)) break;
      auction::AdvertiserId got = ax.add_advertiser(budget);
      if (got != id) {
        std::fprintf(stderr, "register order mismatch: log %u, replay %u\n", id, got);
        return 1;
      }
      ++registered;
    } else if (type == 'A') {
      uint64_t seq;
      int64_t reserve;
      uint32_t n;
      if (!get(seq) || !get(reserve) || !get(n)) break;
      bids.clear();
      for (uint32_t i = 0; i < n; ++i) {
        uint32_t adv;
        int64_t price;
        if (!get(adv) || !get(price)) return 1;
        bids.push_back({adv, price});
      }
      uint8_t sold;
      uint32_t winner;
      int64_t clearing;
      if (!get(sold) || !get(winner) || !get(clearing)) break;
      auction::AuctionResult r = ax.run(bids, reserve);
      ++auctions;
      if ((r.sold ? 1 : 0) != sold || (sold && (r.winner != winner || r.clearing_price != clearing))) {
        if (mismatches < 5)
          std::fprintf(stderr, "seq %llu: log sold=%u winner=%u price=%lld, replay sold=%d winner=%u price=%lld\n",
                       static_cast<unsigned long long>(seq), sold, winner, static_cast<long long>(clearing), r.sold,
                       r.winner, static_cast<long long>(r.clearing_price));
        ++mismatches;
      }
      if (ax.auctions_run() >= a.auctions_per_day) ax.start_day();
    } else {
      std::fprintf(stderr, "bad record type %d\n", type);
      return 1;
    }
  }
  std::printf("verify: %llu bidders, %llu auctions replayed, %llu mismatches: %s\n",
              static_cast<unsigned long long>(registered), static_cast<unsigned long long>(auctions),
              static_cast<unsigned long long>(mismatches), mismatches ? "DIFFERENT" : "identical");
  return mismatches ? 1 : 0;
}

// ---------------------------------------------------------------- in-process
int inproc(const Args& a) {
  const auto k = static_cast<uint32_t>(a.inproc);
  auction::Auctioneer ax(auction::PacerConfig{a.auctions_per_day, a.pacing_interval, 500, 0, a.seed});
  std::vector<double> mean(k), p(k);
  for (uint32_t i = 0; i < k; ++i) {
    ax.add_advertiser(1'000'000'000'000);
    mean[i] = 1'000'000.0 * (0.6 + 0.04 * static_cast<double>(i % 25));
    p[i] = 0.5 + 0.02 * static_cast<double>(i % 25);
  }
  Rng rng{a.seed};
  std::vector<auction::Bid> bids;
  uint64_t sold = 0;
  const double load = load_avg_1m();
  const auto t0 = Clock::now();
  for (uint64_t n = 0; n < a.count; ++n) {
    bids.clear();
    for (uint32_t i = 0; i < k; ++i) {
      if (rng.uniform() >= p[i]) continue;
      bids.push_back({i, static_cast<auction::Micros>(mean[i] * std::exp(0.5 * rng.normal()))});
    }
    if (ax.run(bids, a.floor).sold) ++sold;
    if (ax.auctions_run() >= a.auctions_per_day) ax.start_day();
  }
  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  std::printf("inproc: %llu auctions with %u bidders in %.3f s = %.0f auctions/s (%.1f ns each incl. bid draws), "
              "%llu sold, load %.1f\n",
              static_cast<unsigned long long>(a.count), k, secs, static_cast<double>(a.count) / secs,
              1e9 * secs / static_cast<double>(a.count), static_cast<unsigned long long>(sold), load);
  if (!a.json.empty()) {
    std::ofstream j(a.json);
    j << "{\"mode\": \"inproc\", \"bidders\": " << k << ", \"auctions\": " << a.count << ", \"seconds\": " << secs
      << ", \"auctions_per_s\": " << static_cast<double>(a.count) / secs << ", \"sold\": " << sold
      << ", \"load_avg_1m\": " << load << "}\n";
  }
  return 0;
}

// ---------------------------------------------------------------- load
struct ThreadStats {
  exchange::LatencyHistogram rtt, response;
  uint64_t sent = 0, ok = 0, sold = 0, errors = 0, timeouts = 0, asked = 0, received = 0;
};

void worker(const Args& a, int t, ThreadStats& st, std::shared_ptr<grpc::Channel> chan) {
  auto stub = av1::Auction::NewStub(chan);
  const uint64_t n = a.count / static_cast<uint64_t>(a.threads) + (static_cast<uint64_t>(t) < a.count % static_cast<uint64_t>(a.threads) ? 1 : 0);
  const double per_thread_rate = a.rate / a.threads;
  const auto start = Clock::now();
  Rng rng{a.seed * 7919 + static_cast<uint64_t>(t)};
  for (uint64_t i = 0; i < n; ++i) {
    const auto intended = start + std::chrono::nanoseconds(static_cast<int64_t>(1e9 * static_cast<double>(i) / per_thread_rate));
    std::this_thread::sleep_until(intended);
    av1::AuctionRequest req;
    req.set_id(std::to_string(t) + "-" + std::to_string(i));
    req.mutable_imp()->set_tagid("slot-" + std::to_string(rng.next() % 8));
    req.mutable_imp()->set_bidfloor_micros(a.floor);
    req.mutable_imp()->set_w(300);
    req.mutable_imp()->set_h(250);
    req.set_site_domain("example.test");
    req.set_user_id(std::to_string(rng.next() % 100000));
    req.set_tmax_ms(a.tmax_ms);
    av1::AuctionResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    const auto t_send = Clock::now();
    grpc::Status s = stub->RunAuction(&ctx, req, &resp);
    const auto t_recv = Clock::now();
    ++st.sent;
    if (!s.ok()) {
      ++st.errors;
      continue;
    }
    ++st.ok;
    st.rtt.record(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(t_recv - t_send).count()));
    st.response.record(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(t_recv - intended).count()));
    if (resp.sold()) ++st.sold;
    st.timeouts += resp.bids_timed_out();
    st.asked += resp.bidders_asked();
    st.received += resp.bids_received();
  }
}

int load(const Args& a) {
  auto chan = grpc::CreateChannel(a.target, grpc::InsecureChannelCredentials());
  if (!chan->WaitForConnected(std::chrono::system_clock::now() + std::chrono::seconds(10))) {
    std::fprintf(stderr, "cannot connect to %s\n", a.target.c_str());
    return 1;
  }
  const double load_before = load_avg_1m();
  std::vector<ThreadStats> stats(static_cast<size_t>(a.threads));
  std::vector<std::thread> threads;
  const auto t0 = Clock::now();
  for (int t = 0; t < a.threads; ++t) threads.emplace_back(worker, std::cref(a), t, std::ref(stats[static_cast<size_t>(t)]), chan);
  for (auto& th : threads) th.join();
  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  ThreadStats total;
  for (auto& s : stats) {
    total.rtt.merge(s.rtt);
    total.response.merge(s.response);
    total.sent += s.sent;
    total.ok += s.ok;
    total.sold += s.sold;
    total.errors += s.errors;
    total.timeouts += s.timeouts;
    total.asked += s.asked;
    total.received += s.received;
  }
  const double rate = static_cast<double>(total.ok) / secs;
  std::printf("auction_loadgen: %llu sent, %llu ok, %llu errors in %.2f s = %.0f auctions/s (offered %.0f); "
              "sold %.1f%%; bidders asked %llu, bids %llu, timeouts %llu (%.2f%%); load %.1f\n",
              static_cast<unsigned long long>(total.sent), static_cast<unsigned long long>(total.ok),
              static_cast<unsigned long long>(total.errors), secs, rate, a.rate,
              total.ok ? 100.0 * static_cast<double>(total.sold) / static_cast<double>(total.ok) : 0.0,
              static_cast<unsigned long long>(total.asked), static_cast<unsigned long long>(total.received),
              static_cast<unsigned long long>(total.timeouts),
              total.asked ? 100.0 * static_cast<double>(total.timeouts) / static_cast<double>(total.asked) : 0.0,
              load_before);
  std::printf("  rtt      p50 %llu p99 %llu p99.9 %llu max %llu us\n  response p50 %llu p99 %llu p99.9 %llu max %llu us\n",
              static_cast<unsigned long long>(total.rtt.percentile(50) / 1000),
              static_cast<unsigned long long>(total.rtt.percentile(99) / 1000),
              static_cast<unsigned long long>(total.rtt.percentile(99.9) / 1000),
              static_cast<unsigned long long>(total.rtt.max() / 1000),
              static_cast<unsigned long long>(total.response.percentile(50) / 1000),
              static_cast<unsigned long long>(total.response.percentile(99) / 1000),
              static_cast<unsigned long long>(total.response.percentile(99.9) / 1000),
              static_cast<unsigned long long>(total.response.max() / 1000));
  // Exchange-side view.
  auto stub = av1::Auction::NewStub(chan);
  av1::StatsResponse st;
  grpc::ClientContext ctx;
  if (stub->Stats(&ctx, av1::StatsRequest{}, &st).ok()) {
    std::printf("  exchange: %llu auctions, %llu sold, revenue %lld micros, day %llu\n",
                static_cast<unsigned long long>(st.auctions()), static_cast<unsigned long long>(st.sold()),
                static_cast<long long>(st.revenue_micros()), static_cast<unsigned long long>(st.day()));
    for (const auto& b : st.bidders())
      std::printf("  bidder %u %-22s req %llu bids %llu timeouts %llu errors %llu skipped %llu wins %llu spent %lld/%lld "
                  "pacing %u bp%s\n",
                  b.advertiser(), b.address().c_str(), static_cast<unsigned long long>(b.requests()),
                  static_cast<unsigned long long>(b.bids()), static_cast<unsigned long long>(b.timeouts()),
                  static_cast<unsigned long long>(b.errors()), static_cast<unsigned long long>(b.skipped_open()),
                  static_cast<unsigned long long>(b.wins()), static_cast<long long>(b.spent_micros()),
                  static_cast<long long>(b.daily_budget_micros()), b.pacing_bp(), b.circuit_open() ? " OPEN" : "");
  }
  if (!a.json.empty()) {
    std::ofstream j(a.json);
    j << "{\"mode\": \"load\", \"target\": \"" << a.target << "\", \"offered_rate\": " << a.rate
      << ", \"threads\": " << a.threads << ", \"sent\": " << total.sent << ", \"ok\": " << total.ok
      << ", \"errors\": " << total.errors << ", \"seconds\": " << secs << ", \"auctions_per_s\": " << rate
      << ", \"sold\": " << total.sold << ", \"bidders_asked\": " << total.asked << ", \"bids\": " << total.received
      << ", \"timeouts\": " << total.timeouts << ", \"rtt_us\": {\"p50\": " << total.rtt.percentile(50) / 1000
      << ", \"p99\": " << total.rtt.percentile(99) / 1000 << ", \"p999\": " << total.rtt.percentile(99.9) / 1000
      << ", \"max\": " << total.rtt.max() / 1000 << "}, \"response_us\": {\"p50\": " << total.response.percentile(50) / 1000
      << ", \"p99\": " << total.response.percentile(99) / 1000 << ", \"p999\": " << total.response.percentile(99.9) / 1000
      << ", \"max\": " << total.response.max() / 1000 << "}, \"load_avg_1m\": " << load_before
      << ", \"exchange_auctions\": " << st.auctions() << ", \"exchange_sold\": " << st.sold() << "}\n";
  }
  return total.errors ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  if (!a.verify_log.empty()) return verify(a);
  if (a.inproc > 0) return inproc(a);
  return load(a);
}
