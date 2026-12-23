// auction_loadgen: drives the auction exchange and checks its log.
//
//   auction_loadgen --target h:p [--rate R] [--count N] [--threads T] [--tmax-ms M]
//                   [--floor-micros F] [--schedule burst|even] [--json out.json]
//   auction_loadgen --verify-log DIR/auctions.bin [--seed S] [--auctions-per-day N]
//                   [--pacing-interval N]
//   auction_loadgen --inproc K --count N [--seed S] [--log FILE]
//   auction_loadgen --mode binary --targets h:p[,h:p...] --rate R --count N [--tick-us 50]
//                   [--floor-micros F] [--responses-dir DIR] [--json out.json]
//                   [--stall-timeout-ms 10000]
//   auction_loadgen --verify-log DIR/auctions.bin --responses FILE [--seed S] ...
//
// Load mode: T threads send N auctions in all at a paced rate R (open loop:
// each request has an intended send time; RTT is request to response and
// response time is measured from the intended send time, so it includes
// queueing when the exchange cannot keep up). Reports auctions/s, sold share,
// bidder timeouts, RTT percentiles, then the exchange's Stats.
// --schedule picks the intended send times. `burst` (the default, and the schedule
// of every result before 2026-12-23): thread t's i-th call is due at start + i x T / R
// for every t, so the T threads send together, a burst of T calls every T / R s.
// `even`: thread t's i-th call is due at start + (i x T + t) / R, so calls are due
// one every 1 / R s overall. The JSON records which.
//
// Verify mode: replays the exchange's log through a fresh Auctioneer with the
// same configuration and compares every outcome. Identical means the service's
// auction is a pure function of the bids it recorded.
//
// In-process mode: K synthetic bidders feed the Auctioneer directly, no gRPC:
// the core's own auctions/s, the number the service rate is compared against.
// --log FILE also writes the exchange's log (auction/auction_log.h) for every
// auction, with K registrations first: what the log costs the core.
//
// Binary mode (EBA1, auction/auction_entry.h; DESIGN.md 11.3): one connection per
// target, auction i to target i mod S, open loop. One sender thread wakes every
// --tick-us, writes every request due by then (request i is due at start + i / R)
// to its connection, one send per connection per tick; one poll() reader takes the
// answers. Response time runs from the intended send time, RTT from the send call.
// The reader checks each connection's answers come back in request order with
// seqs 1, 2, 3, ... (each auction answered once, none skipped) and, with
// --responses-dir, writes each target's answers to responses-<i>.bin (u64 seq,
// u8 sold, u32 winner, i64 clearing price per answer) for --verify-log --responses.
// Exit 1 if any request is unanswered, out of order or malformed. A stall fails the
// run loudly instead of hanging it: a send that moves no bytes for
// --stall-timeout-ms (a server that stopped reading) ends the sending with a line
// on stderr naming the target, and the reader gives up once sending has ended and
// no answer has come for that long.
#include <grpcpp/grpcpp.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "auction.grpc.pb.h"
#include "auction/auction.h"
#include "auction/auction_entry.h"
#include "auction/auction_log.h"
#include "exchange/histogram.h"

namespace av1 = auction::v1;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string target, json, verify_log, mode, log, responses, responses_dir;
  std::vector<std::string> targets;
  uint32_t tick_us = 50;
  uint32_t stall_timeout_ms = 10'000;
  double rate = 1000;
  uint64_t count = 10000;
  int threads = 4;
  bool even = false;  // --schedule even: calls due one every 1 / R overall
  uint32_t tmax_ms = 0;
  int64_t floor = 200'000;
  int inproc = 0;
  uint64_t print_schedule = 0;  // --print-schedule K: each thread's first K due times, then exit
  uint64_t seed = 1;
  uint64_t auctions_per_day = 1'000'000, pacing_interval = 1000;
};

[[noreturn]] void usage() {
  std::fprintf(
      stderr,
      "usage: auction_loadgen --target h:p [--rate R] [--count N] [--threads T] [--tmax-ms M] "
      "[--floor-micros F] [--schedule burst|even] [--json out]\n       auction_loadgen "
      "--rate R --threads T [--schedule burst|even] --print-schedule K\n       auction_loadgen "
      "--verify-log auctions.bin [--seed "
      "S] "
      "[--auctions-per-day N] [--pacing-interval N] [--responses FILE]\n       auction_loadgen "
      "--inproc K --count N [--log FILE]\n"
      "       auction_loadgen --mode binary --targets h:p[,h:p] --rate R --count N [--tick-us U] "
      "[--responses-dir DIR] [--json out] [--stall-timeout-ms T]\n");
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
    else if (s == "--mode")
      a.mode = next();
    else if (s == "--log")
      a.log = next();
    else if (s == "--responses")
      a.responses = next();
    else if (s == "--responses-dir")
      a.responses_dir = next();
    else if (s == "--tick-us")
      a.tick_us = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--stall-timeout-ms")
      a.stall_timeout_ms = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--print-schedule")
      a.print_schedule = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--schedule") {
      const std::string v = next();
      if (v != "burst" && v != "even") usage();
      a.even = v == "even";
    } else if (s == "--targets") {
      std::string v = next();
      for (size_t at = 0; at <= v.size();) {
        size_t c = v.find(',', at);
        if (c == std::string::npos) c = v.size();
        if (c > at) a.targets.push_back(v.substr(at, c - at));
        at = c + 1;
      }
    } else
      usage();
  }
  if (!a.mode.empty() && a.mode != "binary" && a.mode != "grpc") usage();
  if (a.mode == "binary" &&
      (a.targets.empty() || a.rate <= 0 || a.tick_us == 0 || a.stall_timeout_ms == 0))
    usage();
  if (a.target.empty() && a.verify_log.empty() && a.inproc == 0 && a.mode != "binary" &&
      a.print_schedule == 0)
    usage();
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
  // --responses: the answers a binary client got from this exchange, in seq order.
  std::ifstream rf;
  uint64_t answers_checked = 0, answer_mismatches = 0;
  if (!a.responses.empty()) {
    rf.open(a.responses, std::ios::binary);
    if (!rf) {
      std::fprintf(stderr, "cannot open %s\n", a.responses.c_str());
      return 1;
    }
  }
  auto rget = [&](auto& v) {
    rf.read(reinterpret_cast<char*>(&v), sizeof v);
    return static_cast<bool>(rf);
  };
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
      if (rf.is_open()) {
        uint64_t rseq = 0;
        uint8_t rsold = 0;
        uint32_t rwinner = 0;
        int64_t rclearing = 0;
        if (!rget(rseq) || !rget(rsold) || !rget(rwinner) || !rget(rclearing)) {
          std::fprintf(stderr, "responses end before log seq %llu\n",
                       static_cast<unsigned long long>(seq));
          return 1;
        }
        ++answers_checked;
        if (rseq != seq || rsold != sold || rwinner != winner || rclearing != clearing) {
          if (answer_mismatches < 5)
            std::fprintf(stderr,
                         "answer %llu: seq %llu sold=%u winner=%u price=%lld, log seq %llu sold=%u "
                         "winner=%u price=%lld\n",
                         static_cast<unsigned long long>(answers_checked),
                         static_cast<unsigned long long>(rseq), rsold, rwinner,
                         static_cast<long long>(rclearing), static_cast<unsigned long long>(seq),
                         sold, winner, static_cast<long long>(clearing));
          ++answer_mismatches;
        }
      }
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
  if (rf.is_open()) {
    char extra;
    const bool leftover = static_cast<bool>(rf.read(&extra, 1));
    std::printf("verify: %llu answers checked against the log, %llu differ%s: %s\n",
                static_cast<unsigned long long>(answers_checked),
                static_cast<unsigned long long>(answer_mismatches),
                leftover ? ", responses longer than the log" : "",
                answer_mismatches || leftover ? "DIFFERENT" : "identical");
    if (answer_mismatches || leftover) return 1;
  }
  return mismatches ? 1 : 0;
}

// ---------------------------------------------------------------- in-process
int inproc(const Args& a) {
  const auto k = static_cast<uint32_t>(a.inproc);
  auction::Auctioneer ax(auction::PacerConfig{a.auctions_per_day, a.pacing_interval, 500, 0, a.seed});
  std::vector<double> mean(k), p(k);
  auction::AuctionLog log(a.log);
  if (!a.log.empty() && !log.enabled()) return 1;
  for (uint32_t i = 0; i < k; ++i) {
    log.reg(ax.add_advertiser(1'000'000'000'000), 1'000'000'000'000);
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
    const auction::AuctionResult r = ax.run(bids, a.floor);
    if (r.sold) ++sold;
    log.auction(n + 1, a.floor, bids, r);
    if (ax.auctions_run() >= a.auctions_per_day) ax.start_day();
  }
  log.flush();
  const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
  std::printf("inproc: %llu auctions with %u bidders in %.3f s = %.0f auctions/s (%.1f ns each incl. bid draws), "
              "%llu sold, load %.1f\n",
              static_cast<unsigned long long>(a.count), k, secs, static_cast<double>(a.count) / secs,
              1e9 * secs / static_cast<double>(a.count), static_cast<unsigned long long>(sold), load);
  if (!a.json.empty()) {
    std::ofstream j(a.json);
    j << "{\"mode\": \"inproc\", \"bidders\": " << k << ", \"auctions\": " << a.count
      << ", \"seconds\": " << secs
      << ", \"auctions_per_s\": " << static_cast<double>(a.count) / secs << ", \"sold\": " << sold
      << ", \"load_avg_1m\": " << load << ", \"log\": " << (a.log.empty() ? "false" : "true")
      << "}\n";
  }
  return 0;
}

// ---------------------------------------------------------------- load
struct ThreadStats {
  exchange::LatencyHistogram rtt, response;
  uint64_t sent = 0, ok = 0, sold = 0, errors = 0, timeouts = 0, asked = 0, received = 0;
};

// Nanoseconds from the thread's start to call i of thread t. burst: call i of every thread
// at i / (R / T), the expression the load generator always used (kept bit for bit, so
// earlier results stay reproducible); even: call i of thread t is global call i x T + t,
// due at (i x T + t) / R.
int64_t due_ns(const Args& a, int t, uint64_t i) {
  if (a.even) {
    const uint64_t k = i * static_cast<uint64_t>(a.threads) + static_cast<uint64_t>(t);
    return static_cast<int64_t>(1e9 * static_cast<double>(k) / a.rate);
  }
  const double per_thread_rate = a.rate / a.threads;
  return static_cast<int64_t>(1e9 * static_cast<double>(i) / per_thread_rate);
}

// --print-schedule K: "t i ns" for each thread's first K calls, no target needed.
int print_schedule(const Args& a) {
  for (int t = 0; t < a.threads; ++t)
    for (uint64_t i = 0; i < a.print_schedule; ++i)
      std::printf("%d %llu %lld\n", t, static_cast<unsigned long long>(i),
                  static_cast<long long>(due_ns(a, t, i)));
  return 0;
}

void worker(const Args& a, int t, ThreadStats& st, std::shared_ptr<grpc::Channel> chan) {
  auto stub = av1::Auction::NewStub(chan);
  const uint64_t n =
      a.count / static_cast<uint64_t>(a.threads) +
      (static_cast<uint64_t>(t) < a.count % static_cast<uint64_t>(a.threads) ? 1 : 0);
  const auto start = Clock::now();
  auto due = [&](uint64_t i) { return start + std::chrono::nanoseconds(due_ns(a, t, i)); };
  Rng rng{a.seed * 7919 + static_cast<uint64_t>(t)};
  for (uint64_t i = 0; i < n; ++i) {
    const auto intended = due(i);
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
      << ", \"threads\": " << a.threads << ", \"schedule\": \"" << (a.even ? "even" : "burst")
      << "\", \"sent\": " << total.sent << ", \"ok\": " << total.ok
      << ", \"errors\": " << total.errors << ", \"seconds\": " << secs
      << ", \"auctions_per_s\": " << rate << ", \"sold\": " << total.sold
      << ", \"bidders_asked\": " << total.asked << ", \"bids\": " << total.received
      << ", \"timeouts\": " << total.timeouts
      << ", \"rtt_us\": {\"p50\": " << total.rtt.percentile(50) / 1000
      << ", \"p99\": " << total.rtt.percentile(99) / 1000
      << ", \"p999\": " << total.rtt.percentile(99.9) / 1000
      << ", \"max\": " << total.rtt.max() / 1000
      << "}, \"response_us\": {\"p50\": " << total.response.percentile(50) / 1000
      << ", \"p99\": " << total.response.percentile(99) / 1000
      << ", \"p999\": " << total.response.percentile(99.9) / 1000
      << ", \"max\": " << total.response.max() / 1000 << "}, \"load_avg_1m\": " << load_before
      << ", \"exchange_auctions\": " << st.auctions() << ", \"exchange_sold\": " << st.sold()
      << "}\n";
  }
  return total.errors ? 1 : 0;
}

// ---------------------------------------------------------------- binary (EBA1)
namespace ae = exchange::auctionentry;

int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch())
      .count();
}

int connect_tcp(const std::string& target) {
  const size_t c = target.rfind(':');
  if (c == std::string::npos) return -1;
  addrinfo hints{}, *res = nullptr;
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  if (getaddrinfo(target.substr(0, c).c_str(), target.substr(c + 1).c_str(), &hints, &res) != 0)
    return -1;
  int fd = -1;
  for (int attempt = 0; attempt < 50 && fd < 0; ++attempt) {
    fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (::connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
      ::close(fd);
      fd = -1;
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }
  freeaddrinfo(res);
  if (fd >= 0) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
    ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
  }
  return fd;
}

bool send_all(int fd, const char* p, size_t n) {
  while (n > 0) {
#ifdef MSG_NOSIGNAL
    const ssize_t k = ::send(fd, p, n, MSG_NOSIGNAL);
#else
    const ssize_t k = ::send(fd, p, n, 0);
#endif
    if (k < 0 && errno == EINTR) continue;
    if (k <= 0) return false;
    p += k;
    n -= static_cast<size_t>(k);
  }
  return true;
}

// Send times of requests in flight, by request index mod the ring size. The
// sender waits (and falls behind schedule) rather than overwrite an unanswered one.
constexpr uint64_t kSendRing = uint64_t{1} << 22;

struct BinConn {
  int fd = -1;
  std::string in;
  uint64_t next_tag = 0;  // the request index the next answer must carry
  uint64_t next_seq = 1;  // and the seq
  uint64_t answered = 0;
  std::ofstream responses;
};

int binary(const Args& a) {
  const size_t S = a.targets.size();
  std::vector<BinConn> conns(S);
  for (size_t i = 0; i < S; ++i) {
    conns[i].fd = connect_tcp(a.targets[i]);
    if (conns[i].fd < 0) {
      std::fprintf(stderr, "cannot connect to %s\n", a.targets[i].c_str());
      return 1;
    }
    conns[i].next_tag = i;
    // A blocking send that moves no bytes for this long returns EAGAIN (a stall).
    timeval tv{};
    tv.tv_sec = static_cast<decltype(tv.tv_sec)>(a.stall_timeout_ms / 1000);
    tv.tv_usec = static_cast<decltype(tv.tv_usec)>((a.stall_timeout_ms % 1000) * 1000);
    ::setsockopt(conns[i].fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    if (!a.responses_dir.empty()) {
      const std::string path = a.responses_dir + "/responses-" + std::to_string(i) + ".bin";
      conns[i].responses.open(path, std::ios::binary | std::ios::trunc);
      if (!conns[i].responses) {
        std::fprintf(stderr, "cannot open %s\n", path.c_str());
        return 1;
      }
    }
  }
  const uint64_t N = a.count;
  const double ns_per_req = 1e9 / a.rate;
  std::vector<std::atomic<int64_t>> sent_at(
      std::min<uint64_t>(kSendRing, std::max<uint64_t>(N, 1)));
  std::atomic<uint64_t> answered_total{0};
  std::atomic<bool> send_failed{false};
  std::atomic<bool> send_stalled{false};  // a send moved no bytes for --stall-timeout-ms
  const double load_before = load_avg_1m();
  // Every intended send time is start + i * ns_per_req.
  const int64_t start = now_ns() + 20'000'000;  // both threads running first
  int64_t max_behind = 0, sender_waits = 0;
  uint64_t sends = 0;
  std::atomic<int64_t> send_end{0};  // read by the reader while the sender runs

  std::thread sender([&] {
    std::vector<std::string> out(S);
    uint64_t next = 0;
    const auto tick = std::chrono::microseconds(a.tick_us);
    auto wake = Clock::time_point(std::chrono::nanoseconds(start));
    while (next < N && !send_failed.load(std::memory_order_relaxed)) {
      std::this_thread::sleep_until(wake);
      const int64_t t = now_ns();
      uint64_t due =
          t < start ? 0 : static_cast<uint64_t>(static_cast<double>(t - start) / ns_per_req) + 1;
      due = std::min(due, N);
      // Never more in flight than the send-time ring holds.
      const uint64_t cap = answered_total.load(std::memory_order_acquire) + sent_at.size();
      if (due > cap) {
        due = cap;
        ++sender_waits;
      }
      if (due > next) {
        const uint64_t first = next;
        for (; next < due; ++next) {
          ae::Request r;
          r.bidfloor_micros = a.floor;
          r.tmax_ms = a.tmax_ms;
          r.placement = static_cast<uint32_t>(next % 8);
          r.site = 1;
          r.user = static_cast<uint32_t>((next * 2654435761ULL) % 100000);
          r.w = 300;
          r.h = 250;
          r.client_tag = next;
          ae::append_request(out[next % S], r);
        }
        const int64_t t_send = now_ns();
        for (uint64_t i = first; i < due; ++i)
          sent_at[i % sent_at.size()].store(t_send, std::memory_order_relaxed);
        for (size_t c = 0; c < S; ++c) {
          if (out[c].empty()) continue;
          if (!send_all(conns[c].fd, out[c].data(), out[c].size())) {
            const int err = errno;
            if (err == EAGAIN || err == EWOULDBLOCK) {
              send_stalled.store(true);
              std::fprintf(stderr,
                           "auction_loadgen: send to %s moved no bytes for %u ms (the server "
                           "is not reading): giving up after %llu of %llu requests\n",
                           a.targets[c].c_str(), a.stall_timeout_ms,
                           static_cast<unsigned long long>(first),
                           static_cast<unsigned long long>(N));
            } else {
              std::fprintf(stderr, "auction_loadgen: send to %s failed: %s\n", a.targets[c].c_str(),
                           std::strerror(err));
            }
            send_failed.store(true);
          }
          out[c].clear();
          ++sends;
        }
        const int64_t behind =
            now_ns() - (start + static_cast<int64_t>(static_cast<double>(first) * ns_per_req));
        max_behind = std::max(max_behind, behind);
      }
      wake += tick;
      const auto now = Clock::now();
      if (wake < now) wake = now;  // behind: send again at once, no catch-up burst of ticks
    }
    send_end.store(now_ns());
    for (auto& c : conns) ::shutdown(c.fd, SHUT_WR);
  });

  exchange::LatencyHistogram rtt, response;
  uint64_t order_errors = 0, malformed = 0, sold = 0;
  int64_t first_answer = 0, last_answer = 0;
  std::vector<pollfd> pf(S);
  std::vector<char> buf(1 << 16);
  std::vector<bool> open(S, true);
  size_t open_n = S;
  int64_t last_progress = now_ns();
  // Runs until the sender has ended even once every connection is closed, so a
  // connection the server reset fails the sender's next send, which names it.
  while (open_n > 0 || !send_end.load()) {
    for (size_t i = 0; i < S; ++i) pf[i] = {open[i] ? conns[i].fd : -1, POLLIN, 0};
    const int pr = ::poll(pf.data(), static_cast<nfds_t>(S), 200);
    if (pr < 0 && errno != EINTR) break;
    // An answer may never come (a stalled or dead server): give up once sending has
    // ended and nothing has come for --stall-timeout-ms.
    if (pr == 0) {
      const int64_t stall_ns = static_cast<int64_t>(a.stall_timeout_ms) * 1'000'000;
      if (send_end.load() && now_ns() - std::max(last_progress, send_end.load()) > stall_ns) break;
      continue;
    }
    for (size_t i = 0; i < S; ++i) {
      if (!open[i] || !(pf[i].revents & (POLLIN | POLLHUP | POLLERR))) continue;
      BinConn& c = conns[i];
      const ssize_t n = ::recv(c.fd, buf.data(), buf.size(), 0);
      if (n <= 0) {
        if (n < 0 && errno == EINTR) continue;
        if (answered_total.load() < N)
          std::fprintf(stderr, "auction_loadgen: %s closed the connection after %llu answers\n",
                       a.targets[i].c_str(), static_cast<unsigned long long>(c.answered));
        open[i] = false;
        --open_n;
        continue;
      }
      const int64_t t = now_ns();
      last_progress = t;
      c.in.append(buf.data(), static_cast<size_t>(n));
      size_t off = 0;
      uint64_t got = 0;
      for (;;) {
        ae::Response r;
        size_t used = 0;
        const auto st = ae::parse_response(
            reinterpret_cast<const unsigned char*>(c.in.data()) + off, c.in.size() - off, r, used);
        if (st == ae::Parse::NeedMore) break;
        if (st == ae::Parse::Bad) {
          ++malformed;
          off = c.in.size();
          open[i] = false;
          --open_n;
          break;
        }
        off += used;
        if (r.client_tag != c.next_tag || r.seq != c.next_seq || r.client_tag >= N) ++order_errors;
        c.next_tag = r.client_tag + S;
        c.next_seq = r.seq + 1;
        ++c.answered;
        ++got;
        if (r.sold) ++sold;
        if (r.client_tag < N) {
          rtt.record(static_cast<uint64_t>(std::max<int64_t>(
              0, t - sent_at[r.client_tag % sent_at.size()].load(std::memory_order_relaxed))));
          response.record(static_cast<uint64_t>(std::max<int64_t>(
              0,
              t - (start + static_cast<int64_t>(static_cast<double>(r.client_tag) * ns_per_req)))));
        }
        if (c.responses.is_open()) {
          const uint8_t s8 = r.sold ? 1 : 0;
          c.responses.write(reinterpret_cast<const char*>(&r.seq), sizeof r.seq);
          c.responses.write(reinterpret_cast<const char*>(&s8), 1);
          c.responses.write(reinterpret_cast<const char*>(&r.winner), sizeof r.winner);
          c.responses.write(reinterpret_cast<const char*>(&r.clearing_price_micros),
                            sizeof r.clearing_price_micros);
        }
      }
      c.in.erase(0, off);
      if (got) {
        if (!first_answer) first_answer = t;
        last_answer = t;
        answered_total.fetch_add(got, std::memory_order_release);
      }
    }
    if (answered_total.load() >= N && send_end.load()) break;
  }
  if (sender.joinable()) {
    if (answered_total.load() < N) {
      // Gave up: stop the sender, even one blocked in send() behind a server that stopped reading.
      send_failed.store(true);
      for (auto& c : conns) ::shutdown(c.fd, SHUT_RDWR);
    }
    sender.join();
  }
  for (auto& c : conns) {
    if (c.responses.is_open()) c.responses.flush();
    ::close(c.fd);
  }
  const uint64_t answered = answered_total.load();
  const uint64_t errors = N - std::min(N, answered);
  // The answered rate, over the time from the first intended send to the last answer.
  const double span = static_cast<double>(last_answer - start) / 1e9;
  const double rate = span > 0 ? static_cast<double>(answered) / span : 0;
  const double send_span = static_cast<double>(send_end.load() - start) / 1e9;
  std::printf(
      "auction_loadgen binary: %zu targets, %llu offered at %.0f/s, %llu answered in %.3f s = %.0f "
      "auctions/s; "
      "%llu unanswered, %llu out of order, %llu malformed; sends %llu, behind schedule max %.3f "
      "ms, "
      "ring waits %lld; sold %.1f%%; load %.1f\n",
      S, static_cast<unsigned long long>(N), a.rate, static_cast<unsigned long long>(answered),
      span, rate, static_cast<unsigned long long>(errors),
      static_cast<unsigned long long>(order_errors), static_cast<unsigned long long>(malformed),
      static_cast<unsigned long long>(sends), static_cast<double>(max_behind) / 1e6,
      static_cast<long long>(sender_waits),
      answered ? 100.0 * static_cast<double>(sold) / static_cast<double>(answered) : 0.0,
      load_before);
  std::printf(
      "  rtt      p50 %llu p99 %llu p99.9 %llu max %llu us\n  response p50 %llu p99 %llu p99.9 "
      "%llu max %llu us\n",
      static_cast<unsigned long long>(rtt.percentile(50) / 1000),
      static_cast<unsigned long long>(rtt.percentile(99) / 1000),
      static_cast<unsigned long long>(rtt.percentile(99.9) / 1000),
      static_cast<unsigned long long>(rtt.max() / 1000),
      static_cast<unsigned long long>(response.percentile(50) / 1000),
      static_cast<unsigned long long>(response.percentile(99) / 1000),
      static_cast<unsigned long long>(response.percentile(99.9) / 1000),
      static_cast<unsigned long long>(response.max() / 1000));
  if (!a.json.empty()) {
    std::ofstream j(a.json);
    j << "{\"mode\": \"binary\", \"targets\": " << S << ", \"offered_rate\": " << a.rate
      << ", \"count\": " << N << ", \"tick_us\": " << a.tick_us << ", \"answered\": " << answered
      << ", \"errors\": " << errors << ", \"order_errors\": " << order_errors
      << ", \"malformed\": " << malformed << ", \"seconds\": " << span
      << ", \"send_seconds\": " << send_span << ", \"auctions_per_s\": " << rate
      << ", \"first_answer_s\": " << static_cast<double>(first_answer - start) / 1e9
      << ", \"sends\": " << sends << ", \"max_behind_schedule_ns\": " << max_behind
      << ", \"ring_waits\": " << sender_waits
      << ", \"send_failed\": " << (send_failed.load() ? "true" : "false")
      << ", \"send_stalled\": " << (send_stalled.load() ? "true" : "false")
      << ", \"stall_timeout_ms\": " << a.stall_timeout_ms << ", \"sold\": " << sold
      << ", \"per_target_answered\": [";
    for (size_t i = 0; i < S; ++i) j << (i ? ", " : "") << conns[i].answered;
    j << "], \"rtt_ns\": {\"p50\": " << rtt.percentile(50) << ", \"p99\": " << rtt.percentile(99)
      << ", \"p999\": " << rtt.percentile(99.9) << ", \"max\": " << rtt.max()
      << "}, \"response_ns\": {\"p50\": " << response.percentile(50)
      << ", \"p99\": " << response.percentile(99) << ", \"p999\": " << response.percentile(99.9)
      << ", \"max\": " << response.max() << "}, \"load_avg_1m\": " << load_before << "}\n";
  }
  return errors || order_errors || malformed || send_failed.load() ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  if (!a.verify_log.empty()) return verify(a);
  if (a.inproc > 0) return inproc(a);
  if (a.mode == "binary") return binary(a);
  if (a.print_schedule > 0) return print_schedule(a);
  return load(a);
}
