// bidder_sim: reference Bidder service for the auction exchange.
//
//   bidder_sim --port P [--mean-micros 1000000] [--sigma 0.5] [--participation 0.8]
//              [--delay-ms 0] [--jitter-ms 0] [--drop-prob 0] [--seed 1] [--creative c1]
//
// Prices are lognormal around --mean-micros (sigma in log space); with
// probability 1 - participation the bidder answers "no bid" (price 0). The
// delay knobs make it slow (delay plus uniform jitter) and --drop-prob makes
// it hang: those requests are answered only after the exchange's tmax has
// passed, which is what a bidder that lost its backend looks like. All draws
// come from one seeded splitmix64 stream, so a given request sequence always
// produces the same prices.
#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>

#include "auction.grpc.pb.h"
#include "server/own_listener.h"

namespace av1 = auction::v1;

namespace {

struct Args {
  int port = 50200;
  double mean = 1'000'000.0;
  double sigma = 0.5;
  double participation = 0.8;
  uint32_t delay_ms = 0, jitter_ms = 0;
  double drop_prob = 0.0;
  uint64_t seed = 1;
  std::string creative = "c1";
  // Test only: sleep this long once the port listens, a window for a SIGTERM during
  // start-up (tools/tests/test_server_stop.py). Not a tuning knob; 0 skips it.
  int test_delay_after_bind_ms = 0;
  int test_delay_before_bind_ms = 0;  // test only: the same, just before the first bind
};

[[noreturn]] void usage() {
  std::fprintf(
      stderr,
      "usage: bidder_sim --port P [--mean-micros M] [--sigma S] [--participation p] [--delay-ms D] "
      "[--jitter-ms J] [--drop-prob q] [--seed S] [--creative ID]\n"
      "       [--test-delay-before-bind-ms MS] [--test-delay-after-bind-ms MS] (test only: a "
      "window for a SIGTERM during start-up)\n");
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
    if (s == "--port") a.port = std::atoi(next().c_str());
    else if (s == "--mean-micros") a.mean = std::atof(next().c_str());
    else if (s == "--sigma") a.sigma = std::atof(next().c_str());
    else if (s == "--participation") a.participation = std::atof(next().c_str());
    else if (s == "--delay-ms") a.delay_ms = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--jitter-ms") a.jitter_ms = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--drop-prob") a.drop_prob = std::atof(next().c_str());
    else if (s == "--seed") a.seed = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--creative") a.creative = next();
    else if (s == "--test-delay-after-bind-ms")
      a.test_delay_after_bind_ms = std::atoi(next().c_str());
    else if (s == "--test-delay-before-bind-ms")
      a.test_delay_before_bind_ms = std::atoi(next().c_str());
    else usage();
  }
  if (a.test_delay_after_bind_ms < 0 || a.test_delay_after_bind_ms > 60000 ||
      a.test_delay_before_bind_ms < 0 || a.test_delay_before_bind_ms > 60000)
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

class BidderService final : public av1::Bidder::Service {
 public:
  explicit BidderService(Args a) : args_(a), rng_{a.seed} {}

  // Sleeps up to `ms`, returning early (true) if the exchange cancels the call
  // or its deadline passes; such calls are counted in `cancelled`.
  bool wait_or_cancelled(grpc::ServerContext* ctx, uint32_t ms) {
    using Dur = std::chrono::steady_clock::duration;
    const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    for (auto now = std::chrono::steady_clock::now(); now < end;
         now = std::chrono::steady_clock::now()) {
      if (ctx->IsCancelled()) {
        cancelled_.fetch_add(1, std::memory_order_relaxed);
        return true;
      }
      // Steps of at most 2 ms, never past `end`, so the delay is not lengthened.
      std::this_thread::sleep_for(std::min<Dur>(std::chrono::milliseconds(2), end - now));
    }
    return false;
  }

  grpc::Status Bid(grpc::ServerContext* ctx, const av1::BidRequest* req,
                   av1::BidResponse* resp) override {
    requests_.fetch_add(1, std::memory_order_relaxed);
    double u_drop, u_part, z, u_jit;
    {
      std::lock_guard<std::mutex> lk(mu_);
      u_drop = rng_.uniform();
      u_part = rng_.uniform();
      z = rng_.normal();
      u_jit = rng_.uniform();
    }
    resp->set_id(req->id());
    if (u_drop < args_.drop_prob) {
      // Hang past the exchange's deadline, then answer into the void.
      dropped_.fetch_add(1, std::memory_order_relaxed);
      if (wait_or_cancelled(ctx, req->tmax_ms() + 50)) return grpc::Status::CANCELLED;
      resp->set_price_micros(0);
      return grpc::Status::OK;
    }
    const uint32_t wait = args_.delay_ms + static_cast<uint32_t>(u_jit * static_cast<double>(args_.jitter_ms));
    if (wait && wait_or_cancelled(ctx, wait)) return grpc::Status::CANCELLED;
    if (u_part >= args_.participation) {
      resp->set_price_micros(0);
      return grpc::Status::OK;
    }
    const auto price = static_cast<int64_t>(args_.mean * std::exp(args_.sigma * z));
    resp->set_price_micros(std::max<int64_t>(1, price));
    resp->set_creative_id(args_.creative);
    bids_.fetch_add(1, std::memory_order_relaxed);
    return grpc::Status::OK;
  }

  void summary() const {
    std::fprintf(stderr, "bidder_sim: %llu requests, %llu bids, %llu dropped, %llu cancelled\n",
                 static_cast<unsigned long long>(requests_.load()),
                 static_cast<unsigned long long>(bids_.load()),
                 static_cast<unsigned long long>(dropped_.load()),
                 static_cast<unsigned long long>(cancelled_.load()));
  }

 private:
  Args args_;
  std::mutex mu_;
  Rng rng_;
  std::atomic<uint64_t> requests_{0}, bids_{0}, dropped_{0}, cancelled_{0};
};

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop.store(true); }

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  // Stop handlers before any port is bound: a SIGTERM sent once the port connects must
  // find them (until 2026-12-25 they came after the ports listened). A signal during
  // start-up only sets g_stop; start-up runs to the end and the loop below is skipped.
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  BidderService service(a);
  grpc::ServerBuilder b;
  std::string addr = "0.0.0.0:" + std::to_string(a.port);
  exchange::net::OwnListener listener;  // own accept loop: see server/own_listener.h
  std::string bind_err;
  if (a.test_delay_before_bind_ms > 0) {
    std::fprintf(stderr, "bidder_sim: test: %d ms before binding\n", a.test_delay_before_bind_ms);
    std::this_thread::sleep_for(std::chrono::milliseconds(a.test_delay_before_bind_ms));
    std::fprintf(stderr, "bidder_sim: test: hold over\n");
  }
  if (!listener.bind(a.port, &bind_err)) {
    std::fprintf(stderr, "bidder_sim: failed to listen on %s: %s\n", addr.c_str(),
                 bind_err.c_str());
    return 1;
  }
  listener.attach(b);
  b.RegisterService(&service);
  std::unique_ptr<grpc::Server> server = b.BuildAndStart();
  if (!server) {
    std::fprintf(stderr, "bidder_sim: failed to start the gRPC server on %s\n", addr.c_str());
    return 1;
  }
  listener.start();
  std::fprintf(stderr, "bidder_sim: listening on %s, mean %.0f micros, delay %u+%u ms, drop %.2f\n", addr.c_str(),
               a.mean, a.delay_ms, a.jitter_ms, a.drop_prob);
  if (a.test_delay_after_bind_ms > 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(a.test_delay_after_bind_ms));
    std::fprintf(stderr, "bidder_sim: test: hold over\n");
  }
  while (!g_stop.load()) std::this_thread::sleep_for(std::chrono::milliseconds(50));
  listener.stop();
  server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
  listener.report("bidder_sim");
  service.summary();
  return 0;
}
