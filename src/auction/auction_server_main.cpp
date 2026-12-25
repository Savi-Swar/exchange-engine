// auction_server: real-time bidding exchange over gRPC.
//
//   auction_server --port 50100 [--bidders h:p[@budget],...] [--local-bidders N]
//                  [--budget MICROS] [--tmax-ms 100] [--auctions-per-day 1000000]
//                  [--pacing-interval 1000] [--breaker-failures 5] [--breaker-ms 1000]
//                  [--log-dir DIR] [--seed 1] [--binary-port P [--binary-threads K]]
//
// Every method is on the gRPC callback API, and the server refuses to start if
// a registered service has a sync method: gRPC's sync server started and ended
// a thread per call under load (DESIGN.md 11.1).
//
// One RunAuction call: ask every registered bidder for a price in parallel
// (gRPC callback API, one deadline per call = tmax). No gRPC thread waits for
// them: the auction is settled by the last bidder's answer or by a deadline
// timer at tmax plus a 5 ms grace, whichever comes first. Settling runs the
// second-price auction with budget pacing under one mutex (the deterministic
// part) and appends the auction to the log:
// the bids that took part, in advertiser order, and the outcome. The log
// replays through a fresh Auctioneer to the same outcomes (auction_loadgen
// --verify-log), which is how the service checks its own work.
//
// Timeout handling: a bidder that misses tmax is excluded from that auction and
// counted; `--breaker-failures` consecutive misses open a circuit breaker for
// `--breaker-ms`, during which the bidder is skipped (one probe call is let
// through when the window ends). Late answers are discarded.
//
// `--local-bidders N` registers N in-process synthetic bidders (lognormal
// prices, no RPC) so the exchange's own throughput can be measured apart from
// the network round trip to real bidders.
//
// `--binary-port P` also serves binary auction entry (EBA1, auction/auction_entry.h;
// DESIGN.md 11.3) on P: pipelined fixed-size frames on the binary order-entry loop
// (server/binary_server.h), one hold of the engine mutex per read batch, answers
// in request order. It runs in-process bidders only: the server refuses it with
// --bidders, and RegisterBidder fails while it is on. At exit, with --log-dir,
// `<log-dir>/counters.json` records the binary path's requests, settled auctions
// and responses.
#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

#include "auction.grpc.pb.h"
#include "auction/auction.h"
#include "auction/auction_entry.h"
#include "auction/auction_log.h"
#include "auction/call_outcome.h"
#include "server/binary_server.h"
#include "server/channel_args.h"
#include "server/own_listener.h"

namespace av1 = auction::v1;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  int port = 50100;
  std::vector<std::string> bidders;  // host:port[@budget_micros]
  int local_bidders = 0;
  int binary_port = 0;
  unsigned binary_threads = 1;
  int64_t budget = 1'000'000'000'000;  // 1e12 micros = 1e6 currency units per day
  uint32_t tmax_ms = 100;
  uint64_t auctions_per_day = 1'000'000;
  uint64_t pacing_interval = 1000;
  uint32_t breaker_failures = 5;
  uint32_t breaker_ms = 1000;
  std::string log_dir;
  uint64_t seed = 1;
  // Test only (AUCTION_TEST_RPC_DEADLINE_EXTRA_MS): each bidder RPC's deadline is
  // this much later than the auction's, so the deadline timer settles the auction
  // with the late calls still in flight (tools/tests/test_auction_deadline_timer.py).
  uint32_t test_rpc_extra_ms = 0;
  // Test only: sleep this long once every port listens, a window for a SIGTERM
  // during start-up (tools/tests/test_server_stop.py). Not a tuning knob; 0 skips it.
  int test_delay_after_bind_ms = 0;
  int test_delay_before_bind_ms = 0;  // test only: the same, just before the first bind
};

[[noreturn]] void usage() {
  std::fprintf(
      stderr,
      "usage: auction_server --port P [--bidders h:p[@budget],...] [--local-bidders N] [--budget "
      "MICROS] "
      "[--tmax-ms M] [--auctions-per-day N] [--pacing-interval N] [--breaker-failures N] "
      "[--breaker-ms M] [--log-dir DIR] [--seed S] [--binary-port P [--binary-threads K]]\n"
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
    else if (s == "--bidders") {
      std::string t = next();
      size_t pos = 0;
      while (pos <= t.size()) {
        size_t c = t.find(',', pos);
        if (c == std::string::npos) c = t.size();
        if (c > pos) a.bidders.push_back(t.substr(pos, c - pos));
        pos = c + 1;
      }
    } else if (s == "--local-bidders") a.local_bidders = std::atoi(next().c_str());
    else if (s == "--budget") a.budget = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--tmax-ms") a.tmax_ms = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--auctions-per-day") a.auctions_per_day = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--pacing-interval") a.pacing_interval = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--breaker-failures") a.breaker_failures = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--breaker-ms") a.breaker_ms = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--log-dir") a.log_dir = next();
    else if (s == "--seed") a.seed = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--binary-port")
      a.binary_port = std::atoi(next().c_str());
    else if (s == "--binary-threads")
      a.binary_threads = static_cast<unsigned>(std::atoi(next().c_str()));
    else if (s == "--test-delay-after-bind-ms")
      a.test_delay_after_bind_ms = std::atoi(next().c_str());
    else if (s == "--test-delay-before-bind-ms")
      a.test_delay_before_bind_ms = std::atoi(next().c_str());
    else usage();
  }
  if (a.test_delay_after_bind_ms < 0 || a.test_delay_after_bind_ms > 60000 ||
      a.test_delay_before_bind_ms < 0 || a.test_delay_before_bind_ms > 60000)
    usage();
  if (const char* e = std::getenv("AUCTION_TEST_RPC_DEADLINE_EXTRA_MS")) {
    a.test_rpc_extra_ms = static_cast<uint32_t>(std::atoi(e));
    std::fprintf(stderr,
                 "auction_server: TEST bidder RPC deadlines are %u ms after the auction's\n",
                 a.test_rpc_extra_ms);
  }
  return a;
}

// splitmix64 for the local synthetic bidders.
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

struct BidderConn {
  std::string address;
  auction::AdvertiserId advertiser = 0;
  std::unique_ptr<av1::Bidder::Stub> stub;  // null for a local synthetic bidder
  // Local synthetic bidder: lognormal around `mean`, bids with probability `p`.
  double mean = 0, p = 0;
  Rng rng{1};
  // Counters.
  std::atomic<uint64_t> requests{0}, bids{0}, timeouts{0}, errors{0}, skipped_open{0}, wins{0};
  // Circuit breaker.
  std::mutex cb_mu;
  uint32_t consecutive_failures = 0;
  Clock::time_point open_until{};
  bool open = false;

  // Whether to call this bidder now. When open, lets one probe through per
  // breaker window and skips the rest.
  bool allow(Clock::time_point now, uint32_t breaker_ms) {
    std::lock_guard<std::mutex> lk(cb_mu);
    if (!open) return true;
    if (now >= open_until) {
      open_until = now + std::chrono::milliseconds(breaker_ms);  // next probe no sooner than this
      return true;
    }
    skipped_open.fetch_add(1, std::memory_order_relaxed);
    return false;
  }
  void success() {
    std::lock_guard<std::mutex> lk(cb_mu);
    consecutive_failures = 0;
    open = false;
  }
  void failure(Clock::time_point now, uint32_t threshold, uint32_t breaker_ms) {
    std::lock_guard<std::mutex> lk(cb_mu);
    if (++consecutive_failures >= threshold) {
      open = true;
      open_until = now + std::chrono::milliseconds(breaker_ms);
    }
  }
  bool is_open() {
    std::lock_guard<std::mutex> lk(cb_mu);
    return open;
  }
};

// One in-flight Bid call. Owned by the FanOut so a late callback finds its
// memory alive after RunAuction has returned.
struct Call {
  grpc::ClientContext ctx;
  av1::BidRequest req;
  av1::BidResponse resp;
  grpc::Status status;
  BidderConn* bidder = nullptr;
  bool done = false;
  Clock::time_point arrived{};  // when the callback ran; an OK answer after the deadline is late
};

// One RunAuction in flight. Shared by its bidder callbacks; the deadline timer
// holds it weakly. Exactly one of them settles it (`settled`, under `mu`).
struct PendingAuction {
  const av1::AuctionRequest* req = nullptr;  // valid until the reactor finishes
  av1::AuctionResponse* resp = nullptr;
  grpc::ServerUnaryReactor* reactor = nullptr;
  Clock::time_point t0{}, deadline{};
  uint32_t asked = 0;  // remote bidders called
  std::mutex mu;
  size_t pending = 1;  // calls in flight, plus one held while they are being started
  bool settled = false;
  std::vector<std::unique_ptr<Call>> calls;

  // Under `mu`: true for the one caller that is to settle this auction.
  bool claim() {
    if (settled) return false;
    settled = true;
    return true;
  }
};

// One thread that runs each task at its time. The tasks here are deadline
// checks; one that finds its auction settled (or gone) does nothing.
class DeadlineTimer {
 public:
  DeadlineTimer() : thread_([this] { loop(); }) {}
  ~DeadlineTimer() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      stop_ = true;
    }
    cv_.notify_all();
    thread_.join();
  }
  void at(Clock::time_point when, std::function<void()> task) {
    {
      std::lock_guard<std::mutex> lk(mu_);
      q_.push(Item{when, next_++, std::move(task)});
    }
    cv_.notify_all();
  }

 private:
  struct Item {
    Clock::time_point when;
    uint64_t order;
    std::function<void()> task;
    bool operator>(const Item& o) const { return when != o.when ? when > o.when : order > o.order; }
  };
  void loop() {
    std::unique_lock<std::mutex> lk(mu_);
    while (!stop_) {
      if (q_.empty()) {
        cv_.wait(lk);
        continue;
      }
      const Clock::time_point when = q_.top().when;
      if (Clock::now() < when) {
        cv_.wait_until(lk, when);
        continue;
      }
      std::function<void()> task = std::move(const_cast<Item&>(q_.top()).task);
      q_.pop();
      lk.unlock();
      task();
      lk.lock();
    }
  }
  std::mutex mu_;
  std::condition_variable cv_;
  std::priority_queue<Item, std::vector<Item>, std::greater<>> q_;
  uint64_t next_ = 0;
  bool stop_ = false;
  std::thread thread_;  // last: starts after the members above exist
};

// Append-only auction log: 'R' register(advertiser u32, budget i64) and
// 'A' auction(seq u64, reserve i64, n u32, n x (advertiser u32, price i64),
// sold u8, winner u32, clearing i64). Little-endian, host order.
class Service final : public av1::Auction::CallbackService {
 public:
  Service(Args a)
      : args_(std::move(a)),
        ax_(auction::PacerConfig{args_.auctions_per_day, args_.pacing_interval, 500, 0,
                                 args_.seed}),
        log_(args_.log_dir.empty() ? std::string() : args_.log_dir + "/auctions.bin") {}

  // Register a bidder before serving (command line) or via RPC.
  auction::AdvertiserId add_bidder(const std::string& address, auction::Micros budget, bool local, uint32_t k) {
    auto b = std::make_unique<BidderConn>();
    b->address = address;
    if (local) {
      b->mean = 1'000'000.0 * (0.6 + 0.04 * static_cast<double>(k % 25));  // 0.6..1.56 units
      b->p = 0.5 + 0.02 * static_cast<double>(k % 25);
      b->rng = Rng{args_.seed * 1'000'003ULL + k};
    } else {
      // Capped backoff: a restarted bidder is back within 0.5 s, not up to 120 s.
      auto channel = grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(),
                                               exchange::net::client_channel_args());
      channel->GetState(true);  // start connecting now, not inside the first auction's tmax
      b->stub = av1::Bidder::NewStub(channel);
    }
    std::unique_lock<std::shared_mutex> wl(bidders_mu_);
    std::lock_guard<std::mutex> lk(engine_mu_);
    b->advertiser = ax_.add_advertiser(budget);
    log_.reg(b->advertiser, budget);
    auction::AdvertiserId id = b->advertiser;
    bidders_.push_back(std::move(b));
    return id;
  }

  grpc::ServerUnaryReactor* RunAuction(grpc::CallbackServerContext* ctx,
                                       const av1::AuctionRequest* req,
                                       av1::AuctionResponse* resp) override {
    auto a = std::make_shared<PendingAuction>();
    a->req = req;
    a->resp = resp;
    a->reactor = ctx->DefaultReactor();
    a->t0 = Clock::now();
    const uint32_t tmax = req->tmax_ms() ? req->tmax_ms() : args_.tmax_ms;
    a->deadline = a->t0 + std::chrono::milliseconds(tmax);
    const auto rpc_deadline =
        std::chrono::system_clock::now() +
        std::chrono::milliseconds(tmax + args_.test_rpc_extra_ms);  // gRPC wants system_clock
    {
      // 1. Fan out to remote bidders. Each answer may settle the auction; the
      //    `pending` count starts at one so none can while calls are still
      //    being started.
      std::shared_lock<std::shared_mutex> rl(bidders_mu_);
      for (auto& bp : bidders_) {
        BidderConn& b = *bp;
        if (!b.stub) continue;
        if (!b.allow(a->t0, args_.breaker_ms)) continue;
        ++a->asked;
        b.requests.fetch_add(1, std::memory_order_relaxed);
        auto call = std::make_unique<Call>();
        call->bidder = &b;
        call->ctx.set_deadline(rpc_deadline);
        call->req.set_id(req->id());
        *call->req.mutable_imp() = req->imp();
        call->req.set_site_domain(req->site_domain());
        call->req.set_user_id(req->user_id());
        call->req.set_tmax_ms(tmax);
        call->req.set_advertiser(b.advertiser);
        Call* c = call.get();
        {
          std::lock_guard<std::mutex> lk(a->mu);
          a->calls.push_back(std::move(call));
          ++a->pending;
        }
        b.stub->async()->Bid(&c->ctx, &c->req, &c->resp, [this, a, c](grpc::Status st) {
          bool go = false;
          {
            std::lock_guard<std::mutex> lk(a->mu);
            c->status = std::move(st);
            c->arrived = Clock::now();
            c->done = true;
            go = --a->pending == 0 && a->claim();
          }
          if (go) settle(*a);
        });
      }
    }
    // 2. The deadline: gRPC fails the late calls at tmax itself; the timer, 5 ms
    //    later, settles the auction if that status has not been delivered yet.
    if (a->asked > 0) {
      std::weak_ptr<PendingAuction> w = a;
      timer_.at(a->deadline + std::chrono::milliseconds(5), [this, w] {
        std::shared_ptr<PendingAuction> p = w.lock();
        if (!p) return;
        bool go = false;
        {
          std::lock_guard<std::mutex> lk(p->mu);
          go = p->claim();
        }
        if (go) {
          settled_by_timer_.fetch_add(1, std::memory_order_relaxed);
          settle(*p);
        }
      });
    }
    bool go = false;
    {
      std::lock_guard<std::mutex> lk(a->mu);
      go = --a->pending == 0 && a->claim();
    }
    if (go) settle(*a);  // no remote bidder called, or all already answered
    return a->reactor;
  }

  // The deterministic part of one auction, under bidders_mu_ (shared) and
  // engine_mu_: local bidders draw, bids are ordered by advertiser (arrival
  // order is not reproducible), the auction runs, the log records what the
  // auction saw. `bids` holds the remote bids on entry. Returns the seq.
  uint64_t run_locked(std::vector<auction::Bid>& bids, auction::Micros reserve, uint32_t& asked,
                      uint32_t& received, auction::AuctionResult& r) {
    for (auto& bp : bidders_) {
      BidderConn& b = *bp;
      if (b.stub) continue;
      ++asked;
      b.requests.fetch_add(1, std::memory_order_relaxed);
      if (b.rng.uniform() >= b.p) continue;
      auto price = static_cast<auction::Micros>(b.mean * std::exp(0.5 * b.rng.normal()));
      ++received;
      b.bids.fetch_add(1, std::memory_order_relaxed);
      bids.push_back({b.advertiser, price});
    }
    std::sort(bids.begin(), bids.end(), [](const auction::Bid& x, const auction::Bid& y) {
      return x.advertiser != y.advertiser ? x.advertiser < y.advertiser : x.amount > y.amount;
    });
    r = ax_.run(bids, reserve);
    const uint64_t seq = ++seq_;
    log_.auction(seq, reserve, bids, r);
    if (r.sold) {
      ++sold_;
      revenue_ += r.clearing_price;
      bidders_[r.winner]->wins.fetch_add(1, std::memory_order_relaxed);
    }
    if (ax_.auctions_run() >= args_.auctions_per_day) {
      ax_.start_day();
      ++day_;
    }
    return seq;
  }

  // Binary auction entry: one connection's read batch, in arrival order, with
  // in-process bidders only (main refuses --binary-port with remote bidders, and
  // RegisterBidder fails while it is on). One hold of the locks for the batch;
  // responses are encoded after it.
  void binary_batch(const exchange::auctionentry::Request* reqs, size_t n, std::string& out) {
    binary_requests_.fetch_add(n, std::memory_order_relaxed);
    thread_local std::vector<exchange::auctionentry::Response> done;
    thread_local std::vector<auction::Bid> bids;
    done.resize(n);
    {
      std::shared_lock<std::shared_mutex> rl(bidders_mu_);
      std::lock_guard<std::mutex> lk(engine_mu_);
      for (size_t i = 0; i < n; ++i) {
        bids.clear();
        uint32_t asked = 0, received = 0;
        auction::AuctionResult r;
        exchange::auctionentry::Response& d = done[i];
        d.seq = run_locked(bids, reqs[i].bidfloor_micros, asked, received, r);
        d.sold = r.sold;
        d.winner = r.winner;
        d.clearing_price_micros = r.clearing_price;
        d.winning_bid_micros = r.winning_bid;
        d.bidders_asked = static_cast<uint16_t>(asked);
        d.bids_received = static_cast<uint16_t>(received);
        d.bids_timed_out = 0;
        d.admitted = static_cast<uint16_t>(r.admitted);
        d.client_tag = reqs[i].client_tag;
      }
    }
    binary_settled_.fetch_add(n, std::memory_order_relaxed);
    for (size_t i = 0; i < n; ++i) exchange::auctionentry::append_response(out, done[i]);
    binary_responses_.fetch_add(n, std::memory_order_relaxed);
  }
  void set_binary(bool on) { binary_on_.store(on); }

  // Runs once per auction, from whichever of the last answer, the deadline timer
  // or the handler itself claimed it.
  void settle(PendingAuction& a) {
    std::vector<auction::Bid> bids;
    uint32_t asked = a.asked, received = 0, timed_out = 0;
    // Each call is judged by when it arrived, not by whether it is done now
    // (call_outcome.h); a call still in flight is timed out, then cancelled
    // outside the lock. That is a precaution: if a cancel ran the call's
    // callback on this thread, the callback would take `a.mu`. It is not
    // confirmed that gRPC does that (DESIGN.md 11.2, limits).
    std::vector<Call*> in_flight;
    {
      std::lock_guard<std::mutex> lk(a.mu);
      for (auto& cp : a.calls) {
        Call& c = *cp;
        BidderConn& b = *c.bidder;
        if (!c.done) in_flight.push_back(&c);
        const auto outcome = auction::classify_call(
            c.done, c.status.ok(), c.status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
            c.arrived, a.deadline);
        if (outcome == auction::CallOutcome::TimedOut) {
          ++timed_out;
          b.timeouts.fetch_add(1, std::memory_order_relaxed);
          b.failure(a.t0, args_.breaker_failures, args_.breaker_ms);
        } else if (outcome == auction::CallOutcome::Failed) {
          b.errors.fetch_add(1, std::memory_order_relaxed);
          b.failure(a.t0, args_.breaker_failures, args_.breaker_ms);
        } else {
          b.success();
          if (c.resp.price_micros() > 0) {
            ++received;
            b.bids.fetch_add(1, std::memory_order_relaxed);
            bids.push_back({b.advertiser, c.resp.price_micros()});
          }
        }
      }
    }
    for (Call* c : in_flight) c->ctx.TryCancel();  // the calls outlive this: `a` owns them
    // 3. The deterministic part: local bidders draw, bids are ordered by
    //    advertiser (arrival order is not reproducible), the auction runs, the
    //    log records what the auction saw.
    const av1::AuctionRequest* req = a.req;
    const auction::Micros reserve = req->imp().bidfloor_micros();
    auction::AuctionResult r;
    uint64_t seq;
    {
      std::shared_lock<std::shared_mutex> rl(bidders_mu_);
      std::lock_guard<std::mutex> lk(engine_mu_);
      seq = run_locked(bids, reserve, asked, received, r);
    }
    av1::AuctionResponse* resp = a.resp;
    resp->set_id(req->id());
    resp->set_sold(r.sold);
    resp->set_winner(r.winner);
    resp->set_clearing_price_micros(r.clearing_price);
    resp->set_winning_bid_micros(r.winning_bid);
    resp->set_bidders_asked(asked);
    resp->set_bids_received(received);
    resp->set_bids_timed_out(timed_out);
    resp->set_admitted(r.admitted);
    resp->set_seq(seq);
    resp->set_client_tag(req->client_tag());
    a.reactor->Finish(grpc::Status::OK);  // req and resp are not touched after this
  }

  grpc::ServerUnaryReactor* RegisterBidder(grpc::CallbackServerContext* ctx,
                                           const av1::RegisterRequest* req,
                                           av1::RegisterResponse* resp) override {
    grpc::ServerUnaryReactor* re = ctx->DefaultReactor();
    re->Finish(register_bidder(req, resp));
    return re;
  }

  grpc::ServerUnaryReactor* Stats(grpc::CallbackServerContext* ctx, const av1::StatsRequest*,
                                  av1::StatsResponse* resp) override {
    grpc::ServerUnaryReactor* re = ctx->DefaultReactor();
    stats(resp);
    re->Finish(grpc::Status::OK);
    return re;
  }

  grpc::Status register_bidder(const av1::RegisterRequest* req, av1::RegisterResponse* resp) {
    if (req->address().empty()) return {grpc::StatusCode::INVALID_ARGUMENT, "address required"};
    if (binary_on_.load())
      return {grpc::StatusCode::FAILED_PRECONDITION,
              "remote bidders are not served with --binary-port"};
    if (req->advertiser() != 0) return {grpc::StatusCode::INVALID_ARGUMENT, "advertiser ids are assigned by the exchange"};
    auction::Micros budget = req->daily_budget_micros() > 0 ? req->daily_budget_micros() : args_.budget;
    resp->set_advertiser(add_bidder(req->address(), budget, false, 0));
    return grpc::Status::OK;
  }

  void stats(av1::StatsResponse* resp) {
    std::shared_lock<std::shared_mutex> rl(bidders_mu_);
    std::lock_guard<std::mutex> lk(engine_mu_);
    resp->set_auctions(seq_);
    resp->set_sold(sold_);
    resp->set_revenue_micros(revenue_);
    resp->set_day(day_);
    resp->set_tmax_ms(args_.tmax_ms);
    for (auto& bp : bidders_) {
      BidderConn& b = *bp;
      const auction::Advertiser& adv = ax_.advertiser(b.advertiser);
      av1::BidderStats* s = resp->add_bidders();
      s->set_advertiser(b.advertiser);
      s->set_address(b.address);
      s->set_requests(b.requests.load());
      s->set_bids(b.bids.load());
      s->set_timeouts(b.timeouts.load());
      s->set_errors(b.errors.load());
      s->set_skipped_open(b.skipped_open.load());
      s->set_wins(b.wins.load());
      s->set_spent_micros(adv.spent);
      s->set_daily_budget_micros(adv.daily_budget);
      s->set_pacing_bp(adv.pacing_bp);
      s->set_circuit_open(b.is_open());
    }
  }

  void summary() {
    std::lock_guard<std::mutex> lk(engine_mu_);
    log_.flush();
    if (!args_.log_dir.empty()) {
      std::ofstream c(args_.log_dir + "/counters.json");
      c << "{\"auctions\": " << seq_ << ", \"binary_requests\": " << binary_requests_.load()
        << ", \"binary_settled\": " << binary_settled_.load()
        << ", \"binary_responses\": " << binary_responses_.load() << "}\n";
    }
    std::fprintf(stderr, "auction_server: %llu auctions, %llu sold, revenue %lld micros, day %llu, %zu bidders\n",
                 static_cast<unsigned long long>(seq_), static_cast<unsigned long long>(sold_),
                 static_cast<long long>(revenue_), static_cast<unsigned long long>(day_), bidders_.size());
    std::fprintf(stderr, "auction_server: %llu settled by the deadline timer\n",
                 static_cast<unsigned long long>(settled_by_timer_.load()));
  }

 private:
  Args args_;
  std::shared_mutex bidders_mu_;  // guards bidders_ membership
  std::vector<std::unique_ptr<BidderConn>> bidders_;
  std::mutex engine_mu_;  // guards ax_, seq_, sold_, revenue_, day_, log_, local bidder RNGs
  auction::Auctioneer ax_;
  auction::AuctionLog log_;
  uint64_t seq_ = 0, sold_ = 0, day_ = 0;
  auction::Micros revenue_ = 0;
  std::atomic<uint64_t> settled_by_timer_{0};  // auctions the timer claimed (summary line)
  // Binary auction entry: frames parsed, auctions run, responses encoded (counters.json).
  std::atomic<uint64_t> binary_requests_{0}, binary_settled_{0}, binary_responses_{0};
  std::atomic<bool> binary_on_{false};
  DeadlineTimer timer_;  // last: its thread may settle auctions until it is joined
};

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop.store(true); }

}  // namespace

int main(int argc, char** argv) {
  exchange::net::poll_client_channels_often();  // before gRPC initializes
  Args a = parse(argc, argv);
  if (a.binary_port && !a.bidders.empty()) {
    std::fprintf(stderr,
                 "auction_server: --binary-port serves in-process bidders only; drop --bidders\n");
    return 2;
  }
  // Stop handlers before any port is bound: a SIGTERM sent once the port connects must
  // find them (until 2026-12-25 they came after the ports listened). A signal during
  // start-up only sets g_stop; start-up runs to the end and the loop below is skipped.
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  Service service(a);
  service.set_binary(a.binary_port != 0);
  for (uint32_t k = 0; k < static_cast<uint32_t>(std::max(0, a.local_bidders)); ++k)
    service.add_bidder("local:" + std::to_string(k), a.budget, true, k);
  for (const std::string& spec : a.bidders) {
    auction::Micros budget = a.budget;
    std::string addr = spec;
    size_t at = spec.find('@');
    if (at != std::string::npos) {
      addr = spec.substr(0, at);
      budget = std::strtoll(spec.c_str() + at + 1, nullptr, 10);
    }
    service.add_bidder(addr, budget, false, 0);
  }

  grpc::ServerBuilder b;
  std::string addr = "0.0.0.0:" + std::to_string(a.port);
  exchange::net::OwnListener listener;  // own accept loop: see server/own_listener.h
  std::string bind_err;
  if (a.test_delay_before_bind_ms > 0) {
    std::fprintf(stderr, "auction_server: test: %d ms before binding\n",
                 a.test_delay_before_bind_ms);
    std::this_thread::sleep_for(std::chrono::milliseconds(a.test_delay_before_bind_ms));
    std::fprintf(stderr, "auction_server: test: hold over\n");
  }
  if (!listener.bind(a.port, &bind_err)) {
    std::fprintf(stderr, "auction_server: failed to listen on %s: %s\n", addr.c_str(),
                 bind_err.c_str());
    return 1;
  }
  listener.attach(b);
  // Auction::CallbackService makes every method of the service, including one
  // added to the proto later, a callback method, so this cannot fire for it;
  // it would if the service were changed to a sync or mixed base. The real
  // checks are tools/tests/test_auction_service.py (no grpcpp_sync_ser thread
  // on Linux) and the A/B's thread churn.
  if (service.has_synchronous_methods()) {
    std::fprintf(stderr, "auction_server: a registered service has a sync method\n");
    return 1;
  }
  b.RegisterService(&service);
  std::unique_ptr<grpc::Server> server = b.BuildAndStart();
  if (!server) {
    std::fprintf(stderr, "auction_server: failed to start the gRPC server on %s\n", addr.c_str());
    return 1;
  }
  listener.start();
  using AuctionBinary = exchange::net::BasicBinaryServer<exchange::auctionentry::Codec>;
  std::unique_ptr<AuctionBinary> binary;
  if (a.binary_port) {
    binary = std::make_unique<AuctionBinary>(
        AuctionBinary::Handler(
            [&service](const exchange::auctionentry::Request* reqs, size_t n, std::string& out) {
              service.binary_batch(reqs, n, out);
            }),
        a.binary_threads);
    std::string err;
    if (!binary->bind(a.binary_port, &err)) {
      std::fprintf(stderr, "auction_server: binary port %d: %s\n", a.binary_port, err.c_str());
      return 1;
    }
    binary->start();
  }
  std::fprintf(stderr,
               "auction_server: listening on %s, tmax %u ms, %zu remote + %d local bidders, log "
               "%s, binary %s\n",
               addr.c_str(), a.tmax_ms, a.bidders.size(), a.local_bidders,
               a.log_dir.empty() ? "(off)" : a.log_dir.c_str(),
               a.binary_port ? std::to_string(a.binary_port).c_str() : "(off)");
  if (a.test_delay_after_bind_ms > 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(a.test_delay_after_bind_ms));
    std::fprintf(stderr, "auction_server: test: hold over\n");
  }
  while (!g_stop.load()) std::this_thread::sleep_for(std::chrono::milliseconds(50));
  if (binary) {
    binary->stop();
    std::fprintf(stderr, "auction_server: binary %llu connections, %llu requests, %llu malformed\n",
                 static_cast<unsigned long long>(binary->connections()),
                 static_cast<unsigned long long>(binary->requests()),
                 static_cast<unsigned long long>(binary->malformed()));
  }
  listener.stop();
  server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
  listener.report("auction_server");
  service.summary();
  return 0;
}
