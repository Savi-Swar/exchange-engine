// md_fanout: market-data fan-out latency for N gRPC subscribers of one shard.
//
//   md_fanout --target 127.0.0.1:50051 --subscribers 1000 --rate 1000 --seconds 20
//             [--symbols 4] [--channels 10] [--json out.json] [--trace out.csv]
//
// One process opens N SubscribeMarketData streams (gRPC callback API, so N
// streams need no N threads) and, once every stream has its snapshot, sends
// orders with Submit at --rate. Each Submit response carries the engine
// sequence numbers its order produced; every update a subscriber receives
// carries the sequence number that caused it. Latency is subscriber receive
// time minus order send time, per (subscriber, update): the time from an order
// leaving a client to every screen showing its effect. Response time is
// measured from the intended (paced) send time, so a server that falls behind
// shows up as queueing rather than as a lower rate.
//
// Orders cycle through four kinds at the touch (buy 100, sell 101, sell 100,
// buy 101; two accounts) so each produces a level update and every other one a
// trade, and the book stays small. Completeness: every subscriber must receive
// every update its orders caused. The expected count comes from the Submit
// responses alone (each Trade event is one level change and one trade tick; an
// order whose remainder rests is one more level change), so a feed that loses
// the same update for every subscriber still fails; a subscriber the server
// drops as too slow is counted too.
#include <grpcpp/grpcpp.h>
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/histogram.h"

namespace xv1 = exchange::v1;
using Clock = std::chrono::steady_clock;

namespace {

int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}

struct Args {
  std::string target = "127.0.0.1:50051";
  int subscribers = 100;
  int channels = 10;
  double rate = 1000;
  double seconds = 10;
  uint32_t symbols = 4;
  std::string json;
  std::string
      trace;  // per update: send, Submit return, first/p50/p99/last receive (steady_clock ns)
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: md_fanout --target H:P [--subscribers N] [--channels C] [--rate R] "
               "[--seconds S] [--symbols K] [--json out] [--trace out.csv]\n");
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
    else if (s == "--subscribers") a.subscribers = std::atoi(next().c_str());
    else if (s == "--channels") a.channels = std::atoi(next().c_str());
    else if (s == "--rate") a.rate = std::atof(next().c_str());
    else if (s == "--seconds") a.seconds = std::atof(next().c_str());
    else if (s == "--symbols") a.symbols = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--json") a.json = next();
    else if (s == "--trace")
      a.trace = next();
    else usage();
  }
  if (a.subscribers < 1 || a.channels < 1 || a.rate <= 0 || a.seconds <= 0 || a.symbols == 0) usage();
  return a;
}

struct Arrival {
  uint64_t seq;
  int64_t t_ns;
};

class Subscriber : public grpc::ClientReadReactor<xv1::MarketDataBatch> {
 public:
  Subscriber(xv1::Exchange::Stub* stub, std::atomic<int>* ready) : ready_(ready) {
    arrivals_.reserve(1 << 16);
    stub->async()->SubscribeMarketData(&ctx_, &req_, this);
    StartRead(&batch_);
    StartCall();
  }

  void OnReadDone(bool ok) override {
    if (!ok) return;  // OnDone follows
    const int64_t t = now_ns();
    if (!got_first_) {
      got_first_ = true;
      ready_->fetch_add(1);
    }
    if (batch_.flags() & 1) dropped_ = true;
    for (const auto& u : batch_.updates())
      if (u.type() == 0 || u.type() == 1) arrivals_.push_back({u.seq(), t});  // level, trade
    batch_.Clear();
    StartRead(&batch_);
  }

  void OnDone(const grpc::Status& s) override {
    std::lock_guard<std::mutex> g(mu_);
    status_ = s;
    done_ = true;
    cv_.notify_all();
  }

  void cancel() { ctx_.TryCancel(); }
  void wait() {
    std::unique_lock<std::mutex> lk(mu_);
    cv_.wait(lk, [&] { return done_; });
  }
  const std::vector<Arrival>& arrivals() const { return arrivals_; }
  bool dropped() const { return dropped_; }

 private:
  grpc::ClientContext ctx_;
  xv1::MarketDataRequest req_;
  xv1::MarketDataBatch batch_;
  std::atomic<int>* ready_;
  bool got_first_ = false;
  bool dropped_ = false;
  std::vector<Arrival> arrivals_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool done_ = false;
  grpc::Status status_;
};

double cpu_s_self() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  return static_cast<double>(r.ru_utime.tv_sec + r.ru_stime.tv_sec) +
         static_cast<double>(r.ru_utime.tv_usec + r.ru_stime.tv_usec) / 1e6;
}

double load_avg_1m() {
  double l[3] = {0, 0, 0};
  return getloadavg(l, 3) > 0 ? l[0] : -1;
}

}  // namespace

int main(int argc, char** argv) {
  const Args a = parse(argc, argv);
  const double load_before = load_avg_1m();

  // Distinct channel args keep the channels on separate connections.
  std::vector<std::shared_ptr<grpc::Channel>> chans;
  std::vector<std::unique_ptr<xv1::Exchange::Stub>> stubs;
  for (int c = 0; c < a.channels; ++c) {
    grpc::ChannelArguments ca;
    ca.SetInt("md_fanout.channel", c);
    chans.push_back(grpc::CreateCustomChannel(a.target, grpc::InsecureChannelCredentials(), ca));
    stubs.push_back(xv1::Exchange::NewStub(chans.back()));
  }
  auto order_stub = xv1::Exchange::NewStub(grpc::CreateChannel(a.target, grpc::InsecureChannelCredentials()));

  std::atomic<int> ready{0};
  std::vector<std::unique_ptr<Subscriber>> subs;
  subs.reserve(static_cast<size_t>(a.subscribers));
  const auto t_sub = Clock::now();
  for (int i = 0; i < a.subscribers; ++i)
    subs.push_back(std::make_unique<Subscriber>(stubs[static_cast<size_t>(i % a.channels)].get(), &ready));
  while (ready.load() < a.subscribers && Clock::now() - t_sub < std::chrono::seconds(60))
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  const double subscribe_s = std::chrono::duration<double>(Clock::now() - t_sub).count();
  if (ready.load() < a.subscribers) {
    std::fprintf(stderr, "only %d of %d subscribers got a snapshot within 60 s\n", ready.load(), a.subscribers);
    return 1;
  }

  // Drive orders; remember when each engine sequence number's order was sent.
  std::unordered_map<uint64_t, int64_t> sent_at;
  std::unordered_map<uint64_t, std::pair<int64_t, int64_t>>
      submit_at;  // seq -> Submit call, return (--trace)
  const auto n = static_cast<uint64_t>(a.rate * a.seconds);
  uint64_t errors = 0;
  uint64_t expected = 0;  // level + trade updates each subscriber must receive
  exchange::LatencyHistogram rtt;
  const double cpu0 = cpu_s_self();
  const auto start = Clock::now();
  for (uint64_t k = 0; k < n; ++k) {
    const auto intended = start + std::chrono::nanoseconds(static_cast<int64_t>(1e9 * static_cast<double>(k) / a.rate));
    std::this_thread::sleep_until(intended);
    const int64_t t_intended = std::chrono::duration_cast<std::chrono::nanoseconds>(intended.time_since_epoch()).count();
    static constexpr xv1::OrderRequest::Side kSide[4] = {xv1::OrderRequest::BUY, xv1::OrderRequest::SELL,
                                                         xv1::OrderRequest::SELL, xv1::OrderRequest::BUY};
    static constexpr int64_t kPrice[4] = {100, 101, 100, 101};
    xv1::OrderRequest req;
    req.set_kind(xv1::OrderRequest::NEW);
    req.set_side(kSide[k % 4]);
    req.set_symbol(static_cast<uint32_t>((k / 4) % a.symbols));
    req.set_order_id(k + 1);
    req.set_account(k % 4 < 2 ? 1 : 2);
    req.set_price(kPrice[k % 4]);
    req.set_qty(1);
    xv1::OrderResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    const int64_t t0 = now_ns();
    if (!order_stub->Submit(&ctx, req, &resp).ok()) {
      ++errors;
      continue;
    }
    const int64_t t1 = now_ns();
    rtt.record(static_cast<uint64_t>(t1 - t0));
    int64_t accepted = 0, traded = 0;
    for (const auto& e : resp.events()) {
      sent_at[e.seq()] = t_intended;
      if (!a.trace.empty()) submit_at[e.seq()] = {t0, t1};
      if (e.type() == 0) accepted += static_cast<int64_t>(e.qty());  // Accepted
      if (e.type() == 2) {                                            // Trade: level change + tick
        traded += static_cast<int64_t>(e.qty());
        expected += 2;
      }
    }
    if (accepted > traded) ++expected;  // the remainder rests: one level change
  }
  const auto drive_end = Clock::now();
  const double drive_s = std::chrono::duration<double>(drive_end - start).count();
  // The drive on CLOCK_MONOTONIC (steady_clock on Linux), so mdfanout's CPU sampler,
  // which stamps its samples with time.monotonic(), can average over exactly this.
  auto mono_s = [](Clock::time_point t) {
    return std::chrono::duration<double>(t.time_since_epoch()).count();
  };
  const double drive_t0 = mono_s(start), drive_t1 = mono_s(drive_end);
  const double client_cpu_s = cpu_s_self() - cpu0;
  std::this_thread::sleep_for(std::chrono::milliseconds(1000));  // let the streams drain
  for (auto& s : subs) s->cancel();
  for (auto& s : subs) s->wait();
  const double load_after = load_avg_1m();

  exchange::LatencyHistogram lat;
  std::unordered_map<uint64_t, std::pair<int64_t, int64_t>> spread;  // seq -> first, last arrival
  size_t dropped = 0, min_updates = SIZE_MAX, max_updates = 0;
  uint64_t unmatched = 0;
  for (const auto& s : subs) {
    dropped += s->dropped();
    size_t counted = 0;
    for (const Arrival& r : s->arrivals()) {
      auto it = sent_at.find(r.seq);
      if (it == sent_at.end()) {
        ++unmatched;
        continue;
      }
      ++counted;
      lat.record(static_cast<uint64_t>(std::max<int64_t>(0, r.t_ns - it->second)));
      auto [sp, fresh] = spread.try_emplace(r.seq, r.t_ns, r.t_ns);
      if (!fresh) {
        sp->second.first = std::min(sp->second.first, r.t_ns);
        sp->second.second = std::max(sp->second.second, r.t_ns);
      }
    }
    min_updates = std::min(min_updates, counted);
    max_updates = std::max(max_updates, counted);
  }
  exchange::LatencyHistogram skew;
  for (const auto& [seq, fl] : spread) skew.record(static_cast<uint64_t>(fl.second - fl.first));
  if (!a.trace.empty()) {
    // Every receive time of each update across subscribers, for the timing study:
    // where between the order's send and the last subscriber the time goes.
    std::unordered_map<uint64_t, std::vector<int64_t>> recv;
    for (const auto& s : subs)
      for (const Arrival& r : s->arrivals())
        if (sent_at.count(r.seq)) recv[r.seq].push_back(r.t_ns);
    std::ofstream tf(a.trace);
    tf << "seq,t_intended_ns,t_submit_ns,t_submit_done_ns,recv_n,t_first_ns,t_p50_ns,t_p99_ns,t_"
          "last_ns\n";
    for (auto& [seq, v] : recv) {
      std::sort(v.begin(), v.end());
      auto at = [&](double q) {
        return v[static_cast<size_t>(q * static_cast<double>(v.size() - 1))];
      };
      const auto sub = submit_at.count(seq) ? submit_at[seq] : std::pair<int64_t, int64_t>{0, 0};
      tf << seq << "," << sent_at[seq] << "," << sub.first << "," << sub.second << "," << v.size()
         << "," << v.front() << "," << at(0.5) << "," << at(0.99) << "," << v.back() << "\n";
    }
  }

  auto us = [](uint64_t ns) { return static_cast<double>(ns) / 1000.0; };
  std::printf("md_fanout: %d subscribers (%.2f s to subscribe), %llu orders at %.0f/s offered in %.2f s, "
              "%llu errors, load %.1f -> %.1f\n",
              a.subscribers, subscribe_s, static_cast<unsigned long long>(n), a.rate, drive_s,
              static_cast<unsigned long long>(errors), load_before, load_after);
  std::printf("  order send to subscriber receive: p50 %.1f p99 %.1f p99.9 %.1f max %.1f us over %llu deliveries\n",
              us(lat.percentile(50)), us(lat.percentile(99)), us(lat.percentile(99.9)), us(lat.max()),
              static_cast<unsigned long long>(lat.count()));
  const bool complete = !dropped && min_updates == expected && max_updates == expected;
  std::printf("  updates per subscriber: expected %llu, received %zu..%zu (%s); client CPU %.2f s over %.2f s drive\n",
              static_cast<unsigned long long>(expected), min_updates, max_updates, complete ? "complete" : "INCOMPLETE",
              client_cpu_s, drive_s);
  std::printf("  first to last subscriber per update: p50 %.1f p99 %.1f max %.1f us; per subscriber %zu..%zu "
              "updates, %zu dropped, %llu unmatched\n",
              us(skew.percentile(50)), us(skew.percentile(99)), us(skew.max()), min_updates, max_updates, dropped,
              static_cast<unsigned long long>(unmatched));
  if (!a.json.empty()) {
    std::ofstream j(a.json);
    j << "{\"subscribers\": " << a.subscribers << ", \"channels\": " << a.channels
      << ", \"offered_rate\": " << a.rate << ", \"orders\": " << n << ", \"drive_s\": " << drive_s
      << ", \"drive_t0_mono_s\": " << std::fixed << std::setprecision(6) << drive_t0
      << ", \"drive_t1_mono_s\": " << drive_t1 << std::defaultfloat << std::setprecision(6)
      << ", \"subscribe_s\": " << subscribe_s << ", \"errors\": " << errors
      << ", \"deliveries\": " << lat.count()
      << ", \"latency_us\": {\"p50\": " << us(lat.percentile(50))
      << ", \"p99\": " << us(lat.percentile(99)) << ", \"p999\": " << us(lat.percentile(99.9))
      << ", \"max\": " << us(lat.max()) << "}, \"skew_us\": {\"p50\": " << us(skew.percentile(50))
      << ", \"p99\": " << us(skew.percentile(99)) << ", \"max\": " << us(skew.max())
      << "}, \"order_rtt_us\": {\"p50\": " << us(rtt.percentile(50))
      << ", \"p99\": " << us(rtt.percentile(99))
      << "}, \"min_updates_per_subscriber\": " << min_updates
      << ", \"max_updates_per_subscriber\": " << max_updates
      << ", \"expected_updates_per_subscriber\": " << expected
      << ", \"complete\": " << (complete ? "true" : "false")
      << ", \"client_cpu_s\": " << client_cpu_s << ", \"dropped_subscribers\": " << dropped
      << ", \"unmatched_updates\": " << unmatched << ", \"load_avg_1m_before\": " << load_before
      << ", \"load_avg_1m_after\": " << load_after << "}\n";
  }
  return (errors || !complete) ? 1 : 0;
}
