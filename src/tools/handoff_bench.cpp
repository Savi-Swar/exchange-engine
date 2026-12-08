// handoff_bench: in process, no gRPC. N producer threads hand orders to one
// matching engine, either the way exchange_server does today (one mutex around
// the engine, the producer applies under it) or through per-producer SPSC rings
// to a dedicated matching thread (src/exchange/handoff.h). One configuration
// per process; tools `uv run handoff-matrix` runs the matrix and summarises it.
//
//   handoff_bench --input flow.bin --mode mutex|ring [--wait spin|yield]
//                 [--producers N] [--count N] [--rate R] [--window W]
//                 [--capacity C] [--seconds S] [--commit SHA] [--json out.json|-]
//
// Each producer owns the symbols with symbol % N == its index and submits that
// slice of the flow in file order, so every book sees exactly the sequence a
// single-threaded replay gives it; the run checks every symbol's events
// against a direct replay (results_match: equal, or with --seconds an exact
// prefix of it). --seconds S stops producers submitting after S seconds (they
// drain what is in flight); throughput is then orders completed / elapsed.
//
// Load: --rate 0 is closed loop (each producer submits its next order as soon
// as the previous answer is back; latencies then hide queueing). --rate R > 0 is
// open loop: message i of the file is due at start + i / R, whichever producer
// owns it; `response` latency is measured from that due time (so it includes
// waiting behind a late producer), `rtt` from the actual submit.
// --window W (ring only) lets a producer keep W orders in flight, the shape of
// an async completion-queue thread; W = 1 is a synchronous handler like today's.
//
// Producers waiting for a due time spin then yield in every mode (Backoff with
// Wait::SpinYield); in ring mode with --wait spin they busy-spin throughout.
#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "exchange/engine.h"
#include "exchange/handoff.h"
#include "exchange/histogram.h"
#include "exchange/risk.h"

using namespace exchange;
using Clock = std::chrono::steady_clock;
using Eng = RiskEngine<FastEngine>;  // what the server holds: risk in front of the books

namespace {

struct Args {
  std::string input, mode = "mutex", wait = "spin", json = "-", commit;
  size_t producers = 1, count = 0, window = 1, capacity = 1024;
  double rate = 0, seconds = 0;
};

[[noreturn]] void usage() {
  std::fprintf(
      stderr,
      "usage: handoff_bench --input flow.bin --mode mutex|ring [--wait spin|yield] "
      "[--producers N] [--count N] [--rate R (0 = closed loop)] [--window W] "
      "[--capacity C (power of two)] [--seconds S (cap)] [--commit SHA] [--json out.json|-]\n");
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
    if (s == "--input")
      a.input = next();
    else if (s == "--mode")
      a.mode = next();
    else if (s == "--wait")
      a.wait = next();
    else if (s == "--json")
      a.json = next();
    else if (s == "--commit")
      a.commit = next();
    else if (s == "--producers")
      a.producers = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--count")
      a.count = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--window")
      a.window = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--capacity")
      a.capacity = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--rate")
      a.rate = std::strtod(next().c_str(), nullptr);
    else if (s == "--seconds")
      a.seconds = std::strtod(next().c_str(), nullptr);
    else
      usage();
  }
  if (a.input.empty() || a.producers == 0 || a.window == 0 || a.rate < 0 || a.seconds < 0) usage();
  if (a.mode != "mutex" && a.mode != "ring") usage();
  if (a.wait != "spin" && a.wait != "yield") usage();
  if (a.mode == "mutex" && a.window != 1) usage();  // a mutex caller is synchronous
  if (a.window > a.capacity) usage();
  return a;
}

std::vector<Message> read_input(const std::string& path, size_t count) {
  std::ifstream f(path, std::ios::binary | std::ios::ate);
  if (!f) {
    std::fprintf(stderr, "cannot open %s\n", path.c_str());
    std::exit(1);
  }
  const auto size = static_cast<size_t>(f.tellg());
  if (size % sizeof(Message) != 0) {
    std::fprintf(stderr, "%s: size %zu is not a multiple of %zu\n", path.c_str(), size,
                 sizeof(Message));
    std::exit(1);
  }
  size_t n = size / sizeof(Message);
  if (count != 0) n = std::min(n, count);
  std::vector<Message> msgs(n);
  f.seekg(0);
  f.read(reinterpret_cast<char*>(msgs.data()), static_cast<std::streamsize>(n * sizeof(Message)));
  return msgs;
}

uint64_t ns_between(Clock::time_point a, Clock::time_point b) {
  return b <= a ? 0
                : static_cast<uint64_t>(
                      std::chrono::duration_cast<std::chrono::nanoseconds>(b - a).count());
}

uint64_t timer_overhead_ns() {
  std::vector<uint64_t> d(100000);
  for (auto& x : d) {
    auto t0 = Clock::now();
    auto t1 = Clock::now();
    x = ns_between(t0, t1);
  }
  std::nth_element(d.begin(), d.begin() + 50000, d.end());
  return d[50000];
}

struct Producer {
  std::vector<size_t> idx;  // indices into the flow, in file order
  std::vector<Event> out;   // events received, in order
  LatencyHistogram rtt, response, lock_wait;
  uint64_t contended = 0, lock_wait_total_ns = 0;
  size_t completed = 0;
  Clock::time_point finished;
};

std::string hist_json(const LatencyHistogram& h) {
  char b[256];
  std::snprintf(b, sizeof b,
                "{\"p50\": %llu, \"p90\": %llu, \"p99\": %llu, \"p999\": %llu, \"max\": %llu, "
                "\"mean\": %.1f}",
                static_cast<unsigned long long>(h.percentile(50)),
                static_cast<unsigned long long>(h.percentile(90)),
                static_cast<unsigned long long>(h.percentile(99)),
                static_cast<unsigned long long>(h.percentile(99.9)),
                static_cast<unsigned long long>(h.max()), h.mean());
  return b;
}

struct Usage {
  double user = 0, sys = 0;
  long nvcsw = 0, nivcsw = 0;
};
Usage usage_now() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  return {static_cast<double>(r.ru_utime.tv_sec) + static_cast<double>(r.ru_utime.tv_usec) * 1e-6,
          static_cast<double>(r.ru_stime.tv_sec) + static_cast<double>(r.ru_stime.tv_usec) * 1e-6,
          r.ru_nvcsw, r.ru_nivcsw};
}

}  // namespace

int main(int argc, char** argv) {
  const Args a = parse(argc, argv);
  const std::vector<Message> msgs = read_input(a.input, a.count);
  size_t symbols = 1;
  for (const Message& m : msgs) symbols = std::max<size_t>(symbols, m.symbol + 1);
  const size_t P = a.producers;
  const Wait wait = a.wait == "spin" ? Wait::Spin : Wait::SpinYield;
  const bool ring = a.mode == "ring";

  // Reference: the whole flow applied directly, one thread; each symbol's
  // events with the shard-wide seq zeroed.
  std::vector<std::vector<Event>> want(symbols);
  {
    Eng ref(symbols, RiskLimits{});
    EventSink sink;
    sink.events.reserve(msgs.size() * 3);
    for (const Message& m : msgs) ref.apply(m, sink);
    for (Event e : sink.events) {
      e.seq = 0;
      want[e.symbol].push_back(e);
    }
  }

  std::vector<Producer> prod(P);
  for (size_t i = 0; i < msgs.size(); ++i) prod[msgs[i].symbol % P].idx.push_back(i);
  for (auto& p : prod) p.out.reserve(p.idx.size() * 3);
  const uint64_t overhead = timer_overhead_ns();

  Eng eng(symbols, RiskLimits{});
  MutexHandoff<Eng> mh(eng);
  RingHandoff<Eng> rh(eng, P, a.capacity, wait);
  mh.sink().events.reserve(1024);
  rh.sink().events.reserve(1024);

  const double period_ns = a.rate > 0 ? 1e9 / a.rate : 0;
  std::atomic<size_t> ready{0};
  std::atomic<bool> go{false}, stop{false};
  Clock::time_point t0, deadline = Clock::time_point::max();

  auto due = [&](size_t i) {
    return t0 + std::chrono::nanoseconds(static_cast<int64_t>(static_cast<double>(i) * period_ns));
  };
  auto wait_until = [&](Clock::time_point t) {
    Backoff b(ring ? wait : Wait::SpinYield);
    while (Clock::now() < t) b.pause();
  };

  auto mutex_producer = [&](Producer& p) {
    ready.fetch_add(1);
    while (!go.load(std::memory_order_acquire)) cpu_relax();
    for (size_t i : p.idx) {
      if (Clock::now() >= deadline) break;
      Clock::time_point intended{};
      if (period_ns > 0) {
        intended = due(i);
        wait_until(intended);
      }
      const auto ts = Clock::now();
      const uint64_t waited = mh.submit<Clock>(msgs[i], p.out, ts);
      const auto td = Clock::now();
      p.rtt.record(ns_between(ts, td));
      p.response.record(ns_between(period_ns > 0 ? std::min(intended, ts) : ts, td));
      p.lock_wait.record(waited);
      p.lock_wait_total_ns += waited;
      p.contended += waited > 0;
      ++p.completed;
    }
    p.finished = Clock::now();
  };

  auto ring_producer = [&](size_t me) {
    Producer& p = prod[me];
    const size_t n = p.idx.size(), W = a.window;
    std::vector<Clock::time_point> sub(W), intended(W);
    ready.fetch_add(1);
    while (!go.load(std::memory_order_acquire)) cpu_relax();
    size_t sent = 0, done = 0;
    Backoff b(wait);
    HandoffResponse r;
    bool open = true;  // still submitting
    while (done < sent || (open && sent < n)) {
      bool progressed = false;
      if (open && Clock::now() >= deadline) open = false;
      if (open && sent < n && sent - done < W) {
        const size_t i = p.idx[sent];
        const auto now = Clock::now();
        const auto d = period_ns > 0 ? due(i) : now;
        if (now >= d && rh.try_submit(me, HandoffRequest{sent, msgs[i]})) {
          sub[sent % W] = now;
          intended[sent % W] = d;
          ++sent;
          progressed = true;
        }
      }
      while (rh.try_poll(me, r)) {
        p.out.insert(p.out.end(), r.events, r.events + r.n);
        if (r.last) {
          const auto td = Clock::now();
          p.rtt.record(ns_between(sub[r.tag % W], td));
          p.response.record(ns_between(intended[r.tag % W], td));
          ++done;
        }
        progressed = true;
      }
      if (progressed) {
        b.reset();
      } else {
        b.pause();
      }
    }
    p.completed = done;
    p.finished = Clock::now();
  };

  double load_before[3] = {-1, -1, -1}, load_after[3] = {-1, -1, -1};
  getloadavg(load_before, 3);
  const Usage u0 = usage_now();

  std::vector<std::thread> threads;
  std::thread consumer;
  if (ring) consumer = std::thread([&] { rh.consume(stop); });
  for (size_t k = 0; k < P; ++k) {
    if (ring)
      threads.emplace_back(ring_producer, k);
    else
      threads.emplace_back(mutex_producer, std::ref(prod[k]));
  }
  while (ready.load() < P) std::this_thread::yield();
  t0 = Clock::now() + std::chrono::milliseconds(1);
  if (a.seconds > 0)
    deadline = t0 + std::chrono::nanoseconds(static_cast<int64_t>(a.seconds * 1e9));
  go.store(true, std::memory_order_release);
  for (auto& t : threads) t.join();
  stop.store(true, std::memory_order_release);
  if (ring) consumer.join();

  const Usage u1 = usage_now();
  getloadavg(load_after, 3);

  Clock::time_point t_end = t0;
  LatencyHistogram rtt, response, lock_wait;
  uint64_t contended = 0, lock_wait_total = 0, events = 0;
  size_t completed = 0;
  // A symbol's events all sit with its one producer, in order: each must be
  // the reference's events for that symbol, or (cut short) a prefix of them.
  std::vector<size_t> seen(symbols, 0);
  bool match = true;
  for (auto& p : prod) {
    completed += p.completed;
    for (Event e : p.out) {
      e.seq = 0;
      const size_t k = seen[e.symbol]++;
      if (k >= want[e.symbol].size() || std::memcmp(&e, &want[e.symbol][k], sizeof e) != 0)
        match = false;
    }
    t_end = std::max(t_end, p.finished);
    rtt.merge(p.rtt);
    response.merge(p.response);
    lock_wait.merge(p.lock_wait);
    contended += p.contended;
    lock_wait_total += p.lock_wait_total_ns;
    events += p.out.size();
  }
  const bool complete = completed == msgs.size();
  if (complete) {
    for (size_t s = 0; s < symbols; ++s) match = match && seen[s] == want[s].size();
  }
  const double seconds = static_cast<double>(ns_between(t0, t_end)) * 1e-9;
  const double cpu = (u1.user - u0.user) + (u1.sys - u0.sys);

  std::string j = "{";
  auto kv = [&](const char* k, const std::string& v, bool last = false) {
    j += "\"";
    j += k;
    j += "\": " + v + (last ? "" : ", ");
  };
  auto str = [](const std::string& s) { return "\"" + s + "\""; };
  auto num = [](double v) {
    char b[64];
    std::snprintf(b, sizeof b, "%.6g", v);
    return std::string(b);
  };
  kv("mode", str(a.mode));
  kv("wait", str(ring ? a.wait : std::string("futex")));
  kv("producers", std::to_string(P));
  kv("window", std::to_string(a.window));
  kv("capacity", std::to_string(ring ? a.capacity : 0));
  kv("rate", num(a.rate));
  kv("closed_loop", a.rate > 0 ? "false" : "true");
  kv("input", str(a.input));
  kv("messages", std::to_string(msgs.size()));
  kv("completed", std::to_string(completed));
  kv("complete", complete ? "true" : "false");
  kv("seconds_cap", num(a.seconds));
  kv("symbols", std::to_string(symbols));
  kv("events", std::to_string(events));
  kv("results_match", match ? "true" : "false");
  kv("seconds", num(seconds));
  kv("orders_per_sec", num(static_cast<double>(completed) / seconds));
  kv("rtt_ns", hist_json(rtt));
  kv("response_ns", hist_json(response));
  if (!ring) {
    char b[256];
    std::snprintf(
        b, sizeof b,
        "{\"contended_frac\": %.6f, \"total_ns\": %llu, \"share_of_producer_time\": %.6f, "
        "\"hist_ns\": ",
        static_cast<double>(contended) / static_cast<double>(std::max<size_t>(completed, 1)),
        static_cast<unsigned long long>(lock_wait_total),
        static_cast<double>(lock_wait_total) * 1e-9 / (seconds * static_cast<double>(P)));
    kv("lock_wait", std::string(b) + hist_json(lock_wait) + "}");
  }
  kv("cpu_seconds", num(cpu));
  kv("cpu_cores_busy", num(cpu / seconds));
  kv("ctx_switches", "{\"voluntary\": " + std::to_string(u1.nvcsw - u0.nvcsw) +
                         ", \"involuntary\": " + std::to_string(u1.nivcsw - u0.nivcsw) + "}");
  kv("timer_overhead_ns", std::to_string(overhead));
  kv("nproc", std::to_string(std::thread::hardware_concurrency()));
  kv("load_avg_before",
     "[" + num(load_before[0]) + ", " + num(load_before[1]) + ", " + num(load_before[2]) + "]");
  kv("load_avg_after",
     "[" + num(load_after[0]) + ", " + num(load_after[1]) + ", " + num(load_after[2]) + "]");
  kv("commit", str(a.commit), true);
  j += "}\n";

  if (a.json == "-") {
    std::fputs(j.c_str(), stdout);
  } else {
    std::ofstream f(a.json);
    f << j;
  }
  std::fprintf(stderr,
               "%s/%s P=%zu W=%zu rate=%.0f: %.0f orders/s, rtt p50 %llu p99 %llu p99.9 %llu max "
               "%llu ns%s\n",
               a.mode.c_str(), ring ? a.wait.c_str() : "futex", P, a.window, a.rate,
               static_cast<double>(completed) / seconds,
               static_cast<unsigned long long>(rtt.percentile(50)),
               static_cast<unsigned long long>(rtt.percentile(99)),
               static_cast<unsigned long long>(rtt.percentile(99.9)),
               static_cast<unsigned long long>(rtt.max()), match ? "" : "  RESULTS DIFFER");
  return match ? 0 : 1;
}
