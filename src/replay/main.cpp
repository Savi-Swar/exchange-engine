// replay: run an input file of Messages through a single-shard engine, write
// the event log, and report throughput and the per-message latency histogram.
//
//   replay <input.bin> [--out events.bin] [--book fast|map] [--repeat N]
//          [--latency] [--json out.json] [--symbols N]
//          [--max-order-qty Q] [--max-notional N] [--max-position P] [--max-open-orders K]
//          [--md] [--loops K]
//
// --md runs the market-data builder after every apply(), as the server does, so
// the timing includes the feed. --loops K replays the input K times as one run;
// pass p adds p x (largest order id + 1) to every order id, as loadgen --loops
// does, so each pass is fresh orders and whatever a pass leaves resting stays:
// the book grows (the soak's workload). The JSON reports the resting orders at
// the end of each run.
//
// Timing: throughput is wall-clock over the whole apply loop (events are
// appended to an in-memory vector; the file write happens after the clock
// stops). Latency is steady_clock around each apply() call; the timer's own
// cost is measured and reported as timer_overhead_ns.
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <vector>

#include "exchange/engine.h"
#include "exchange/histogram.h"
#include "exchange/market_data.h"
#include "exchange/risk.h"
#include "exchange/shard_meta.h"

#ifdef __APPLE__
#include <libproc.h>
#include <pthread.h>
#include <sys/qos.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

using namespace exchange;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string input;
  std::string out;
  std::string json;
  std::string book = "fast";
  int repeat = 1;
  int warmup = 1;
  bool latency = false;
  size_t symbols = 0;
  // Replay a shard's log under the server's ownership rule (symbols it does not
  // serve are UnknownSymbol, as live). Taken from shard.meta beside the input
  // when present (flags must then agree with it), else from --shard/--shards.
  uint32_t shard = 0;
  uint32_t shards = 1;
  bool shard_given = false, shards_given = false, symbols_given = false, id_history_given = false;
  BookConfig book_cfg;  // --id-history N: ids remembered per book (DESIGN.md 14.2)
  RiskLimits risk;  // same flags as exchange_server, so a risk-enabled shard's log replays identically
  bool md = false;
  uint64_t loops = 1;
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: replay <input.bin> [--out events.bin] [--book fast|map] [--repeat N] "
               "[--warmup N] [--latency] [--json out.json] [--symbols N] [--shard I --shards N] "
               "[--md] [--loops K] "
               "[--id-history N (1..2^30)] [--max-order-qty Q] [--max-notional N] "
               "[--max-position P] [--max-open-orders K]\n");
  std::exit(2);
}

// shard.meta beside the input (written by exchange_server) fixes the layout and
// the id history N; any flag that contradicts it is refused rather than
// silently overridden.
void apply_shard_meta(Args& a) {
  const auto slash = a.input.find_last_of('/');
  const std::string dir = slash == std::string::npos ? "." : a.input.substr(0, slash);
  const std::string path = dir + "/" + kShardMetaFile;
  std::string err;
  const auto meta = read_shard_meta(path, err);
  if (!err.empty()) {
    std::fprintf(stderr, "%s\n", err.c_str());
    std::exit(2);
  }
  if (!meta) {
    // A server log (input.bin, or a kept segment input.<base>.bin) without its
    // meta file: the layout is unknown, and assuming one shard would accept
    // another shard's symbols. Demand the flags. Generated flows and fixtures
    // (any other name) are single-shard by construction.
    const std::string name = a.input.substr(slash == std::string::npos ? 0 : slash + 1);
    const bool server_log = name == "input.bin" || (name.rfind("input.", 0) == 0 && name.size() > 10 &&
                                                    name.compare(name.size() - 4, 4, ".bin") == 0);
    if (server_log && !(a.shard_given && a.shards_given)) {
      std::fprintf(stderr,
                   "%s looks like a server log but %s is missing: pass --shard I --shards N "
                   "(and --symbols) for the layout it was written under\n",
                   a.input.c_str(), path.c_str());
      std::exit(2);
    }
    return;
  }
  // id_history 0: a version 1 meta that did not record N; take the flag or default.
  const bool n_recorded = meta->id_history != 0;
  if ((a.shard_given && a.shard != meta->shard) || (a.shards_given && a.shards != meta->shards) ||
      (a.symbols_given && a.symbols != meta->symbols) ||
      (n_recorded && a.id_history_given && a.book_cfg.id_history != meta->id_history)) {
    std::fprintf(stderr,
                 "%s says the log is %s; the flags say shard %u of %u, %zu symbols, id history %zu\n",
                 path.c_str(), meta->describe().c_str(), a.shard, a.shards, a.symbols,
                 a.book_cfg.id_history);
    std::exit(2);
  }
  if (n_recorded && meta->id_history > IdHistory::kMaxN) {
    std::fprintf(stderr, "%s: id_history %llu is above the largest N (2^30)\n", path.c_str(),
                 static_cast<unsigned long long>(meta->id_history));
    std::exit(2);
  }
  a.shard = meta->shard;
  a.shards = meta->shards;
  a.symbols = static_cast<size_t>(meta->symbols);
  if (n_recorded) a.book_cfg.id_history = static_cast<size_t>(meta->id_history);
}

Args parse(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    auto next = [&] {
      if (i + 1 >= argc) usage();
      return std::string(argv[++i]);
    };
    if (s == "--out")
      a.out = next();
    else if (s == "--json")
      a.json = next();
    else if (s == "--book")
      a.book = next();
    else if (s == "--repeat")
      a.repeat = std::atoi(next().c_str());
    else if (s == "--warmup")
      a.warmup = std::atoi(next().c_str());
    else if (s == "--symbols")
      a.symbols = static_cast<size_t>(std::atol(next().c_str())), a.symbols_given = true;
    else if (s == "--shard")
      a.shard = static_cast<uint32_t>(std::atoi(next().c_str())), a.shard_given = true;
    else if (s == "--shards")
      a.shards = static_cast<uint32_t>(std::atoi(next().c_str())), a.shards_given = true;
    else if (s == "--id-history")
      a.book_cfg.id_history = std::strtoull(next().c_str(), nullptr, 10), a.id_history_given = true;
    else if (s == "--max-order-qty")
      a.risk.max_order_qty = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-notional")
      a.risk.max_notional = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-position")
      a.risk.max_position = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-open-orders")
      a.risk.max_open_orders = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--latency")
      a.latency = true;
    else if (s == "--md")
      a.md = true;
    else if (s == "--loops")
      a.loops = std::strtoull(next().c_str(), nullptr, 10);
    else if (s.rfind("--", 0) == 0)
      usage();
    else
      a.input = s;
  }
  if (a.input.empty() || a.repeat < 1 || a.loops < 1) usage();
  if (a.book != "fast" && a.book != "map") usage();
  if (a.shards == 0 || a.shard >= a.shards) usage();
  if (a.book_cfg.id_history == 0 || a.book_cfg.id_history > IdHistory::kMaxN) usage();
  apply_shard_meta(a);
  return a;
}

std::vector<Message> read_input(const std::string& path) {
  std::ifstream f(path, std::ios::binary | std::ios::ate);
  if (!f) {
    std::fprintf(stderr, "cannot open %s\n", path.c_str());
    std::exit(1);
  }
  auto size = static_cast<size_t>(f.tellg());
  if (size % sizeof(Message) != 0) {
    std::fprintf(stderr, "%s: size %zu is not a multiple of %zu\n", path.c_str(), size,
                 sizeof(Message));
    std::exit(1);
  }
  std::vector<Message> msgs(size / sizeof(Message));
  f.seekg(0);
  f.read(reinterpret_cast<char*>(msgs.data()), static_cast<std::streamsize>(size));
  return msgs;
}

// Smallest nonzero difference between consecutive clock reads: the clock's
// effective resolution. On Apple Silicon steady_clock ticks at 24 MHz (41.67 ns),
// so per-message latencies below that are reported as 0 or one tick.
uint64_t clock_resolution_ns() {
  uint64_t best = UINT64_MAX;
  auto prev = Clock::now();
  for (int i = 0; i < 200000; ++i) {
    auto t = Clock::now();
    auto d = static_cast<uint64_t>((t - prev).count());
    if (d > 0 && d < best) best = d;
    prev = t;
  }
  return best == UINT64_MAX ? 0 : best;
}

uint64_t timer_overhead_ns() {
  std::vector<uint64_t> d;
  d.reserve(100000);
  for (int i = 0; i < 100000; ++i) {
    auto t0 = Clock::now();
    auto t1 = Clock::now();
    d.push_back(static_cast<uint64_t>((t1 - t0).count()));
  }
  std::nth_element(d.begin(), d.begin() + 50000, d.end());
  return d[50000];
}

struct RunResult {
  double seconds = 0;
  size_t events = 0;
  size_t trades = 0;
  double pcore_frac = -1;  // share of the run's user CPU time on performance cores; -1 = unknown
  size_t resting = 0;      // orders resting in the books at the end
  size_t md_updates = 0;   // market-data updates built (--md)
  LatencyHistogram hist;
};

// Times `apply` over every message; with latency, also each call.
template <class Apply>
void drive(const std::vector<Message>& msgs, bool latency, RunResult& r, Apply&& apply) {
  if (latency) {
    for (const Message& m : msgs) {
      auto t0 = Clock::now();
      apply(m);
      auto t1 = Clock::now();
      r.hist.record(static_cast<uint64_t>((t1 - t0).count()));
    }
  } else {
    for (const Message& m : msgs) apply(m);
  }
}

// User CPU time of this process, total and on performance cores (Apple
// Silicon; same unit for both). Lets a run show which kind of core it ran on:
// QOS_CLASS_USER_INTERACTIVE asks for a P-core but does not guarantee one.
struct CoreTime {
  uint64_t user = 0;
  uint64_t user_p = 0;
  bool ok = false;
};

CoreTime core_time() {
  CoreTime t;
#ifdef __APPLE__
  rusage_info_v6 ri{};
  if (proc_pid_rusage(getpid(), RUSAGE_INFO_V6, reinterpret_cast<rusage_info_t*>(&ri)) == 0)
    t = {ri.ri_user_time, ri.ri_user_ptime, true};
#endif
  return t;
}

template <class Eng>
RunResult run_once(const std::vector<Message>& msgs, size_t symbols, bool latency, EventSink& sink,
                   const RiskLimits& risk, const BookConfig& cfg, uint32_t shard, uint32_t shards,
                   bool md) {
  // The risk wrapper is always in the path (as in the server) so measured
  // latency includes its per-message cost; with all limits 0 it only tracks.
  RiskEngine<Eng> eng(symbols, risk, cfg);
  // Fresh sink per run (sequence numbers restart at 1), with the event buffer
  // pre-touched so first-touch page faults are not timed.
  sink = EventSink{};
  sink.events.assign(msgs.size() * 2, Event{});
  sink.clear();
  RunResult r;
  MarketDataBuilder mdb(symbols);
  std::vector<MdUpdate> upd;
  upd.reserve(256);
  // The server's per-message path: the engine, then (--md) the feed builder over
  // that message's events.
  // The builder reads each event's owner from the risk layer's span (indexed
  // from the start of the sink; here relative to this message's first event).
  auto feed = [&](const Message& m, size_t before) {
    upd.clear();
    OwnerSpan o = eng.owners();
    if (o.n > 0) o.begin -= before;
    mdb.on_events(m, sink.events.data() + before, sink.events.size() - before, o, upd);
    r.md_updates += upd.size();
  };
  CoreTime c0 = core_time();
  auto start = Clock::now();
  if (shards > 1) {
    drive(msgs, latency, r, [&](const Message& m) {
      const size_t before = sink.events.size();
      eng.clear_owners(before);  // a message the shard rejects leaves no owners
      if (!shard_owns(m.symbol, shard, shards, symbols))
        sink.rejected(m.symbol, m.order_id, RejectReason::UnknownSymbol);
      else
        eng.apply(m, sink);
      if (md) feed(m, before);
    });
  } else if (md) {
    drive(msgs, latency, r, [&](const Message& m) {
      const size_t before = sink.events.size();
      eng.apply(m, sink);
      feed(m, before);
    });
  } else {
    drive(msgs, latency, r, [&](const Message& m) { eng.apply(m, sink); });
  }
  auto end = Clock::now();
  CoreTime c1 = core_time();
  if (c0.ok && c1.ok && c1.user > c0.user)
    r.pcore_frac = static_cast<double>(c1.user_p - c0.user_p) / static_cast<double>(c1.user - c0.user);
  r.seconds = std::chrono::duration<double>(end - start).count();
  r.events = sink.events.size();
  for (const Event& e : sink.events) r.trades += e.type == EventType::Trade;
  for (size_t s = 0; s < symbols; ++s)
    r.resting += eng.engine().book(static_cast<SymbolId>(s)).open_orders();
  return r;
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  std::vector<Message> msgs = read_input(a.input);
  if (a.loops > 1) {
    OrderId id_span = 1;
    for (const Message& m : msgs)
      id_span = std::max({id_span, m.order_id + 1, m.orig_order_id + 1});
    const size_t n = msgs.size();
    msgs.reserve(n * a.loops);
    for (uint64_t p = 1; p < a.loops; ++p)
      for (size_t i = 0; i < n; ++i) {
        Message m = msgs[i];
        const OrderId shift = static_cast<OrderId>(p) * id_span;
        if (m.order_id) m.order_id += shift;
        if (m.orig_order_id) m.orig_order_id += shift;
        msgs.push_back(m);
      }
  }
  size_t symbols = a.symbols;
  if (symbols == 0) {
    for (const Message& m : msgs) symbols = std::max<size_t>(symbols, m.symbol + 1);
    if (symbols == 0) symbols = 1;
  }
#ifdef __APPLE__
  // Ask the scheduler for a performance core; without this the run may land on
  // an efficiency core and the spread between repetitions doubles.
  pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
  uint64_t overhead = a.latency ? timer_overhead_ns() : 0;
  uint64_t resolution = a.latency ? clock_resolution_ns() : 0;

  std::string json = "{\n";
  json += "  \"input\": \"" + a.input + "\",\n";
  json += "  \"book\": \"" + a.book + "\",\n";
  json += "  \"messages\": " + std::to_string(msgs.size()) + ",\n";
  json += "  \"symbols\": " + std::to_string(symbols) + ",\n";
  json += "  \"latency_sampled\": " + std::string(a.latency ? "true" : "false") + ",\n";
  json += "  \"timer_overhead_ns\": " + std::to_string(overhead) + ",\n";
  json += "  \"clock_resolution_ns\": " + std::to_string(resolution) + ",\n";
  json += "  \"warmup_runs\": " + std::to_string(a.warmup) + ",\n";
  json += "  \"md\": " + std::string(a.md ? "true" : "false") + ",\n";
  json += "  \"loops\": " + std::to_string(a.loops) + ",\n";
#ifdef __APPLE__
  json += "  \"qos\": \"user_interactive\",\n";
#else
  json += "  \"qos\": \"none\",\n";
#endif
  json += "  \"runs\": [\n";

  EventSink sink;
  for (int i = 0; i < a.warmup; ++i) {
    if (a.book == "fast")
      run_once<FastEngine>(msgs, symbols, false, sink, a.risk, a.book_cfg, a.shard, a.shards, a.md);
    else
      run_once<MapEngine>(msgs, symbols, false, sink, a.risk, a.book_cfg, a.shard, a.shards, a.md);
  }
  for (int rep = 0; rep < a.repeat; ++rep) {
    RunResult r = a.book == "fast" ? run_once<FastEngine>(msgs, symbols, a.latency, sink, a.risk,
                                                          a.book_cfg, a.shard, a.shards, a.md)
                                   : run_once<MapEngine>(msgs, symbols, a.latency, sink, a.risk,
                                                         a.book_cfg, a.shard, a.shards, a.md);
    double mps = static_cast<double>(msgs.size()) / r.seconds;
    char buf[640];
    std::snprintf(buf, sizeof buf,
                  "    {\"run\": %d, \"seconds\": %.6f, \"msgs_per_sec\": %.0f, \"events\": %zu, "
                  "\"trades\": %zu, \"p50_ns\": %llu, \"p90_ns\": %llu, \"p99_ns\": %llu, "
                  "\"p999_ns\": %llu, \"max_ns\": %llu, \"mean_ns\": %.1f, \"pcore_frac\": %.3f, "
                  "\"resting_orders\": %zu, \"md_updates\": %zu}%s\n",
                  rep, r.seconds, mps, r.events, r.trades,
                  static_cast<unsigned long long>(r.hist.percentile(50)),
                  static_cast<unsigned long long>(r.hist.percentile(90)),
                  static_cast<unsigned long long>(r.hist.percentile(99)),
                  static_cast<unsigned long long>(r.hist.percentile(99.9)),
                  static_cast<unsigned long long>(r.hist.max()), r.hist.mean(), r.pcore_frac,
                  r.resting, r.md_updates, rep + 1 < a.repeat ? "," : "");
    json += buf;
    std::fprintf(stderr, "run %d: %zu msgs in %.3f s = %.0f msgs/s, %zu events, %zu trades, P-core %.2f",
                 rep, msgs.size(), r.seconds, mps, r.events, r.trades, r.pcore_frac);
    if (a.latency)
      std::fprintf(stderr, ", p50 %llu p99 %llu p99.9 %llu max %llu ns",
                   static_cast<unsigned long long>(r.hist.percentile(50)),
                   static_cast<unsigned long long>(r.hist.percentile(99)),
                   static_cast<unsigned long long>(r.hist.percentile(99.9)),
                   static_cast<unsigned long long>(r.hist.max()));
    std::fprintf(stderr, "\n");
  }
  json += "  ]\n}\n";

  if (!a.out.empty()) {
    std::ofstream f(a.out, std::ios::binary);
    f.write(reinterpret_cast<const char*>(sink.events.data()),
            static_cast<std::streamsize>(sink.events.size() * sizeof(Event)));
  }
  if (!a.json.empty()) {
    std::ofstream f(a.json);
    f << json;
  } else {
    std::fputs(json.c_str(), stdout);
  }
  return 0;
}
