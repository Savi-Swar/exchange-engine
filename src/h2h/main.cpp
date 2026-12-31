// book_h2h: this repo's matching core against Liquibook on the same op streams
// (bench/predictions/2026-12-30-book-h2h.md). One arm per process for anything timed; both
// arms are compiled into this one binary, so they share every compiler flag.
//
//   book_h2h --mode parity   --stream bx|flow|phases|ptlike [--input F] --json OUT
//   book_h2h --mode time     --arm ours|map|liquibook --stream ... --json OUT [--blind]
//   book_h2h --mode counters --stream ... --json OUT       (Liquibook build only; untimed)
//   book_h2h --mode classes  --stream ... --json OUT       (stream shape; untimed)
//   book_h2h --mode dump     --stream bx --input DAY.gz --out RECORDS.bin   (converter check)
//   book_h2h_alloc --mode alloc --arm ... --stream ... --json OUT  (counting build; untimed)
//
// Aggregates only: no per-order or per-stock output (D11). The BX stream is mapped here, in
// memory, from the day file (D17); `dump` exists for the Mac's byte-equal check only.
#include <sys/resource.h>
#include <sys/utsname.h>
#include <unistd.h>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <vector>

#include "exchange/engine.h"
#include "h2h/harness.h"
#include "h2h/itch_ops.h"
#include "h2h/ours_arm.h"
#include "h2h/stream.h"
#include "itch/load.h"
#include "itch/tsc.h"

#if defined(H2H_HAVE_LIQUIBOOK)
#include "h2h/liquibook_arm.h"
#endif

#if defined(H2H_COUNT_ALLOC)
namespace h2h_alloc {
uint64_t count();
uint64_t bytes();
}  // namespace h2h_alloc
#endif

#ifndef H2H_BUILD_TYPE
#define H2H_BUILD_TYPE "unknown"
#endif
#ifndef H2H_COMPILER
#define H2H_COMPILER "unknown"
#endif
#ifndef H2H_CXX_FLAGS
#define H2H_CXX_FLAGS ""
#endif
#ifndef H2H_CXX_FLAGS_CONFIG
#define H2H_CXX_FLAGS_CONFIG ""
#endif
#ifndef H2H_LIQUIBOOK_COMMIT
#define H2H_LIQUIBOOK_COMMIT ""
#endif

namespace {

using namespace h2h;

struct Args {
  std::string mode, arm = "ours", stream, input, json, out;
  bool blind = false;
  int passes = 5, warmup = 1, lat_passes = 3, cpu = 2;
  size_t top = 24;
  uint32_t tick = 100;
  uint64_t book_every = 1000000;
  PhaseSpec phase;
  size_t pt_n = 1000000;
  uint64_t pt_seed = 1;
};

[[noreturn]] void die(const std::string& m) {
  std::fprintf(stderr, "book_h2h: %s\n", m.c_str());
  std::printf("RESULT book_h2h ok=0 error=\"%s\"\n", m.c_str());
  std::exit(1);
}

std::string json_str(const std::string& v) {
  std::string o = "\"";
  for (char c : v) {
    if (c == '"' || c == '\\') {
      o += '\\';
      o += c;
    } else if (static_cast<unsigned char>(c) < 0x20) {
      o += c == '\n' ? "\\n" : " ";
    } else {
      o += c;
    }
  }
  return o + "\"";
}

// A flat-ish JSON writer: obj()/end() nest, k() writes a key, values are raw text.
class Json {
 public:
  Json& obj(const std::string& key = "") { return open(key, '{'); }
  Json& arr(const std::string& key = "") { return open(key, '['); }
  Json& end() {
    s_ += close_.back();
    close_.pop_back();
    first_ = false;
    return *this;
  }
  Json& raw(const std::string& key, const std::string& v) {
    sep();
    if (!key.empty()) s_ += json_str(key) + ":";
    s_ += v;
    return *this;
  }
  Json& str(const std::string& key, const std::string& v) { return raw(key, json_str(v)); }
  Json& num(const std::string& key, uint64_t v) { return raw(key, std::to_string(v)); }
  Json& num(const std::string& key, int64_t v) { return raw(key, std::to_string(v)); }
  Json& dbl(const std::string& key, double v) {
    char b[64];
    std::snprintf(b, sizeof b, "%.6g", v);
    return raw(key, b);
  }
  Json& boolean(const std::string& key, bool v) { return raw(key, v ? "true" : "false"); }
  const std::string& text() const { return s_; }

 private:
  Json& open(const std::string& key, char c) {
    sep();
    if (!key.empty()) s_ += json_str(key) + ":";
    s_ += c;
    close_.push_back(c == '{' ? '}' : ']');
    first_ = true;
    return *this;
  }
  void sep() {
    if (!first_) s_ += ',';
    first_ = false;
  }
  std::string s_;
  std::string close_;
  bool first_ = true;
};

std::string read_text(const char* path) {
  std::ifstream f(path);
  std::stringstream ss;
  ss << f.rdbuf();
  return ss.str();
}

std::string trim(std::string s) {
  while (!s.empty() && (s.back() == '\n' || s.back() == ' ' || s.back() == '\t')) s.pop_back();
  size_t i = 0;
  while (i < s.size() && (s[i] == ' ' || s[i] == '\t')) ++i;
  return s.substr(i);
}

void host_json(Json& j) {
  std::string model, flags;
  std::istringstream ci(read_text("/proc/cpuinfo"));
  for (std::string line; std::getline(ci, line);) {
    const size_t c = line.find(':');
    if (c == std::string::npos) continue;
    const std::string key = trim(line.substr(0, c));
    const std::string val = c + 2 <= line.size() ? line.substr(c + 2) : "";
    if (key == "model name" && model.empty()) model = val;
    if (key == "flags" && flags.empty()) flags = " " + val + " ";
  }
  utsname u{};
  std::string kernel;
  if (uname(&u) == 0) kernel = std::string(u.sysname) + " " + u.release + " " + u.machine;
  std::string os;
  std::istringstream osr(read_text("/etc/os-release"));
  for (std::string line; std::getline(osr, line);)
    if (line.rfind("PRETTY_NAME=", 0) == 0) {
      os = line.substr(12);
      os.erase(std::remove(os.begin(), os.end(), '"'), os.end());
    }
  j.obj("host")
      .str("cpu_model", model)
      .boolean("constant_tsc", flags.find(" constant_tsc ") != std::string::npos)
      .boolean("nonstop_tsc", flags.find(" nonstop_tsc ") != std::string::npos)
      .str("clocksource",
           trim(read_text("/sys/devices/system/clocksource/clocksource0/current_clocksource")))
      .str("kernel", kernel)
      .str("os", os)
      .num("nproc", static_cast<uint64_t>(sysconf(_SC_NPROCESSORS_ONLN)))
      .end();
}

void build_json(Json& j) {
  j.obj("build")
      .str("type", H2H_BUILD_TYPE)
      .str("compiler", H2H_COMPILER)
      .str("cxx_flags", H2H_CXX_FLAGS)
      .str("cxx_flags_config", H2H_CXX_FLAGS_CONFIG)
      .boolean("one_binary_both_arms", true)
      .str("liquibook_commit", H2H_LIQUIBOOK_COMMIT)
#if defined(H2H_HAVE_LIQUIBOOK)
      .boolean("liquibook", true)
#else
      .boolean("liquibook", false)
#endif
      .str("stamp", itch::stamp_source())
#if defined(H2H_ABLATE_BUILD)
      .num("ablate", static_cast<uint64_t>(H2H_ABLATE))  // the attribution plan's arm mask
#endif
      .end();
}

struct Usage {
  uint64_t minflt = 0, majflt = 0, nvcsw = 0, nivcsw = 0;
};
Usage usage() {
  Usage u;
  rusage r{};
#if defined(__linux__)
  const int who = RUSAGE_THREAD;
#else
  const int who = RUSAGE_SELF;
#endif
  if (getrusage(who, &r) == 0) {
    u.minflt = static_cast<uint64_t>(r.ru_minflt);
    u.majflt = static_cast<uint64_t>(r.ru_majflt);
    u.nvcsw = static_cast<uint64_t>(r.ru_nvcsw);
    u.nivcsw = static_cast<uint64_t>(r.ru_nivcsw);
  }
  return u;
}
void usage_json(Json& j, const Usage& a, const Usage& b) {
  j.obj("rusage")
      .num("minflt", b.minflt - a.minflt)
      .num("majflt", b.majflt - a.majflt)
      .num("nvcsw", b.nvcsw - a.nvcsw)
      .num("nivcsw", b.nivcsw - a.nivcsw)
      .end();
}

bool pin(int cpu) {
#if defined(__linux__)
  if (cpu < 0) return false;
  cpu_set_t s;
  CPU_ZERO(&s);
  CPU_SET(static_cast<size_t>(cpu), &s);
  return pthread_setaffinity_np(pthread_self(), sizeof s, &s) == 0;
#else
  (void)cpu;
  return false;
#endif
}

// ------------------------------------------------------------------ streams

struct Loaded {
  std::vector<Segment> segs;
  ItchMapStats map;
  RewriteStats rewrite;
  bool mapped = false, rewritten = false;
  uint64_t source_records = 0;
};

Loaded load_stream(const Args& a) {
  Loaded L;
  std::string err;
  if (a.stream == "bx") {
    std::vector<uint8_t> day;
    if (!itch::load(a.input, day, err)) die(err);
    std::vector<Message> recs;
    if (!map_itch(day.data(), day.size(), a.top, a.tick, recs, L.map, err)) die(err);
    L.mapped = true;
    L.source_records = recs.size();
    std::vector<Message> ops = rewrite_common(recs, L.rewrite);
    L.rewritten = true;
    L.segs.push_back({"bx", std::move(ops), true, true});
  } else if (a.stream == "flow" || a.stream == "nq") {
    // nq: the records `--mode dump --stream nq` wrote from the Nasdaq day (the bx path's
    // mapping, streamed), then the same rewrite as bx and flow.
    std::vector<Message> recs;
    if (!load_flow(a.input, recs, err)) die(err);
    L.source_records = recs.size();
    std::vector<Message> ops = rewrite_common(recs, L.rewrite);
    L.rewritten = true;
    L.segs.push_back({a.stream, std::move(ops), true, true});
  } else if (a.stream == "phases") {
    L.segs = make_phases(a.phase);
  } else if (a.stream == "ptlike") {
    L.segs.push_back({"ptlike", make_ptlike(a.pt_n, a.pt_seed), true, true});
  } else {
    die("--stream must be bx, nq, flow, phases or ptlike");
  }
  return L;
}

void stream_json(Json& j, const Args& a, const Loaded& L) {
  j.obj("stream").str("name", a.stream);
  if (a.stream == "bx") j.num("top", static_cast<uint64_t>(a.top)).num("tick", uint64_t{a.tick});
  if (a.stream == "phases")
    j.num("symbols", static_cast<uint64_t>(a.phase.symbols))
        .num("orders", static_cast<uint64_t>(a.phase.orders))
        .num("takers", static_cast<uint64_t>(a.phase.takers))
        .num("seed", a.phase.seed);
  if (a.stream == "ptlike") j.num("n", static_cast<uint64_t>(a.pt_n)).num("seed", a.pt_seed);
  j.num("source_records", L.source_records);
  j.arr("segments");
  for (const Segment& g : L.segs)
    j.obj()
        .str("name", g.name)
        .num("ops", static_cast<uint64_t>(g.ops.size()))
        .boolean("fresh", g.fresh)
        .boolean("timed", g.timed)
        .end();
  j.end();
  if (L.mapped) {
    const ItchMapStats& m = L.map;
    j.obj("itch_map")
        .num("messages", m.messages)
        .num("records", m.records)
        .num("news", m.news)
        .num("cancels", m.cancels)
        .num("replaces", m.replaces)
        .num("takers", m.takers)
        .num("price_off_tick", m.price_off_tick)
        .num("price_out_of_range", m.price_out_of_range)
        .num("replace_as_cancel_new", m.replace_as_cancel_new)
        .num("peak_live", m.peak_live)
        .num("engine_ids_used", m.engine_ids_used)
        .num("symbols", static_cast<uint64_t>(m.symbols))
        .end();
  }
  if (L.rewritten) {
    const RewriteStats& r = L.rewrite;
    j.obj("rewrite")
        .num("in", r.in)
        .num("out", r.out)
        .num("accounts", r.accounts)
        .num("reduce_rewrites", r.reduce_rewrites)
        .num("status_dropped", r.status_dropped)
        .end();
  }
  j.end();
}

// ------------------------------------------------------------------ modes

template <class A>
void time_mode(A& arm, const Args& a, const Loaded& L, Json& j) {
  const bool pinned = pin(a.cpu);
  j.boolean("pinned", pinned).num("cpu", static_cast<int64_t>(a.cpu));
  std::vector<uint8_t> classes;
  const RunHash h = hash_run(arm, L.segs, &classes);
  j.obj("hash")
      .raw("fills", "\"" + std::to_string(h.fills) + "\"")
      .raw("book", "\"" + std::to_string(h.book) + "\"")
      .num("n_fills", h.n_fills)
      .num("resting", h.resting)
      .end();
  j.obj("classes");
  for (size_t c = 0; c < kClasses; ++c) j.num(class_name(c), h.classes[c]);
  j.end();

  const itch::TscRate rate = itch::calibrate(5, 200);
  j.obj("tsc").dbl("residual", rate.residual);
  if (!a.blind) j.dbl("ticks_per_ns", rate.ticks_per_ns);
  j.end();

  for (int w = 0; w < a.warmup; ++w) (void)wall_pass(arm, L.segs);
  j.arr("wall");
  for (int p = 0; p < a.passes; ++p) {
    const Usage u0 = usage();
    const uint64_t q0 = wall_ns();
    const WallPass w = wall_pass(arm, L.segs);
    const uint64_t q1 = wall_ns();
    const Usage u1 = usage();
    j.obj().num("ops", w.ops);
    if (!a.blind) {
      // window_ns: the whole pass (resets and untimed segments included), the span the
      // rusage counters cover; ns: the timed segments only.
      j.num("ns", w.ns)
          .num("window_ns", q1 - q0)
          .dbl("ops_per_s", 1e9 * static_cast<double>(w.ops) / static_cast<double>(w.ns));
      j.arr("segment_ns");
      for (uint64_t s : w.segment_ns) j.num("", s);
      j.end();
    }
    usage_json(j, u0, u1);
    j.end();
  }
  j.end();

  const uint64_t overhead = itch::stamp() ? stamp_overhead() : 0;
  if (!a.blind) j.num("stamp_overhead_ticks", overhead);
  std::vector<uint32_t> ticks;
  j.arr("latency");
  for (int p = 0; p < a.lat_passes; ++p) {
    const Usage u0 = usage();
    latency_pass(arm, L.segs, ticks);
    const Usage u1 = usage();
    if (ticks.size() != classes.size()) die("latency pass and class pass differ in length");
    const std::vector<Quantiles> q = class_quantiles(ticks, classes);
    j.obj().num("ops", static_cast<uint64_t>(ticks.size()));
    usage_json(j, u0, u1);
    j.obj("classes");
    for (size_t c = 0; c < kClasses; ++c) {
      j.obj(class_name(c)).num("n", q[c].n);
      if (!a.blind && q[c].n) {
        auto ns = [&](uint64_t t) { return static_cast<double>(t) / rate.ticks_per_ns; };
        j.dbl("p50_ns", ns(q[c].p50))
            .dbl("p90_ns", ns(q[c].p90))
            .dbl("p99_ns", ns(q[c].p99))
            .dbl("p999_ns", ns(q[c].p999))
            .dbl("max_ns", ns(q[c].max))
            .dbl("mean_ns", q[c].mean / rate.ticks_per_ns)
            .dbl("sum_ns", ns(q[c].sum));
      }
      j.end();
    }
    j.end();
    j.end();
  }
  j.end();
}

#if defined(H2H_HAVE_LIQUIBOOK)
// Untimed: what Liquibook's containers hold when each cancel and replace arrives.
void counters_mode(const Args& a, const Loaded& L, Json& j) {
  LiquibookArm arm;
  const Shape sh = shape_of(L.segs);
  std::vector<uint32_t> walked_c, walked_r, side_c;
  uint64_t not_found = 0;
  for (const Segment& g : L.segs) {
    if (g.fresh) arm.reset(sh.symbols, sh.max_id, sh.news);
    for (const Message& m : g.ops) {
      if (g.timed && (m.kind == MsgKind::Cancel || m.kind == MsgKind::Replace)) {
        const LiquibookArm::CancelScan c = arm.scan_for(m);
        if (c.found) {
          (m.kind == MsgKind::Cancel ? walked_c : walked_r)
              .push_back(static_cast<uint32_t>(c.walked));
          if (m.kind == MsgKind::Cancel) side_c.push_back(static_cast<uint32_t>(c.side_size));
        } else {
          ++not_found;
        }
      }
      arm.apply(m);
    }
  }
  auto dist = [&](const char* key, std::vector<uint32_t>& v) {
    const Quantiles q = exact_quantiles(v);
    j.obj(key)
        .num("n", q.n)
        .dbl("mean", q.mean)
        .num("p50", q.p50)
        .num("p90", q.p90)
        .num("p99", q.p99)
        .num("p999", q.p999)
        .num("max", q.max)
        .end();
  };
  j.obj("liquibook_counters");
  dist("cancel_walked", walked_c);
  dist("replace_walked", walked_r);
  dist("cancel_side_size", side_c);
  j.num("not_resting", not_found).end();
  (void)a;
}
#endif

#if defined(H2H_COUNT_ALLOC)
template <class A>
void alloc_mode(A& arm, const Loaded& L, Json& j) {
  const Shape sh = shape_of(L.segs);
  uint64_t n = 0, bytes = 0, ops = 0;
  for (const Segment& g : L.segs) {
    if (g.fresh) arm.reset(sh.symbols, sh.max_id, sh.news);
    const uint64_t c0 = h2h_alloc::count(), b0 = h2h_alloc::bytes();
    for (const Message& m : g.ops) arm.apply(m);
    if (g.timed) {
      n += h2h_alloc::count() - c0;
      bytes += h2h_alloc::bytes() - b0;
      ops += g.ops.size();
    }
  }
  j.obj("alloc").num("ops", ops).num("allocations", n).num("bytes", bytes).end();
}
#endif

template <class Fn>
void with_arm(const std::string& name, Fn&& fn) {
  if (name == "ours") {
    OursArm<exchange::FastEngine> arm;
    fn(arm);
  } else if (name == "map") {
    OursArm<exchange::MapEngine> arm;
    fn(arm);
#if defined(H2H_HAVE_LIQUIBOOK)
  } else if (name == "liquibook") {
    LiquibookArm arm;
    fn(arm);
#endif
  } else {
    die("unknown arm " + name + " in this build");
  }
}

void write_json(const std::string& path, const Json& j) {
  if (path.empty()) return;
  FILE* f = path == "-" ? stdout : std::fopen(path.c_str(), "w");
  if (!f) die(path + ": cannot write");
  std::fputs(j.text().c_str(), f);
  std::fputc('\n', f);
  if (f != stdout) std::fclose(f);
}

}  // namespace

int main(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    const std::string k = argv[i];
    auto v = [&]() -> std::string {
      if (i + 1 >= argc) die(k + " needs a value");
      return argv[++i];
    };
    if (k == "--mode")
      a.mode = v();
    else if (k == "--arm")
      a.arm = v();
    else if (k == "--stream")
      a.stream = v();
    else if (k == "--input")
      a.input = v();
    else if (k == "--json")
      a.json = v();
    else if (k == "--out")
      a.out = v();
    else if (k == "--blind")
      a.blind = true;
    else if (k == "--passes")
      a.passes = std::atoi(v().c_str());
    else if (k == "--warmup")
      a.warmup = std::atoi(v().c_str());
    else if (k == "--lat-passes")
      a.lat_passes = std::atoi(v().c_str());
    else if (k == "--cpu")
      a.cpu = std::atoi(v().c_str());
    else if (k == "--top")
      a.top = std::strtoull(v().c_str(), nullptr, 10);
    else if (k == "--tick")
      a.tick = static_cast<uint32_t>(std::strtoul(v().c_str(), nullptr, 10));
    else if (k == "--book-every")
      a.book_every = std::strtoull(v().c_str(), nullptr, 10);
    else if (k == "--phase-orders")
      a.phase.orders = std::strtoull(v().c_str(), nullptr, 10);
    else if (k == "--phase-takers")
      a.phase.takers = std::strtoull(v().c_str(), nullptr, 10);
    else if (k == "--phase-symbols")
      a.phase.symbols = std::strtoull(v().c_str(), nullptr, 10);
    else if (k == "--seed")
      a.phase.seed = a.pt_seed = std::strtoull(v().c_str(), nullptr, 10);
    else if (k == "--pt-n")
      a.pt_n = std::strtoull(v().c_str(), nullptr, 10);
    else
      die("unknown argument " + k);
  }
  if (a.passes < 1 || a.lat_passes < 0 || a.warmup < 0) die("bad pass counts");

  if (a.mode == "dump") {
    // --stream bx loads the day whole; --stream nq streams it twice (map_itch_file), for a day
    // too large to hold (the Nasdaq day): the records it writes are what --stream nq reads.
    if ((a.stream != "bx" && a.stream != "nq") || a.out.empty())
      die("dump needs --stream bx or nq, and --out");
    std::string err;
    std::vector<Message> recs;
    ItchMapStats st;
    if (a.stream == "bx") {
      std::vector<uint8_t> day;
      if (!itch::load(a.input, day, err)) die(err);
      if (!map_itch(day.data(), day.size(), a.top, a.tick, recs, st, err)) die(err);
    } else {
      std::deque<std::string> tickers;
      if (!map_itch_file(a.input, a.top, a.tick, recs, st, tickers, err)) die(err);
    }
    FILE* f = std::fopen(a.out.c_str(), "wb");
    if (!f) die(a.out + ": cannot write");
    if (!recs.empty() && std::fwrite(recs.data(), sizeof(Message), recs.size(), f) != recs.size())
      die("short write");
    std::fclose(f);
    std::printf("RESULT book_h2h ok=1 mode=dump stream=%s records=%llu symbols=%zu messages=%llu\n",
                a.stream.c_str(), static_cast<unsigned long long>(recs.size()), st.symbols,
                static_cast<unsigned long long>(st.messages));
    return 0;
  }

  const Loaded L = load_stream(a);
  Json j;
  j.obj().str("tool", "book_h2h").str("mode", a.mode).boolean("blind", a.blind);
  build_json(j);
  host_json(j);
  stream_json(j, a, L);
#if H2H_ABLATE & 32
  {
    // Ablation A6 shares one id table across books: every id must be at most 2^31 and unique
    // across symbols within each fresh run (checked here, untimed, before anything is timed).
    uint64_t top = 0;
    for (const Segment& g : L.segs)
      for (const Message& m : g.ops) top = std::max<uint64_t>(top, m.order_id);
    if (top > (uint64_t{1} << 31)) die("A6: an id above 2^31");
    std::vector<uint8_t> seen(static_cast<size_t>(top) + 1, 0);
    uint64_t ids = 0;
    for (const Segment& g : L.segs) {
      if (g.fresh) std::fill(seen.begin(), seen.end(), uint8_t{0});
      for (const Message& m : g.ops) {
        if (m.kind != MsgKind::New && m.kind != MsgKind::Replace) continue;
        if (seen[static_cast<size_t>(m.order_id)]) die("A6: an id issued twice in one run");
        seen[static_cast<size_t>(m.order_id)] = 1;
        ++ids;
      }
    }
    j.obj("direct_ids").num("max_id", top).num("ids", ids).boolean("unique", true).end();
  }
#endif

  int rc = 0;
  std::string extra;
  if (a.mode == "parity") {
#if defined(H2H_HAVE_LIQUIBOOK)
    const std::string other = a.arm == "ours" ? "liquibook" : a.arm;
#else
    const std::string other = a.arm == "ours" ? "map" : a.arm;
#endif
    OursArm<exchange::FastEngine> ours;
    ParityReport rep;
    with_arm(other, [&](auto& arm) { rep = parity(ours, arm, L.segs, a.book_every); });
    j.obj("parity")
        .str("against", other)
        .boolean("equal", rep.equal)
        .num("ops", rep.ops)
        .num("books_compared", rep.books_compared)
        .num("fills", rep.fills)
        .num("rejects", rep.rejects)
        .num("user_cancels", rep.user_cancels)
        .num("resting_at_end", rep.resting_at_end);
    if (!rep.equal) j.num("first_op", rep.first_op).str("field", rep.field);
    j.end();
    extra = std::string(" against=") + other + " equal=" + (rep.equal ? "1" : "0") +
            " ops=" + std::to_string(rep.ops) + " books=" + std::to_string(rep.books_compared);
    if (!rep.equal) {
      extra += " first_op=" + std::to_string(rep.first_op) + " field=\"" + rep.field + "\"";
      rc = 2;
    }
  } else if (a.mode == "time") {
    j.str("arm", a.arm);
    with_arm(a.arm, [&](auto& arm) { time_mode(arm, a, L, j); });
    extra = " arm=" + a.arm;
  } else if (a.mode == "classes") {
    OursArm<exchange::FastEngine> ours;
    const RunHash h = hash_run(ours, L.segs, nullptr);
    j.obj("classes");
    for (size_t c = 0; c < kClasses; ++c) j.num(class_name(c), h.classes[c]);
    j.end();
#if defined(H2H_HAVE_LIQUIBOOK)
  } else if (a.mode == "counters") {
    counters_mode(a, L, j);
#endif
#if defined(H2H_COUNT_ALLOC)
  } else if (a.mode == "alloc") {
    j.str("arm", a.arm);
    with_arm(a.arm, [&](auto& arm) { alloc_mode(arm, L, j); });
    extra = " arm=" + a.arm;
#endif
  } else {
    die("unknown --mode " + a.mode + " in this build");
  }
  j.end();
  write_json(a.json, j);
  std::printf("RESULT book_h2h ok=%d mode=%s stream=%s%s\n", rc == 0 ? 1 : 0, a.mode.c_str(),
              a.stream.c_str(), extra.c_str());
  return rc;
}
