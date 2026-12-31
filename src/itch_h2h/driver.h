// The ITCH head-to-head's driver (bench/predictions/2026-12-30-itch-h2h.md): this repo's
// ITCH handler against one CppTrader arm on the same day file. One binary per baseline
// (the baseline's sources define global names, so two cannot share a program); this repo's
// arm is compiled into each, so a pair of processes compared with each other comes from
// one binary and one set of compiler flags.
//
//   itch_h2h_<b> --mode info   --json OUT
//   itch_h2h_<b> --mode synth  --events N --out DAY --json OUT   (a made-up day: no market data)
//   itch_h2h_<b> --mode parity --input DAY --json OUT [--every N] [--reuse]
//   itch_h2h_<b> --mode time   --arm ours|base --input DAY --json OUT [--reuse] [--blind]
//                [--passes 5] [--warmup 1] [--cpu 2] [--order-cap N --level-cap N --ref-log2 B]
//
// DAY is the file as Nasdaq serves it (.gz, inflated in memory) or already inflated (mapped
// read-only-in-effect: private, so a write by either arm cannot reach the file).
//
// One arm per timed process. A pass is the whole file through one arm in one call, from
// the first byte to the last; the clock (steady_clock) is read just before and just after
// that call. State is built before the clock starts: a fresh handler of ours, a fresh
// baseline, or with --reuse the baseline of the pass before, emptied through its public
// API. With --blind no time is written anywhere, nor anything that grows with one
// (context switches): counts, digests and page-fault counts only.
//
// Aggregates only: nothing per stock or per order is written (DECISIONS.md D11).
#pragma once

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/utsname.h>
#include <unistd.h>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

#include <algorithm>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "itch/fillgrade_synth.h"
#include "itch/load.h"
#include "itch_h2h/ours_arm.h"
#include "itch_h2h/parity.h"
#include "itch_h2h/view.h"

#ifndef ITCH_H2H_BUILD_TYPE
#define ITCH_H2H_BUILD_TYPE "unknown"
#endif
#ifndef ITCH_H2H_COMPILER
#define ITCH_H2H_COMPILER "unknown"
#endif
#ifndef ITCH_H2H_CXX_FLAGS
#define ITCH_H2H_CXX_FLAGS ""
#endif
#ifndef ITCH_H2H_CXX_FLAGS_CONFIG
#define ITCH_H2H_CXX_FLAGS_CONFIG ""
#endif
#ifndef ITCH_H2H_IPO
#define ITCH_H2H_IPO 0
#endif
#ifndef ITCH_H2H_CPPTRADER_COMMIT
#define ITCH_H2H_CPPTRADER_COMMIT ""
#endif

namespace itch_h2h {

struct Args {
  std::string mode, arm = "ours", input, json, out;
  bool blind = false, reuse = false;
  int passes = 5, warmup = 1, cpu = 2;
  uint64_t every = 1000000;
  uint64_t events = 0;  // --mode synth
  itch::Config cfg;
};

[[noreturn]] inline void die(const std::string& m) {
  std::fprintf(stderr, "itch_h2h: %s\n", m.c_str());
  std::printf("RESULT itch_h2h ok=0 error=\"%s\"\n", m.c_str());
  std::exit(1);
}

inline std::string json_str(const std::string& v) {
  std::string o = "\"";
  for (char c : v) {
    if (c == '"' || c == '\\') {
      o += '\\';
      o += c;
    } else if (static_cast<unsigned char>(c) < 0x20) {
      o += ' ';
    } else {
      o += c;
    }
  }
  return o + "\"";
}

// A small JSON writer: obj()/arr() nest, end() closes, the rest write one member.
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
  Json& inum(const std::string& key, int64_t v) { return raw(key, std::to_string(v)); }
  Json& boolean(const std::string& key, bool v) { return raw(key, v ? "true" : "false"); }
  Json& hex(const std::string& key, uint64_t v) {
    char b[32];
    std::snprintf(b, sizeof b, "\"%016" PRIx64 "\"", v);
    return raw(key, b);
  }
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

inline std::string read_text(const char* path) {
  std::ifstream f(path);
  std::stringstream ss;
  ss << f.rdbuf();
  return ss.str();
}

inline std::string trimmed(std::string s) {
  while (!s.empty() && (s.back() == '\n' || s.back() == ' ' || s.back() == '\t')) s.pop_back();
  size_t i = 0;
  while (i < s.size() && (s[i] == ' ' || s[i] == '\t')) ++i;
  return s.substr(i);
}

// kB of a /proc/meminfo line, 0 where there is no such file or line.
inline uint64_t meminfo_kb(const char* name) {
  std::istringstream mi(read_text("/proc/meminfo"));
  for (std::string line; std::getline(mi, line);) {
    const size_t c = line.find(':');
    if (c != std::string::npos && line.substr(0, c) == name)
      return std::strtoull(line.c_str() + c + 1, nullptr, 10);
  }
  return 0;
}

inline void host_json(Json& j) {
  std::string model;
  std::istringstream ci(read_text("/proc/cpuinfo"));
  for (std::string line; std::getline(ci, line);) {
    const size_t c = line.find(':');
    if (c == std::string::npos) continue;
    if (trimmed(line.substr(0, c)) == "model name" && model.empty())
      model = c + 2 <= line.size() ? line.substr(c + 2) : "";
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
      .str("kernel", kernel)
      .str("os", os)
      .num("nproc", static_cast<uint64_t>(sysconf(_SC_NPROCESSORS_ONLN)))
      .num("mem_total_kb", meminfo_kb("MemTotal"))
      .end();
}

template <class Base>
void build_json(Json& j, const char* binary) {
  j.obj("build")
      .str("binary", binary)
      .str("base", Base::kName)
      .str("view", view_name(Base::kView))
      .str("type", ITCH_H2H_BUILD_TYPE)
      .str("compiler", ITCH_H2H_COMPILER)
      .str("cxx_flags", ITCH_H2H_CXX_FLAGS)
      .str("cxx_flags_config", ITCH_H2H_CXX_FLAGS_CONFIG)
      .num("cplusplus", static_cast<uint64_t>(__cplusplus))
      .boolean("ipo", ITCH_H2H_IPO != 0)
      .boolean("one_binary_both_arms", true)
      .str("cpptrader_commit", ITCH_H2H_CPPTRADER_COMMIT)
#if defined(ITCH_H2H_STANDIN)
      .boolean("standin", true)  // tests/itch_h2h_fake, not CppTrader: never a result
#else
      .boolean("standin", false)
#endif
      .end();
}

struct Usage {
  uint64_t minflt = 0, majflt = 0, nvcsw = 0, nivcsw = 0;
};
inline Usage usage() {
  Usage u;
  rusage r{};
  if (getrusage(RUSAGE_SELF, &r) == 0) {
    u.minflt = static_cast<uint64_t>(r.ru_minflt);
    u.majflt = static_cast<uint64_t>(r.ru_majflt);
    u.nvcsw = static_cast<uint64_t>(r.ru_nvcsw);
    u.nivcsw = static_cast<uint64_t>(r.ru_nivcsw);
  }
  return u;
}
inline uint64_t maxrss_kb() {
  rusage r{};
  if (getrusage(RUSAGE_SELF, &r) != 0) return 0;
#if defined(__APPLE__)
  return static_cast<uint64_t>(r.ru_maxrss) / 1024;  // bytes there
#else
  return static_cast<uint64_t>(r.ru_maxrss);
#endif
}

inline bool pin(int cpu) {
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

inline uint64_t wall_ns() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                   std::chrono::steady_clock::now().time_since_epoch())
                                   .count());
}

// The day in memory: inflated from .gz into a vector, or an inflated file mapped private.
struct Input {
  const uint8_t* data = nullptr;
  size_t size = 0;
  bool gz = false, mapped = false;
  std::vector<uint8_t> owned;
  Input() = default;
  Input(const Input&) = delete;
  Input& operator=(const Input&) = delete;
  ~Input() {
    if (mapped && data != nullptr) munmap(const_cast<uint8_t*>(data), size);
  }
};

inline void load_input(const std::string& path, Input& in) {
  if (path.empty()) die("--input is required");
  unsigned char magic[2] = {0, 0};
  {
    std::FILE* f = std::fopen(path.c_str(), "rb");
    if (f == nullptr) die("cannot open " + path);
    const size_t got = std::fread(magic, 1, 2, f);
    std::fclose(f);
    if (got != 2) die("input is shorter than one frame");
  }
  in.gz = magic[0] == 0x1f && magic[1] == 0x8b;
  if (in.gz) {
    std::string err;
    if (!itch::load(path, in.owned, err)) die(err);
    in.data = in.owned.data();
    in.size = in.owned.size();
    return;
  }
  const int fd = open(path.c_str(), O_RDONLY);
  if (fd < 0) die("cannot open " + path);
  struct stat st{};
  if (fstat(fd, &st) != 0 || st.st_size <= 0) die("cannot stat " + path);
  int flags = MAP_PRIVATE;
#if defined(MAP_POPULATE)
  flags |= MAP_POPULATE;
#endif
  void* p = mmap(nullptr, static_cast<size_t>(st.st_size), PROT_READ | PROT_WRITE, flags, fd, 0);
  close(fd);
  if (p == MAP_FAILED) die("cannot map " + path);
  in.data = static_cast<const uint8_t*>(p);
  in.size = static_cast<size_t>(st.st_size);
  in.mapped = true;
}

inline void scan_json(Json& j, const Input& in, const Scan& sc) {
  j.obj("input")
      .boolean("gz", in.gz)
      .boolean("mapped", in.mapped)
      .num("bytes", in.size)
      .num("messages", sc.frames.messages)
      .num("unknown", sc.frames.unknown)
      .num("bad_length", sc.frames.bad_length)
      .num("trailing_bytes", sc.trailing_bytes)
      .num("max_locate", sc.max_locate)
      .num("max_ref", sc.max_ref)
      .num("max_price", sc.max_price)
      .num("zero_price", sc.zero_price)
      .num("slices", sc.cut.size());
  j.obj("by_type");
  for (int t = 0; t < 256; ++t)
    if (sc.by_type[static_cast<size_t>(t)] != 0)
      j.num(std::string(1, static_cast<char>(t)), sc.by_type[static_cast<size_t>(t)]);
  j.end().end();
}

inline void digest_json(Json& j, const std::string& key, const Digest& d) {
  j.obj(key)
      .hex("hash", d.hash)
      .num("books", d.books)
      .num("levels", d.levels)
      .num("orders", d.orders)
      .num("shares", d.shares)
      .end();
}

// The L2 variants index fixed arrays by locate and by reference: a day past either size
// would make them write outside the array, so such a day is refused, not run.
template <class Base>
bool within_limits(const Scan& sc) {
  if (Base::kLocateLimit != 0 && sc.max_locate >= Base::kLocateLimit) return false;
  if (Base::kRefLimit != 0 && sc.max_ref >= Base::kRefLimit) return false;
  return true;
}

template <class Base>
bool parity_mode(const Args& a, const Input& in, const Scan& sc, Json& j) {
  const ParityReport rep = parity_run<Base>(in.data, sc, a.cfg, a.reuse);
  j.num("every", a.every)
      .boolean("reuse", a.reuse)
      .num("expected_base_errors", rep.expected_base_errors)
      .boolean("input_unchanged", rep.input_unchanged);
  j.arr("rounds");
  for (const ParityRound& r : rep.rounds) {
    j.obj()
        .boolean("recycled", r.recycled)
        .boolean("recycle_ok", r.recycle_ok)
        .num("checkpoints", r.checkpoints)
        .num("mismatched", r.mismatched)
        .inum("first_mismatch", r.first_mismatch)
        .num("order_mismatches", r.order_mismatches)
        .num("nonempty", r.nonempty)
        .num("peak_orders", r.peak_orders)
        .num("peak_levels", r.peak_levels)
        .num("peak_books", r.peak_books)
        .num("ours_messages", r.ours_messages)
        .num("base_messages", r.base_messages)
        .num("base_errors", r.base_errors);
    digest_json(j, "ours_end", r.ours_end);
    digest_json(j, "base_end", r.base_end);
    if (r.first_mismatch >= 0) {
      // Whole-day totals of both sides where they first differ: counts, nothing per stock.
      digest_json(j, "ours_at_first_mismatch", r.ours_at_first);
      digest_json(j, "base_at_first_mismatch", r.base_at_first);
    }
    j.end();
  }
  j.end();
  j.boolean("parity", rep.ok);
  return rep.ok;
}

template <class Base>
bool time_mode(const Args& a, const Input& in, const Scan& sc, Json& j) {
  const bool is_ours = a.arm == "ours";
  if (!is_ours && a.arm != "base") die("--arm must be ours or base");
  if (a.reuse && (is_ours || !Base::kCanReuse)) die("--reuse needs a baseline that can be reused");
  if (a.reuse && a.warmup < 1) die("--reuse needs a warm-up pass to grow the baseline");
  const bool pinned = pin(a.cpu);
  j.str("arm", a.arm)
      .str("arm_name", is_ours ? "ours" : Base::kName)
      .boolean("reuse", a.reuse)
      .boolean("pinned", pinned)
      .inum("cpu", a.cpu)
      .inum("warmup", a.warmup)
      .num("mem_available_kb_start", meminfo_kb("MemAvailable"));
  if (is_ours)
    j.obj("config")
        .num("order_cap", a.cfg.order_cap)
        .num("level_cap", a.cfg.level_cap)
        .num("ref_log2", a.cfg.ref_log2)
        .end();
  OursArm ours(a.cfg);
  Base base;
  const uint64_t want_errors = expected_base_errors(sc);
  bool ok = true, recycle_ok = true;
  j.arr("passes");
  for (int p = 0; p < a.warmup + a.passes; ++p) {
    // State first, outside the clock.
    bool recycled = false;
    if (is_ours) {
      ours.fresh();
    } else if (a.reuse && p > 0) {
      recycled = true;
      recycle_ok = base.recycle() && recycle_ok;
    } else {
      base.fresh();
    }
    const Usage u0 = usage();
    const uint64_t t0 = wall_ns();
    if (is_ours)
      ours.feed(in.data, in.size);
    else
      base.feed(in.data, in.size);
    const uint64_t t1 = wall_ns();
    const Usage u1 = usage();
    const uint64_t messages = is_ours ? ours.messages() : base.messages() + base.errors();
    const Digest end = is_ours ? digest_of(ours.handler(), Base::kView) : base.digest();
    ok = ok && messages == sc.frames.messages && (is_ours || base.errors() == want_errors);
    j.obj().boolean("timed", p >= a.warmup).boolean("recycled", recycled).num("messages", messages);
    if (!a.blind) j.num("ns", t1 - t0);
    // Context switches grow with a pass's length, so a blind run leaves them out too.
    j.obj("rusage").num("minflt", u1.minflt - u0.minflt).num("majflt", u1.majflt - u0.majflt);
    if (!a.blind) j.num("nvcsw", u1.nvcsw - u0.nvcsw).num("nivcsw", u1.nivcsw - u0.nivcsw);
    j.end();
    digest_json(j, "end", end);
    if (is_ours) {
      const itch::FastHandler& h = ours.handler();
      j.num("order_pool_growths", h.order_pool_growths())
          .num("level_pool_growths", h.level_pool_growths())
          .num("ref_table_growths", h.ref_table_growths())
          .num("ref_table_slots", h.ref_table_slots())
          .num("peak_live", h.counters().peak_live);
    } else {
      j.num("live_orders_end", base.live_orders()).num("errors", base.errors());
    }
    j.end();
  }
  j.end();
  ok = ok && recycle_ok;
  j.boolean("recycle_ok", recycle_ok)
      .num("mem_available_kb_end", meminfo_kb("MemAvailable"))
      .num("maxrss_kb", maxrss_kb());
  return ok;
}

// The made-up day gives every stock one ticker. The repo's reference book (the Python
// converter, which the job's attribution step runs) wants one ticker per stock number, so
// each stock field is rewritten from its message's stock number: S, four letters, spaces.
// No handler here reads the field.
inline void name_stocks(std::vector<uint8_t>& day) {
  size_t pos = 0;
  while (pos + 2 <= day.size()) {
    const size_t len = itch::be16(day.data() + pos);
    if (pos + 2 + len > day.size()) break;
    uint8_t* m = day.data() + pos + 2;
    const uint8_t t = len ? m[0] : uint8_t{0};
    const size_t at = (t == 'R' || t == 'H') ? 11 : (t == 'A' || t == 'F' || t == 'P') ? 24 : 0;
    if (at != 0 && itch::kLength[t] == len) {
      uint32_t loc = itch::be16(m + 1);
      char name[8] = {'S', 'A', 'A', 'A', 'A', ' ', ' ', ' '};
      for (int i = 4; i >= 1; --i) {
        name[i] = static_cast<char>('A' + loc % 26);
        loc /= 26;
      }
      std::memcpy(m + at, name, 8);
    }
    pos += 2 + len;
  }
}

inline Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    const std::string k = argv[i];
    auto val = [&]() -> std::string {
      if (i + 1 >= argc) die(k + " needs a value");
      return argv[++i];
    };
    auto u64 = [&]() -> uint64_t {
      const std::string v = val();
      char* e = nullptr;
      const uint64_t x = std::strtoull(v.c_str(), &e, 10);
      if (v.empty() || *e != 0) die(k + ": not a number: " + v);
      return x;
    };
    if (k == "--mode")
      a.mode = val();
    else if (k == "--arm")
      a.arm = val();
    else if (k == "--input")
      a.input = val();
    else if (k == "--json")
      a.json = val();
    else if (k == "--blind")
      a.blind = true;
    else if (k == "--reuse")
      a.reuse = true;
    else if (k == "--passes")
      a.passes = static_cast<int>(u64());
    else if (k == "--warmup")
      a.warmup = static_cast<int>(u64());
    else if (k == "--cpu")
      a.cpu = static_cast<int>(u64());
    else if (k == "--every")
      a.every = u64();
    else if (k == "--events")
      a.events = u64();
    else if (k == "--out")
      a.out = val();
    else if (k == "--order-cap")
      a.cfg.order_cap = static_cast<uint32_t>(u64());
    else if (k == "--level-cap")
      a.cfg.level_cap = static_cast<uint32_t>(u64());
    else if (k == "--ref-log2")
      a.cfg.ref_log2 = static_cast<uint32_t>(u64());
    else
      die("unknown argument " + k);
  }
  if (a.json.empty()) die("--json is required");
  if (a.passes < 1 || a.passes > 1000 || a.warmup < 0 || a.warmup > 1000)
    die("--passes must be 1..1000 and --warmup 0..1000");
  if (a.cfg.ref_log2 < 4 || a.cfg.ref_log2 > 30) die("--ref-log2 must be 4..30");
  if (a.every == 0) die("--every must be at least 1");
  return a;
}

// Exit codes: 0 done and consistent; 1 usage or input; 2 parity or a count failed;
// 3 the day is past the baseline's fixed array sizes (nothing was run).
template <class Base>
int run(int argc, char** argv, const char* binary) {
  const Args a = parse_args(argc, argv);
  Json j;
  j.obj().str("tool", "itch_h2h").str("mode", a.mode).boolean("blind", a.blind);
  build_json<Base>(j, binary);
  host_json(j);
  int rc = 0;
  std::string note;
  if (a.mode == "info") {
    note = " base=" + std::string(Base::kName);
  } else if (a.mode == "parity" || a.mode == "time") {
    Input in;
    load_input(a.input, in);
    const Scan sc = scan(in.data, in.size, a.mode == "parity" ? a.every : 0);
    scan_json(j, in, sc);
    const bool runs_base = a.mode == "parity" || a.arm == "base";
    const bool fits = within_limits<Base>(sc);
    j.boolean("within_limits", fits);
    if (sc.trailing_bytes != 0) die("input ends inside a frame");
    if (runs_base && !fits) {
      rc = 3;
    } else {
      const bool ok =
          a.mode == "parity" ? parity_mode<Base>(a, in, sc, j) : time_mode<Base>(a, in, sc, j);
      if (!ok) rc = 2;
    }
    note = " messages=" + std::to_string(sc.frames.messages);
    if (a.mode == "time") note += " arm=" + a.arm + " passes=" + std::to_string(a.passes);
  } else if (a.mode == "synth") {
    // A made-up day (itch/fillgrade_synth.h) written as the framed bytes a day file
    // inflates to: the job rehearses every later step on it before it is given a real day.
    if (a.events == 0 || a.out.empty()) die("--mode synth needs --events and --out");
    itch::fg::SynthConfig c;
    c.seed = 7;
    c.stocks = 40;
    c.events = a.events;
    std::vector<uint8_t> day = itch::fg::synthetic_day(c);
    name_stocks(day);
    std::ofstream o(a.out, std::ios::binary);
    o.write(reinterpret_cast<const char*>(day.data()), static_cast<std::streamsize>(day.size()));
    o.close();
    if (!o) die("cannot write " + a.out);
    const Scan sc = scan(day.data(), day.size(), a.every);
    j.obj("input").num("messages", sc.frames.messages).num("bytes", day.size()).end();
    note = " messages=" + std::to_string(sc.frames.messages);
  } else {
    die("--mode must be info, synth, parity or time");
  }
  j.boolean("ok", rc == 0).end();
  std::ofstream f(a.json);
  f << j.text() << "\n";
  f.close();
  if (!f) die("cannot write " + a.json);
  std::printf("RESULT itch_h2h binary=%s mode=%s ok=%d rc=%d reuse=%d blind=%d%s\n", binary,
              a.mode.c_str(), rc == 0 ? 1 : 0, rc, a.reuse ? 1 : 0, a.blind ? 1 : 0, note.c_str());
  return rc;
}

}  // namespace itch_h2h
