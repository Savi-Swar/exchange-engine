// itch_handler: parse a Nasdaq TotalView-ITCH 5.0 file and build every stock's
// L3 book (DESIGN.md 19). The file is loaded (and gunzipped) into memory before
// any timed run, so a run times parsing and books only.
//
//   itch_handler FILE [--levels vector|map] [--repeat K] [--warmup W] [--json OUT]
//                [--max-messages N] [--order-cap N] [--level-cap N] [--ref-log2 B]
//                [--top N | --symbols T1,T2,..]   (books for those stocks only; DECISIONS.md D5)
//   itch_handler FILE --snapshot-tickers T1,T2,.. --snapshot-every N --snapshot-out F
//                [--repr-tick 100 --repr-max-ticks 65536]
//   itch_handler FILE --facts OUT   (the day's shape, aggregates only: DECISIONS.md)
//   itch_handler FILE --truth OUT [--top N | --symbols ..] [--truth-detail CSV]
//                [--truth-seq BIN]   (queue truth check, itch/truth.h; detail and seq
//                                     are per execution: gitignored data/ only)
//
// Without --json the result JSON goes to stdout. Every run uses a fresh handler
// (pools reserved before the clock starts); the counters reported are the last run's,
// and the run fails (exit 2) if two runs disagree on any of them.
#include <algorithm>
#include <array>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <unordered_map>
#include <vector>

#include "itch/handler.h"
#include "itch/load.h"
#include "itch/snapshot.h"
#include "itch/truth.h"

#ifndef ITCH_BUILD_TYPE
#define ITCH_BUILD_TYPE "unknown"
#endif
#ifndef ITCH_COMPILER
#define ITCH_COMPILER "unknown"
#endif

#ifdef __APPLE__
#include <libproc.h>
#include <pthread.h>
#include <sys/qos.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

using namespace itch;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::string input;
  std::string levels = "vector";
  int repeat = 1;
  int warmup = 0;
  std::string json;
  uint64_t max_messages = ~uint64_t{0};
  Config cfg;
  std::vector<std::string> snap_tickers;
  uint32_t top = 0;                  // track the N stocks with the most adds (A + F)
  std::vector<std::string> symbols;  // or these tickers
  uint64_t snap_every = 0;
  std::string snap_out;
  std::string facts;  // --facts OUT
  std::string truth;  // --truth OUT (aggregates)
  std::string
      truth_detail;  // --truth-detail F (one row per execution not on the first order; local only)
  std::string truth_seq;  // --truth-seq F (8 bytes per execution, message order; local only)
  Represent rep{100, 65536};
};

[[noreturn]] void usage(const char* why) {
  std::fprintf(stderr, "itch_handler: %s\n(see the comment at the top of src/itch/main.cpp)\n",
               why);
  std::exit(1);
}

uint64_t to_u64(const char* s, const char* opt) {
  char* end = nullptr;
  const unsigned long long v = std::strtoull(s, &end, 10);
  if (!*s || *end) usage((std::string(opt) + " wants a number").c_str());
  return v;
}

Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string k = argv[i];
    auto val = [&]() -> const char* {
      if (i + 1 >= argc) usage((k + " needs a value").c_str());
      return argv[++i];
    };
    if (k == "--levels")
      a.levels = val();
    else if (k == "--repeat")
      a.repeat = static_cast<int>(to_u64(val(), "--repeat"));
    else if (k == "--warmup")
      a.warmup = static_cast<int>(to_u64(val(), "--warmup"));
    else if (k == "--json")
      a.json = val();
    else if (k == "--max-messages")
      a.max_messages = to_u64(val(), "--max-messages");
    else if (k == "--order-cap")
      a.cfg.order_cap = static_cast<uint32_t>(to_u64(val(), "--order-cap"));
    else if (k == "--level-cap")
      a.cfg.level_cap = static_cast<uint32_t>(to_u64(val(), "--level-cap"));
    else if (k == "--ref-log2")
      a.cfg.ref_log2 = static_cast<uint32_t>(to_u64(val(), "--ref-log2"));
    else if (k == "--snapshot-every")
      a.snap_every = to_u64(val(), "--snapshot-every");
    else if (k == "--snapshot-out")
      a.snap_out = val();
    else if (k == "--repr-tick")
      a.rep.tick = static_cast<uint32_t>(to_u64(val(), "--repr-tick"));
    else if (k == "--repr-max-ticks")
      a.rep.max_ticks = static_cast<uint32_t>(to_u64(val(), "--repr-max-ticks"));
    else if (k == "--facts")
      a.facts = val();
    else if (k == "--truth")
      a.truth = val();
    else if (k == "--truth-detail")
      a.truth_detail = val();
    else if (k == "--truth-seq")
      a.truth_seq = val();
    else if (k == "--top")
      a.top = static_cast<uint32_t>(to_u64(val(), "--top"));
    else if (k == "--snapshot-tickers" || k == "--symbols") {
      auto& dst = k == "--symbols" ? a.symbols : a.snap_tickers;
      std::string s = val();
      size_t p = 0;
      while (p <= s.size()) {
        size_t q = s.find(',', p);
        if (q == std::string::npos) q = s.size();
        if (q > p) dst.push_back(s.substr(p, q - p));
        p = q + 1;
      }
    } else if (!k.empty() && k[0] == '-')
      usage(("unknown option " + k).c_str());
    else if (a.input.empty())
      a.input = k;
    else
      usage("one input file only");
  }
  if (a.input.empty()) usage("no input file");
  if (a.levels != "vector" && a.levels != "map") usage("--levels is vector or map");
  if (a.repeat < 1) usage("--repeat must be at least 1");
  if (a.cfg.ref_log2 < 4 || a.cfg.ref_log2 > 30) usage("--ref-log2 must be in 4..30");
  if (a.top && !a.symbols.empty()) usage("--top or --symbols, not both");
  if (!a.snap_tickers.empty() && (a.snap_out.empty() || a.snap_every == 0))
    usage("--snapshot-tickers needs --snapshot-every N and --snapshot-out FILE");
  return a;
}

struct CoreTime {
  uint64_t user = 0, user_p = 0;
};
CoreTime core_time() {
  CoreTime t;
#ifdef __APPLE__
  rusage_info_v6 ri{};
  if (proc_pid_rusage(getpid(), RUSAGE_INFO_V6, reinterpret_cast<rusage_info_t*>(&ri)) == 0)
    t = {ri.ri_user_time, ri.ri_user_ptime};
#endif
  return t;
}

std::string type_map(const std::array<uint64_t, 256>& a, bool all_bytes) {
  std::string s = "{";
  bool first = true;
  for (int t = 0; t < 256; ++t) {
    if (!a[static_cast<size_t>(t)]) continue;
    if (!all_bytes && kLength[static_cast<size_t>(t)] == 0) continue;
    char key[16];
    if (t > 32 && t < 127 && t != '"' && t != '\\')
      std::snprintf(key, sizeof key, "%c", t);
    else
      std::snprintf(key, sizeof key, "0x%02x", t);
    char buf[64];
    std::snprintf(buf, sizeof buf, "%s\"%s\": %" PRIu64, first ? "" : ", ", key,
                  a[static_cast<size_t>(t)]);
    s += buf;
    first = false;
  }
  return s + "}";
}

std::string counters_json(const Counters& c) {
  char buf[1024];
  std::string s = "{\n";
  std::snprintf(buf, sizeof buf,
                "   \"messages\": %" PRIu64 ", \"bytes\": %" PRIu64 ", \"unknown_types\": %" PRIu64
                ", \"bad_lengths\": %" PRIu64 ",\n",
                c.frames.messages, c.frames.bytes, c.frames.unknown, c.frames.bad_length);
  s += buf;
  s += "   \"by_type\": " + type_map(c.by_type, false) + ",\n";
  s += "   \"unknown_type\": " + type_map(c.unknown_type, true) + ",\n";
  s += "   \"bad_length\": " + type_map(c.bad_length, true) + ",\n";
  s += "   \"unknown_ref\": " + type_map(c.unknown_ref, false) + ",\n";
  s += "   \"duplicate_ref\": " + type_map(c.duplicate_ref, false) + ",\n";
  s += "   \"zero_shares\": " + type_map(c.zero_shares, false) + ",\n";
  std::snprintf(buf, sizeof buf,
                "   \"replace_to_zero\": %" PRIu64 ", \"cancel_to_zero\": %" PRIu64
                ", \"exec_exceeds_remaining\": %" PRIu64 ", \"exec_nonprintable\": %" PRIu64
                ", \"exec_price_differs\": %" PRIu64 ",\n   \"exec_front\": %" PRIu64
                ", \"exec_front_at_best\": %" PRIu64 ", \"locate_mismatch\": %" PRIu64
                ", \"bad_side\": %" PRIu64 ", \"add_without_directory\": %" PRIu64
                ", \"untracked\": %" PRIu64 ",\n   \"first_timestamp_ns\": %" PRIu64
                ", \"last_timestamp_ns\": %" PRIu64 ", \"peak_live_orders\": %u\n  }",
                c.replace_to_zero, c.cancel_to_zero, c.exec_exceeds_remaining, c.exec_nonprintable,
                c.exec_price_differs, c.exec_front, c.exec_front_at_best, c.locate_mismatch,
                c.bad_side, c.add_without_directory, c.untracked, c.first_ts, c.last_ts,
                c.peak_live);
  return s + buf;
}

std::string json_str(const std::string& v) {
  std::string s = "\"";
  for (char ch : v) {
    if (ch == '"' || ch == '\\') s += '\\';
    if (static_cast<unsigned char>(ch) < 0x20) continue;
    s += ch;
  }
  return s + "\"";
}

bool write_file(const std::string& path, const std::string& body) {
  if (path.rfind("/dev/", 0) == 0) {  // /dev/null, /dev/stdout: no temp file
    FILE* f = std::fopen(path.c_str(), "wb");
    if (!f) return false;
    const bool ok = std::fwrite(body.data(), 1, body.size(), f) == body.size();
    return std::fclose(f) == 0 && ok;
  }
  if (path.empty() || path == "-") {
    std::fwrite(body.data(), 1, body.size(), stdout);
    return true;
  }
  const std::string tmp = path + ".tmp";
  FILE* f = std::fopen(tmp.c_str(), "wb");
  if (!f) return false;
  const bool ok = std::fwrite(body.data(), 1, body.size(), f) == body.size();
  if (std::fclose(f) != 0 || !ok) return false;
  return std::rename(tmp.c_str(), path.c_str()) == 0;
}

// Every counter, every field (Counters::operator== is defaulted).
bool same_counters(const Counters& a, const Counters& b) {
  return a == b;
}

template <class H>
std::string end_state_json(const H& h) {
  uint64_t books = 0, levels = 0;
  for (uint32_t loc = 0; loc < 65536; ++loc) {
    const auto& b = h.book(static_cast<uint16_t>(loc));
    const size_t n = b.bids.size() + b.asks.size();
    levels += n;
    books += n ? 1 : 0;
  }
  char buf[512];
  std::snprintf(buf, sizeof buf,
                "{\"live_orders\": %u, \"live_levels\": %u, \"levels_indexed\": %" PRIu64
                ", \"books_not_empty\": %" PRIu64
                ", \"order_pool_growths\": %u, \"level_pool_growths\": %u, \"ref_table_slots\": %zu"
                ", \"ref_table_growths\": %u}",
                h.live_orders(), h.live_levels(), levels, books, h.order_pool_growths(),
                h.level_pool_growths(), h.ref_table_slots(), h.ref_table_growths());
  return buf;
}

// One pass that counts add orders per locate and learns tickers (R, else the add).
struct AddCounter {
  std::vector<uint64_t> adds = std::vector<uint64_t>(65536, 0);
  std::vector<std::array<char, 8>> ticker =
      std::vector<std::array<char, 8>>(65536, std::array<char, 8>{});
  void on(View v) {
    const uint8_t t = v.type();
    const uint16_t l = v.locate();
    if (t == 'R') {
      std::memcpy(ticker[l].data(), StockDirectory{v}.stock(), 8);
    } else if (t == 'A' || t == 'F') {
      ++adds[l];
      if (ticker[l][0] == 0) std::memcpy(ticker[l].data(), AddOrder{v}.stock(), 8);
    }
  }
  void on_unknown(uint8_t) {}
  void on_bad_length(uint8_t) {}
  std::string name(uint16_t l) const {
    size_t n = 8;
    while (n > 0 && (ticker[l][n - 1] == ' ' || ticker[l][n - 1] == 0)) --n;
    return std::string(ticker[l].data(), n);
  }
};

// The locates --top / --symbols choose (empty: every locate). Ranking as the
// converter's --top: most adds first, ties by ticker.
std::vector<uint16_t> chosen_locates(const Args& a, const std::vector<uint8_t>& data,
                                     double& seconds) {
  std::vector<uint16_t> out;
  if (!a.top && a.symbols.empty()) return out;
  const auto t0 = Clock::now();
  AddCounter c;
  FrameStats fs;
  parse(data.data(), data.size(), c, fs, a.max_messages);
  if (a.top) {
    std::vector<uint16_t> ls;
    for (uint32_t l = 0; l < 65536; ++l)
      if (c.adds[l]) ls.push_back(static_cast<uint16_t>(l));
    std::sort(ls.begin(), ls.end(), [&](uint16_t x, uint16_t y) {
      return c.adds[x] != c.adds[y] ? c.adds[x] > c.adds[y] : c.name(x) < c.name(y);
    });
    if (a.top > ls.size()) usage("--top is more than the stocks with add orders");
    out.assign(ls.begin(), ls.begin() + a.top);
  } else {
    for (const auto& t : a.symbols) {
      bool found = false;
      for (uint32_t l = 0; l < 65536 && !found; ++l)
        if ((c.adds[l] || c.ticker[l][0]) && c.name(static_cast<uint16_t>(l)) == t) {
          out.push_back(static_cast<uint16_t>(l));
          found = true;
        }
      if (!found) usage(("--symbols: not in the file: " + t).c_str());
    }
  }
  seconds = std::chrono::duration<double>(Clock::now() - t0).count();
  return out;
}

template <class H>
int snapshots(const Args& a, const std::vector<uint8_t>& data) {
  H h(a.cfg);
  std::string out = "{\n \"tool\": \"itch_handler\",\n \"levels\": \"";
  out += H::kLevels;
  char buf[512];
  std::snprintf(buf, sizeof buf,
                "\",\n \"every\": %" PRIu64 ",\n \"repr_tick\": %u,\n \"repr_max_ticks\": %u,\n",
                a.snap_every, a.rep.tick, a.rep.max_ticks);
  out += buf;
  out += " \"tickers\": [";
  for (size_t i = 0; i < a.snap_tickers.size(); ++i)
    out += (i ? ", " : "") + json_str(a.snap_tickers[i]);
  out += "],\n \"checkpoints\": [\n";
  size_t pos = 0;
  bool first = true;
  const uint64_t end_at = a.max_messages;
  while (true) {
    const uint64_t done = h.counters().frames.messages;
    uint64_t next = (done / a.snap_every + 1) * a.snap_every;
    if (next > end_at) next = end_at;
    pos += h.feed(data.data() + pos, data.size() - pos, next);
    const uint64_t now = h.counters().frames.messages;
    const bool at_end = now == done || now >= end_at || pos >= data.size();
    if (now % a.snap_every != 0 && !at_end) continue;
    // Resolve tickers to locates as they are now (an R or the first add names one).
    std::unordered_map<std::string, int> locate_of;
    for (uint32_t l = 0; l < 65536; ++l) {
      std::string t = h.ticker(static_cast<uint16_t>(l));
      if (!t.empty()) locate_of.emplace(std::move(t), static_cast<int>(l));
    }
    uint64_t unrep = 0;
    std::string syms;
    for (const auto& t : a.snap_tickers) {
      const auto found = locate_of.find(t);
      const int loc = found == locate_of.end() ? -1 : found->second;
      StockSnap s;
      if (loc >= 0) s = snapshot(h, static_cast<uint16_t>(loc), a.rep);
      unrep += s.unrepresented;
      std::snprintf(buf, sizeof buf,
                    "%s    %s: {\"orders\": %" PRIu64 ", \"bid_shares\": %" PRIu64
                    ", \"ask_shares\": %" PRIu64 ", \"bid_levels\": %" PRIu64
                    ", \"ask_levels\": %" PRIu64
                    ", \"best_bid\": %u, \"best_ask\": %u, \"digest\": \"%016" PRIx64
                    "\""
                    ", \"itch_messages\": %" PRIu64 ", \"add_orders\": %" PRIu64 "}",
                    syms.empty() ? "" : ",\n", json_str(t).c_str(), s.orders, s.bid_shares,
                    s.ask_shares, s.bid_levels, s.ask_levels, s.best_bid, s.best_ask, s.digest,
                    loc >= 0 ? h.locate_messages(static_cast<uint16_t>(loc)) : 0,
                    loc >= 0 ? h.locate_adds(static_cast<uint16_t>(loc)) : 0);
      syms += buf;
    }
    std::snprintf(buf, sizeof buf,
                  "%s  {\"messages\": %" PRIu64 ", \"unrepresented_orders\": %" PRIu64
                  ", \"symbols\": {\n",
                  first ? "" : ",\n", now, unrep);
    out += buf;
    out += syms + "\n  }}";
    first = false;
    if (at_end) break;
  }
  out += "\n ],\n \"counters\": " + counters_json(h.counters()) +
         ",\n \"end_state\": " + end_state_json(h) + "\n}\n";
  if (pos != data.size() && h.counters().frames.messages < end_at) {
    std::fprintf(stderr, "itch_handler: file ends inside a message (%zu byte(s) left)\n",
                 data.size() - pos);
    return 1;
  }
  if (!write_file(a.snap_out, out)) {
    std::fprintf(stderr, "itch_handler: cannot write %s\n", a.snap_out.c_str());
    return 1;
  }
  return 0;
}

// --truth: the queue truth check (itch/truth.h, DESIGN.md 19). Aggregates only to
// OUT; --truth-detail (one CSV row per execution not on the first order) and
// --truth-seq (8 bytes per execution) are for the gitignored data/ only.
int truth(const Args& a, const std::vector<uint8_t>& data) {
  double select_s = 0;
  const std::vector<uint16_t> locs = chosen_locates(a, data, select_s);
  using TH = Handler<SortedVecLevels, TruthStudy>;
  auto h = std::make_unique<TH>(a.cfg);
  if (a.top || !a.symbols.empty()) h->track_only(locs);
  h->observer().keep_seq = !a.truth_seq.empty();
  h->feed(data.data(), data.size(), a.max_messages);
  TruthStudy& s = h->observer();
  s.finish();
  if (!a.truth_seq.empty() &&
      !write_file(a.truth_seq, std::string(reinterpret_cast<const char*>(s.seq.data()),
                                           s.seq.size() * sizeof(TruthExec)))) {
    std::fprintf(stderr, "itch_handler: cannot write %s\n", a.truth_seq.c_str());
    return 1;
  }
  char buf[1024];
  if (!a.truth_detail.empty()) {
    std::string out =
        "ts,locate,side,type,printable,price_differs,price_delta,via,crossed,shares,"
        "order_shares,ahead,ahead_shares,level_rank,age_ns,ahead_min_age_ns,"
        "ahead_joined_same_ns,same_none,same_exec,same_cancel,same_delete,same_replace,"
        "later_none,later_exec,later_cancel,later_delete,later_replace\n";
    for (const TruthRow& r : s.rows) {
      std::snprintf(buf, sizeof buf,
                    "%" PRIu64 ",%u,%u,%c,%u,%u,%" PRId64 ",%c,%u,%u,%u,%u,%" PRIu64 ",%u,%" PRIu64
                    ",%" PRIu64 ",%u,%u,%u,%u,%u,%u,%u,%u,%u,%u,%u\n",
                    r.ts, r.locate, r.side, r.type, r.printable, r.price_differs, r.price_delta,
                    r.via ? r.via : '?', r.crossed, r.shares, r.order_shares, r.ahead,
                    r.ahead_shares, r.level_rank, r.age_ns, r.ahead_min_age_ns,
                    r.ahead_joined_same_ns, r.fate_same_ns[0], r.fate_same_ns[1], r.fate_same_ns[2],
                    r.fate_same_ns[3], r.fate_same_ns[4], r.fate_later[0], r.fate_later[1],
                    r.fate_later[2], r.fate_later[3], r.fate_later[4]);
      out += buf;
    }
    if (!write_file(a.truth_detail, out)) {
      std::fprintf(stderr, "itch_handler: cannot write %s\n", a.truth_detail.c_str());
      return 1;
    }
  }
  const TruthCounts& n = s.n;
  const TruthSummary m = s.summarize();
  const Counters& c = h->counters();
  size_t stocks = 0;  // locates with a book message (all of them, or the tracked ones)
  for (uint32_t l = 0; l < 65536; ++l) stocks += h->locate_messages(static_cast<uint16_t>(l)) > 0;
  const size_t slash = a.input.find_last_of('/');
  std::string out = "{\n \"tool\": \"itch_handler --truth\",\n \"input\": {\"name\": " +
                    json_str(slash == std::string::npos ? a.input : a.input.substr(slash + 1));
  std::snprintf(
      buf, sizeof buf,
      "},\n \"tracked\": {\"stocks\": %zu, \"how\": \"%s\"},\n \"messages\": %" PRIu64
      ",\n \"executions\": %" PRIu64 ",\n \"front\": %" PRIu64 ",\n \"front_at_best\": %" PRIu64
      ",\n \"front_not_best\": %" PRIu64 ",\n \"not_front\": %" PRIu64
      ",\n \"crossed_at_exec\": %" PRIu64 ",\n \"unknown_ref_exec\": %" PRIu64 ",\n",
      stocks, a.top ? "top" : (a.symbols.empty() ? "all" : "symbols"), c.frames.messages,
      n.executions, n.front, n.front_at_best, n.front_not_best, n.not_front, n.crossed_at_exec,
      c.unknown_ref[static_cast<uint8_t>('E')] + c.unknown_ref[static_cast<uint8_t>('C')]);
  out += buf;
  const char* kinds[] = {"E", "C_at_displayed", "C_past_displayed", "C_short_of_displayed"};
  out += " \"by_price\": {";
  for (size_t k = 0; k < kPriced; ++k) {
    std::snprintf(buf, sizeof buf, "%s\"%s\": {\"front\": %" PRIu64 ", \"not_front\": %" PRIu64 "}",
                  k ? ", " : "", kinds[k], n.by_priced[1][k], n.by_priced[0][k]);
    out += buf;
  }
  out += "},\n \"c_price_minus_displayed\": {";
  bool first = true;
  for (const auto& [d, v] : n.c_delta) {
    std::snprintf(buf, sizeof buf,
                  "%s\"%" PRId64 "\": {\"front\": %" PRIu64 ", \"not_front\": %" PRIu64 "}",
                  first ? "" : ", ", d, v[1], v[0]);
    out += buf;
    first = false;
  }
  std::snprintf(buf, sizeof buf,
                "},\n \"not_front_classes\": {\"executed_past_displayed_price\": %" PRIu64
                ", \"other\": %" PRIu64
                "},\n \"not_front_detail\": {\n"
                "  \"orders_ahead\": {\"1\": %" PRIu64 ", \"2\": %" PRIu64 ", \"3-5\": %" PRIu64
                ", \"6-10\": %" PRIu64 ", \"11+\": %" PRIu64
                "},\n"
                "  \"level_not_best\": %" PRIu64 ", \"book_locked_or_crossed\": %" PRIu64
                ",\n"
                "  \"session\": {\"before_0930\": %" PRIu64 ", \"0930_1600\": %" PRIu64
                ", \"after_1600\": %" PRIu64
                "},\n"
                "  \"order_joined_by\": {\"A\": %" PRIu64 ", \"F\": %" PRIu64 ", \"U\": %" PRIu64
                ", \"unknown\": %" PRIu64
                "},\n"
                "  \"took_every_displayed_share\": %" PRIu64 ",\n  \"orders_ahead_total\": %" PRIu64
                ",\n",
                m.class_better_hidden_price, m.class_other, m.orders_ahead[0], m.orders_ahead[1],
                m.orders_ahead[2], m.orders_ahead[3], m.orders_ahead[4], m.level_not_best,
                m.crossed, m.session[0], m.session[1], m.session[2], m.via[0], m.via[1], m.via[2],
                m.via[3], m.fully_executed, m.ahead_orders);
  out += buf;
  const char* fates[] = {"none", "executed", "cancelled", "deleted", "replaced"};
  for (int w = 0; w < 2; ++w) {
    const auto& f = w ? m.fate_later : m.fate_same_ns;
    out += w ? "  \"ahead_first_event_later\": {" : "  \"ahead_first_event_same_ns\": {";
    for (size_t k = 0; k < 5; ++k) {
      std::snprintf(buf, sizeof buf, "%s\"%s\": %" PRIu64, k ? ", " : "", fates[k], f[k]);
      out += buf;
    }
    out += "},\n";
  }
  std::snprintf(buf, sizeof buf, "  \"all_ahead_executed_same_ns\": %" PRIu64 "\n }\n}\n",
                m.all_ahead_executed_same_ns);
  out += buf;
  if (!write_file(a.truth, out)) {
    std::fprintf(stderr, "itch_handler: cannot write %s\n", a.truth.c_str());
    return 1;
  }
  return 0;
}

template <class H>
int bench(const Args& a, const std::vector<uint8_t>& data, double load_s, bool gz,
          uint64_t disk_bytes) {
  double select_s = 0;
  const std::vector<uint16_t> tracked = chosen_locates(a, data, select_s);
  struct Run {
    double seconds;
    double pcore_frac;
  };
  std::vector<Run> runs, warmups;  // warm-up passes: timed and reported, not in the figures
  Counters ref_counters{};
  std::string end_state;
  size_t consumed = 0;
  bool mismatch = false;
  // Test hook: ITCH_TEST_DISAGREE=1 alters run 1's counters after its clock stops, so
  // a test can see the disagreement exit (2). Never set in a measurement.
  const char* disagree_env = std::getenv("ITCH_TEST_DISAGREE");
  const bool disagree = disagree_env != nullptr && disagree_env[0] == '1';
  for (int r = 0; r < a.warmup + a.repeat; ++r) {
    auto h = std::make_unique<H>(a.cfg);
    if (!tracked.empty()) h->track_only(tracked);
    const CoreTime c0 = core_time();
    const auto t0 = Clock::now();
    consumed = h->feed(data.data(), data.size(), a.max_messages);
    const auto t1 = Clock::now();
    const CoreTime c1 = core_time();
    const double sec = std::chrono::duration<double>(t1 - t0).count();
    const double pf = c1.user > c0.user ? static_cast<double>(c1.user_p - c0.user_p) /
                                              static_cast<double>(c1.user - c0.user)
                                        : -1.0;
    Counters got = h->counters();
    if (disagree && r == 1) ++got.untracked;
    if (r == 0) {
      ref_counters = got;
      end_state = end_state_json(*h);
    } else if (!same_counters(ref_counters, got)) {
      mismatch = true;
    }
    (r >= a.warmup ? runs : warmups).push_back({sec, pf});
    std::fprintf(stderr, "%s run %d%s: %.4f s, %.1f M msg/s, %.2f ns/msg, P-core share %.2f\n",
                 H::kLevels, r, r < a.warmup ? " (warm-up)" : "", sec,
                 static_cast<double>(h->counters().frames.messages) / sec / 1e6,
                 sec * 1e9 / static_cast<double>(h->counters().frames.messages), pf);
  }
  const Counters& c = ref_counters;
  std::string out = "{\n \"tool\": \"itch_handler\",\n \"levels\": \"";
  out += H::kLevels;
  out += "\",\n \"input\": {\"path\": " + json_str(a.input);
  char buf[1024];
  std::snprintf(buf, sizeof buf,
                ", \"bytes\": %" PRIu64
                ", \"gzip\": %s, \"uncompressed_bytes\": %zu, \"consumed_bytes\": %zu"
                ", \"partial\": %s},\n \"load_seconds\": %.3f,\n",
                disk_bytes, gz ? "true" : "false", data.size(), consumed,
                consumed < data.size() ? "true" : "false", load_s);
  out += buf;
  std::snprintf(buf, sizeof buf,
                " \"config\": {\"order_cap\": %u, \"level_cap\": %u, \"ref_log2\": %u, \"warmup\": "
                "%d, \"repeat\": %d},\n",
                a.cfg.order_cap, a.cfg.level_cap, a.cfg.ref_log2, a.warmup, a.repeat);
  out += buf;
  std::snprintf(buf, sizeof buf,
                " \"tracked\": {\"stocks\": %zu, \"how\": \"%s\", \"select_seconds\": %.3f},\n",
                tracked.size(), a.top ? "top" : (a.symbols.empty() ? "all" : "symbols"), select_s);
  out += buf;
#ifdef __APPLE__
  out += " \"qos\": \"user_interactive\",\n";
#else
  out += " \"qos\": \"none\",\n";
#endif
  out += " \"build\": {\"type\": " + json_str(ITCH_BUILD_TYPE) +
         ", \"compiler\": " + json_str(ITCH_COMPILER) + ", \"version\": " + json_str(__VERSION__) +
#ifdef NDEBUG
         ", \"ndebug\": true},\n";
#else
         ", \"ndebug\": false},\n";
#endif
  auto run_list = [&](const char* key, const std::vector<Run>& rs) {
    out += std::string(" \"") + key + "\": [";
    for (size_t i = 0; i < rs.size(); ++i) {
      const double msgs = static_cast<double>(c.frames.messages);
      std::snprintf(buf, sizeof buf,
                    "%s\n  {\"seconds\": %.6f, \"msgs_per_sec\": %.0f, \"ns_per_msg\": %.3f, "
                    "\"pcore_frac\": %.3f}",
                    i ? "," : "", rs[i].seconds, msgs / rs[i].seconds, rs[i].seconds * 1e9 / msgs,
                    rs[i].pcore_frac);
      out += buf;
    }
    out += rs.empty() ? "],\n" : "\n ],\n";
  };
  run_list("warmup_runs", warmups);
  run_list("runs", runs);
  out += " \"counters\": " + counters_json(c) + ",\n \"end_state\": " + end_state + ",\n";
  out += std::string(" \"runs_agree\": ") + (mismatch ? "false" : "true") + "\n}\n";
  if (!write_file(a.json, out)) {
    std::fprintf(stderr, "itch_handler: cannot write %s\n", a.json.c_str());
    return 1;
  }
  if (mismatch) {
    std::fprintf(stderr, "itch_handler: runs disagree on the counters\n");
    return 2;
  }
  if (consumed < data.size() && c.frames.messages < a.max_messages) {
    std::fprintf(stderr, "itch_handler: file ends inside a message (%zu byte(s) left)\n",
                 data.size() - consumed);
    return 1;
  }
  return 0;
}

// --facts: the day's shape, the numbers DECISIONS.md D2 and D3 rest on. One pass,
// no books; aggregates only (no ticker, no per-stock row).
struct Facts {
  uint64_t refs = 0, ref_min = ~uint64_t{0}, ref_max = 0, ref_lower = 0, last_ref = 0;
  uint64_t adds = 0, off_tick = 0;
  std::vector<uint32_t> lo = std::vector<uint32_t>(65536, ~uint32_t{0});
  std::vector<uint32_t> hi = std::vector<uint32_t>(65536, 0);
  void ref(uint64_t r) {
    ++refs;
    ref_min = std::min(ref_min, r);
    ref_max = std::max(ref_max, r);
    if (refs > 1 && r < last_ref) ++ref_lower;
    last_ref = r;
  }
  void price(uint16_t l, uint32_t p) {
    lo[l] = std::min(lo[l], p);
    hi[l] = std::max(hi[l], p);
    if (p % 100) ++off_tick;
  }
  void on(View v) {
    const uint8_t t = v.type();
    if (t == 'A' || t == 'F') {
      const AddOrder m{v};
      ++adds;
      ref(m.ref());
      price(v.locate(), m.price());
    } else if (t == 'U') {
      const OrderReplace m{v};
      ref(m.new_ref());
      price(v.locate(), m.price());
    }
  }
  void on_unknown(uint8_t) {}
  void on_bad_length(uint8_t) {}
};

int facts(const Args& a, const std::vector<uint8_t>& data) {
  Facts f;
  FrameStats fs;
  parse(data.data(), data.size(), f, fs, a.max_messages);
  std::vector<uint32_t> span;  // per stock with a price: (max - min) in cents
  for (uint32_t l = 0; l < 65536; ++l)
    if (f.hi[l] >= f.lo[l]) span.push_back((f.hi[l] - f.lo[l]) / 100);
  std::sort(span.begin(), span.end());
  auto pct = [&](double q) -> uint32_t {
    if (span.empty()) return 0;
    return span[static_cast<size_t>(q * static_cast<double>(span.size() - 1))];
  };
  // Stocks whose range does not fit the engine's 65,536-tick dense window (no
  // single-stock value is reported).
  const size_t wide = static_cast<size_t>(
      std::count_if(span.begin(), span.end(), [](uint32_t c) { return c > 65536; }));
  char buf[1024];
  std::snprintf(buf, sizeof buf,
                "{\n \"messages\": %" PRIu64 ",\n \"orders_created\": %" PRIu64
                ",\n \"add_orders\": %" PRIu64 ",\n \"ref_min\": %" PRIu64
                ",\n \"ref_max\": %" PRIu64 ",\n \"refs_lower_than_previous\": %" PRIu64
                ",\n \"stocks_with_prices\": %zu,\n \"price_span_cents_p50\": %u"
                ",\n \"price_span_cents_p99\": %u,\n \"stocks_span_over_65536_cents\": %zu"
                ",\n \"orders_off_penny\": %" PRIu64 "\n}\n",
                fs.messages, f.refs, f.adds, f.refs ? f.ref_min : 0, f.ref_max, f.ref_lower,
                span.size(), pct(0.5), pct(0.99), wide, f.off_tick);
  if (!write_file(a.facts, buf)) {
    std::fprintf(stderr, "itch_handler: cannot write %s\n", a.facts.c_str());
    return 1;
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  const Args a = parse_args(argc, argv);
#ifdef __APPLE__
  // Ask for a performance core (not guaranteed; each run reports its P-core share).
  pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
  std::vector<uint8_t> raw, data;
  std::string err;
  const auto t0 = Clock::now();
  if (!read_file(a.input, raw, err)) {
    std::fprintf(stderr, "itch_handler: %s\n", err.c_str());
    return 1;
  }
  const uint64_t disk_bytes = raw.size();
  const bool gz = is_gzip(raw);
  if (gz) {
    if (!gunzip(raw, data, err)) {
      std::fprintf(stderr, "itch_handler: %s: %s\n", a.input.c_str(), err.c_str());
      return 1;
    }
    std::vector<uint8_t>().swap(raw);
  } else {
    data.swap(raw);
  }
  const double load_s = std::chrono::duration<double>(Clock::now() - t0).count();
  if (!a.facts.empty()) return facts(a, data);
  if (!a.truth.empty()) return truth(a, data);
  if (!a.snap_tickers.empty())
    return a.levels == "map" ? snapshots<MapHandler>(a, data) : snapshots<FastHandler>(a, data);
  return a.levels == "map" ? bench<MapHandler>(a, data, load_s, gz, disk_bytes)
                           : bench<FastHandler>(a, data, load_s, gz, disk_bytes);
}
