// itch_fillgrade: Project B's one pass (DECISIONS.md D23-D29). Truth and the seven
// estimators for every hypothetical order of the chosen stocks, on a day of ITCH 5.0.
//
//   itch_fillgrade FILE | --synthetic EVENTS [--synth-seed S] [--synth-stocks N]
//                  --orders CSV [--json OUT] [--seed S] [--stocks N] [--per-stock K]
//                  [--cut-ns T] [--large-tick-only] [--stock-ids CSV] [--synth-names]
//
// --orders writes one row per hypothetical order: per-stock and per-order data, for the
// reduction on the same machine only (scripts/fillgrade_summarize.py); it never goes in
// git, an artifact or a log (D11, D29). --json (stdout without it) holds aggregates only:
// counts, the configuration, the handler's counters. --cut-ns T feeds only the messages
// stamped before T (a nanosecond boundary: the look-ahead test, D26).
//
// D32 (the held-out days): --large-tick-only keeps the large-tick stocks of D26's ranking
// and takes the first N of them; --stock-ids writes one row per chosen stock (its rank,
// the 8 bytes of its symbol in hex, its Market Category byte), per-stock data under the
// same rule as --orders: runner-local, never in git, an artifact or a log. Without these
// flags every output is what it was before them.
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "itch/fillgrade.h"
#include "itch/fillgrade_synth.h"
#include "itch/handler.h"
#include "itch/load.h"

using namespace itch;

namespace {

struct Args {
  std::string input;
  uint64_t synthetic = 0;
  uint64_t synth_seed = 1;
  uint16_t synth_stocks = 60;
  std::string orders;
  std::string json;
  std::string stock_ids;
  bool synth_names = false;
  fg::Config cfg;
  uint64_t cut_ns = 0;
};

[[noreturn]] void usage(const char* why) {
  std::fprintf(stderr,
               "itch_fillgrade: %s\nusage: itch_fillgrade FILE | --synthetic EVENTS "
               "[--synth-seed S] [--synth-stocks N] --orders CSV [--json OUT] [--seed S] "
               "[--stocks N] [--per-stock K] [--cut-ns T] [--large-tick-only] "
               "[--stock-ids CSV] [--synth-names]\n",
               why);
  std::exit(2);
}

uint64_t num(const char* s) {
  char* end = nullptr;
  const unsigned long long v = std::strtoull(s, &end, 10);
  if (!end || *end) usage("not a number");
  return v;
}

Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    const std::string k = argv[i];
    auto next = [&]() -> const char* {
      if (i + 1 >= argc) usage("missing value");
      return argv[++i];
    };
    if (k == "--synthetic")
      a.synthetic = num(next());
    else if (k == "--synth-seed")
      a.synth_seed = num(next());
    else if (k == "--synth-stocks")
      a.synth_stocks = static_cast<uint16_t>(num(next()));
    else if (k == "--orders")
      a.orders = next();
    else if (k == "--json")
      a.json = next();
    else if (k == "--seed")
      a.cfg.seed = num(next());
    else if (k == "--stocks")
      a.cfg.stocks = static_cast<uint32_t>(num(next()));
    else if (k == "--per-stock")
      a.cfg.per_stock = static_cast<uint32_t>(num(next()));
    else if (k == "--cut-ns")
      a.cut_ns = num(next());
    else if (k == "--large-tick-only")
      a.cfg.large_tick_only = true;
    else if (k == "--stock-ids")
      a.stock_ids = next();
    else if (k == "--synth-names")
      a.synth_names = true;
    else if (!k.empty() && k[0] == '-')
      usage(("unknown flag " + k).c_str());
    else
      a.input = k;
  }
  if (a.input.empty() == (a.synthetic == 0)) usage("give FILE or --synthetic EVENTS");
  if (a.orders.empty()) usage("--orders is required");
  if (a.synth_names && !a.synthetic) usage("--synth-names needs --synthetic");
  return a;
}

// Bytes of whole messages stamped before cut (all of them if cut is 0).
size_t prefix_before(const std::vector<uint8_t>& d, uint64_t cut) {
  if (cut == 0) return d.size();
  size_t pos = 0;
  while (pos + 2 <= d.size()) {
    const size_t len = be16(d.data() + pos);
    if (pos + 2 + len > d.size()) break;
    if (len >= 11 && View{d.data() + pos + 2}.timestamp() >= cut) break;
    pos += 2 + len;
  }
  return pos;
}

void write_orders(const std::string& path, const fg::FillGrade& g) {
  FILE* f = std::fopen(path.c_str(), "w");
  if (!f) {
    std::fprintf(stderr, "itch_fillgrade: cannot write %s\n", path.c_str());
    std::exit(1);
  }
  std::fprintf(f, "stock,large_tick,side,t_place,price,mid2_0,level0,c_with_display");
  for (int a = 0; a < fg::kArms; ++a)
    std::fprintf(f, ",%s_state,%s_why,%s_ts,%s_m1,%s_m10,%s_m60", fg::kArmName[a], fg::kArmName[a],
                 fg::kArmName[a], fg::kArmName[a], fg::kArmName[a], fg::kArmName[a]);
  const auto& ages = g.config().ages;
  for (int k = 0; k < fg::kAges; ++k)
    for (int q = 0; q < fg::kQueueArms; ++q) {
      const unsigned long long s = ages[static_cast<size_t>(k)] / fg::kSec;
      const char* n = fg::kArmName[fg::kQueueNone + q];
      std::fprintf(f, ",q%llu_%s_valid,q%llu_%s_err,q%llu_%s_truth,q%llu_%s_level", s, n, s, n, s,
                   n, s, n);
    }
  std::fprintf(f, "\n");
  const auto& large = g.large_tick();
  for (const fg::Hypo& o : g.orders) {
    std::fprintf(f, "%u,%u,%u,%" PRIu64 ",%u,%" PRId64 ",%u,%u", o.stock,
                 static_cast<unsigned>(large[o.stock]), static_cast<unsigned>(o.side), o.t_place,
                 o.price, o.mid2_0, o.level0, static_cast<unsigned>(o.c_with_display));
    for (const fg::ArmOut& r : o.arm)
      std::fprintf(f, ",%u,%s,%" PRIu64 ",%" PRId64 ",%" PRId64 ",%" PRId64,
                   static_cast<unsigned>(r.state), fg::kWhyName[r.why], r.ts, r.mid2[0], r.mid2[1],
                   r.mid2[2]);
    for (const auto& age : o.qs)
      for (const fg::QueueSample& s : age)
        std::fprintf(f, ",%u,%.6g,%u,%u", static_cast<unsigned>(s.valid),
                     static_cast<double>(s.err), s.truth, s.level);
    std::fprintf(f, "\n");
  }
  if (std::fclose(f) != 0) {
    std::fprintf(stderr, "itch_fillgrade: write error on %s\n", path.c_str());
    std::exit(1);
  }
}

// D32: one row per chosen stock, by rank. The symbol is the Stock Directory's 8 bytes in
// hex (no quoting to get wrong); the category is the byte's number. Runner-local only.
template <class H>
void write_stock_ids(const std::string& path, const H& h, const fg::FillGrade& g) {
  FILE* f = std::fopen(path.c_str(), "w");
  if (!f) {
    std::fprintf(stderr, "itch_fillgrade: cannot write %s\n", path.c_str());
    std::exit(1);
  }
  std::fprintf(f, "stock,symbol_hex,market_category\n");
  const auto& locs = g.chosen_locates_runner_local();
  for (size_t r = 0; r < locs.size(); ++r) {
    std::string name = h.ticker(locs[r]);
    name.resize(8, ' ');
    std::fprintf(f, "%zu,", r);
    for (const char ch : name)
      std::fprintf(f, "%02x", static_cast<unsigned>(static_cast<uint8_t>(ch)));
    std::fprintf(f, ",%u\n", static_cast<unsigned>(g.market_category_by_rank(r)));
  }
  if (std::fclose(f) != 0) {
    std::fprintf(stderr, "itch_fillgrade: write error on %s\n", path.c_str());
    std::exit(1);
  }
}

std::string json_meta(const Args& a, size_t bytes_fed, uintmax_t file_bytes, const Counters& c,
                      const fg::FillGrade& g) {
  const fg::Counts& n = g.n;
  const fg::Config& cfg = g.config();
  uint64_t unknown_ref = 0, duplicate_ref = 0, zero_shares = 0;
  for (int t = 0; t < 256; ++t) {
    unknown_ref += c.unknown_ref[static_cast<size_t>(t)];
    duplicate_ref += c.duplicate_ref[static_cast<size_t>(t)];
    zero_shares += c.zero_shares[static_cast<size_t>(t)];
  }
  const uint64_t anomalies = c.frames.unknown + c.frames.bad_length + c.replace_to_zero +
                             c.exec_exceeds_remaining + c.locate_mismatch + c.bad_side +
                             unknown_ref + duplicate_ref + zero_shares;
  std::string name = a.input;
  if (const size_t slash = name.find_last_of('/'); slash != std::string::npos)
    name = name.substr(slash + 1);
  char buf[4096];
  std::string s = "{\n  \"tool\": \"itch_fillgrade\",\n";
  if (a.synthetic) {
    std::snprintf(buf, sizeof buf,
                  "  \"input\": {\"synthetic_events\": %" PRIu64 ", \"synth_seed\": %" PRIu64
                  ", \"synth_stocks\": %u},\n",
                  a.synthetic, a.synth_seed, static_cast<unsigned>(a.synth_stocks));
    s += buf;
  } else {
    s += "  \"input\": {\"name\": \"" + name + "\", \"bytes\": " + std::to_string(file_bytes) +
         "},\n";
  }
  std::snprintf(buf, sizeof buf,
                "  \"config\": {\"seed\": %" PRIu64
                ", \"stocks\": %u, \"per_stock\": %u, "
                "\"min_bid\": %u, \"window_start_ns\": %" PRIu64 ", \"window_end_ns\": %" PRIu64
                ", \"place_start_ns\": %" PRIu64 ", \"place_end_ns\": %" PRIu64
                ", \"cutoff_ns\": %" PRIu64 ", \"cut_ns\": %" PRIu64 "%s},\n",
                cfg.seed, cfg.stocks, cfg.per_stock, cfg.min_bid, cfg.window_start, cfg.window_end,
                cfg.place_start, cfg.place_end, cfg.cutoff, a.cut_ns,
                cfg.large_tick_only ? ", \"large_tick_only\": true" : "");
  s += buf;
  std::snprintf(buf, sizeof buf,
                "  \"handler\": {\"messages\": %" PRIu64
                ", \"bytes_fed\": %zu, \"anomalies\": %" PRIu64 ", \"peak_live\": %u},\n",
                c.frames.messages, bytes_fed, anomalies, c.peak_live);
  s += buf;
  std::snprintf(
      buf, sizeof buf,
      "  \"counts\": {\"window_samples\": %" PRIu64 ", \"candidates\": %" PRIu64
      ", \"excluded_min_bid\": %" PRIu64 ", \"excluded_halted\": %" PRIu64 ", \"chosen\": %" PRIu64
      ", \"large_tick\": %" PRIu64 ", \"placement_times\": %" PRIu64 ", \"placed\": %" PRIu64
      ", \"skipped_one_sided\": %" PRIu64 ", \"skipped_locked\": %" PRIu64
      ", \"skipped_halted\": %" PRIu64 ", \"skipped_after_end\": %" PRIu64
      ", \"unknown_ref\": %" PRIu64 ", \"opp_add_live\": %" PRIu64 ", \"opp_exec_live\": %" PRIu64
      ", \"c_fires_truth\": %" PRIu64 ", \"c_with_display\": %" PRIu64
      ", \"markouts_one_sided\": %" PRIu64 ", \"markouts_no_mid\": %" PRIu64 "},\n",
      n.window_samples, n.candidates, n.excluded_min_bid, n.excluded_halted, n.chosen, n.large_tick,
      n.placement_times, n.placed, n.skipped_one_sided, n.skipped_locked, n.skipped_halted,
      n.skipped_after_end, n.unknown_ref, n.opp_add_live, n.opp_exec_live, n.c_fires_truth,
      n.c_with_display, n.markouts_one_sided, n.markouts_no_mid);
  s += buf;
  if (cfg.large_tick_only) {
    // D32's counts, only with its flag: without it the JSON is what it always was. The
    // anomaly classes sum to handler.anomalies (a nonzero one is a finding to describe).
    std::snprintf(buf, sizeof buf,
                  "  \"heldout\": {\"eligible\": %" PRIu64 ", \"eligible_large_tick\": %" PRIu64
                  ", \"anomaly_classes\": {\"unknown_type\": %" PRIu64 ", \"bad_length\": %" PRIu64
                  ", \"replace_to_zero\": %" PRIu64 ", \"exec_exceeds_remaining\": %" PRIu64
                  ", \"locate_mismatch\": %" PRIu64 ", \"bad_side\": %" PRIu64
                  ", \"unknown_ref\": %" PRIu64 ", \"duplicate_ref\": %" PRIu64
                  ", \"zero_shares\": %" PRIu64 "}},\n",
                  n.eligible, n.eligible_large_tick, c.frames.unknown, c.frames.bad_length,
                  c.replace_to_zero, c.exec_exceeds_remaining, c.locate_mismatch, c.bad_side,
                  unknown_ref, duplicate_ref, zero_shares);
    s += buf;
  }
  s += "  \"arms\": [";
  for (int i = 0; i < fg::kArms; ++i) {
    s += i ? ", \"" : "\"";
    s += fg::kArmName[i];
    s += "\"";
  }
  s += "]\n}\n";
  return s;
}

}  // namespace

int main(int argc, char** argv) {
  const Args a = parse_args(argc, argv);
  std::vector<uint8_t> data;
  // input.bytes is the file's size on disk (the gzip as downloaded, what D17 and the scorer
  // check), not the decompressed stream; handler.bytes_fed counts the stream.
  uintmax_t file_bytes = 0;
  // A file without a prefix cut is streamed (D30); the cut (a test) and the synthetic day
  // are fed from memory.
  const bool streamed = !a.synthetic && a.cut_ns == 0;
  if (a.synthetic) {
    fg::SynthConfig sc;
    sc.seed = a.synth_seed;
    sc.events = a.synthetic;
    sc.stocks = a.synth_stocks;
    sc.names = a.synth_names;
    data = fg::synthetic_day(sc);
  } else {
    if (!streamed) {
      std::string err;
      if (!load(a.input, data, err)) {
        std::fprintf(stderr, "itch_fillgrade: %s\n", err.c_str());
        return 1;
      }
    }
    std::error_code ec;
    file_bytes = std::filesystem::file_size(a.input, ec);
    if (ec) {
      std::fprintf(stderr, "itch_fillgrade: cannot stat %s\n", a.input.c_str());
      return 1;
    }
  }
  auto h = std::make_unique<Handler<SortedVecLevels, fg::FillGrade>>();
  h->observer() = fg::FillGrade(a.cfg);
  size_t fed = 0;
  if (streamed) {
    // D30: the file is streamed through the handler in chunks, never held whole.
    size_t left = 0;
    std::string err;
    const bool ok = stream_file(
        a.input, size_t{1} << 24,
        [&](const uint8_t* p, size_t n) {
          const size_t used = h->feed(p, n);
          fed += used;
          return used;
        },
        &left, err);
    if (!ok) {
      std::fprintf(stderr, "itch_fillgrade: %s\n", err.c_str());
      return 1;
    }
    if (left != 0) {
      std::fprintf(stderr, "itch_fillgrade: %zu trailing bytes are not a whole message\n", left);
      return 1;
    }
  } else {
    fed = prefix_before(data, a.cut_ns);
    const size_t used = h->feed(data.data(), fed);
    if (used != fed) {
      std::fprintf(stderr, "itch_fillgrade: %zu trailing bytes are not a whole message\n",
                   fed - used);
      return 1;
    }
  }
  h->observer().finish(*h);
  write_orders(a.orders, h->observer());
  if (!a.stock_ids.empty()) write_stock_ids(a.stock_ids, *h, h->observer());
  const std::string meta = json_meta(a, fed, file_bytes, h->counters(), h->observer());
  if (a.json.empty()) {
    std::fputs(meta.c_str(), stdout);
  } else {
    FILE* f = std::fopen(a.json.c_str(), "w");
    if (!f || std::fputs(meta.c_str(), f) < 0 || std::fclose(f) != 0) {
      std::fprintf(stderr, "itch_fillgrade: cannot write %s\n", a.json.c_str());
      return 1;
    }
  }
  return 0;
}
