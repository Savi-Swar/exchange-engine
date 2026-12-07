// Cross-zone failover study on the Raft simulator (no network, no machine
// timing: every number is in simulated time and reproduces from its seed).
//
//   raft_zone_study [--failures 1000] [--json out.json]
//
// One tick is 0.1 ms. Election timeout 50-100 ms and heartbeat 15 ms, the
// server's defaults scaled to this tick; a message takes 0.1-0.2 ms inside a
// zone and 0.5-1.0 ms more between zones (one way), about the published
// same-region inter-zone round trip of the large clouds. For each layout:
// induce `--failures` leader crashes; each time, measure from the crash to the
// first entry proposed after it committing on the new leader (what a client
// sees), then restart the crashed node and let it catch up before the next
// crash. Between failures, commit latency of single entries (propose to
// leader commit). The simulator checks election safety, log matching and
// state-machine safety on every tick; any violation fails the run.
//
//   raft_zone_study --server-timing [--timeout-max T] [--no-yield] [--seeds S] [--json out]
//
// One zone, 3 replicas, timed like the server: each node's Raft clock ticks
// every 5 ms (50 simulator ticks) at its own phase while messages are handled
// as they arrive (0.1 to 0.2 ms one way); election timeout 10 to T node ticks
// (default 20, i.e. 50 to 100 ms), heartbeat every 3. Each crash comes at a
// random point of the heartbeat cycle. Runs `--failures` crashes per seed and
// pools S seeds.
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>

#include "raft_sim.h"

namespace {

struct Layout {
  const char* name;
  std::vector<int> zone;
};

struct Dist {
  std::vector<double> v;
  void add(double x) { v.push_back(x); }
  double pct(double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    size_t i = static_cast<size_t>(p / 100.0 * static_cast<double>(v.size() - 1));
    return v[i];
  }
  std::string json() {
    char b[256];
    std::snprintf(b, sizeof b, "{\"n\": %zu, \"p50\": %.1f, \"p90\": %.1f, \"p99\": %.1f, \"max\": %.1f}", v.size(),
                  pct(50), pct(90), pct(99), pct(100));
    return b;
  }
};

constexpr double kMsPerTick = 0.1;

raftsim::Params params(const Layout& l, uint64_t seed) {
  raftsim::Params p;
  p.nodes = l.zone.size();
  p.seed = seed;
  p.min_delay = 1;
  p.max_delay = 2;
  p.zone = l.zone;
  p.cross_min = 5;
  p.cross_max = 10;
  p.cfg.election_timeout_min = 500;
  p.cfg.election_timeout_max = 1000;
  p.cfg.heartbeat_interval = 150;
  return p;
}

// Steps until `idx` is committed on node `n`, up to `limit` ticks. Returns ticks or -1.
long until_committed(raftsim::Sim& s, size_t n, raft::Index idx, long limit) {
  for (long t = 0; t < limit; ++t) {
    if (s.alive(n) && s.node(n).commit_index() >= idx) return t;
    s.step();
  }
  return -1;
}

std::string run_layout(const Layout& l, int failures, bool& ok) {
  raftsim::Sim s(params(l, 42));
  Dist failover, commit;
  int stuck = 0, elections_extra = 0;
  int k = 0;
  s.settle(20000);
  for (int f = 0; f < failures; ++f) {
    // A few commits at steady state.
    for (int c = 0; c < 3; ++c) {
      int ld = s.leader();
      if (ld < 0) break;
      auto idx = s.propose_index("e" + std::to_string(k++));
      if (!idx) break;
      long t = until_committed(s, static_cast<size_t>(ld), *idx, 20000);
      if (t >= 0) commit.add(static_cast<double>(t) * kMsPerTick);
      s.step(50);
    }
    int old = s.leader();
    if (old < 0) {
      s.settle(20000);
      continue;
    }
    const raft::Term term_before = s.node(static_cast<size_t>(old)).term();
    s.crash(static_cast<size_t>(old));
    long elapsed = 0;
    bool done = false;
    // Keep trying to propose (a client retrying) until one entry commits.
    while (elapsed < 100000 && !done) {
      int ld = s.leader();
      if (ld >= 0) {
        auto idx = s.propose_index("f" + std::to_string(k++));
        if (idx) {
          long t = until_committed(s, static_cast<size_t>(ld), *idx, 5000);
          if (t >= 0) {
            elapsed += t;
            failover.add(static_cast<double>(elapsed) * kMsPerTick);
            done = true;
            const raft::Term term_after = s.node(static_cast<size_t>(ld)).term();
            elections_extra += static_cast<int>(term_after - term_before) - 1;
            break;
          }
          elapsed += 5000;
          continue;
        }
      }
      s.step();
      ++elapsed;
    }
    if (!done) ++stuck;
    s.step(200);
    s.restart(static_cast<size_t>(old));
    s.settle(20000);
    if (s.violations()) break;
  }
  s.settle(50000);
  ok = s.violations() == 0 && s.converged() && stuck == 0;
  std::printf("%-26s failover ms p50 %.1f p99 %.1f max %.1f | commit ms p50 %.2f p99 %.2f | stuck %d, "
              "extra elections %d, violations %zu\n",
              l.name, failover.pct(50), failover.pct(99), failover.pct(100), commit.pct(50), commit.pct(99),
              stuck, elections_extra, s.violations());
  std::string z = "[";
  for (size_t i = 0; i < l.zone.size(); ++i) z += (i ? ", " : "") + std::to_string(l.zone[i]);
  z += "]";
  return std::string("{\"layout\": \"") + l.name + "\", \"zones\": " + z + ", \"failover_ms\": " + failover.json() +
         ", \"failover_under_100ms\": " +
         std::to_string(std::count_if(failover.v.begin(), failover.v.end(), [](double x) { return x < 100.0; })) +
         ", \"commit_ms\": " + commit.json() + ", \"stuck\": " + std::to_string(stuck) +
         ", \"extra_elections\": " + std::to_string(elections_extra) +
         ", \"violations\": " + std::to_string(s.violations()) + ", \"converged\": " +
         (s.converged() ? "true" : "false") + "}";
}

struct ServerTiming {
  uint32_t timeout_max = 20;
  bool yield = true;
  int seeds = 1;
  uint32_t delay_min = 1, delay_max = 2;  // simulator ticks (0.1 ms) one way
};

// Crash-to-first-commit on the new leader, pooled over seeds, timed like the server.
std::string run_server_timing(const ServerTiming& st, int failures, bool& ok) {
  Dist failover;
  int stuck = 0, extra = 0;
  size_t violations = 0;
  bool converged = true;
  for (int seed = 1; seed <= st.seeds; ++seed) {
    raftsim::Params p;
    p.nodes = 3;
    p.seed = static_cast<uint64_t>(seed);
    p.min_delay = st.delay_min;
    p.max_delay = st.delay_max;
    p.node_period = 50;
    p.cfg.election_timeout_min = 10;
    p.cfg.election_timeout_max = st.timeout_max;
    p.cfg.heartbeat_interval = 3;
    p.cfg.pre_vote_yield = st.yield;
    raftsim::Sim s(p);
    uint64_t r = p.seed * UINT64_C(0x9e3779b97f4a7c15);  // UINT64_C: ULL is a different type from uint64_t on Linux
    auto rnd = [&r] {
      r ^= r << 13;
      r ^= r >> 7;
      r ^= r << 17;
      return r;
    };
    int k = 0;
    s.settle(20000);
    for (int f = 0; f < failures; ++f) {
      if (auto idx = s.propose_index("e" + std::to_string(k++))) {
        int ld = s.leader();
        until_committed(s, static_cast<size_t>(ld), *idx, 20000);
      }
      s.step(rnd() % 150);  // anywhere in the 15 ms heartbeat cycle
      int old = s.leader();
      if (old < 0) {
        s.settle(20000);
        continue;
      }
      const raft::Term term_before = s.node(static_cast<size_t>(old)).term();
      s.crash(static_cast<size_t>(old));
      long elapsed = 0;
      bool done = false;
      while (elapsed < 100000 && !done) {
        int ld = s.leader();
        if (ld >= 0) {
          if (auto idx = s.propose_index("f" + std::to_string(k++))) {
            long t = until_committed(s, static_cast<size_t>(ld), *idx, 5000);
            elapsed += t >= 0 ? t : 5000;
            if (t >= 0) {
              failover.add(static_cast<double>(elapsed) * kMsPerTick);
              extra += static_cast<int>(s.node(static_cast<size_t>(ld)).term() - term_before) - 1;
              done = true;
            }
            continue;
          }
        }
        s.step();
        ++elapsed;
      }
      if (!done) ++stuck;
      s.step(200);
      s.restart(static_cast<size_t>(old));
      s.settle(20000);
      if (s.violations()) break;
    }
    s.settle(50000);
    violations += s.violations();
    converged = converged && s.converged();
  }
  ok = violations == 0 && converged && stuck == 0;
  const long under = std::count_if(failover.v.begin(), failover.v.end(), [](double x) { return x < 100.0; });
  std::printf("server timing, delay %.1f-%.1f ms, timeout 50-%u ms, yield %s, %d seed(s): failover ms p50 %.1f p90 %.1f p99 %.1f "
              "max %.1f | under 100 ms %ld of %zu | extra elections %d, stuck %d, violations %zu\n",
              st.delay_min * kMsPerTick, st.delay_max * kMsPerTick, st.timeout_max * 5, st.yield ? "on" : "off",
              st.seeds, failover.pct(50), failover.pct(90),
              failover.pct(99), failover.pct(100), under, failover.v.size(), extra, stuck, violations);
  char delay[64];
  std::snprintf(delay, sizeof delay, "[%.1f, %.1f]", st.delay_min * kMsPerTick, st.delay_max * kMsPerTick);
  return std::string("{\"mode\": \"server_timing\", \"tick_ms\": 0.1, \"node_tick_ms\": 5, \"delay_ms\": ") +
         delay + ", \"election_timeout_ms\": [50, " +
         std::to_string(st.timeout_max * 5) + "], \"heartbeat_ms\": 15, \"pre_vote_yield\": " +
         (st.yield ? "true" : "false") + ", \"seeds\": " + std::to_string(st.seeds) +
         ", \"failures_per_seed\": " + std::to_string(failures) + ", \"failover_ms\": " + failover.json() +
         ", \"failover_under_100ms\": " + std::to_string(under) + ", \"extra_elections\": " + std::to_string(extra) +
         ", \"stuck\": " + std::to_string(stuck) + ", \"violations\": " + std::to_string(violations) +
         ", \"converged\": " + (converged ? "true" : "false") + "}\n";
}

}  // namespace

int main(int argc, char** argv) {
  int failures = 1000;
  std::string json;
  bool server_timing = false;
  ServerTiming st;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--failures" && i + 1 < argc) failures = std::atoi(argv[++i]);
    else if (a == "--json" && i + 1 < argc) json = argv[++i];
    else if (a == "--server-timing") server_timing = true;
    else if (a == "--timeout-max" && i + 1 < argc) st.timeout_max = static_cast<uint32_t>(std::atoi(argv[++i]));
    else if (a == "--no-yield") st.yield = false;
    else if (a == "--seeds" && i + 1 < argc) st.seeds = std::atoi(argv[++i]);
    else if (a == "--delay-ticks" && i + 2 < argc) {
      st.delay_min = static_cast<uint32_t>(std::atoi(argv[++i]));
      st.delay_max = static_cast<uint32_t>(std::atoi(argv[++i]));
    }
    else {
      std::fprintf(stderr,
                   "usage: raft_zone_study [--failures N] [--json out] "
                   "[--server-timing [--timeout-max T] [--no-yield] [--seeds S] [--delay-ticks MIN MAX]]\n");
      return 2;
    }
  }
  if (server_timing) {
    if (st.timeout_max < 10 || st.seeds < 1 || st.delay_min < 1 || st.delay_max < st.delay_min) return 2;
    bool ok = false;
    const std::string out = run_server_timing(st, failures, ok);
    if (!json.empty()) std::ofstream(json) << out;
    return ok ? 0 : 1;
  }
  const std::vector<Layout> layouts = {
      {"3 replicas, one zone", {0, 0, 0}},
      {"3 replicas, three zones", {0, 1, 2}},
      {"5 replicas, three zones", {0, 0, 1, 1, 2}},
  };
  bool all_ok = true;
  std::string out = "{\"tick_ms\": 0.1, \"election_timeout_ms\": [50, 100], \"heartbeat_ms\": 15, "
                    "\"delay_ms\": {\"intra_zone\": [0.1, 0.2], \"cross_zone_extra\": [0.5, 1.0]}, "
                    "\"failures_per_layout\": " +
                    std::to_string(failures) + ", \"seed\": 42, \"layouts\": [";
  for (size_t i = 0; i < layouts.size(); ++i) {
    bool ok = false;
    out += (i ? ", " : "") + run_layout(layouts[i], failures, ok);
    all_ok = all_ok && ok;
  }
  out += "]}\n";
  if (!json.empty()) std::ofstream(json) << out;
  return all_ok ? 0 : 1;
}
