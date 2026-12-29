// itch_t2t: tick-to-trade on loopback UDP (DECISIONS.md D13 to D18 and D31; README
// "Tick to trade").
//
//   itch_t2t FILE|--synthetic N [--rounds R] [--gap-us G] [--payload B] [--json OUT]
//            [--blind] [--count] [--max-messages N] [--drop-warmup N (tests only)]
//            [--ring-arm ring|ring_send] [--model H,D,SR,SI,R]
//
// A sender thread replays the feed as MoldUDP64 packets over loopback UDP, one packet
// every G microseconds (busy-wait pacing). The handler thread busy-polls the socket,
// applies every message to a FastHandler and, when the watched stock's touch moves,
// runs the toy strategy, which sends a 32-byte order over UDP to an order receiver.
// Two arms: `inline` (the strategy in the handler thread) and `ring` (the handler
// pushes a Signal into an SpscRing; a strategy thread pinned to another physical core
// pops it). `--ring-arm ring_send` (prediction 3, a changed ring arm) replaces `ring`:
// the strategy thread decides and encodes, then pushes the order's bytes into a second
// SpscRing; a send thread on the strategy core's SMT sibling pops them (stamp 5b) and
// sends. Six stamps per order (itch/t2t.h), plus 5b; per-message handler cost for every
// message; per order, the feed wait (stamp 1 minus the sender's stamp before it sent the
// packet: the time the packet sat in the feed socket). Schedule: warm-up, an A/A round (inline
// twice), then R ABBA rounds (even rounds inline first, odd rounds ring first); every pass replays
// the whole input with a fresh handler.
//
// Output: aggregates only (percentiles, counts, host facts), rewritten after every pass.
// --blind leaves every latency figure out (the dry run: plumbing, placement and wall
// times only). --count runs handler and strategy without sockets or timing and reports
// counts. --model H,D,SR,SI,R runs the same replay without sockets or timing and reports
// the queue model's aggregates (itch/t2t.h) at handler H, decide-and-encode D, ring send
// SR, inline send SI and per-packet receive R ns. Linux pins threads (sched_setaffinity) by the SMT
// topology; elsewhere the run is unpinned and recorded as such.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/utsname.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>
#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

#include "exchange/handoff.h"
#include "exchange/histogram.h"
#include "itch/handler.h"
#include "itch/load.h"
#include "itch/mold.h"
#include "itch/t2t.h"
#include "itch/tsc.h"

using namespace itch;

namespace {

struct Args {
  std::string input;
  uint64_t synthetic = 0;
  int rounds = 6;
  uint64_t gap_us = 20;
  size_t payload = 1400;
  std::string json;
  bool blind = false;
  bool count = false;
  uint64_t max_messages = ~uint64_t{0};
  size_t drop_warmup = 0;  // tests only: warm-up packets dropped before the socket
  Arm ring_arm = Arm::kRing;
  bool model = false;
  uint64_t model_costs[5] = {0, 0, 0, 0, 0};  // handler, decide, ring send, inline send, recv
};

[[noreturn]] void usage(const char* why) {
  std::fprintf(stderr,
               "itch_t2t: %s\nusage: itch_t2t FILE|--synthetic N [--rounds R] [--gap-us G] "
               "[--payload B] [--json OUT] [--blind] [--count] [--max-messages N] "
               "[--drop-warmup N] [--ring-arm ring|ring_send] [--model H,D,SR,SI,R]\n",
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
      if (i + 1 >= argc) usage(("missing value for " + k).c_str());
      return argv[++i];
    };
    if (k == "--synthetic")
      a.synthetic = num(next());
    else if (k == "--rounds")
      a.rounds = static_cast<int>(num(next()));
    else if (k == "--gap-us")
      a.gap_us = num(next());
    else if (k == "--payload")
      a.payload = num(next());
    else if (k == "--json")
      a.json = next();
    else if (k == "--blind")
      a.blind = true;
    else if (k == "--count")
      a.count = true;
    else if (k == "--drop-warmup")
      a.drop_warmup = static_cast<size_t>(num(next()));
    else if (k == "--max-messages")
      a.max_messages = num(next());
    else if (k == "--ring-arm") {
      const std::string v = next();
      if (v == "ring")
        a.ring_arm = Arm::kRing;
      else if (v == "ring_send")
        a.ring_arm = Arm::kRingSend;
      else
        usage("--ring-arm must be ring or ring_send");
    } else if (k == "--model") {
      std::string v = next();
      a.model = true;
      for (int j = 0; j < 5; ++j) {
        const size_t c = v.find(',');
        if ((c == std::string::npos) != (j == 4)) usage("--model takes 5 numbers: H,D,SR,SI,R");
        a.model_costs[j] = num(v.substr(0, c).c_str());
        if (c != std::string::npos) v = v.substr(c + 1);
      }
    } else if (!k.empty() && k[0] != '-' && a.input.empty())
      a.input = k;
    else
      usage(("unknown argument " + k).c_str());
  }
  if (a.input.empty() == (a.synthetic == 0)) usage("give FILE or --synthetic N");
  if (a.rounds < 2 || a.rounds % 2) usage("--rounds must be even and at least 2");
  if (a.payload < 64 || a.payload > 8000) usage("--payload must be 64..8000");
  return a;
}

std::string read_text(const std::string& path) {
  std::ifstream f(path);
  std::stringstream ss;
  ss << f.rdbuf();
  return ss.str();
}

std::string trim(std::string s) {
  while (!s.empty() && (s.back() == '\n' || s.back() == ' ')) s.pop_back();
  return s;
}

// Udp RcvbufErrors and InErrors from /proc/net/snmp (Linux; zeros elsewhere): datagrams
// the kernel dropped because a socket's receive buffer was full.
struct UdpDrops {
  uint64_t rcvbuf_errors = 0, in_errors = 0;
};
UdpDrops udp_drops() {
  UdpDrops d;
  std::ifstream in("/proc/net/snmp");
  std::string names, values, line;
  while (std::getline(in, line)) {
    if (line.rfind("Udp: ", 0) != 0) continue;
    if (names.empty()) {
      names = line;
    } else {
      values = line;
      break;
    }
  }
  std::istringstream ns(names), vs(values);
  std::string n, v;
  while (ns >> n && vs >> v) {
    if (n == "RcvbufErrors") d.rcvbuf_errors = std::strtoull(v.c_str(), nullptr, 10);
    if (n == "InErrors") d.in_errors = std::strtoull(v.c_str(), nullptr, 10);
  }
  return d;
}

// This thread's page faults and context switches so far (Linux RUSAGE_THREAD).
struct ThreadUsage {
  uint64_t minflt = 0, majflt = 0, nvcsw = 0, nivcsw = 0;
};
ThreadUsage thread_usage() {
  ThreadUsage u;
#if defined(__linux__)
  rusage r{};
  if (getrusage(RUSAGE_THREAD, &r) == 0) {
    u.minflt = static_cast<uint64_t>(r.ru_minflt);
    u.majflt = static_cast<uint64_t>(r.ru_majflt);
    u.nvcsw = static_cast<uint64_t>(r.ru_nvcsw);
    u.nivcsw = static_cast<uint64_t>(r.ru_nivcsw);
  }
#endif
  return u;
}

std::string json_str(const std::string& v) {
  std::string o = "\"";
  for (char c : v) {
    if (c == '"' || c == '\\') {
      o += '\\';
      o += c;
    } else if (c == '\n') {
      o += "\\n";
    } else if (static_cast<unsigned char>(c) < 0x20) {
      o += ' ';
    } else {
      o += c;
    }
  }
  return o + "\"";
}

// ---------------------------------------------------------------- host facts

struct Host {
  std::string cpu_model, microcode, clocksource, os, kernel, lscpu;
  bool constant_tsc = false, nonstop_tsc = false, tsc_known_freq = false;
  long nproc = 0;
  std::vector<int> cpus;
  std::vector<std::vector<int>> siblings;
  std::vector<std::string> sibling_text;
};

Host host_facts() {
  Host h;
  h.nproc = sysconf(_SC_NPROCESSORS_ONLN);
  utsname u{};
  if (uname(&u) == 0) h.kernel = std::string(u.sysname) + " " + u.release + " " + u.machine;
  std::istringstream ci(read_text("/proc/cpuinfo"));
  for (std::string line; std::getline(ci, line);) {
    const size_t c = line.find(':');
    if (c == std::string::npos) continue;
    std::string key = trim(line.substr(0, c));
    while (!key.empty() && (key.back() == '\t' || key.back() == ' ')) key.pop_back();
    const std::string val = c + 2 <= line.size() ? line.substr(c + 2) : "";
    if (key == "model name" && h.cpu_model.empty()) h.cpu_model = val;
    if (key == "microcode" && h.microcode.empty()) h.microcode = val;
    if (key == "flags" && !h.constant_tsc) {
      const std::string f = " " + val + " ";
      h.constant_tsc = f.find(" constant_tsc ") != std::string::npos;
      h.nonstop_tsc = f.find(" nonstop_tsc ") != std::string::npos;
      h.tsc_known_freq = f.find(" tsc_known_freq ") != std::string::npos;
    }
  }
  h.clocksource =
      trim(read_text("/sys/devices/system/clocksource/clocksource0/current_clocksource"));
  std::istringstream os(read_text("/etc/os-release"));
  for (std::string line; std::getline(os, line);)
    if (line.rfind("PRETTY_NAME=", 0) == 0) {
      h.os = line.substr(12);
      h.os.erase(std::remove(h.os.begin(), h.os.end(), '"'), h.os.end());
    }
  const std::vector<int> online = parse_cpulist(read_text("/sys/devices/system/cpu/online"));
  for (int c : online) {
    const std::string t = trim(read_text("/sys/devices/system/cpu/cpu" + std::to_string(c) +
                                         "/topology/thread_siblings_list"));
    h.cpus.push_back(c);
    h.siblings.push_back(parse_cpulist(t));
    h.sibling_text.push_back(t);
  }
#if defined(__linux__)
  if (FILE* p = popen("lscpu -e 2>/dev/null", "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof buf, p)) h.lscpu += buf;
    pclose(p);
  }
#endif
  return h;
}

#if defined(__linux__)
bool pin_self(int cpu) {
  if (cpu < 0) return false;
  cpu_set_t s;
  CPU_ZERO(&s);
  CPU_SET(static_cast<size_t>(cpu), &s);
  return pthread_setaffinity_np(pthread_self(), sizeof s, &s) == 0;
}
#endif

// ---------------------------------------------------------------- sockets

int udp_bound(uint16_t& port) {
  const int fd = socket(AF_INET, SOCK_DGRAM, 0);
  if (fd < 0) return -1;
  int big = 8 << 20;
  setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &big, sizeof big);
  setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &big, sizeof big);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.sin_port = 0;
  if (bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) return -1;
  socklen_t len = sizeof a;
  getsockname(fd, reinterpret_cast<sockaddr*>(&a), &len);
  port = ntohs(a.sin_port);
  return fd;
}

sockaddr_in loopback(uint16_t port) {
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  a.sin_port = htons(port);
  return a;
}

// ---------------------------------------------------------------- one pass

// t5b: the send thread popped the order (ring_send); t5 in the other arms.
struct Sample {
  uint64_t t1, t2, t3, t4, t5, t5b, t6, msg_seq;
};

struct Stats {
  uint64_t count = 0, p50 = 0, p90 = 0, p99 = 0, p999 = 0, max = 0;  // ns
};

Stats exact(std::vector<uint64_t> ticks, const TscRate& r) {
  Stats s;
  s.count = ticks.size();
  if (ticks.empty()) return s;
  s.p50 = r.to_ns(exchange::nearest_rank(ticks, 5000));
  s.p90 = r.to_ns(exchange::nearest_rank(ticks, 9000));
  s.p99 = r.to_ns(exchange::nearest_rank(ticks, 9900));
  s.p999 = r.to_ns(exchange::nearest_rank(ticks, 9990));
  s.max = r.to_ns(*std::max_element(ticks.begin(), ticks.end()));
  return s;
}

Stats from_hist(const exchange::LatencyHistogram& h, const TscRate& r) {
  Stats s;
  s.count = h.count();
  s.p50 = r.to_ns(h.percentile(50));
  s.p90 = r.to_ns(h.percentile(90));
  s.p99 = r.to_ns(h.percentile(99));
  s.p999 = r.to_ns(h.percentile(99.9));
  s.max = r.to_ns(h.max());
  return s;
}

std::string stats_json(const Stats& s) {
  char b[256];
  std::snprintf(b, sizeof b,
                "{\"count\": %" PRIu64 ", \"p50\": %" PRIu64 ", \"p90\": %" PRIu64
                ", \"p99\": %" PRIu64 ", \"p999\": %" PRIu64 ", \"max\": %" PRIu64 "}",
                s.count, s.p50, s.p90, s.p99, s.p999, s.max);
  return b;
}

// The intervals every order gives (ticks), named as in the result JSON.
// send_queue (stamp 5b minus 5) is 0 by construction outside ring_send; send is the
// send call itself (6 minus 5b). feed_wait and wire are filled after the pass, by packet.
struct Intervals {
  std::vector<uint64_t> start_to_encoded, packet_to_encoded, book_to_decision, send, wire;
  std::vector<uint64_t> send_queue, feed_wait;
  void add(const Sample& s) {
    start_to_encoded.push_back(s.t5 - s.t2);
    packet_to_encoded.push_back(s.t5 - s.t1);
    book_to_decision.push_back(s.t4 - s.t3);
    send_queue.push_back(s.t5b - s.t5);
    send.push_back(s.t6 - s.t5b);
  }
  void append(const Intervals& o) {
    for (auto [dst, src] :
         {std::pair{&start_to_encoded, &o.start_to_encoded},
          std::pair{&packet_to_encoded, &o.packet_to_encoded},
          std::pair{&book_to_decision, &o.book_to_decision}, std::pair{&send, &o.send},
          std::pair{&wire, &o.wire}, std::pair{&send_queue, &o.send_queue},
          std::pair{&feed_wait, &o.feed_wait}})
      dst->insert(dst->end(), src->begin(), src->end());
  }
  std::string json(const TscRate& r) const {
    return "{\"start_to_encoded\": " + stats_json(exact(start_to_encoded, r)) +
           ", \"packet_to_encoded\": " + stats_json(exact(packet_to_encoded, r)) +
           ", \"book_to_decision\": " + stats_json(exact(book_to_decision, r)) +
           ", \"send\": " + stats_json(exact(send, r)) +
           ", \"wire\": " + stats_json(exact(wire, r)) +
           ", \"send_queue\": " + stats_json(exact(send_queue, r)) +
           ", \"feed_wait\": " + stats_json(exact(feed_wait, r)) + "}";
  }
};

struct PassResult {
  Pass pass;
  double wall_s = 0;
  uint64_t packets_sent = 0, packets_received = 0, messages = 0, gaps = 0;
  uint64_t late_packets = 0;     // sent more than one gap after its due time
  uint64_t reanchors = 0;        // stalls past kReanchorGaps that moved the schedule back
  uint64_t reanchor_ns = 0;      // total time the schedule moved back
  uint64_t reanchor_max_ns = 0;  // the largest single move
  uint64_t reanchor_held = 0;    // packets the stalls held back (re-timed)
  uint64_t late_under = 0;       // late, but not past the threshold: sent back to back
  uint64_t orders = 0, orders_back = 0, ring_full_spins = 0;
  uint64_t send_ring_full_spins = 0;  // ring_send: the strategy waited on a full second ring
  // ring_send's park counts (ParkGate): the send thread's attempts, cancels and waits, the
  // strategy's wakes.
  uint64_t send_park_attempts = 0, send_park_cancels = 0, send_parks = 0, send_wakes = 0;
  std::atomic<bool> receiver_done{false};
  int pins_failed = 0;         // threads whose affinity call failed (Linux); unpinned elsewhere
  uint32_t growths = 0;        // pool or reference-table growths inside the pass
  uint64_t unknown_refs = 0;   // E C X D U naming no live order (a lost packet shows here)
  int rcvbuf = 0;              // the feed socket's receive buffer as the kernel set it
  uint64_t send_errors = 0;    // sendto calls on the feed that did not send the whole packet
  UdpDrops drops;              // kernel UDP drop counters over the pass (whole host)
  ThreadUsage receiver_usage;  // the handler thread's faults and switches inside the pass
  // The other threads' switches inside the pass (zeros for a thread the arm does not run).
  ThreadUsage strategy_usage, send_usage, sender_usage, order_rx_usage;
  std::string gap_list;  // the first 8 gaps: packet index, messages lost, ms from start
  exchange::LatencyHistogram per_msg;  // ticks
  Intervals iv;
  std::string summary;  // the pass's latency figures as JSON, taken before iv is pooled
};

struct Feed {
  const std::vector<uint8_t>* data;
  std::vector<PacketPlan> plan;
  uint16_t watch = 0;
};

std::unique_ptr<PassResult> run_pass(const Feed& f, const Pass& pass, const Placement& pl,
                                     const TscRate& rate, uint64_t gap_us, size_t payload,
                                     size_t drop_warmup) {
  auto res_p = std::make_unique<PassResult>();
  PassResult& res = *res_p;
  res.pass = pass;
  uint16_t feed_port = 0, order_port = 0;
  const int feed_rx = udp_bound(feed_port);
  const int order_rx = udp_bound(order_port);
  const int feed_tx = socket(AF_INET, SOCK_DGRAM, 0);
  const int order_tx = socket(AF_INET, SOCK_DGRAM, 0);
  if (feed_rx < 0 || order_rx < 0 || feed_tx < 0 || order_tx < 0) {
    std::fprintf(stderr, "itch_t2t: socket setup failed\n");
    std::exit(1);
  }
  timeval tv{0, 200'000};
  setsockopt(order_rx, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  const sockaddr_in feed_to = loopback(feed_port), order_to = loopback(order_port);

  const size_t np = f.plan.size();
  std::vector<uint64_t> t_send(np, 0);
  std::vector<std::pair<uint64_t, uint64_t>> back;  // (message seq, stamp at recv)
  back.reserve(1 << 20);
  std::vector<Sample> samples;
  samples.reserve(1 << 20);
  std::atomic<bool> stop_orders{false}, receiver_ready{false}, strategy_ready{false};
  std::atomic<uint64_t> orders_sent{0};
  std::atomic<int> pins_failed{0};
  auto pin = [&](int cpu) {
#if defined(__linux__)
    if (!pin_self(cpu)) pins_failed.fetch_add(1);
#else
    (void)cpu;
#endif
  };

  // Sized so nothing grows inside a pass (the BX day peaks at 76,126 live orders).
  Config cfg;
  cfg.order_cap = 1u << 22;
  cfg.level_cap = 1u << 18;
  cfg.ref_log2 = 23;
  auto handler = std::make_unique<FastHandler>(cfg);
  {
    socklen_t len = sizeof res.rcvbuf;
    getsockopt(feed_rx, SOL_SOCKET, SO_RCVBUF, &res.rcvbuf, &len);
  }
  TouchWatch<FastHandler> watch;
  watch.locate = f.watch;
  exchange::SpscRing<Signal> ring(1 << 16);
  struct Outgoing {
    uint8_t buf[kOrderBytes];
    Sample s;
  };
  exchange::SpscRing<Outgoing> ring2(1 << 16);  // ring_send: strategy -> send thread
  ParkGate gate;  // ring_send: the send thread parks after kSendParkUs with nothing to send
  const uint64_t park_ticks =
      static_cast<uint64_t>(static_cast<double>(kSendParkUs) * 1000.0 * rate.ticks_per_ns);

  // Strategy: decide, encode, send; the stamps after each.
  Strategy strat;
  auto act = [&](const Signal& s) {
    OrderOut o;
    if (!strat.decide(s, o)) return;
    const uint64_t t4 = stamp();
    uint8_t buf[kOrderBytes];
    encode_order(o, buf);
    const uint64_t t5 = stamp();
    sendto(order_tx, buf, sizeof buf, 0, reinterpret_cast<const sockaddr*>(&order_to),
           sizeof order_to);
    const uint64_t t6 = stamp();
    samples.push_back(Sample{s.t_packet, s.t_start, s.t_book, t4, t5, t5, t6, s.pkt_seq});
    orders_sent.fetch_add(1, std::memory_order_relaxed);
  };
  // ring_send's strategy: decide, encode, hand the bytes to the send thread.
  auto act_handoff = [&](const Signal& s) {
    OrderOut o;
    if (!strat.decide(s, o)) return;
    const uint64_t t4 = stamp();
    Outgoing out;
    encode_order(o, out.buf);
    const uint64_t t5 = stamp();
    out.s = Sample{s.t_packet, s.t_start, s.t_book, t4, t5, 0, 0, s.pkt_seq};
    while (!ring2.try_push(out)) {
      ++res.send_ring_full_spins;
      exchange::cpu_relax();
    }
    gate.after_push();  // wakes the send thread only if it is parked
  };

  std::thread order_rx_thread([&] {
    pin(pl.sender);
    const ThreadUsage u0 = thread_usage();
    uint8_t buf[64];
    for (;;) {
      const ssize_t n = recv(order_rx, buf, sizeof buf, 0);
      const uint64_t t = stamp();
      if (n == static_cast<ssize_t>(kOrderBytes)) {
        back.emplace_back(decode_order(buf).pkt_seq, t);
        continue;
      }
      if (stop_orders.load() && back.size() >= orders_sent.load()) break;
      if (stop_orders.load() && n < 0) break;  // a quiet 200 ms after the end
    }
    const ThreadUsage u1 = thread_usage();
    res.order_rx_usage = {u1.minflt - u0.minflt, u1.majflt - u0.majflt, u1.nvcsw - u0.nvcsw,
                          u1.nivcsw - u0.nivcsw};
  });

  std::thread strategy_thread, send_thread;
  std::atomic<bool> send_ready{pass.arm != Arm::kRingSend};
  if (pass.arm == Arm::kRingSend) {
    send_thread = std::thread([&] {
      pin(pl.send);
      const ThreadUsage u0 = thread_usage();
      send_ready.store(true);
      consume_spin_park(
          ring2, gate, park_ticks, [] { return stamp(); },
          [](const Outgoing& o) { return o.s.msg_seq == ~uint64_t{0}; },
          [&](Outgoing& o) {
            o.s.t5b = stamp();
            sendto(order_tx, o.buf, sizeof o.buf, 0, reinterpret_cast<const sockaddr*>(&order_to),
                   sizeof order_to);
            o.s.t6 = stamp();
            samples.push_back(o.s);
            orders_sent.fetch_add(1, std::memory_order_relaxed);
          });
      const ThreadUsage u1 = thread_usage();
      res.send_usage = {u1.minflt - u0.minflt, u1.majflt - u0.majflt, u1.nvcsw - u0.nvcsw,
                        u1.nivcsw - u0.nivcsw};
    });
  }
  if (pass.arm != Arm::kInline) {
    strategy_thread = std::thread([&] {
      pin(pl.strategy);
      const ThreadUsage u0 = thread_usage();
      strategy_ready.store(true);
      Signal s;
      for (;;) {
        if (!ring.try_pop(s)) {
          exchange::cpu_relax();
          continue;
        }
        if (s.pkt_seq == ~uint64_t{0}) break;
        if (pass.arm == Arm::kRingSend)
          act_handoff(s);
        else
          act(s);
      }
      if (pass.arm == Arm::kRingSend) {
        Outgoing end;
        end.s.msg_seq = ~uint64_t{0};
        while (!ring2.try_push(end)) exchange::cpu_relax();
        gate.after_push();
      }
      const ThreadUsage u1 = thread_usage();
      res.strategy_usage = {u1.minflt - u0.minflt, u1.majflt - u0.majflt, u1.nvcsw - u0.nvcsw,
                            u1.nivcsw - u0.nivcsw};
    });
  } else {
    strategy_ready.store(true);
  }

  std::thread receiver([&] {
    pin(pl.handler);
    std::vector<uint8_t> buf(65536);
    uint64_t expect = 1;
    int gaps_listed = 0;
    uint64_t t_first = 0;
    const ThreadUsage u0 = thread_usage();
    receiver_ready.store(true);
    for (;;) {
      const ssize_t n = recv(feed_rx, buf.data(), buf.size(), MSG_DONTWAIT);
      if (n <= 0) {
        exchange::cpu_relax();
        continue;
      }
      const uint64_t t1 = stamp();
      MoldHeader mh;
      if (!read_mold_header(buf.data(), static_cast<size_t>(n), mh)) continue;
      if (mh.count == kMoldEndOfSession) break;
      if (!t_first) t_first = t1;
      ++res.packets_received;
      if (mh.seq != expect) {
        ++res.gaps;
        if (gaps_listed++ < 8) {
          char g[96];
          std::snprintf(g, sizeof g, "%s[%" PRIu64 ", %" PRId64 ", %.1f]",
                        res.gap_list.empty() ? "" : ", ", res.packets_received,
                        static_cast<int64_t>(mh.seq) - static_cast<int64_t>(expect),
                        static_cast<double>(rate.to_ns(t1 - t_first)) / 1e6);
          res.gap_list += g;
        }
      }
      expect = mh.seq + mh.count;
      const long k = apply_packet(
          *handler, buf.data() + kMoldHeader, static_cast<size_t>(n) - kMoldHeader, mh.count, t1,
          mh.seq, watch, [] { return stamp(); }, res.per_msg,
          [&](const Signal& s) {
            if (pass.arm == Arm::kInline) {
              act(s);
            } else {
              while (!ring.try_push(s)) {
                ++res.ring_full_spins;
                exchange::cpu_relax();
              }
            }
          });
      if (k > 0) res.messages += static_cast<uint64_t>(k);
    }
    if (pass.arm != Arm::kInline) {
      Signal end;
      end.pkt_seq = ~uint64_t{0};
      while (!ring.try_push(end)) exchange::cpu_relax();
    }
    const ThreadUsage u1 = thread_usage();
    res.receiver_usage = {u1.minflt - u0.minflt, u1.majflt - u0.majflt, u1.nvcsw - u0.nvcsw,
                          u1.nivcsw - u0.nivcsw};
    res.receiver_done.store(true);
  });

  // Sender: this thread.
  pin(pl.sender);
  while (!receiver_ready.load() || !strategy_ready.load() || !send_ready.load())
    std::this_thread::yield();
  const ThreadUsage su0 = thread_usage();
  std::vector<uint8_t> pkt(kMoldHeader + payload + 8192);
  MoldHeader mh;
  std::memcpy(mh.session, "T2T0000001", 10);
  const uint64_t gap_ticks =
      static_cast<uint64_t>(static_cast<double>(gap_us) * 1000.0 * rate.ticks_per_ns);
  const UdpDrops d0 = udp_drops();
  const auto w0 = steady_ns();
  Pacer pacer;
  pacer.start = stamp() + 1000 * gap_ticks;
  pacer.gap = gap_ticks;
  pacer.threshold = kReanchorGaps * gap_ticks;
  // --drop-warmup (tests only): these warm-up packets count as sent but never reach the
  // socket, as if the kernel had dropped them.
  const size_t drop_from = np / 2, drop_to = pass.round == -2 ? np / 2 + drop_warmup : np / 2;
  for (size_t i = 0; i < np; ++i) {
    const PacketPlan& p = f.plan[i];
    const uint64_t due = pacer.due(i);
    uint64_t now;
    while ((now = stamp()) < due) exchange::cpu_relax();
    pacer.sent(i, now);
    mh.seq = p.seq;
    mh.count = p.count;
    write_mold_header(pkt.data(), mh);
    std::memcpy(pkt.data() + kMoldHeader, f.data->data() + p.begin, p.end - p.begin);
    t_send[i] = stamp();
    if (i >= drop_from && i < drop_to) {
      ++res.packets_sent;
      continue;
    }
    const size_t len = kMoldHeader + (p.end - p.begin);
    const ssize_t sent = sendto(feed_tx, pkt.data(), len, 0,
                                reinterpret_cast<const sockaddr*>(&feed_to), sizeof feed_to);
    if (sent != static_cast<ssize_t>(len)) ++res.send_errors;
    ++res.packets_sent;
  }
  res.late_packets = pacer.late;
  res.reanchors = pacer.reanchors;
  res.reanchor_ns = rate.to_ns(pacer.shift);
  res.reanchor_max_ns = rate.to_ns(pacer.max_shift);
  res.reanchor_held = pacer.held;
  res.late_under = pacer.late_under;
  {
    const ThreadUsage su1 = thread_usage();
    res.sender_usage = {su1.minflt - su0.minflt, su1.majflt - su0.majflt, su1.nvcsw - su0.nvcsw,
                        su1.nivcsw - su0.nivcsw};
  }
  // End of session, repeated until the receiver has seen it.
  mh.count = kMoldEndOfSession;
  write_mold_header(pkt.data(), mh);
  for (int k = 0; k < 2000 && !res.receiver_done.load(); ++k) {
    sendto(feed_tx, pkt.data(), kMoldHeader, 0, reinterpret_cast<const sockaddr*>(&feed_to),
           sizeof feed_to);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  receiver.join();
  if (strategy_thread.joinable()) strategy_thread.join();
  if (send_thread.joinable()) send_thread.join();
  res.send_park_attempts = gate.attempts;
  res.send_park_cancels = gate.cancels;
  res.send_parks = gate.waits;
  res.send_wakes = gate.wakes;
  stop_orders.store(true);
  order_rx_thread.join();
  res.wall_s = static_cast<double>(steady_ns() - w0) / 1e9;
  const UdpDrops d1 = udp_drops();
  res.drops = {d1.rcvbuf_errors - d0.rcvbuf_errors, d1.in_errors - d0.in_errors};
  close(feed_rx);
  close(order_rx);
  close(feed_tx);
  close(order_tx);

  res.pins_failed = pins_failed.load();
  res.growths =
      handler->order_pool_growths() + handler->level_pool_growths() + handler->ref_table_growths();
  for (uint64_t v : handler->counters().unknown_ref) res.unknown_refs += v;
  res.orders = samples.size();
  res.orders_back = back.size();
  for (const Sample& s : samples) res.iv.add(s);
  // The packet holding a message: the last plan entry whose first sequence is <= it.
  auto packet_of = [&](uint64_t seq) -> long {
    auto it = std::upper_bound(f.plan.begin(), f.plan.end(), seq,
                               [](uint64_t v, const PacketPlan& p) { return v < p.seq; });
    if (it == f.plan.begin()) return -1;
    return static_cast<long>(it - f.plan.begin()) - 1;
  };
  // Feed wait: the order's packet received (stamp 1) minus the sender's stamp before it
  // sent that packet.
  for (const Sample& s : samples) {
    const long i = packet_of(s.msg_seq);
    if (i < 0) continue;
    const uint64_t ts = t_send[static_cast<size_t>(i)];
    if (ts && s.t1 >= ts) res.iv.feed_wait.push_back(s.t1 - ts);
  }
  // Loopback: packet send stamp -> order receive stamp, by the triggering message's seq.
  for (const auto& [seq, t] : back) {
    const long li = packet_of(seq);
    if (li < 0) continue;
    const size_t i = static_cast<size_t>(li);
    if (t_send[i] && t >= t_send[i]) res.iv.wire.push_back(t - t_send[i]);
  }
  return res_p;
}

// The watched stock: the one with the most add orders (ties: lower locate). Not named.
uint16_t busiest(const std::vector<uint8_t>& data, uint64_t limit) {
  struct V {
    std::vector<uint64_t> adds = std::vector<uint64_t>(65536, 0);
    void on(View v) {
      if (v.type() == 'A' || v.type() == 'F') ++adds[v.locate()];
    }
    void on_unknown(uint8_t) {}
    void on_bad_length(uint8_t) {}
  } v;
  FrameStats fs;
  parse(data.data(), data.size(), v, fs, limit);
  uint16_t best = 0;
  for (uint32_t l = 1; l < 65536; ++l)
    if (v.adds[l] > v.adds[best]) best = static_cast<uint16_t>(l);
  return best;
}

}  // namespace

int main(int argc, char** argv) {
  const Args a = parse_args(argc, argv);
  std::vector<uint8_t> data;
  std::string name = "synthetic";
  if (a.synthetic) {
    data = synthetic_feed(a.synthetic, 50, 1);
  } else {
    std::string err;
    if (!load(a.input, data, err)) {
      std::fprintf(stderr, "itch_t2t: %s\n", err.c_str());
      return 1;
    }
    const size_t slash = a.input.find_last_of('/');
    name = slash == std::string::npos ? a.input : a.input.substr(slash + 1);
  }
  Feed f;
  f.data = &data;
  f.plan = plan_packets(data.data(), data.size(), a.payload, 0xFFFE, a.max_messages);
  f.watch = busiest(data, a.max_messages);
  uint64_t messages = 0;
  for (const PacketPlan& p : f.plan) messages += p.count;

  const Host host = host_facts();
  const Placement pl = place(host.cpus, host.siblings);

  if (a.count) {  // no sockets, no timing: how many orders the strategy sends
    auto h = std::make_unique<FastHandler>();
    TouchWatch<FastHandler> w;
    w.locate = f.watch;
    Strategy s;
    exchange::LatencyHistogram ignore;
    uint64_t orders = 0;
    for (const PacketPlan& p : f.plan)
      apply_packet(
          *h, data.data() + p.begin, p.end - p.begin, p.count, 0, p.seq, w,
          [] { return uint64_t{0}; }, ignore,
          [&](const Signal& sig) {
            OrderOut o;
            orders += s.decide(sig, o);
          });
    std::printf("{\"input\": %s, \"messages\": %" PRIu64 ", \"packets\": %zu, \"orders\": %" PRIu64
                "}\n",
                json_str(name).c_str(), messages, f.plan.size(), orders);
    return 0;
  }

  if (a.model) {  // no sockets, no timing: the queue model (itch/t2t.h) on this feed
    auto h = std::make_unique<FastHandler>();
    TouchWatch<FastHandler> w;
    w.locate = f.watch;
    Strategy s;
    exchange::LatencyHistogram ignore;
    ModelFeed mf;
    mf.first.push_back(0);
    for (const PacketPlan& p : f.plan) {
      apply_packet(
          *h, data.data() + p.begin, p.end - p.begin, p.count, 0, p.seq, w,
          [] { return uint64_t{0}; }, ignore,
          [&](const Signal& sig) {
            OrderOut o;
            if (s.decide(sig, o)) mf.order_k.push_back(static_cast<uint16_t>(sig.pkt_seq - p.seq));
          });
      mf.count.push_back(p.count);
      mf.first.push_back(mf.order_k.size());
    }
    uint64_t busy_packets = 0, max_orders = 0;
    for (size_t i = 0; i + 1 < mf.first.size(); ++i) {
      const uint64_t n = mf.first[i + 1] - mf.first[i];
      busy_packets += n > 0;
      max_orders = std::max(max_orders, n);
    }
    auto agg = [](std::vector<uint64_t> v) {
      double sum = 0;
      for (uint64_t x : v) sum += static_cast<double>(x);
      const double mean = v.empty() ? 0 : sum / static_cast<double>(v.size());
      char b[256];
      const uint64_t mx = v.empty() ? 0 : *std::max_element(v.begin(), v.end());
      std::snprintf(b, sizeof b,
                    "{\"count\": %zu, \"mean\": %.1f, \"p50\": %" PRIu64 ", \"p90\": %" PRIu64
                    ", \"p99\": %" PRIu64 ", \"p999\": %" PRIu64 ", \"max\": %" PRIu64 "}",
                    v.size(), mean, exchange::nearest_rank(v, 5000),
                    exchange::nearest_rank(v, 9000), exchange::nearest_rank(v, 9900),
                    exchange::nearest_rank(v, 9990), mx);
      return std::string(b);
    };
    ModelCosts ring_c, inline_c;
    ring_c.gap = inline_c.gap = a.gap_us * 1000;
    ring_c.handler = inline_c.handler = a.model_costs[0];
    ring_c.decide = inline_c.decide = a.model_costs[1];
    ring_c.send = a.model_costs[2];
    inline_c.send = a.model_costs[3];
    ring_c.recv = inline_c.recv = a.model_costs[4];
    std::printf("{\"input\": %s, \"messages\": %" PRIu64
                ", \"packets\": %zu, \"orders\": %zu, "
                "\"packets_with_orders\": %" PRIu64 ", \"most_orders_in_a_packet\": %" PRIu64
                ", \"costs_ns\": {\"gap\": %" PRIu64 ", \"handler\": %" PRIu64
                ", \"decide\": %" PRIu64 ", \"ring_send\": %" PRIu64 ", \"inline_send\": %" PRIu64
                ", \"recv\": %" PRIu64 "}, \"ring_wait\": %s, \"inline_feed_wait\": %s}\n",
                json_str(name).c_str(), messages, f.plan.size(), mf.order_k.size(), busy_packets,
                max_orders, ring_c.gap, ring_c.handler, ring_c.decide, ring_c.send, inline_c.send,
                ring_c.recv, agg(model_ring_wait(mf, ring_c)).c_str(),
                agg(model_inline_feed_wait(mf, inline_c)).c_str());
    return 0;
  }

  const TscRate rate = calibrate();
  std::string head;
  {
    char b[1024];
    std::string sib = "[";
    for (size_t i = 0; i < host.sibling_text.size(); ++i)
      sib += (i ? ", " : "") + json_str(host.sibling_text[i]);
    sib += "]";
    std::string win = "[";
    for (size_t i = 0; i < rate.windows.size(); ++i) {
      std::snprintf(b, sizeof b, "%s%.6f", i ? ", " : "", rate.windows[i]);
      win += b;
    }
    win += "]";
    head = "{\n \"tool\": \"itch_t2t\",\n \"blind\": " + std::string(a.blind ? "true" : "false") +
           ",\n \"input\": {\"name\": " + json_str(name) +
           ", \"messages\": " + std::to_string(messages) +
           ", \"packets\": " + std::to_string(f.plan.size()) + "},\n";
    std::snprintf(
        b, sizeof b,
        " \"config\": {\"rounds\": %d, \"gap_us\": %" PRIu64
        ", \"payload\": %zu, \"watched_stock\": \"the stock with the most adds\""
        ", \"reanchor_gaps\": %" PRIu64 ", \"drop_warmup\": %zu, \"ring_arm\": \"%s\"},\n",
        a.rounds, a.gap_us, a.payload, kReanchorGaps, a.drop_warmup, arm_name(a.ring_arm));
    head += b;
    head += " \"host\": {\"cpu_model\": " + json_str(host.cpu_model) +
            ", \"microcode\": " + json_str(host.microcode) +
            ", \"nproc\": " + std::to_string(host.nproc) +
            ", \"constant_tsc\": " + (host.constant_tsc ? "true" : "false") +
            ", \"nonstop_tsc\": " + (host.nonstop_tsc ? "true" : "false") +
            ", \"tsc_known_freq\": " + (host.tsc_known_freq ? "true" : "false") +
            ", \"clocksource\": " + json_str(host.clocksource) + ", \"os\": " + json_str(host.os) +
            ", \"kernel\": " + json_str(host.kernel) + ", \"thread_siblings\": " + sib +
            ", \"lscpu_e\": " + json_str(host.lscpu) + "},\n";
    std::snprintf(b, sizeof b, " \"tsc\": {\"source\": \"%s\", \"ticks_per_ns\": %.6f, ",
                  stamp_source(), rate.ticks_per_ns);
    head += b;
    std::snprintf(b, sizeof b, "\"residual\": %.6f, \"windows\": ", rate.residual);
    head += b + win + "},\n";
    head += " \"placement\": {\"ok\": " + std::string(pl.ok ? "true" : "false") +
            ", \"handler\": " + std::to_string(pl.handler) +
            ", \"strategy\": " + std::to_string(pl.strategy) +
            ", \"sender\": " + std::to_string(pl.sender) +
            ", \"send\": " + std::to_string(pl.send) +
            ", \"send_ok\": " + (pl.send_ok ? "true" : "false") + ", \"why\": " + json_str(pl.why) +
            ", \"pinned\": " +
#if defined(__linux__)
            std::string(pl.ok ? "true" : "false")
#else
            std::string("false")
#endif
            + "},\n";
  }

  std::vector<std::unique_ptr<PassResult>> done;
  Intervals pooled[2][2];  // [inline_first][arm]
  Intervals aa[2];         // the A/A round's two inline passes
  exchange::LatencyHistogram per_msg_scored[2];
  auto write = [&](bool final) {
    std::string out = head + " \"passes\": [\n";
    for (size_t i = 0; i < done.size(); ++i) {
      const PassResult& r = *done[i];
      char b[4096];
      std::snprintf(
          b, sizeof b,
          "  {\"arm\": \"%s\", \"round\": %d, \"inline_first\": %s, \"wall_s\": %.3f, "
          "\"packets_sent\": %" PRIu64 ", \"packets_received\": %" PRIu64 ", \"messages\": %" PRIu64
          ", \"gaps\": %" PRIu64 ", \"late_packets\": %" PRIu64 ", \"orders\": %" PRIu64
          ", \"orders_back\": %" PRIu64 ", \"ring_full_spins\": %" PRIu64
          ", \"pins_failed\": %d"
          ", \"growths\": %u, \"unknown_refs\": %" PRIu64
          ", \"rcvbuf\": %d"
          ", \"send_errors\": %" PRIu64 ", \"udp_rcvbuf_errors\": %" PRIu64
          ", \"udp_in_errors\": %" PRIu64 ", \"receiver_minflt\": %" PRIu64
          ", \"receiver_majflt\": %" PRIu64 ", \"receiver_nvcsw\": %" PRIu64
          ", \"receiver_nivcsw\": %" PRIu64 ", \"reanchors\": %" PRIu64
          ", \"reanchor_ns\": %" PRIu64 ", \"reanchor_max_ns\": %" PRIu64
          ", \"reanchor_held\": %" PRIu64 ", \"late_under\": %" PRIu64
          ", \"send_ring_full_spins\": %" PRIu64 ", \"strategy_nvcsw\": %" PRIu64
          ", \"strategy_nivcsw\": %" PRIu64 ", \"send_nvcsw\": %" PRIu64
          ", \"send_nivcsw\": %" PRIu64 ", \"sender_nvcsw\": %" PRIu64
          ", \"sender_nivcsw\": %" PRIu64 ", \"order_rx_nvcsw\": %" PRIu64
          ", \"order_rx_nivcsw\": %" PRIu64 ", \"send_park_attempts\": %" PRIu64
          ", \"send_park_cancels\": %" PRIu64 ", \"send_parks\": %" PRIu64
          ", \"send_wakes\": %" PRIu64 ", \"gap_list\": [%s]",
          arm_name(r.pass.arm), r.pass.round, r.pass.inline_first ? "true" : "false", r.wall_s,
          r.packets_sent, r.packets_received, r.messages, r.gaps, r.late_packets, r.orders,
          r.orders_back, r.ring_full_spins, r.pins_failed, r.growths, r.unknown_refs, r.rcvbuf,
          r.send_errors, r.drops.rcvbuf_errors, r.drops.in_errors, r.receiver_usage.minflt,
          r.receiver_usage.majflt, r.receiver_usage.nvcsw, r.receiver_usage.nivcsw, r.reanchors,
          r.reanchor_ns, r.reanchor_max_ns, r.reanchor_held, r.late_under, r.send_ring_full_spins,
          r.strategy_usage.nvcsw, r.strategy_usage.nivcsw, r.send_usage.nvcsw, r.send_usage.nivcsw,
          r.sender_usage.nvcsw, r.sender_usage.nivcsw, r.order_rx_usage.nvcsw,
          r.order_rx_usage.nivcsw, r.send_park_attempts, r.send_park_cancels, r.send_parks,
          r.send_wakes, r.gap_list.c_str());
      out += b;
      if (!a.blind) out += r.summary;
      out += i + 1 < done.size() ? "},\n" : "}\n";
    }
    out += " ],\n \"complete\": " + std::string(final ? "true" : "false");
    if (!a.blind) {
      out += ",\n \"aa\": {\"first\": " + aa[0].json(rate) + ", \"second\": " + aa[1].json(rate) +
             "},\n \"pooled\": {";
      for (int g = 0; g < 2; ++g) {
        out += std::string(g ? ", " : "") + (g ? "\"ring_first\"" : "\"inline_first\"") +
               ": {\"inline\": " + pooled[g == 0][0].json(rate) + ", \"" + arm_name(a.ring_arm) +
               "\": " + pooled[g == 0][1].json(rate) +
               ", \"per_message_inline\": " + stats_json(from_hist(per_msg_scored[g == 0], rate)) +
               "}";
      }
      out += "}";
    }
    out += "\n}\n";
    if (a.json.empty()) {
      if (final) std::fputs(out.c_str(), stdout);
      return;
    }
    const std::string tmp = a.json + ".tmp";
    if (FILE* fp = std::fopen(tmp.c_str(), "w")) {
      std::fputs(out.c_str(), fp);
      std::fclose(fp);
      std::rename(tmp.c_str(), a.json.c_str());
    }
  };

  int aa_seen = 0;
  for (const Pass& p : schedule(a.rounds, a.ring_arm)) {
    std::unique_ptr<PassResult> rp = run_pass(f, p, pl, rate, a.gap_us, a.payload, a.drop_warmup);
    PassResult& r = *rp;
    std::fprintf(stderr,
                 "itch_t2t: %s round %d: %.2f s, %" PRIu64 " packets, gaps %" PRIu64
                 ", late %" PRIu64 ", orders %" PRIu64 "\n",
                 arm_name(p.arm), p.round, r.wall_s, r.packets_received, r.gaps, r.late_packets,
                 r.orders);
    if (p.round == -1) aa[aa_seen++].append(r.iv);
    if (p.round >= 0) {
      pooled[p.inline_first][p.arm != Arm::kInline].append(r.iv);
      if (p.arm == Arm::kInline) per_msg_scored[p.inline_first].merge(r.per_msg);
    }
    r.summary = ", \"per_message\": " + stats_json(from_hist(r.per_msg, rate)) +
                ", \"orders_ns\": " + r.iv.json(rate);
    r.iv = Intervals{};  // its samples now live in the pooled sets
    done.push_back(std::move(rp));
    write(false);
  }
  write(true);
  return 0;
}
