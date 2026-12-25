// md_ws_gateway: market data over websocket for external subscribers.
//
//   md_ws_gateway --port 8080 --targets h:p[,h:p...] --symbols N [--depth 10]
//                 [--max-buffer-bytes 4194304] [--writers 1] [--close-timeout-ms 5000]
//                 [--writer-wait poll|epoll] [--write-mode copy|shared]
//
// In-cluster the feed is UDP (md_udp.h) and the gRPC stream; this gateway is
// the external leg: it subscribes to every shard's SubscribeMarketData stream,
// keeps an L2 book per symbol from the deltas, and serves websocket clients
// (RFC 6455, text frames, one JSON object per frame). A client connects with
// GET /?symbols=0,1,2 (default: all) and receives a snapshot of each symbol
// (snapshot_begin, one level per line, snapshot_end) and then every delta and
// trade in engine sequence order. A client that cannot keep up (outbound
// buffer over --max-buffer-bytes) is closed rather than buffered without bound,
// the same policy as the gRPC stream. A closing connection (that cut, the echo of a
// client's close frame, a socket error) is closed once its close frame is out, or
// --close-timeout-ms after it started closing with whatever is left unsent (0: no
// limit, the behaviour before 2026-12-25), so a client that never reads again does
// not keep its socket. What a closing connection's client sends meanwhile is read and
// dropped, so it cannot wake the writer on every pass.
//
// Threads: one gRPC reader per shard frames each update once and queues it to
// every writer. --writers K threads (ws-write-<i>, default 1) each own a share
// of the connections with their own poll() loop: handshake, snapshot, reads,
// frames, writes. The main thread only accepts, handing connection i to writer
// i mod K. Readers and the acceptor wake a writer through its pipe. A client
// gets its snapshot and then the live stream on its writer's thread, so the
// order of the two is the same as with one writer.
//
// Two opt-in paths (defaults are the original behaviour, so one binary runs both):
//   --writer-wait epoll (Linux only): each writer waits on its own epoll set instead
//     of rebuilding a pollfd per connection on every pass. Connections are added once;
//     POLLOUT interest is turned on only while a connection has unsent bytes.
//   --write-mode shared: a pass writes the shared frames of the batch straight to each
//     connection with one writev (no per-connection copy); only what the socket does
//     not take is copied into the connection's buffer. The slow-consumer rule is the
//     same in both modes: a connection whose unsent bytes plus this batch's frames for
//     it pass --max-buffer-bytes is closed (1009), before anything of the batch is sent.
//   EXCHANGE_WS_WRITER_WAIT and EXCHANGE_WS_WRITE_MODE set the defaults of the two flags
//     (so a test suite can run every gateway on the new path); a flag overrides them.
//   EXCHANGE_TEST_WS_SNDBUF=B sets SO_SNDBUF on every client socket (test only).
// At exit each writer prints one `writer <i> passes ...` line: per pass (a wake with
// queued updates), its wall time, its thread CPU, wake to first write, queue to wake
// (the oldest queued update's hand-over to the wake), and the loop's own work outside
// the pass (pollfd rebuild, revents scan, close scan), plus write calls and short
// writes. Diagnostics for the fan-out study (bench/predictions); cheap enough to stay on.
//
// Wire format (one object per frame):
//   {"t":"snapshot_begin","s":0,"seq":123}
//   {"t":"snap","s":0,"seq":123,"side":"b","px":100500,"qty":300}  one resting level of the
//   snapshot
//   {"t":"snapshot_end","s":0,"seq":123}
//   {"t":"l2","s":0,"seq":124,"side":"b","px":100500,"qty":300}    qty 0 = level removed
//   {"t":"trade","s":0,"seq":125,"side":"s","px":100500,"qty":100} side = aggressor
//   {"t":"heartbeat"}                                                 when the shard sends one
#include <arpa/inet.h>
#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>
#if defined(__linux__)
#include <sys/epoll.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "server/cancel_slots.h"
#include "server/channel_args.h"

namespace xv1 = exchange::v1;

namespace {

struct Args {
  int port = 8080;
  std::vector<std::string> targets;
  uint32_t symbols = 1;
  uint32_t depth = 10;
  size_t max_buffer = 4u << 20;
  int writers = 1;  // threads that own the connections (connection i on writer i mod K)
  bool epoll_wait = false;    // --writer-wait epoll (else poll, the original loop)
  bool shared_write = false;  // --write-mode shared (else copy, the original drain)
  long close_timeout_ms = 5000;  // a closing connection's limit; 0 = none
};

bool set_wait(Args& a, const std::string& v) {
  if (v == "poll")
    a.epoll_wait = false;
  else if (v == "epoll")
    a.epoll_wait = true;
  else
    return false;
  return true;
}

bool set_write(Args& a, const std::string& v) {
  if (v == "copy")
    a.shared_write = false;
  else if (v == "shared")
    a.shared_write = true;
  else
    return false;
  return true;
}

[[noreturn]] void usage(int code = 2) {
  std::fprintf(
      code == 0 ? stdout : stderr,
      "usage: md_ws_gateway --port P --targets h:p[,h:p...] --symbols N [--depth D] "
      "[--max-buffer-bytes B] "
      "[--writers K] [--writer-wait poll|epoll] [--write-mode copy|shared] "
      "[--close-timeout-ms MS]\n"
      "  --close-timeout-ms MS  close a closing connection (slow-consumer cut, close echo)\n"
      "                         MS after it started closing, sent or not (default 5000;\n"
      "                         0 = wait for its close frame to go out however long;\n"
      "                         at most 86400000)\n");
  std::exit(code);
}

// A whole decimal number in [0, max], or the usage error.
long parse_nonneg(const std::string& v, long max) {
  if (v.empty() || v[0] < '0' || v[0] > '9') usage();
  char* end = nullptr;
  errno = 0;
  long n = std::strtol(v.c_str(), &end, 10);
  if (errno != 0 || *end != '\0' || n > max) usage();
  return n;
}

Args parse(int argc, char** argv) {
  Args a;
  // Environment defaults (a test suite runs every gateway on one path); flags override.
  if (const char* e = std::getenv("EXCHANGE_WS_WRITER_WAIT"); e && *e && !set_wait(a, e)) usage();
  if (const char* e = std::getenv("EXCHANGE_WS_WRITE_MODE"); e && *e && !set_write(a, e)) usage();
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    auto next = [&] {
      if (i + 1 >= argc) usage();
      return std::string(argv[++i]);
    };
    if (s == "--port") a.port = std::atoi(next().c_str());
    else if (s == "--targets") {
      std::string t = next();
      size_t pos = 0;
      while (pos <= t.size()) {
        size_t c = t.find(',', pos);
        if (c == std::string::npos) c = t.size();
        if (c > pos) a.targets.push_back(t.substr(pos, c - pos));
        pos = c + 1;
      }
    } else if (s == "--symbols") a.symbols = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--depth") a.depth = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--max-buffer-bytes") a.max_buffer = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--writers")
      a.writers = std::atoi(next().c_str());
    else if (s == "--writer-wait") {
      if (!set_wait(a, next())) usage();
    } else if (s == "--write-mode") {
      if (!set_write(a, next())) usage();
    } else if (s == "--close-timeout-ms")
      a.close_timeout_ms = parse_nonneg(next(), 86'400'000);  // a day: no overflow in ns
    else if (s == "--help")
      usage(0);
    else
      usage();
  }
  if (a.targets.empty() || a.writers < 1 || a.writers > 64) usage();
#if !defined(__linux__)
  if (a.epoll_wait) {
    std::fprintf(stderr, "md_ws_gateway: --writer-wait epoll needs Linux\n");
    std::exit(2);
  }
#endif
  return a;
}

// ------------------------------------------------------------------ SHA-1 + base64 (handshake only)
std::array<uint8_t, 20> sha1(const std::string& in) {
  uint32_t h[5] = {0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0};
  std::vector<uint8_t> msg(in.begin(), in.end());
  const uint64_t bits = static_cast<uint64_t>(in.size()) * 8;
  msg.push_back(0x80);
  while (msg.size() % 64 != 56) msg.push_back(0);
  for (int i = 7; i >= 0; --i) msg.push_back(static_cast<uint8_t>(bits >> (8 * i)));
  auto rol = [](uint32_t x, int n) { return (x << n) | (x >> (32 - n)); };
  for (size_t off = 0; off < msg.size(); off += 64) {
    uint32_t w[80];
    for (int i = 0; i < 16; ++i)
      w[i] = static_cast<uint32_t>(msg[off + 4 * static_cast<size_t>(i)]) << 24 |
             static_cast<uint32_t>(msg[off + 4 * static_cast<size_t>(i) + 1]) << 16 |
             static_cast<uint32_t>(msg[off + 4 * static_cast<size_t>(i) + 2]) << 8 |
             static_cast<uint32_t>(msg[off + 4 * static_cast<size_t>(i) + 3]);
    for (int i = 16; i < 80; ++i) w[i] = rol(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
    uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4];
    for (int i = 0; i < 80; ++i) {
      uint32_t f, k;
      if (i < 20) { f = (b & c) | (~b & d); k = 0x5A827999; }
      else if (i < 40) { f = b ^ c ^ d; k = 0x6ED9EBA1; }
      else if (i < 60) { f = (b & c) | (b & d) | (c & d); k = 0x8F1BBCDC; }
      else { f = b ^ c ^ d; k = 0xCA62C1D6; }
      uint32_t t = rol(a, 5) + f + e + k + w[i];
      e = d; d = c; c = rol(b, 30); b = a; a = t;
    }
    h[0] += a; h[1] += b; h[2] += c; h[3] += d; h[4] += e;
  }
  std::array<uint8_t, 20> out{};
  for (int i = 0; i < 5; ++i)
    for (int j = 0; j < 4; ++j) out[static_cast<size_t>(4 * i + j)] = static_cast<uint8_t>(h[i] >> (24 - 8 * j));
  return out;
}

std::string base64(const uint8_t* p, size_t n) {
  static const char* tbl = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  for (size_t i = 0; i < n; i += 3) {
    uint32_t v = static_cast<uint32_t>(p[i]) << 16;
    if (i + 1 < n) v |= static_cast<uint32_t>(p[i + 1]) << 8;
    if (i + 2 < n) v |= static_cast<uint32_t>(p[i + 2]);
    out.push_back(tbl[(v >> 18) & 63]);
    out.push_back(tbl[(v >> 12) & 63]);
    out.push_back(i + 1 < n ? tbl[(v >> 6) & 63] : '=');
    out.push_back(i + 2 < n ? tbl[v & 63] : '=');
  }
  return out;
}

// ------------------------------------------------------------------ L2 books kept from the stream
struct Book {
  std::map<int64_t, int64_t, std::greater<>> bids;  // price -> qty, best first
  std::map<int64_t, int64_t> asks;
  uint64_t seq = 0;
};

// Shard update types (market_data.h MdType): 0 level, 1 trade, 2 snapshot level, 3 heartbeat.
enum : uint32_t { kLevel = 0, kTrade = 1, kSnapshot = 2, kHeartbeat = 3 };

std::string json_level(const char* type, uint32_t sym, uint64_t seq, uint32_t side, int64_t px, int64_t qty) {
  char buf[192];
  std::snprintf(buf, sizeof buf, "{\"t\":\"%s\",\"s\":%u,\"seq\":%llu,\"side\":\"%s\",\"px\":%lld,\"qty\":%lld}", type, sym,
                static_cast<unsigned long long>(seq), side == 0 ? "b" : "s", static_cast<long long>(px),
                static_cast<long long>(qty));
  return buf;
}

std::string json_marker(const char* type, uint32_t sym, uint64_t seq) {
  char buf[96];
  std::snprintf(buf, sizeof buf, "{\"t\":\"%s\",\"s\":%u,\"seq\":%llu}", type, sym, static_cast<unsigned long long>(seq));
  return buf;
}

// JSON for one live update from the shard.
std::string json_update(const xv1::MarketDataUpdate& u) {
  const char* type = u.type() == kLevel ? "l2" : u.type() == kTrade ? "trade" : "snap";
  return json_level(type, u.symbol(), u.seq(), u.side(), u.price(), u.qty());
}

// One update for the writers: framed once by the reader that received it and
// shared by every writer. sym = UINT32_MAX is a heartbeat for every client.
struct Item {
  uint32_t sym;
  std::shared_ptr<const std::string> frame;
};

std::string frame_text(const std::string& payload) {
  std::string f;
  f.push_back(static_cast<char>(0x81));  // FIN + text
  if (payload.size() < 126) {
    f.push_back(static_cast<char>(payload.size()));
  } else if (payload.size() < 65536) {
    f.push_back(static_cast<char>(126));
    f.push_back(static_cast<char>(payload.size() >> 8));
    f.push_back(static_cast<char>(payload.size() & 0xff));
  } else {
    f.push_back(static_cast<char>(127));
    for (int i = 7; i >= 0; --i) f.push_back(static_cast<char>((static_cast<uint64_t>(payload.size()) >> (8 * i)) & 0xff));
  }
  f += payload;
  return f;
}

std::string frame_control(uint8_t opcode, const std::string& payload) {
  std::string f;
  f.push_back(static_cast<char>(0x80 | opcode));
  f.push_back(static_cast<char>(payload.size() & 0x7f));
  f += payload;
  return f;
}

void name_thread(const char* name) {
#if defined(__APPLE__)
  pthread_setname_np(name);
#elif defined(__linux__)
  pthread_setname_np(pthread_self(), name);
#endif
}

int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

int64_t thread_cpu_ns() {
  timespec ts{};
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
  return static_cast<int64_t>(ts.tv_sec) * 1000000000 + static_cast<int64_t>(ts.tv_nsec);
}

// Nearest-rank quantile of nanosecond samples, in microseconds (0 when empty).
double quant_us(std::vector<int64_t>& v, double q) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  size_t rank = static_cast<size_t>(q * static_cast<double>(v.size()) + 0.999999);
  rank = std::clamp<size_t>(rank, 1, v.size());
  return static_cast<double>(v[rank - 1]) / 1000.0;
}

class Gateway {
 public:
  explicit Gateway(Args a) : args_(std::move(a)), books_(args_.symbols) {}

  int run() {
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(args_.port));
    if (bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 || listen(lfd, 128) != 0) {
      std::perror("md_ws_gateway: bind/listen");
      return 1;
    }
    fcntl(lfd, F_SETFL, O_NONBLOCK);
    for (int i = 0; i < args_.writers; ++i) {
      auto w = std::make_unique<Worker>();
      int pipefd[2];
      if (pipe(pipefd) != 0) return 1;
      // Both ends non-blocking: a full pipe already holds a pending wake.
      fcntl(pipefd[0], F_SETFL, O_NONBLOCK);
      fcntl(pipefd[1], F_SETFL, O_NONBLOCK);
      w->wake_r = pipefd[0];
      w->wake_w = pipefd[1];
#if defined(__linux__)
      if (args_.epoll_wait) {
        w->ep = epoll_create1(EPOLL_CLOEXEC);
        if (w->ep < 0) {
          std::perror("md_ws_gateway: epoll_create1");
          return 1;
        }
      }
#endif
      workers_.push_back(std::move(w));
    }
    std::fprintf(
        stderr,
        "md_ws_gateway: ws://0.0.0.0:%d/?symbols=... from %zu shard(s), %u symbols, %d writer(s), "
        "wait %s, write %s\n",
        args_.port, args_.targets.size(), args_.symbols, args_.writers, wait_name(), write_name());
    for (size_t i = 0; i < workers_.size(); ++i)
      workers_[i]->th = std::thread([this, i] { writer(i); });
    for (size_t i = 0; i < args_.targets.size(); ++i)
      readers_.emplace_back([this, i] { reader(i, args_.targets[i]); });

    // This thread only accepts; connection i goes to writer i mod K, which owns
    // it from then on: handshake, reads, frames, writes, close.
    size_t next = 0;
    // Test only: SO_SNDBUF on every client socket, so a test fills a socket with a few
    // hundred KB instead of the kernel's autotuned megabytes.
    int test_sndbuf = 0;
    if (const char* e = std::getenv("EXCHANGE_TEST_WS_SNDBUF")) test_sndbuf = std::atoi(e);
    while (!stop_.load()) {
      pollfd p{lfd, POLLIN, 0};
      if (poll(&p, 1, 100) <= 0 || !(p.revents & POLLIN)) continue;
      for (;;) {
        int fd = accept(lfd, nullptr, nullptr);
        if (fd < 0) break;
        fcntl(fd, F_SETFL, O_NONBLOCK);
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
        if (test_sndbuf > 0)
          setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &test_sndbuf, sizeof test_sndbuf);
        Worker& w = *workers_[next++ % workers_.size()];
        {
          std::lock_guard<std::mutex> lk(w.mu);
          w.fresh.push_back(fd);
        }
        w.wake();
      }
    }
    for (auto& w : workers_) w->wake();
    for (auto& w : workers_) w->th.join();
    close(lfd);
    // A reader blocks in Read() until its shard sends something; a shard that is up but
    // silent would hold it, and this join, for ever. stop_ is set by now (the signal
    // handler only sets it): cancel every open call here, never from the handler.
    reader_calls_.cancel_all();
    for (auto& t : readers_) t.join();
    uint64_t frames = 0, served = 0, dropped = 0, close_timeouts = 0;
    for (auto& w : workers_) {
      close_timeouts += w->close_timeouts;
      frames += w->frames;
      served += w->served;
      dropped += w->dropped;
      close(w->wake_r);
      close(w->wake_w);
      if (w->ep >= 0) close(w->ep);
    }
    std::fprintf(stderr,
                 "md_ws_gateway: %llu updates received, %llu frames sent, %llu clients served, "
                 "%llu dropped (slow), "
                 "%d writer(s), wait %s, write %s\n",
                 static_cast<unsigned long long>(updates_.load()),
                 static_cast<unsigned long long>(frames), static_cast<unsigned long long>(served),
                 static_cast<unsigned long long>(dropped), args_.writers, wait_name(),
                 write_name());
    std::string per;
    for (auto& w : workers_) per += (per.empty() ? "" : ",") + std::to_string(w->served);
    std::fprintf(stderr, "md_ws_gateway: clients per writer: %s\n", per.c_str());
    for (size_t i = 0; i < workers_.size(); ++i) {
      Worker& w = *workers_[i];
      std::fprintf(
          stderr,
          "md_ws_gateway: writer %zu passes %llu sampled %zu pass_us p50 %.1f p99 %.1f max %.1f "
          "cpu_us p50 %.1f p99 %.1f first_write_us p50 %.1f p99 %.1f "
          "queue_wake_us p50 %.1f p99 %.1f loop_us p50 %.1f p99 %.1f writes %llu short %llu\n",
          i, static_cast<unsigned long long>(w.passes), w.pass_ns.size(), quant_us(w.pass_ns, 0.5),
          quant_us(w.pass_ns, 0.99), quant_us(w.pass_ns, 1.0), quant_us(w.cpu_ns, 0.5),
          quant_us(w.cpu_ns, 0.99), quant_us(w.first_ns, 0.5), quant_us(w.first_ns, 0.99),
          quant_us(w.qwait_ns, 0.5), quant_us(w.qwait_ns, 0.99), quant_us(w.loop_ns, 0.5),
          quant_us(w.loop_ns, 0.99), static_cast<unsigned long long>(w.writes),
          static_cast<unsigned long long>(w.short_writes));
    }
    std::fprintf(stderr, "md_ws_gateway: %llu closing connection(s) closed at the close timeout\n",
                 static_cast<unsigned long long>(close_timeouts));
    return 0;
  }

  void stop() { stop_.store(true); }

 private:
  static constexpr size_t kMaxSamples = 1u << 18;  // per writer and statistic (2 MiB each)

  const char* wait_name() const { return args_.epoll_wait ? "epoll" : "poll"; }
  const char* write_name() const { return args_.shared_write ? "shared" : "copy"; }

  struct Conn {
    int fd;
    std::string in;   // bytes read, not yet consumed
    std::string out;  // bytes to write
    bool upgraded = false;
    bool closing = false;
    bool closing_timed = false;  // closing_since is set
    bool in_eof = false;         // a closing connection's peer sent FIN: its input no longer asked
    bool in_armed = true;    // epoll: EPOLLIN in the interest set
    bool out_armed = false;  // epoll: EPOLLOUT in the interest set
    std::chrono::steady_clock::time_point closing_since;  // first sweep that saw it closing
    std::vector<bool> wants;
  };

  // A writer thread and what it owns. `mu` guards `q` and `fresh` (filled by the
  // readers and the acceptor, who then write a byte to the wake pipe); `conns`
  // and the counters belong to the writer's thread alone.
  struct Worker {
    std::thread th;
    int wake_r = -1, wake_w = -1;
    std::mutex mu;
    std::deque<Item> q;
    std::vector<int> fresh;
    std::vector<std::unique_ptr<Conn>> conns;
    uint64_t frames = 0, served = 0, dropped = 0, close_timeouts = 0;
    int ep = -1;          // --writer-wait epoll: this writer's epoll set
    int64_t q_since = 0;  // under mu: when the oldest update now in q was queued
    // Pass statistics (writer thread only), printed at exit.
    bool in_pass = false;
    int64_t pass_first = 0;  // first write of the current pass (0: none yet)
    std::vector<int64_t> pass_ns, cpu_ns, first_ns, qwait_ns, loop_ns;
    uint64_t passes = 0, writes = 0, short_writes = 0;
    std::vector<iovec> iov;  // --write-mode shared: one connection's frames of a batch
    void wake() {
      char c = 1;
      (void)!write(wake_w, &c, 1);
    }
  };

  // One writer: its own wait loop over its own connections (poll by default,
  // epoll with --writer-wait epoll).
  void writer(size_t idx) {
    char name[16];
    std::snprintf(name, sizeof name, "ws-write-%zu", idx);
    name_thread(name);
    Worker& w = *workers_[idx];
#if defined(__linux__)
    if (args_.epoll_wait)
      writer_epoll(w);
    else
      writer_poll(w);
#else
    writer_poll(w);
#endif
    for (auto& c : w.conns) close(c->fd);
    std::lock_guard<std::mutex> lk(w.mu);
    for (int fd : w.fresh) close(fd);
  }

  // The wake pipe fired: take the queue and the new connections, then write the
  // queued updates to every connection (one pass). Returns the pass's wall time
  // from `t_wake`, or -1 when nothing was queued (a wake for new connections only).
  int64_t wake_pass(Worker& w, std::deque<Item>& q, std::vector<int>& fresh, int64_t t_wake) {
    const int64_t cpu0 = thread_cpu_ns();
    char buf[256];
    while (read(w.wake_r, buf, sizeof buf) > 0) {
    }
    int64_t q_since = 0;
    {
      std::lock_guard<std::mutex> lk(w.mu);
      q.swap(w.q);
      fresh.swap(w.fresh);
      q_since = w.q_since;
      w.q_since = 0;
    }
    for (int fd : fresh) {
      auto c = std::make_unique<Conn>();
      c->fd = fd;
      c->wants.assign(args_.symbols, true);
#if defined(__linux__)
      if (w.ep >= 0) {
        epoll_event ev{};
        ev.events = kIn;
        ev.data.ptr = c.get();
        if (epoll_ctl(w.ep, EPOLL_CTL_ADD, fd, &ev) != 0) {
          close(fd);
          continue;
        }
      }
#endif
      w.conns.push_back(std::move(c));
      ++w.served;
    }
    fresh.clear();
    if (q.empty()) return -1;
    w.in_pass = true;
    w.pass_first = 0;
    if (args_.shared_write)
      drain_shared(w, q);
    else
      drain(w, q);
    w.in_pass = false;
    q.clear();
    const int64_t t_end = now_ns();
    ++w.passes;
    if (w.pass_ns.size() < kMaxSamples) {  // a long-lived gateway keeps the first ones
      w.pass_ns.push_back(t_end - t_wake);
      w.cpu_ns.push_back(thread_cpu_ns() - cpu0);
      if (w.pass_first) w.first_ns.push_back(w.pass_first - t_wake);
      if (q_since) w.qwait_ns.push_back(t_wake - q_since);
    }
    return t_end - t_wake;
  }

  // The original loop: a pollfd per connection rebuilt on every pass. A connection
  // handed over in a pass has no pollfd until the next one; only polled connections
  // are read.
  void writer_poll(Worker& w) {
    std::vector<pollfd> pfds;
    std::deque<Item> q;
    std::vector<int> fresh;
    while (!stop_.load()) {
      const int64_t t_top = now_ns();
      pfds.clear();
      pfds.push_back({w.wake_r, POLLIN, 0});
      const size_t polled = w.conns.size();
      for (auto& c : w.conns) {
        short ev = c->in_eof ? 0 : POLLIN;
        if (!c->out.empty()) ev = static_cast<short>(ev | POLLOUT);
        pfds.push_back({c->fd, ev, 0});
      }
      const int64_t t_wait = now_ns();
      int n = poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 100);
      const int64_t t_ret = now_ns();
      if (n < 0) continue;
      int64_t pass = -1;
      if (pfds[0].revents & POLLIN) pass = wake_pass(w, q, fresh, t_ret);
      for (size_t i = 0; i < polled; ++i) {
        Conn& c = *w.conns[i];
        short re = pfds[i + 1].revents;
        if (re & (POLLERR | POLLHUP | POLLNVAL)) c.closing = true;
        if (re & POLLIN) {
          if (!c.closing)
            on_readable(w, c);
          else
            discard_input(c);
        }
        // A closing connection is still flushed: its buffer holds the close frame (a
        // slow-consumer cut or a close echo), and the sweep below closes it once empty.
        if (re & POLLOUT) flush(w, c);
      }
      // Close what asked to close once its buffer drained (or immediately on error), or
      // once it has been closing for --close-timeout-ms, whatever is still unsent. The
      // clock starts at the sweep of the pass that set `closing` and is never extended.
      const auto now = std::chrono::steady_clock::now();
      for (size_t i = 0; i < w.conns.size();) {
        Conn& c = *w.conns[i];
        if (close_due(w, c, now)) {
          close(c.fd);
          w.conns.erase(w.conns.begin() + static_cast<long>(i));
        } else {
          ++i;
        }
      }
      if (pass >= 0 && w.loop_ns.size() < kMaxSamples)
        w.loop_ns.push_back((t_wait - t_top) + (now_ns() - t_ret - pass));
    }
  }

  // The sweep's test, both loops: true when a closing connection is to be closed now
  // (its buffer, the close frame, is out), after clearing a buffer that has waited
  // --close-timeout-ms since the first sweep that saw the connection closing.
  bool close_due(Worker& w, Conn& c, std::chrono::steady_clock::time_point now) {
    if (c.closing && !c.out.empty() && args_.close_timeout_ms > 0) {
      if (!c.closing_timed) {
        c.closing_timed = true;
        c.closing_since = now;
      } else if (now - c.closing_since >= std::chrono::milliseconds(args_.close_timeout_ms)) {
        c.out.clear();
        ++w.close_timeouts;
      }
    }
    return c.closing && c.out.empty();
  }

#if defined(__linux__)
  static constexpr uint32_t kIn = static_cast<uint32_t>(EPOLLIN);
  static constexpr uint32_t kOut = static_cast<uint32_t>(EPOLLOUT);
  static constexpr uint32_t kErr = static_cast<uint32_t>(EPOLLERR);
  static constexpr uint32_t kHup = static_cast<uint32_t>(EPOLLHUP);

  // --writer-wait epoll: connections join the writer's epoll set once (EPOLLIN,
  // level-triggered); EPOLLOUT is in the set only while a connection has unsent
  // bytes. A closing connection's input is read and dropped as on the poll path, and
  // EPOLLIN leaves the set at its FIN. Events carry the Conn pointer; connections are
  // erased only after the pass's events are handled.
  void writer_epoll(Worker& w) {
    epoll_event wev{};
    wev.events = kIn;
    wev.data.ptr = nullptr;  // the wake pipe
    if (epoll_ctl(w.ep, EPOLL_CTL_ADD, w.wake_r, &wev) != 0) {
      std::perror("md_ws_gateway: epoll_ctl wake");
      std::exit(1);
    }
    std::vector<epoll_event> evs(1024);
    std::deque<Item> q;
    std::vector<int> fresh;
    while (!stop_.load()) {
      int n = epoll_wait(w.ep, evs.data(), static_cast<int>(evs.size()), 100);
      const int64_t t_ret = now_ns();
      if (n < 0) continue;
      const size_t got = static_cast<size_t>(n);
      bool woke = false;
      for (size_t i = 0; i < got; ++i)
        if (evs[i].data.ptr == nullptr) woke = true;
      int64_t pass = -1;
      if (woke) pass = wake_pass(w, q, fresh, t_ret);
      for (size_t i = 0; i < got; ++i) {
        auto* cp = static_cast<Conn*>(evs[i].data.ptr);
        if (cp == nullptr) continue;
        Conn& c = *cp;
        const uint32_t re = evs[i].events;
        if (re & (kErr | kHup)) c.closing = true;
        if (re & kIn) {
          if (!c.closing)
            on_readable(w, c);
          else
            discard_input(c);
        }
        if (re & kOut) flush(w, c);  // closing too: the close frame goes out first
      }
      const auto now = std::chrono::steady_clock::now();
      for (size_t i = 0; i < w.conns.size();) {
        Conn& c = *w.conns[i];
        if (close_due(w, c, now)) {
          epoll_ctl(w.ep, EPOLL_CTL_DEL, c.fd, nullptr);
          close(c.fd);
          w.conns.erase(w.conns.begin() + static_cast<long>(i));
        } else {
          sync_interest(w, c);
          ++i;
        }
      }
      if (pass >= 0 && w.loop_ns.size() < kMaxSamples) w.loop_ns.push_back(now_ns() - t_ret - pass);
    }
  }

  void sync_interest(Worker& w, Conn& c) {
    const bool want_in = !c.in_eof, want_out = !c.out.empty();
    if (want_in == c.in_armed && want_out == c.out_armed) return;
    epoll_event ev{};
    ev.events = (want_in ? kIn : 0u) | (want_out ? kOut : 0u);
    ev.data.ptr = &c;
    if (epoll_ctl(w.ep, EPOLL_CTL_MOD, c.fd, &ev) != 0) {
      c.closing = true;
      c.out.clear();
      return;
    }
    c.in_armed = want_in;
    c.out_armed = want_out;
  }
#endif

  // gRPC reader: one shard's stream in, books updated, each update framed once
  // and queued to every writer.
  void reader(size_t idx, const std::string& target) {
    while (!stop_.load()) {
      // A new channel on every resubscribe, so a restarted shard is reached within the
      // test's bound even with gRPC's default backoff (tools/tests/evidence/
      // reconnect_backoff.md). The cap is kept for consistency with the other clients.
      auto chan = grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(),
                                            exchange::net::client_channel_args());
      auto stub = xv1::Exchange::NewStub(chan);
      grpc::ClientContext ctx;
      xv1::MarketDataRequest req;
      req.set_depth(args_.depth);
      auto stream = stub->SubscribeMarketData(&ctx, req);
      // Held for cancel_all() until the end of this scope; declared after ctx, so cleared
      // before ctx dies. A stop already under way cancels the call at once.
      auto held = reader_calls_.hold(idx, ctx);
      {  // a (re)subscription starts with a full snapshot: forget the old books
        std::lock_guard<std::mutex> lk(books_mu_);
        for (Book& b : books_) {
          b.bids.clear();
          b.asks.clear();
        }
      }
      xv1::MarketDataBatch batch;
      std::vector<Item> items;
      while (!stop_.load() && stream->Read(&batch)) {
        items.clear();
        {
          std::lock_guard<std::mutex> lk(books_mu_);
          for (const auto& u : batch.updates()) {
            if (u.type() == kHeartbeat) {
              items.push_back({UINT32_MAX, std::make_shared<const std::string>(
                                               frame_text("{\"t\":\"heartbeat\"}"))});
              continue;
            }
            if (u.symbol() >= args_.symbols) continue;
            apply_to_book(u);
            items.push_back(
                {u.symbol(), std::make_shared<const std::string>(frame_text(json_update(u)))});
          }
        }
        updates_.fetch_add(static_cast<uint64_t>(batch.updates_size()), std::memory_order_relaxed);
        if (items.empty()) continue;
        for (auto& w : workers_) {
          {
            std::lock_guard<std::mutex> lk(w->mu);
            if (w->q.empty()) w->q_since = now_ns();
            w->q.insert(w->q.end(), items.begin(), items.end());
          }
          w->wake();
        }
      }
      if (stop_.load()) break;
      std::fprintf(stderr, "md_ws_gateway: stream from %s ended (%s); reconnecting\n", target.c_str(),
                   stream->Finish().error_message().c_str());
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
  }

  void apply_to_book(const xv1::MarketDataUpdate& u) {
    Book& b = books_[u.symbol()];
    if (u.type() == kLevel || u.type() == kSnapshot) {
      auto set = [&](auto& side) {
        if (u.qty() == 0) side.erase(u.price());
        else side[u.price()] = u.qty();
      };
      if (u.side() == 0) set(b.bids);
      else set(b.asks);
    }
    b.seq = u.seq();
  }

  // Snapshot of one symbol from the gateway's own book, for a new client.
  void snapshot_json(uint32_t sym, std::vector<std::string>& out) {
    std::lock_guard<std::mutex> lk(books_mu_);
    const Book& b = books_[sym];
    out.push_back(json_marker("snapshot_begin", sym, b.seq));
    size_t n = 0;
    for (auto& [px, qty] : b.bids) {
      if (n++ >= args_.depth) break;
      out.push_back(json_level("snap", sym, b.seq, 0, px, qty));
    }
    n = 0;
    for (auto& [px, qty] : b.asks) {
      if (n++ >= args_.depth) break;
      out.push_back(json_level("snap", sym, b.seq, 1, px, qty));
    }
    out.push_back(json_marker("snapshot_end", sym, b.seq));
  }

  // Every queued update to every connection of this writer that wants it, then
  // one write per connection.
  void drain(Worker& w, const std::deque<Item>& q) {
    for (const Item& it : q) {
      for (auto& c : w.conns) {
        if (!c->upgraded || c->closing) continue;
        if (it.sym != UINT32_MAX && !c->wants[it.sym]) continue;
        c->out += *it.frame;
        ++w.frames;
        if (c->out.size() > args_.max_buffer) {  // slow consumer: cut it off
          c->out.clear();
          c->out = frame_control(0x8, std::string("\x03\xf1", 2) + "slow consumer");  // 1009 message too big
          c->closing = true;
          ++w.dropped;
        }
      }
    }
    for (auto& c : w.conns)
      if (!c->out.empty()) flush(w, *c);
  }

  // --write-mode shared: per connection, the batch's frames it wants go out in one
  // writev straight from the shared frames; only what the socket does not take is
  // copied into `out`. The cutoff is drain()'s: frames counted in order until the
  // unsent bytes plus the batch pass --max-buffer-bytes, then the connection gets the
  // 1009 close instead of any of the batch. A connection that already has unsent
  // bytes gets the batch appended behind them (order kept) and a flush.
  void drain_shared(Worker& w, const std::deque<Item>& q) {
    for (auto& cp : w.conns) {
      Conn& c = *cp;
      if (!c.upgraded || c.closing) continue;
      w.iov.clear();
      size_t total = c.out.size();
      bool cut = false;
      for (const Item& it : q) {
        if (it.sym != UINT32_MAX && !c.wants[it.sym]) continue;
        ++w.frames;
        total += it.frame->size();
        if (total > args_.max_buffer) {
          cut = true;
          break;
        }
        w.iov.push_back({const_cast<char*>(it.frame->data()), it.frame->size()});
      }
      if (cut) {  // slow consumer: cut it off
        c.out = frame_control(0x8, std::string("\x03\xf1", 2) + "slow consumer");  // 1009
        c.closing = true;
        ++w.dropped;
        flush(w, c);
        continue;
      }
      if (w.iov.empty()) continue;
      if (!c.out.empty()) {
        for (const iovec& v : w.iov) c.out.append(static_cast<const char*>(v.iov_base), v.iov_len);
        flush(w, c);
        continue;
      }
      write_iov(w, c);
    }
  }

  // writev of w.iov to an idle connection; the unsent tail (from inside a frame,
  // if a write stopped there) is copied into c.out.
  void write_iov(Worker& w, Conn& c) {
    const size_t n = w.iov.size();
    size_t i = 0;
    while (i < n) {
      const size_t end = i + std::min<size_t>(n - i, static_cast<size_t>(IOV_MAX));
      note_write(w);
      ssize_t r = writev(c.fd, &w.iov[i], static_cast<int>(end - i));
      if (r < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
          ++w.short_writes;
          break;
        }
        c.closing = true;
        c.out.clear();
        return;
      }
      size_t done = static_cast<size_t>(r);
      while (i < end && done >= w.iov[i].iov_len) {
        done -= w.iov[i].iov_len;
        ++i;
      }
      if (i < end) {  // the socket took less than the chunk
        ++w.short_writes;
        if (done > 0) {
          c.out.append(static_cast<const char*>(w.iov[i].iov_base) + done, w.iov[i].iov_len - done);
          ++i;
        }
        break;
      }
    }
    for (; i < n; ++i) c.out.append(static_cast<const char*>(w.iov[i].iov_base), w.iov[i].iov_len);
  }

  void note_write(Worker& w) {
    ++w.writes;
    if (w.in_pass && w.pass_first == 0) w.pass_first = now_ns();
  }

  void flush(Worker& w, Conn& c) {
    while (!c.out.empty()) {
      note_write(w);
      ssize_t n = write(c.fd, c.out.data(), c.out.size());
      if (n > 0) {
        c.out.erase(0, static_cast<size_t>(n));
      } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        ++w.short_writes;
        return;
      } else {
        c.closing = true;
        c.out.clear();
        return;
      }
    }
  }

  void on_readable(Worker& w, Conn& c) {
    char buf[4096];
    ssize_t n = read(c.fd, buf, sizeof buf);
    if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
      c.closing = true;
      c.out.clear();
      return;
    }
    if (n < 0) return;
    c.in.append(buf, static_cast<size_t>(n));
    if (!c.upgraded)
      handshake(w, c);
    else
      while (parse_frame(w, c)) {
      }
  }
  // A closing connection's input is read and dropped (RFC 6455 5.5.1: after its close
  // frame an endpoint sends nothing more, and the gateway has nothing to answer). Left
  // unread, a byte or a FIN would wake poll on every pass for as long as the close frame
  // waits, and close() with unread input sends a reset that can drop that frame from the
  // socket. A FIN stops the reads (the peer may still read: the flush goes on); an error
  // means nothing more can be sent either.
  static void discard_input(Conn& c) {
    char buf[4096];
    ssize_t n = read(c.fd, buf, sizeof buf);
    if (n == 0)
      c.in_eof = true;
    else if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)
      c.out.clear();
  }
  void handshake(Worker& w, Conn& c) {
    size_t end = c.in.find("\r\n\r\n");
    if (end == std::string::npos) {
      if (c.in.size() > 16384) c.closing = true;
      return;
    }
    std::string req = c.in.substr(0, end + 4);
    c.in.erase(0, end + 4);
    // Request line: GET /?symbols=0,1 HTTP/1.1
    size_t sp1 = req.find(' '), sp2 = req.find(' ', sp1 + 1);
    std::string path = sp1 != std::string::npos && sp2 != std::string::npos ? req.substr(sp1 + 1, sp2 - sp1 - 1) : "/";
    std::string key;
    size_t k = req.find("Sec-WebSocket-Key:");
    if (k != std::string::npos) {
      size_t s = k + 18;
      while (s < req.size() && req[s] == ' ') ++s;
      size_t e = req.find("\r\n", s);
      key = req.substr(s, e - s);
    }
    if (key.empty() || req.rfind("GET ", 0) != 0) {
      c.out = "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n";
      c.closing = true;
      return;
    }
    size_t q = path.find("symbols=");
    if (q != std::string::npos) {
      std::fill(c.wants.begin(), c.wants.end(), false);
      size_t pos = q + 8;
      while (pos < path.size() && (std::isdigit(static_cast<unsigned char>(path[pos])) || path[pos] == ',')) {
        if (path[pos] == ',') {
          ++pos;
          continue;
        }
        uint32_t sym = static_cast<uint32_t>(std::strtoul(path.c_str() + pos, nullptr, 10));
        if (sym < args_.symbols) c.wants[sym] = true;
        while (pos < path.size() && std::isdigit(static_cast<unsigned char>(path[pos]))) ++pos;
      }
    }
    auto digest = sha1(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    c.out = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
            base64(digest.data(), digest.size()) + "\r\n\r\n";
    c.upgraded = true;
    // Snapshot of every subscribed symbol, then live updates follow in order:
    // both happen on this thread, so nothing is missed or duplicated.
    std::vector<std::string> lines;
    for (uint32_t s = 0; s < args_.symbols; ++s)
      if (c.wants[s]) snapshot_json(s, lines);
    for (auto& l : lines) {
      c.out += frame_text(l);
      ++w.frames;
    }
    flush(w, c);
  }

  // One client frame: ping -> pong, close -> close, text/binary ignored.
  bool parse_frame(Worker& w, Conn& c) {
    if (c.in.size() < 2) return false;
    const auto* p = reinterpret_cast<const uint8_t*>(c.in.data());
    const uint8_t opcode = p[0] & 0x0f;
    const bool masked = p[1] & 0x80;
    uint64_t len = p[1] & 0x7f;
    size_t hdr = 2;
    if (len == 126) {
      if (c.in.size() < 4) return false;
      len = static_cast<uint64_t>(p[2]) << 8 | p[3];
      hdr = 4;
    } else if (len == 127) {
      if (c.in.size() < 10) return false;
      len = 0;
      for (int i = 0; i < 8; ++i) len = len << 8 | p[2 + i];
      hdr = 10;
    }
    if (masked) hdr += 4;
    if (len > (1u << 20)) {
      c.closing = true;
      return false;
    }
    if (c.in.size() < hdr + len) return false;
    std::string payload = c.in.substr(hdr, static_cast<size_t>(len));
    if (masked)
      for (size_t i = 0; i < payload.size(); ++i) payload[i] = static_cast<char>(payload[i] ^ c.in[hdr - 4 + (i % 4)]);
    c.in.erase(0, hdr + static_cast<size_t>(len));
    if (opcode == 0x8) {  // close: echo and drop
      c.out += frame_control(0x8, payload.substr(0, 2));
      c.closing = true;
      flush(w, c);
      return false;
    }
    if (opcode == 0x9) c.out += frame_control(0xA, payload);  // ping -> pong
    return true;
  }

  Args args_;
  std::atomic<bool> stop_{false};
  std::vector<std::thread> readers_;
  // Reader i's open call. TryCancel is thread-safe; grpcpp/client_context.h (gRPC 1.85.4):
  // "This method is thread-safe, and can be called multiple times from any thread."
  exchange::net::CancelSlots<grpc::ClientContext> reader_calls_{args_.targets.size()};
  std::mutex books_mu_;
  std::vector<Book> books_;
  std::vector<std::unique_ptr<Worker>> workers_;
  std::atomic<uint64_t> updates_{0};
};

Gateway* g_gateway = nullptr;
void on_signal(int) {
  if (g_gateway) g_gateway->stop();
}

}  // namespace

int main(int argc, char** argv) {
  exchange::net::poll_client_channels_often();  // before gRPC initializes
  Args a = parse(argc, argv);
  Gateway g(a);
  g_gateway = &g;
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  std::signal(SIGPIPE, SIG_IGN);
  // One descriptor per client: a soft limit of 1,024 would cap the clients below
  // 1,000 and leave accept() failing with EMFILE on every poll.
  rlimit nofile{};
  if (getrlimit(RLIMIT_NOFILE, &nofile) == 0 && nofile.rlim_cur < nofile.rlim_max) {
    nofile.rlim_cur = std::min<rlim_t>(nofile.rlim_max, 65536);
    setrlimit(RLIMIT_NOFILE, &nofile);
  }
  return g.run();
}
