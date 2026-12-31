// repl_h2h_client: one load client for every arm of the replication head-to-head
// (bench/predictions/2026-12-30-repl-h2h-etcd.md; the rules are in src/h2h/repl_client.h).
//
//   --arm etcd          etcd's /etcdserverpb.KV/Put, the request written by hand
//   --arm ours-grpc     this repo's /exchange.v1.Exchange/Submit
//   --arm ours-binary   this repo's binary order entry (a different client protocol)
//
// The two gRPC arms share every line of the client path: gRPC's generic stub, callback API,
// one unary call per request with bytes serialized beforehand, --conns channels to the one
// target (the leader), requests dealt to them in turn, and only the call's status read.
//
//   open loop:   --rate R --warm-s W --window-s S          (JSON: counts and histograms)
//   closed loop: --closed N --inflight K                   (JSON: counts, nothing timed)
// The JSON is the raw record. What a blind dry run may print of it is decided in one place,
// scripts/repl_h2h.py, which keeps this file on the runner.
#include <grpcpp/generic/generic_stub.h>
#include <grpcpp/grpcpp.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "h2h/repl_client.h"
#include "server/binary_entry.h"

namespace {

using h2h::repl::Clock;
namespace xv1 = exchange::v1;
namespace binentry = exchange::binentry;

enum class Arm { Etcd, OursGrpc, OursBinary };

struct Args {
  Arm arm = Arm::Etcd;
  std::string arm_name;
  std::string target;
  uint32_t conns = 100;
  uint64_t pacers = 2;
  uint64_t seed = 1;
  uint64_t first = 0;  // request i of this process is request first + i of the flow
  uint64_t rate = 0;
  uint64_t warm_s = 3;
  uint64_t window_s = 15;
  uint64_t drain_s = 5;
  uint64_t closed_n = 0;
  uint64_t inflight = 1;
  int stall_s = 60;
  int connect_s = 20;
  std::string json = "-";
};

[[noreturn]] void usage(const char* why) {
  std::fprintf(
      stderr,
      "repl_h2h_client: %s\n"
      "  --arm etcd|ours-grpc|ours-binary --target HOST:PORT [--conns N] [--pacers P] [--seed S]\n"
      "  [--first I] (--rate R [--warm-s W] [--window-s S] [--drain-s D] | --closed N [--inflight "
      "K])\n"
      "  [--json PATH]\n",
      why);
  std::exit(2);
}

Args parse(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    const std::string k = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) usage(("missing value for " + k).c_str());
      return argv[++i];
    };
    auto num = [&]() -> uint64_t {
      const std::string v = next();
      char* end = nullptr;
      errno = 0;
      const unsigned long long n = std::strtoull(v.c_str(), &end, 10);
      if (v.empty() || *end || errno) usage(("not a whole number: " + v).c_str());
      return n;
    };
    if (k == "--arm") {
      a.arm_name = next();
      if (a.arm_name == "etcd")
        a.arm = Arm::Etcd;
      else if (a.arm_name == "ours-grpc")
        a.arm = Arm::OursGrpc;
      else if (a.arm_name == "ours-binary")
        a.arm = Arm::OursBinary;
      else
        usage("unknown --arm");
    } else if (k == "--target")
      a.target = next();
    else if (k == "--conns")
      a.conns = static_cast<uint32_t>(num());
    else if (k == "--pacers")
      a.pacers = num();
    else if (k == "--seed")
      a.seed = num();
    else if (k == "--first")
      a.first = num();
    else if (k == "--rate")
      a.rate = num();
    else if (k == "--warm-s")
      a.warm_s = num();
    else if (k == "--window-s")
      a.window_s = num();
    else if (k == "--drain-s")
      a.drain_s = num();
    else if (k == "--closed")
      a.closed_n = num();
    else if (k == "--inflight")
      a.inflight = num();
    else if (k == "--stall-s")
      a.stall_s = static_cast<int>(num());
    else if (k == "--connect-s")
      a.connect_s = static_cast<int>(num());
    else if (k == "--json")
      a.json = next();
    else
      usage(("unknown option " + k).c_str());
  }
  if (a.arm_name.empty() || a.target.empty()) usage("--arm and --target are required");
  if ((a.rate == 0) == (a.closed_n == 0)) usage("give exactly one of --rate and --closed");
  if (a.conns == 0 || a.conns > 4096) usage("--conns must be 1..4096");
  if (a.pacers == 0 || a.conns % a.pacers != 0) usage("--conns must be a multiple of --pacers");
  if (a.rate && (a.window_s == 0 || a.rate > 10'000'000)) usage("bad --rate or --window-s");
  if (a.closed_n && a.inflight == 0) usage("--inflight must be at least 1");
  return a;
}

// Where an answer goes: the open loop's OpenLoop or the closed loop's Closed.
struct Sink {
  h2h::repl::OpenLoop* run = nullptr;
  h2h::repl::Closed* closed = nullptr;
  void done(uint64_t i, bool ok) const {
    if (run)
      run->done(i, ok, Clock::now());
    else
      closed->done(i, ok);
  }
};

class Transport {
 public:
  virtual ~Transport() = default;
  virtual bool connect(int seconds) = 0;
  // Hand request i over; false = it could not be handed over (no answer will come).
  virtual bool send(uint64_t i) = 0;
  // No answer is delivered after this returns. `until`: how long to wait for calls in flight.
  virtual bool quiesce(Clock::time_point until) = 0;
  void set_sink(const Sink& s) { sink_ = s; }
  // Calls still open at `t` (wall clock) end there with an error.
  virtual void set_deadline(std::chrono::system_clock::time_point) {}

 protected:
  Sink sink_;
};

std::string order_bytes(const exchange::Message& m) {
  xv1::OrderRequest r;
  r.set_kind(static_cast<xv1::OrderRequest_Kind>(m.kind));
  r.set_side(static_cast<xv1::OrderRequest_Side>(m.side));
  r.set_tif(static_cast<xv1::OrderRequest_Tif>(m.tif));
  r.set_symbol(m.symbol);
  r.set_order_id(m.order_id);
  r.set_account(m.account);
  r.set_price(m.price);
  r.set_qty(m.qty);
  std::string out;
  if (!r.SerializeToString(&out)) std::abort();
  return out;
}

std::string request_bytes(const Args& a, uint64_t i) {
  const uint64_t n = a.first + i;
  if (a.arm == Arm::Etcd) return h2h::repl::put_request(n, a.seed);
  return order_bytes(h2h::repl::order_at(n, a.conns, a.seed));
}

class GrpcTransport final : public Transport {
 public:
  explicit GrpcTransport(const Args& a)
      : a_(a),
        method_(a.arm == Arm::Etcd ? "/etcdserverpb.KV/Put" : "/exchange.v1.Exchange/Submit") {}

  bool connect(int seconds) override {
    const auto until = std::chrono::system_clock::now() + std::chrono::seconds(seconds);
    for (uint32_t c = 0; c < a_.conns; ++c) {
      grpc::ChannelArguments ch;
      ch.SetInt("exchange.h2h.conn",
                static_cast<int>(c));  // a distinct argument: its own connection
      ch.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
      channels_.push_back(
          grpc::CreateCustomChannel(a_.target, grpc::InsecureChannelCredentials(), ch));
      stubs_.push_back(std::make_unique<grpc::GenericStub>(channels_.back()));
    }
    for (auto& ch : channels_)
      if (!ch->WaitForConnected(until)) return false;
    return true;
  }

  void set_deadline(std::chrono::system_clock::time_point t) override { deadline_ = t; }

  bool send(uint64_t i) override {
    struct Call {
      grpc::ClientContext ctx;
      grpc::ByteBuffer req, resp;
    };
    auto* call = new Call;
    const std::string bytes = request_bytes(a_, i);
    const grpc::Slice slice(bytes.data(), bytes.size());
    call->req = grpc::ByteBuffer(&slice, 1);
    call->ctx.set_deadline(deadline_);
    pending_.fetch_add(1, std::memory_order_relaxed);
    stubs_[(a_.first + i) % a_.conns]->UnaryCall(&call->ctx, method_, grpc::StubOptions(),
                                                 &call->req, &call->resp,
                                                 [this, call, i](grpc::Status st) {
                                                   sink_.done(i, st.ok());
                                                   delete call;
                                                   pending_.fetch_sub(1, std::memory_order_release);
                                                 });
    return true;
  }

  bool quiesce(Clock::time_point until) override {
    while (pending_.load(std::memory_order_acquire) != 0) {
      if (Clock::now() > until) return false;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
  }

 private:
  const Args& a_;
  const std::string method_;
  std::vector<std::shared_ptr<grpc::Channel>> channels_;
  std::vector<std::unique_ptr<grpc::GenericStub>> stubs_;
  std::chrono::system_clock::time_point deadline_ = std::chrono::system_clock::time_point::max();
  std::atomic<uint64_t> pending_{0};
};

int connect_tcp(const std::string& target, int seconds) {
  const size_t c = target.rfind(':');
  if (c == std::string::npos) return -1;
  addrinfo hints{}, *res = nullptr;
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  if (getaddrinfo(target.substr(0, c).c_str(), target.substr(c + 1).c_str(), &hints, &res) != 0)
    return -1;
  int fd = -1;
  for (int attempt = 0; attempt < seconds * 10 && fd < 0; ++attempt) {
    fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd >= 0 && ::connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
      ::close(fd);
      fd = -1;
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }
  freeaddrinfo(res);
  if (fd >= 0) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
    ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    // A server that stopped reading must not hold the pacer for ever: the send gives up.
    timeval tv{};
    tv.tv_sec = 5;
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
  }
  return fd;
}

bool send_all(int fd, const char* p, size_t n) {
  while (n > 0) {
#ifdef MSG_NOSIGNAL
    const ssize_t k = ::send(fd, p, n, MSG_NOSIGNAL);
#else
    const ssize_t k = ::send(fd, p, n, 0);
#endif
    if (k < 0 && errno == EINTR) continue;
    if (k <= 0) return false;
    p += k;
    n -= static_cast<size_t>(k);
  }
  return true;
}

// Binary order entry: request i goes to connection i mod conns as one 64-byte frame tagged
// i; one thread reads every connection and matches answers by tag. A status frame (not the
// leader, or a commit timeout) is an error.
class BinaryTransport final : public Transport {
 public:
  explicit BinaryTransport(const Args& a) : a_(a) {}
  ~BinaryTransport() override {
    stop_reader();
    for (auto& c : conns_)
      if (c.fd >= 0) ::close(c.fd);
  }

  bool connect(int seconds) override {
    conns_ = std::vector<Conn>(a_.conns);
    for (auto& c : conns_) {
      c.fd = connect_tcp(a_.target, seconds);
      if (c.fd < 0) return false;
    }
    reader_ = std::thread([this] { read_loop(); });
    return true;
  }

  bool send(uint64_t i) override {
    const uint64_t n = a_.first + i;
    Conn& c = conns_[n % a_.conns];
    if (c.dead.load(std::memory_order_relaxed)) return false;
    std::string frame;
    binentry::append_request(frame, h2h::repl::order_at(n, a_.conns, a_.seed), i);
    if (!send_all(c.fd, frame.data(), frame.size())) {
      c.dead.store(true, std::memory_order_relaxed);
      return false;
    }
    return true;
  }

  bool quiesce(Clock::time_point) override {
    stop_reader();
    return true;
  }

 private:
  struct Conn {
    int fd = -1;
    std::atomic<bool> dead{false};
    std::string in;
  };

  void stop_reader() {
    stop_.store(true);
    if (reader_.joinable()) reader_.join();
  }

  void read_loop() {
    std::vector<char> buf(1 << 16);
    std::vector<pollfd> pfds(conns_.size());
    while (!stop_.load(std::memory_order_relaxed)) {
      for (size_t j = 0; j < conns_.size(); ++j) {
        pfds[j].fd = conns_[j].dead.load(std::memory_order_relaxed) ? -1 : conns_[j].fd;
        pfds[j].events = POLLIN;
        pfds[j].revents = 0;
      }
      if (::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 20) <= 0) continue;
      for (size_t j = 0; j < conns_.size(); ++j)
        if (pfds[j].revents) read_conn(conns_[j], buf);
    }
  }

  void read_conn(Conn& c, std::vector<char>& buf) {
    const ssize_t n = ::recv(c.fd, buf.data(), buf.size(), 0);
    if (n <= 0) {
      if (n < 0 && errno == EINTR) return;
      c.dead.store(true, std::memory_order_relaxed);
      return;
    }
    c.in.append(buf.data(), static_cast<size_t>(n));
    size_t off = 0;
    for (;;) {
      binentry::ResponseView v;
      size_t used = 0;
      const auto ps = binentry::parse_response(
          reinterpret_cast<const unsigned char*>(c.in.data()) + off, c.in.size() - off, v, used);
      if (ps == binentry::Parse::NeedMore) break;
      if (ps == binentry::Parse::Bad) {
        c.dead.store(true, std::memory_order_relaxed);
        break;
      }
      off += used;
      sink_.done(v.client_tag, v.status == 0 && v.events > 0);
    }
    c.in.erase(0, off);
  }

  const Args& a_;
  std::vector<Conn> conns_;
  std::thread reader_;
  std::atomic<bool> stop_{false};
};

void print_hist(FILE* f, const char* name, const h2h::repl::Hist& h) {
  std::fprintf(f, ",\n  \"%s\": [", name);
  bool first = true;
  for (const auto& [b, c] : h.nonzero()) {
    std::fprintf(f, "%s[%d, %llu]", first ? "" : ", ", b, static_cast<unsigned long long>(c));
    first = false;
  }
  std::fprintf(f, "]");
}

// The header every JSON starts with: what was asked for, nothing about how it went.
void print_head(FILE* f, const Args& a, const char* mode) {
  // The request's size on the wire is a property of the flow: read from its first 10,000.
  size_t lo = SIZE_MAX, hi = 0, sum = 0;
  const uint64_t sample = 10'000;
  for (uint64_t i = 0; i < sample; ++i) {
    const size_t n =
        a.arm == Arm::OursBinary ? binentry::kRequestFrame : request_bytes(a, i).size();
    lo = std::min(lo, n);
    hi = std::max(hi, n);
    sum += n;
  }
  std::fprintf(f,
               "{\n  \"mode\": \"%s\",\n  \"arm\": \"%s\",\n  \"conns\": %u,\n"
               "  \"pacers\": %llu,\n  \"seed\": %llu,\n  \"first\": %llu,\n  \"grpc\": \"%s\",\n"
               "  \"request_bytes\": {\"min\": %zu, \"max\": %zu, \"mean\": %.2f, \"of\": %llu}",
               mode, a.arm_name.c_str(), a.conns, static_cast<unsigned long long>(a.pacers),
               static_cast<unsigned long long>(a.seed), static_cast<unsigned long long>(a.first),
               grpc::Version().c_str(), lo, hi,
               static_cast<double>(sum) / static_cast<double>(sample),
               static_cast<unsigned long long>(sample));
}

FILE* open_out(const Args& a) {
  if (a.json == "-") return stdout;
  FILE* f = std::fopen(a.json.c_str(), "w");
  if (!f) {
    std::fprintf(stderr, "repl_h2h_client: cannot write %s\n", a.json.c_str());
    std::exit(2);
  }
  return f;
}

int run_open(const Args& a, Transport& tr) {
  h2h::repl::Plan plan;
  plan.rate = a.rate;
  plan.warm_n = a.rate * a.warm_s;
  plan.window_n = a.rate * a.window_s;
  plan.cap = a.rate;  // one second of offered load
  plan.drain_ns = static_cast<int64_t>(a.drain_s) * 1'000'000'000;
  h2h::repl::OpenLoop run(plan, Clock::now() + std::chrono::milliseconds(200));
  Sink sink;
  sink.run = &run;
  tr.set_sink(sink);
  // Calls still open half a second after the close end with an error, so every one ends.
  const auto left = run.close_time() - Clock::now() + std::chrono::milliseconds(500);
  tr.set_deadline(std::chrono::system_clock::now() +
                  std::chrono::duration_cast<std::chrono::system_clock::duration>(left));
  std::vector<std::thread> pacers;
  for (uint64_t t = 0; t < a.pacers; ++t)
    pacers.emplace_back([&, t] { run.pace([&](uint64_t i) { return tr.send(i); }, t, a.pacers); });
  for (auto& p : pacers) p.join();
  // Everything acknowledged: no need to sit out the drain.
  while (Clock::now() < run.close_time() && run.inflight() != 0)
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  const bool quiet = tr.quiesce(run.close_time() + std::chrono::seconds(15));
  const h2h::repl::Counts c = run.counts();

  FILE* f = open_out(a);
  print_head(f, a, "open");
  std::fprintf(
      f,
      ",\n  \"rate\": %llu,\n  \"warm_s\": %llu,\n  \"window_s\": %llu,\n  \"drain_s\": %llu,\n"
      "  \"cap\": %llu,\n  \"offered\": %llu,\n  \"quiet\": %s",
      static_cast<unsigned long long>(a.rate), static_cast<unsigned long long>(a.warm_s),
      static_cast<unsigned long long>(a.window_s), static_cast<unsigned long long>(a.drain_s),
      static_cast<unsigned long long>(plan.cap), static_cast<unsigned long long>(c.offered),
      quiet ? "true" : "false");
  std::fprintf(
      f,
      ",\n  \"acked\": %llu,\n  \"errors\": %llu,\n  \"shed\": %llu,\n  \"unanswered\": %llu,\n"
      "  \"warm_acked\": %llu,\n  \"warm_errors\": %llu,\n  \"warm_shed\": %llu",
      static_cast<unsigned long long>(c.acked), static_cast<unsigned long long>(c.errors),
      static_cast<unsigned long long>(c.shed), static_cast<unsigned long long>(c.unanswered),
      static_cast<unsigned long long>(c.warm_acked), static_cast<unsigned long long>(c.warm_errors),
      static_cast<unsigned long long>(c.warm_shed));
  print_hist(f, "response_hist", run.response());
  print_hist(f, "send_lag_hist", run.send_lag());
  std::fprintf(f, "\n}\n");
  std::fflush(f);
  // Calls that never ended still hold pointers into this frame: leave without unwinding.
  if (!quiet) std::_Exit(0);
  return 0;
}

int run_closed(const Args& a, Transport& tr) {
  h2h::repl::Closed closed(a.closed_n, a.inflight);
  Sink sink;
  sink.closed = &closed;
  tr.set_sink(sink);
  const bool finished = closed.run([&](uint64_t i) { return tr.send(i); }, a.stall_s);
  const bool quiet = finished && tr.quiesce(Clock::now() + std::chrono::seconds(15));
  FILE* f = open_out(a);
  print_head(f, a, "closed");
  std::fprintf(f, ",\n  \"n\": %llu,\n  \"inflight\": %llu,\n  \"finished\": %s",
               static_cast<unsigned long long>(a.closed_n),
               static_cast<unsigned long long>(a.inflight), finished ? "true" : "false");
  // A fixed number of writes, nothing timed: the counts say nothing about speed.
  std::fprintf(f, ",\n  \"acked\": %llu,\n  \"errors\": %llu\n}\n",
               static_cast<unsigned long long>(closed.acked()),
               static_cast<unsigned long long>(closed.errors()));
  std::fflush(f);
  if (!quiet) std::_Exit(finished ? 0 : 1);
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  const Args a = parse(argc, argv);
  std::unique_ptr<Transport> tr;
  if (a.arm == Arm::OursBinary)
    tr = std::make_unique<BinaryTransport>(a);
  else
    tr = std::make_unique<GrpcTransport>(a);
  if (!tr->connect(a.connect_s)) {
    std::fprintf(stderr, "repl_h2h_client: could not connect %u connections to %s\n", a.conns,
                 a.target.c_str());
    return 3;
  }
  return a.rate ? run_open(a, *tr) : run_closed(a, *tr);
}
