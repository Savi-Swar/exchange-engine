// loadgen: replays a Message file against N shard servers over gRPC and measures
// client-observed latency.
//
//   loadgen --targets h:p[,h:p...] --input flow.bin [--rate R] [--count N]
//           [--mode unary|stream|binary] [--warmup W] [--json out.json]
//           [--loops K] [--progress-s S] [--wait spin|sleep]
//           [--binary-client per-symbol|shared|tick] [--binary-tick-us U]
//           [--stream-client sync|callback] [--stream-pacers N]
//           [--stream-channels per-symbol|per-target] [--start-at-unix-ms T]
//
// --start-at-unix-ms T: message 0 is due at wall-clock time T (ms since the Unix epoch,
// system_clock) instead of 300 ms after connecting, so loadgens on different machines
// start one window together; under 300 ms away or past fails the run (exit 1). The JSON
// records start_unix_ns and end_unix_ns (the last answer) on every run.
//
// --wait: how a sender waits for its next intended send time. spin (default)
// sleeps until 100 us before it and spins the rest; below about 150 us between
// sends a thread spins all the time. sleep only sleeps, so a thread uses no CPU
// while it waits, at the cost of the kernel's wake-up delay (it shows in
// response time and max_behind_schedule_ns, not in rtt). Threads are named
// lg-send-<i> and lg-read-<i> (stream mode) for profilers.
//
// --loops K (unary mode, for soaks) sends the input K times; pass p adds
// p x (largest order id in the file + 1) to every order id, so each pass is a
// fresh set of orders. --progress-s prints cumulative counters every S seconds.
//
// --mode binary: binary order entry (src/server/binary_entry.h) over plain TCP;
// --targets are the shards' --binary-port addresses. Like stream mode, one
// connection per worker with a sender and a reader thread (lg-read-<i>); each
// request's client_tag is its index, and a response out of order counts as an error.
// --binary-client shared (the default since 2026-12-12) drives those connections
// from two threads: one sender (lg-send-0) that sends every connection's message i
// at the same intended time as the per-symbol threads would, in symbol order, and
// one reader (lg-read-0) that poll()s all of them. per-symbol (the only client
// before that date, and every binary result up to binentry-gha-49010323364) gives
// each connection its own sender and reader. On a 4-vCPU runner shared cut the
// client's run-queue wait about 400x at the same offered rate (DESIGN.md 17.1).
// The JSON records binary_client on every run: shared, per-symbol, tick, or none
// outside binary mode.
// shared and tick open all their connections before the start is stamped (since
// 2026-12-25; before, the start was stamped first and the connects, one after another,
// ate into its 300 ms lead, so across hosts every run began that far behind schedule).
// The JSON records connect_ns, the time those connects took (0 for other clients).
//
// --binary-client tick: the shared client's connections, threads, intended times and
// pacing (symbol or file), but the sender wakes once every --binary-tick-us (default
// 50) and sends every request that has come due since, one send() per connection per
// tick instead of one per request (shared caps one runner near 200k orders/s on its
// per-request sends). sent_at is that batch's send time, so a request waits up to one
// tick in response_time, not in rtt. Needs --rate > 0. The JSON records binary_tick_us
// and binary_sends (send() calls on binary connections, every client).
//
// --mode stream --stream-client callback: the same streams (one channel and one
// SubmitStream call per symbol, the same requests in the same order) driven through
// gRPC's callback API, with no thread per stream. --stream-pacers N threads
// (lg-pace-<k>; default one per target) start each stream's write at its intended
// time; gRPC's own threads run the write and read reactions. A write that comes due
// while the stream's previous write is still in flight starts when that one
// completes (gRPC allows one write in flight per stream), and its sent time is then,
// so the wait shows in response_time and max_behind_schedule_ns, as with a sync
// sender blocked in Write. sync (the default, and every stream result before
// 2026-12-17) gives each symbol a sender thread blocked in Write and a reader thread
// blocked in Read: 2 threads and 2 thread wake-ups per order. The JSON records
// stream_client (sync, callback, or none outside stream mode) and stream_pacers.
// --stream-channels per-target (callback only) puts a target's streams on one channel,
// so one connection per shard; per-symbol (the default, and what sync does) gives
// every stream its own connection. The JSON records stream_channels.
//
// Routing: symbol s goes to targets[s % N]. One thread per symbol, so the
// per-symbol order of messages (new before its cancel) is preserved; threads
// for different symbols run concurrently. Each thread has its own channel.
//
// --pace file (binary shared client only) sends the input in its own order at one
// total rate: message n of the file at start + n / rate, whatever its symbol. The
// default (--pace symbol) gives every symbol rate / symbols, so an input whose
// symbols have unequal counts ends symbol by symbol and its offered rate falls as
// they finish; file pacing keeps both the rate and the input's interleaving (a
// real day's, from exchange_tools.itch).
//
// Pacing is open loop: message i of a thread has an intended send time
// start + i / thread_rate. Two latencies are recorded per message:
//   rtt           = response received - request sent (service time)
//   response_time = response received - intended send time (what a client at
//                   that offered rate actually experiences; immune to
//                   coordinated omission)
#include <grpcpp/grpcpp.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/histogram.h"
#include "exchange/types.h"
#include "server/binary_entry.h"

using namespace exchange;
namespace xv1 = exchange::v1;
using Clock = std::chrono::steady_clock;

namespace {

struct Args {
  std::vector<std::string> targets;
  std::string input;
  std::string json;
  std::string mode = "unary";
  double rate = 0;  // total msgs/s; 0 = closed loop (as fast as responses come back)
  size_t count = 0;
  size_t warmup = 0;
  uint64_t loops = 1;
  double progress_s = 0;
  std::string wait = "spin";
  std::string binary_client;  // binary mode: "shared" unless given; other modes: "none"
  double binary_stall_s = 30;  // binary: give up on a connection this long silent after sending
  double binary_tick_us = 0;   // --binary-client tick: the sender's period (50 unless given)
  // Binary shared client: each request's send and answer times (steady_clock ns) to
  // this file, the client half of the order trace (server/order_trace.h).
  std::string trace;
  std::string pace = "symbol";  // binary shared: "file" sends in input order at one rate
  long long start_at_unix_ms = 0;  // 0: start 300 ms after connecting
  std::string stream_client;    // stream mode: "sync" unless given; other modes: "none"
  size_t stream_pacers = 0;     // callback stream client: pacer threads; 0 = one per target
  std::string stream_channels;  // stream mode: "per-symbol" unless given; other modes: "none"
};

std::atomic<uint64_t> g_sent{0}, g_errors{0}, g_rejects{0}, g_accepted{0};
std::atomic<uint64_t> g_binary_sends{0};  // send_all calls on binary connections
bool g_wait_sleep = false;  // --wait sleep
// --binary-stall-s: once every request on a binary connection is sent, a connection
// the server stays silent on for this long is closed out (its unanswered requests
// count as errors, the connection as stalled) instead of waiting for ever. It is
// also each binary connection's send timeout (SO_SNDTIMEO): a send that moves no
// bytes for this long (a server that stopped reading) gives up on the connection
// with a line on stderr naming the target (send_stalled), instead of blocking the
// sender for ever.
std::chrono::nanoseconds g_binary_stall{std::chrono::seconds(30)};

void set_send_timeout(int fd) {
  const auto us = std::chrono::duration_cast<std::chrono::microseconds>(g_binary_stall).count();
  timeval tv{};
  tv.tv_sec = static_cast<decltype(tv.tv_sec)>(us / 1'000'000);
  tv.tv_usec = static_cast<decltype(tv.tv_usec)>(us % 1'000'000);
  ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

void name_thread(const char* kind, int id) {
  char name[16];
  std::snprintf(name, sizeof name, "lg-%s-%d", kind, id);
#if defined(__APPLE__)
  pthread_setname_np(name);
#elif defined(__linux__)
  pthread_setname_np(pthread_self(), name);
#endif
}

[[noreturn]] void usage() {
  std::fprintf(
      stderr,
      "usage: loadgen --targets h:p[,h:p...] --input flow.bin [--rate R] [--count N] "
      "[--mode unary|stream|binary] [--warmup W] [--json out.json] [--loops K] [--progress-s S] "
      "[--wait spin|sleep] [--binary-client per-symbol|shared|tick] [--binary-stall-s S] "
      "[--binary-tick-us U (tick)] [--trace FILE (binary shared|tick)] [--start-at-unix-ms T] "
      "[--pace symbol|file (binary shared|tick)] [--stream-client "
      "sync|callback] "
      "[--stream-pacers N (callback)] [--stream-channels per-symbol|per-target (callback)]\n");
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
    if (s == "--targets") {
      std::string t = next();
      size_t pos = 0;
      while (pos <= t.size()) {
        size_t c = t.find(',', pos);
        if (c == std::string::npos) c = t.size();
        a.targets.push_back(t.substr(pos, c - pos));
        pos = c + 1;
      }
    } else if (s == "--input")
      a.input = next();
    else if (s == "--json")
      a.json = next();
    else if (s == "--mode")
      a.mode = next();
    else if (s == "--rate")
      a.rate = std::atof(next().c_str());
    else if (s == "--count")
      a.count = static_cast<size_t>(std::atol(next().c_str()));
    else if (s == "--warmup")
      a.warmup = static_cast<size_t>(std::atol(next().c_str()));
    else if (s == "--loops")
      a.loops = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--progress-s")
      a.progress_s = std::atof(next().c_str());
    else if (s == "--wait")
      a.wait = next();
    else if (s == "--binary-client")
      a.binary_client = next();
    else if (s == "--binary-stall-s")
      a.binary_stall_s = std::atof(next().c_str());
    else if (s == "--binary-tick-us")
      a.binary_tick_us = std::atof(next().c_str());
    else if (s == "--start-at-unix-ms")
      a.start_at_unix_ms = std::atoll(next().c_str());
    else if (s == "--trace")
      a.trace = next();
    else if (s == "--stream-client")
      a.stream_client = next();
    else if (s == "--stream-pacers")
      a.stream_pacers = static_cast<size_t>(std::atol(next().c_str()));
    else if (s == "--stream-channels")
      a.stream_channels = next();
    else if (s == "--pace")
      a.pace = next();
    else
      usage();
  }
  if (a.targets.empty() || a.input.empty()) usage();
  if (a.mode != "unary" && a.mode != "stream" && a.mode != "binary") usage();
  if (a.wait != "spin" && a.wait != "sleep") usage();
  if (a.mode != "binary") {
    if (!a.binary_client.empty()) usage();
    a.binary_client = "none";
  } else if (a.binary_client.empty()) {
    a.binary_client = "shared";
  } else if (a.binary_client != "per-symbol" && a.binary_client != "shared" &&
             a.binary_client != "tick") {
    usage();
  }
  const bool one_sender = a.binary_client == "shared" || a.binary_client == "tick";
  if (!a.trace.empty() && !one_sender) usage();
  if (a.pace != "symbol" && a.pace != "file") usage();
  if (a.pace == "file" && !one_sender) usage();
  if (a.binary_client == "tick") {
    if (a.binary_tick_us == 0) a.binary_tick_us = 50;
    // A tick under 1 us is a busy loop; over 1 s is not a rate any more.
    if (!(a.binary_tick_us >= 1 && a.binary_tick_us <= 1e6) || !(a.rate > 0)) usage();
  } else if (a.binary_tick_us != 0) {
    usage();
  }
  if (a.mode != "stream") {
    if (!a.stream_client.empty() || a.stream_pacers) usage();
    a.stream_client = "none";
  } else if (a.stream_client.empty()) {
    a.stream_client = "sync";
  } else if (a.stream_client != "sync" && a.stream_client != "callback") {
    usage();
  }
  if (a.stream_pacers && a.stream_client != "callback") usage();
  if (a.stream_channels.empty()) {
    a.stream_channels = a.mode == "stream" ? "per-symbol" : "none";
  } else if (a.stream_client != "callback" ||
             (a.stream_channels != "per-symbol" && a.stream_channels != "per-target")) {
    usage();
  }
  if (a.loops == 0 || (a.loops > 1 && a.mode != "unary")) usage();
  if (!(a.binary_stall_s >= 0.001)) usage();  // 0 would be no send timeout at all
  if (a.start_at_unix_ms < 0) usage();
  return a;
}

std::vector<Message> read_input(const std::string& path, size_t count) {
  std::ifstream f(path, std::ios::binary | std::ios::ate);
  if (!f) {
    std::fprintf(stderr, "cannot open %s\n", path.c_str());
    std::exit(1);
  }
  auto size = static_cast<size_t>(f.tellg());
  size_t n = size / sizeof(Message);
  if (count && count < n) n = count;
  std::vector<Message> msgs(n);
  f.seekg(0);
  f.read(reinterpret_cast<char*>(msgs.data()), static_cast<std::streamsize>(n * sizeof(Message)));
  return msgs;
}

void fill(const Message& m, xv1::OrderRequest* r) {
  r->set_kind(static_cast<xv1::OrderRequest_Kind>(m.kind));
  r->set_side(static_cast<xv1::OrderRequest_Side>(m.side));
  r->set_tif(static_cast<xv1::OrderRequest_Tif>(m.tif));
  r->set_symbol(m.symbol);
  r->set_order_id(m.order_id);
  r->set_orig_order_id(m.orig_order_id);
  r->set_account(m.account);
  r->set_price(m.price);
  r->set_qty(m.qty);
}

struct Stats {
  LatencyHistogram rtt;
  LatencyHistogram response;
  uint64_t sent = 0;
  // Requests sent and never answered with events: a transport or protocol failure,
  // or a stream the server ended (stream mode counts every order after the last
  // answer). Status frames are not errors.
  uint64_t errors = 0;
  uint64_t status_frames = 0;   // binary: NotLeader/Timeout answers (replicated shards)
  uint64_t streams_failed = 0;  // stream: streams that ended with a non-OK status
  uint64_t stalled = 0;         // binary: connections closed out after --binary-stall-s of silence
  uint64_t send_stalled = 0;    // binary: connections whose send moved nothing for --binary-stall-s
  uint64_t events = 0;
  uint64_t trades = 0;
  uint64_t rejects = 0;
  uint64_t late_ns_max = 0;  // how far behind schedule the thread fell at worst

  void merge(const Stats& o) {
    rtt.merge(o.rtt);
    response.merge(o.response);
    sent += o.sent;
    errors += o.errors;
    status_frames += o.status_frames;
    streams_failed += o.streams_failed;
    stalled += o.stalled;
    send_stalled += o.send_stalled;
    events += o.events;
    trades += o.trades;
    rejects += o.rejects;
    late_ns_max = std::max(late_ns_max, o.late_ns_max);
  }
};

void account(Stats& st, const xv1::OrderResponse& resp, bool record, Clock::time_point intended,
             Clock::time_point sent_at, Clock::time_point got) {
  if (!record) return;
  st.rtt.record(static_cast<uint64_t>((got - sent_at).count()));
  auto rt = got - intended;
  st.response.record(rt.count() > 0 ? static_cast<uint64_t>(rt.count()) : 0);
  st.events += static_cast<uint64_t>(resp.events_size());
  for (const auto& e : resp.events()) {
    st.trades += e.type() == static_cast<uint32_t>(EventType::Trade);
    st.rejects += e.type() == static_cast<uint32_t>(EventType::Rejected);
  }
}

void count_global(const xv1::OrderResponse& resp) {
  for (const auto& e : resp.events()) {
    if (e.type() == static_cast<uint32_t>(EventType::Rejected)) g_rejects.fetch_add(1, std::memory_order_relaxed);
    if (e.type() == static_cast<uint32_t>(EventType::Accepted)) g_accepted.fetch_add(1, std::memory_order_relaxed);
  }
}

void wait_until(Clock::time_point t) {
  if (g_wait_sleep) {
    std::this_thread::sleep_until(t);
    return;
  }
  auto now = Clock::now();
  if (t - now > std::chrono::microseconds(150))
    std::this_thread::sleep_until(t - std::chrono::microseconds(100));
  while (Clock::now() < t) {
  }
}

std::shared_ptr<grpc::Channel> make_channel(const std::string& target, int id) {
  grpc::ChannelArguments ch;
  ch.SetInt("exchange.loadgen.thread", id);  // distinct arg => distinct connection
  ch.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
  return grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(), ch);
}

// One worker = one symbol's messages against one target.
void run_unary(const std::vector<const Message*>& msgs, const std::string& target, int id,
               double rate, size_t warmup, Clock::time_point start, uint64_t loops, OrderId id_span,
               Stats& out) {
  name_thread("send", id);
  auto stub = xv1::Exchange::NewStub(make_channel(target, id));
  xv1::OrderRequest req;
  xv1::OrderResponse resp;
  Stats st;
  const size_t total = msgs.size() * static_cast<size_t>(loops);
  for (size_t i = 0; i < total; ++i) {
    Message m = *msgs[i % msgs.size()];
    const OrderId shift = static_cast<OrderId>(i / msgs.size()) * id_span;
    if (m.order_id) m.order_id += shift;
    if (m.orig_order_id) m.orig_order_id += shift;
    Clock::time_point intended =
        rate > 0 ? start + std::chrono::nanoseconds(static_cast<int64_t>(
                               static_cast<double>(i) * 1e9 / rate))
                 : Clock::now();
    if (rate > 0) wait_until(intended);
    req.Clear();
    fill(m, &req);
    auto sent_at = Clock::now();
    if (sent_at > intended)
      st.late_ns_max =
          std::max(st.late_ns_max, static_cast<uint64_t>((sent_at - intended).count()));
    grpc::ClientContext ctx;
    ctx.set_wait_for_ready(true);
    resp.Clear();
    grpc::Status s = stub->Submit(&ctx, req, &resp);
    auto got = Clock::now();
    ++st.sent;
    g_sent.fetch_add(1, std::memory_order_relaxed);
    if (!s.ok()) {
      ++st.errors;
      g_errors.fetch_add(1, std::memory_order_relaxed);
      continue;
    }
    count_global(resp);
    account(st, resp, i >= warmup, intended, sent_at, got);
  }
  out = st;
}

void run_stream(const std::vector<const Message*>& msgs, const std::string& target, int id,
                double rate, size_t warmup, Clock::time_point start, Stats& out) {
  name_thread("send", id);
  auto stub = xv1::Exchange::NewStub(make_channel(target, id));
  grpc::ClientContext ctx;
  ctx.set_wait_for_ready(true);
  auto stream = stub->SubmitStream(&ctx);
  Stats st;
  // Responses come back in request order; the reader indexes into these.
  std::vector<Clock::time_point> intended(msgs.size()), sent_at(msgs.size());
  size_t answered = 0;
  std::thread reader([&] {
    name_thread("read", id);
    xv1::OrderResponse resp;
    size_t i = 0;
    while (stream->Read(&resp)) {
      auto got = Clock::now();
      count_global(resp);
      if (i < msgs.size()) account(st, resp, i >= warmup, intended[i], sent_at[i], got);
      ++i;
    }
    answered = std::min(i, msgs.size());
  });
  xv1::OrderRequest req;
  for (size_t i = 0; i < msgs.size(); ++i) {
    intended[i] = rate > 0 ? start + std::chrono::nanoseconds(static_cast<int64_t>(
                                         static_cast<double>(i) * 1e9 / rate))
                           : Clock::now();
    if (rate > 0) wait_until(intended[i]);
    req.Clear();
    fill(*msgs[i], &req);
    sent_at[i] = Clock::now();
    if (sent_at[i] > intended[i])
      st.late_ns_max =
          std::max(st.late_ns_max, static_cast<uint64_t>((sent_at[i] - intended[i]).count()));
    ++st.sent;
    g_sent.fetch_add(1, std::memory_order_relaxed);
    if (!stream->Write(req)) break;  // the stream is gone: the rest is unanswered below
  }
  stream->WritesDone();
  reader.join();
  grpc::Status s = stream->Finish();
  if (!s.ok()) ++st.streams_failed;
  // A stream the server ended (e.g. leadership moved, which it signals with
  // UNAVAILABLE and the leader's address) leaves every later order unanswered;
  // those are errors, not one error per stream.
  const uint64_t missing = msgs.size() - answered;
  st.errors += missing;
  g_errors.fetch_add(missing, std::memory_order_relaxed);
  out = st;
}

// --stream-client callback: one symbol's SubmitStream call on the callback API.
// A pacer thread calls due() at each intended send time and no_more() after the
// last; everything else happens in gRPC's reactions. One write is in flight at a
// time: whoever sets writing_ owns req_ until that write's OnWriteDone.
class CallbackStream final : public grpc::ClientBidiReactor<xv1::OrderRequest, xv1::OrderResponse> {
 public:
  CallbackStream(const std::vector<const Message*>& msgs, std::shared_ptr<grpc::Channel> channel,
                 size_t warmup, bool closed_loop)
      : msgs_(msgs),
        warmup_(warmup),
        closed_loop_(closed_loop),
        intended_(msgs.size()),
        sent_at_(msgs.size()),
        stub_(xv1::Exchange::NewStub(std::move(channel))) {
    ctx_.set_wait_for_ready(true);
    stub_->async()->SubmitStream(&ctx_, this);
    AddHold();  // due() and no_more() start operations from outside the reactions
    StartRead(&resp_);
    StartCall();
  }

  // Pacer: message i (they come in order) is due at `intended`.
  void due(size_t i, Clock::time_point intended) {
    {
      std::lock_guard<std::mutex> g(mu_);
      intended_[i] = intended;
      due_ = i + 1;
      if (writing_ || broken_) return;  // the write in flight continues the chain
      writing_ = true;
      prepare_locked();
    }
    StartWrite(&req_);
  }

  // Pacer: every message has come due. After this the pacer starts nothing more.
  void no_more() {
    bool writes_done = false;
    {
      std::lock_guard<std::mutex> g(mu_);
      no_more_ = true;
      writes_done = take_writes_done_locked();
    }
    if (writes_done) StartWritesDone();
    RemoveHold();
  }

  void OnWriteDone(bool ok) override {
    bool again = false, writes_done = false;
    {
      std::lock_guard<std::mutex> g(mu_);
      if (!ok) {
        broken_ = true;  // the stream is gone: the rest is unanswered (counted in finish)
        writing_ = false;
        return;
      }
      ++written_;
      if (written_ < due_) {
        prepare_locked();
        again = true;
      } else {
        writing_ = false;
        writes_done = take_writes_done_locked();
      }
    }
    if (again) StartWrite(&req_);
    if (writes_done) StartWritesDone();
  }

  void OnReadDone(bool ok) override {
    if (!ok) return;  // the server finished or the stream failed: OnDone has the status
    auto got = Clock::now();
    count_global(resp_);
    if (answered_ < msgs_.size()) {
      Clock::time_point intended, sent_at;
      {
        std::lock_guard<std::mutex> g(mu_);
        intended = intended_[answered_];
        sent_at = sent_at_[answered_];
      }
      account(read_st_, resp_, answered_ >= warmup_, intended, sent_at, got);
    }
    ++answered_;
    StartRead(&resp_);
  }

  void OnDone(const grpc::Status& s) override {
    std::lock_guard<std::mutex> g(mu_);
    ok_ = s.ok();
    done_ = true;
    cv_.notify_all();
  }

  // After no_more(): waits for the call to end and returns the stream's stats.
  Stats finish() {
    std::unique_lock<std::mutex> g(mu_);
    cv_.wait(g, [&] { return done_; });
    Stats st = read_st_;
    st.sent = write_st_.sent;
    st.late_ns_max = write_st_.late_ns_max;
    if (!ok_) ++st.streams_failed;
    const uint64_t missing = msgs_.size() - std::min(answered_, msgs_.size());
    st.errors += missing;
    g_errors.fetch_add(missing, std::memory_order_relaxed);
    return st;
  }

  size_t size() const { return msgs_.size(); }

 private:
  // Fills req_ with message written_ and stamps its send time. mu_ held.
  void prepare_locked() {
    const size_t i = written_;
    req_.Clear();
    fill(*msgs_[i], &req_);
    sent_at_[i] = Clock::now();
    if (closed_loop_) intended_[i] = sent_at_[i];
    if (sent_at_[i] > intended_[i])
      write_st_.late_ns_max = std::max(write_st_.late_ns_max,
                                       static_cast<uint64_t>((sent_at_[i] - intended_[i]).count()));
    ++write_st_.sent;
    g_sent.fetch_add(1, std::memory_order_relaxed);
  }

  // True once: every message is written and the pacer has said there are no more.
  bool take_writes_done_locked() {
    if (!no_more_ || writing_ || broken_ || writes_done_ || written_ < due_) return false;
    writes_done_ = true;
    return true;
  }

  const std::vector<const Message*>& msgs_;
  const size_t warmup_;
  const bool closed_loop_;
  std::mutex mu_;
  std::condition_variable cv_;
  std::vector<Clock::time_point> intended_, sent_at_;  // mu_
  size_t due_ = 0;                                     // messages that have come due (mu_)
  size_t written_ = 0;  // writes completed (mu_); the next message to write
  bool writing_ = false, no_more_ = false, broken_ = false, writes_done_ = false;  // mu_
  bool done_ = false, ok_ = false;                                                 // mu_
  Stats write_st_;       // sent, late_ns_max (mu_)
  Stats read_st_;        // everything else: read reactions only (one at a time)
  size_t answered_ = 0;  // read reactions only, then finish()
  xv1::OrderRequest req_;
  xv1::OrderResponse resp_;
  grpc::ClientContext ctx_;
  std::unique_ptr<xv1::Exchange::Stub> stub_;
};

// One pacer thread: its streams' message i comes due at start + i / rate, in the
// order given (symbol order), as the per-symbol sync senders would send it.
void run_stream_pacer(std::vector<CallbackStream*> streams, int id, double rate,
                      Clock::time_point start) {
  name_thread("pace", id);
  size_t longest = 0;
  for (auto* c : streams) longest = std::max(longest, c->size());
  for (size_t i = 0; i < longest; ++i) {
    for (auto* c : streams) {
      if (i >= c->size()) continue;
      Clock::time_point intended = rate > 0 ? start + std::chrono::nanoseconds(static_cast<int64_t>(
                                                          static_cast<double>(i) * 1e9 / rate))
                                            : Clock::now();
      if (rate > 0) wait_until(intended);
      c->due(i, intended);
    }
  }
  for (auto* c : streams) c->no_more();
}

int connect_tcp(const std::string& target) {
  const size_t c = target.rfind(':');
  if (c == std::string::npos) return -1;
  addrinfo hints{}, *res = nullptr;
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  if (getaddrinfo(target.substr(0, c).c_str(), target.substr(c + 1).c_str(), &hints, &res) != 0)
    return -1;
  int fd = -1;
  for (int attempt = 0; attempt < 50 && fd < 0; ++attempt) {
    fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (::connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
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
  }
  return fd;
}

bool send_all(int fd, const char* p, size_t n) {
  g_binary_sends.fetch_add(1, std::memory_order_relaxed);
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

// After send_all failed on a binary connection: name the target, and count a stall
// (the send timed out: the server is not reading) apart from a failed connection.
void report_send_failure(const std::string& target, size_t sent, size_t total, Stats& st) {
  const int err = errno;
  if (err == EAGAIN || err == EWOULDBLOCK) {
    st.send_stalled = 1;
    std::fprintf(stderr,
                 "loadgen: send to %s moved no bytes for %.3f s (the server is not reading): "
                 "giving up on the connection after %zu of %zu requests\n",
                 target.c_str(), static_cast<double>(g_binary_stall.count()) / 1e9, sent, total);
  } else {
    std::fprintf(stderr, "loadgen: send to %s failed: %s\n", target.c_str(), std::strerror(err));
  }
}

void run_binary(const std::vector<const Message*>& msgs, const std::string& target, int id,
                double rate, size_t warmup, Clock::time_point start, Stats& out) {
  name_thread("send", id);
  Stats st;
  const int fd = connect_tcp(target);
  if (fd < 0) {
    std::fprintf(stderr, "loadgen: cannot connect to %s\n", target.c_str());
    st.errors = msgs.size();
    g_errors.fetch_add(msgs.size(), std::memory_order_relaxed);
    out = st;
    return;
  }
  set_send_timeout(fd);
  std::vector<Clock::time_point> intended(msgs.size()), sent_at(msgs.size());
  std::atomic<size_t> answered{0};
  std::atomic<bool> sent_all{false};
  timeval tv{1, 0};  // recv wakes every second to check for a stall
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  std::thread reader([&] {
    name_thread("read", id);
    std::string in;
    std::vector<char> buf(64 * 1024);
    size_t i = 0;
    bool broken = false;
    auto last_heard = Clock::now();
    while (i < msgs.size() && !broken) {
      const ssize_t n = ::recv(fd, buf.data(), buf.size(), 0);
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
        if (sent_all.load() && Clock::now() - last_heard > g_binary_stall) {
          st.stalled = 1;
          break;
        }
        continue;
      }
      if (n <= 0) break;
      const auto got = Clock::now();
      last_heard = got;
      in.append(buf.data(), static_cast<size_t>(n));
      size_t off = 0;
      for (;;) {
        binentry::ResponseView v;
        size_t used = 0;
        const auto ps = binentry::parse_response(
            reinterpret_cast<const unsigned char*>(in.data()) + off, in.size() - off, v, used);
        if (ps == binentry::Parse::NeedMore) break;
        if (ps == binentry::Parse::Bad || v.client_tag != i) {
          broken = true;  // out of order or garbled: the rest counts as errors
          break;
        }
        off += used;
        if (v.status) {  // NotLeader or Timeout (replicated shards): counted, no RTT
          ++st.status_frames;
          ++i;
          continue;
        }
        uint64_t trades = 0, rejects = 0, accepted = 0;
        for (size_t k = 0; k < v.events; ++k) {
          const auto type = static_cast<EventType>(v.first[k * binentry::kBody]);
          trades += type == EventType::Trade;
          rejects += type == EventType::Rejected;
          accepted += type == EventType::Accepted;
        }
        g_rejects.fetch_add(rejects, std::memory_order_relaxed);
        g_accepted.fetch_add(accepted, std::memory_order_relaxed);
        if (i >= warmup) {
          st.rtt.record(static_cast<uint64_t>((got - sent_at[i]).count()));
          const auto rt = got - intended[i];
          st.response.record(rt.count() > 0 ? static_cast<uint64_t>(rt.count()) : 0);
          st.events += v.events;
          st.trades += trades;
          st.rejects += rejects;
        }
        ++i;
      }
      in.erase(0, off);
    }
    answered = i;
  });
  std::string frame;
  size_t i = 0;
  for (; i < msgs.size(); ++i) {
    intended[i] = rate > 0 ? start + std::chrono::nanoseconds(
                                         static_cast<int64_t>(static_cast<double>(i) * 1e9 / rate))
                           : Clock::now();
    if (rate > 0) wait_until(intended[i]);
    frame.clear();
    binentry::append_request(frame, *msgs[i], i);
    sent_at[i] = Clock::now();
    if (sent_at[i] > intended[i])
      st.late_ns_max =
          std::max(st.late_ns_max, static_cast<uint64_t>((sent_at[i] - intended[i]).count()));
    ++st.sent;
    g_sent.fetch_add(1, std::memory_order_relaxed);
    if (!send_all(fd, frame.data(), frame.size())) {
      report_send_failure(target, i, msgs.size(), st);
      break;
    }
  }
  sent_all = true;
  ::shutdown(fd, SHUT_WR);
  reader.join();
  ::close(fd);
  if (answered < msgs.size()) {
    const uint64_t missing = msgs.size() - answered;
    st.errors += missing;
    g_errors.fetch_add(missing, std::memory_order_relaxed);
  }
  out = st;
}

// --binary-client shared: one connection per symbol as in run_binary, one sender
// and one reader for all of them. Message i of connection c is intended at
// start + i / rate, the per-symbol threads' time, and is sent after the message i
// of connections before c; sent_at and the receive time are taken at the same
// points as run_binary (just before the send, just after the recv).
struct BinConn {
  const std::vector<const Message*>* msgs = nullptr;
  int fd = -1;
  SymbolId sym = 0;
  std::string target;
  std::vector<Clock::time_point> intended, sent_at;
  std::vector<Clock::time_point> got_at;  // --trace only: answer received (events, not status)
  std::string in;
  size_t answered = 0;
  bool done = false;
  Stats st;
};

void read_binary_conn(BinConn& c, std::vector<char>& buf, size_t warmup) {
  const ssize_t n = ::recv(c.fd, buf.data(), buf.size(), 0);
  if (n <= 0) {
    if (n < 0 && errno == EINTR) return;
    c.done = true;
    return;
  }
  const auto got = Clock::now();
  c.in.append(buf.data(), static_cast<size_t>(n));
  size_t off = 0;
  for (;;) {
    binentry::ResponseView v;
    size_t used = 0;
    const auto ps = binentry::parse_response(
        reinterpret_cast<const unsigned char*>(c.in.data()) + off, c.in.size() - off, v, used);
    if (ps == binentry::Parse::NeedMore) break;
    if (ps == binentry::Parse::Bad || v.client_tag != c.answered) {
      c.done = true;  // out of order or garbled: the rest counts as errors
      break;
    }
    off += used;
    if (v.status) {  // NotLeader or Timeout (replicated shards): counted, no RTT
      ++c.st.status_frames;
      ++c.answered;
      continue;
    }
    uint64_t trades = 0, rejects = 0, accepted = 0;
    for (size_t k = 0; k < v.events; ++k) {
      const auto type = static_cast<EventType>(v.first[k * binentry::kBody]);
      trades += type == EventType::Trade;
      rejects += type == EventType::Rejected;
      accepted += type == EventType::Accepted;
    }
    g_rejects.fetch_add(rejects, std::memory_order_relaxed);
    g_accepted.fetch_add(accepted, std::memory_order_relaxed);
    const size_t i = c.answered;
    if (!c.got_at.empty()) c.got_at[i] = got;
    if (i >= warmup) {
      c.st.rtt.record(static_cast<uint64_t>((got - c.sent_at[i]).count()));
      const auto rt = got - c.intended[i];
      c.st.response.record(rt.count() > 0 ? static_cast<uint64_t>(rt.count()) : 0);
      c.st.events += v.events;
      c.st.trades += trades;
      c.st.rejects += rejects;
    }
    ++c.answered;
  }
  c.in.erase(0, off);
  if (c.answered == c.msgs->size()) c.done = true;
}

// order: empty paces each connection's message i at start + i / rate, connection by
// connection (--pace symbol). Otherwise it is every message's (connection, index) in
// input order, and message n of it is sent at start + n / rate (--pace file: one
// rate for the whole input, the input's own interleaving of symbols kept).
// tick_ns 0 sends each request at its own intended time (--binary-client shared);
// otherwise the sender wakes every tick_ns and sends, per connection in one send(),
// every request intended by then, in the same order (--binary-client tick).
void run_binary_shared(std::vector<BinConn>& cs, double rate, size_t warmup,
                       Clock::time_point start, bool trace,
                       const std::vector<std::pair<uint32_t, uint32_t>>& order, int64_t tick_ns) {
  name_thread("send", 0);
  for (auto& c : cs) {
    c.intended.resize(c.msgs->size());
    c.sent_at.resize(c.msgs->size());
    if (trace) c.got_at.resize(c.msgs->size());
    c.done = c.fd < 0 || c.msgs->empty();
  }
  std::atomic<bool> sent_all{false};
  std::thread reader([&] {
    name_thread("read", 0);
    std::vector<char> buf(64 * 1024);
    std::vector<pollfd> pfds;
    std::vector<size_t> which;
    auto last_heard = Clock::now();
    for (;;) {
      pfds.clear();
      which.clear();
      for (size_t k = 0; k < cs.size(); ++k)
        if (!cs[k].done) {
          pfds.push_back({cs[k].fd, POLLIN, 0});
          which.push_back(k);
        }
      if (pfds.empty()) break;
      const int r = ::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 1000);
      if (r < 0) {
        if (errno == EINTR) continue;
        break;
      }
      if (r > 0) last_heard = Clock::now();
      for (size_t j = 0; j < pfds.size(); ++j)
        if (pfds[j].revents) read_binary_conn(cs[which[j]], buf, warmup);
      if (sent_all.load() && Clock::now() - last_heard > g_binary_stall) {
        for (size_t k : which)
          if (!cs[k].done) {
            cs[k].st.stalled = 1;
            cs[k].done = true;
          }
        break;
      }
    }
  });
  std::string frame;
  std::vector<bool> failed(cs.size(), false);
  // Sends connection k's message i, intended `slot` sends after the start.
  auto send_one = [&](size_t k, size_t i, size_t slot) {
    BinConn& c = cs[k];
    if (c.fd < 0 || failed[k]) return;
    c.intended[i] = rate > 0 ? start + std::chrono::nanoseconds(static_cast<int64_t>(
                                           static_cast<double>(slot) * 1e9 / rate))
                             : Clock::now();
    if (rate > 0) wait_until(c.intended[i]);
    frame.clear();
    binentry::append_request(frame, *(*c.msgs)[i], i);
    c.sent_at[i] = Clock::now();
    if (c.sent_at[i] > c.intended[i])
      c.st.late_ns_max =
          std::max(c.st.late_ns_max, static_cast<uint64_t>((c.sent_at[i] - c.intended[i]).count()));
    ++c.st.sent;
    g_sent.fetch_add(1, std::memory_order_relaxed);
    if (!send_all(c.fd, frame.data(), frame.size())) {
      report_send_failure(c.target, i, c.msgs->size(), c.st);
      failed[k] = true;
    }
  };
  // The sending order: connection k's request i, intended `slot` sends after the
  // start. --pace symbol: every connection's request i (slot i), then i + 1; --pace
  // file: `order` (slot n for its entry n).
  size_t longest = 0, cur_i = 0, cur_k = 0, cur_n = 0;
  for (auto& c : cs) longest = std::max(longest, c.msgs->size());
  auto next = [&](size_t& k, size_t& i, size_t& slot) -> bool {
    if (!order.empty()) {
      if (cur_n == order.size()) return false;
      k = order[cur_n].first;
      i = order[cur_n].second;
      slot = cur_n++;
      return true;
    }
    for (;;) {
      if (cur_i >= longest) return false;
      if (cur_k == cs.size()) {
        cur_k = 0;
        ++cur_i;
        continue;
      }
      const size_t kk = cur_k++;
      if (cur_i < cs[kk].msgs->size()) {
        k = kk;
        i = cur_i;
        slot = cur_i;
        return true;
      }
    }
  };
  size_t k = 0, i = 0, slot = 0;
  if (tick_ns == 0) {
    while (next(k, i, slot)) send_one(k, i, slot);
  } else {
    // rate > 0 (the parser refuses tick without one).
    auto intended_at = [&](size_t s) {
      return start +
             std::chrono::nanoseconds(static_cast<int64_t>(static_cast<double>(s) * 1e9 / rate));
    };
    std::vector<std::string> bufs(cs.size());
    std::vector<std::vector<size_t>> batch(cs.size());  // request indices in bufs[k]
    bool have = next(k, i, slot);
    Clock::time_point tick = start;
    while (have) {
      wait_until(tick);
      const auto now = Clock::now();
      for (; have && intended_at(slot) <= now; have = next(k, i, slot)) {
        BinConn& c = cs[k];
        if (c.fd < 0 || failed[k]) continue;
        c.intended[i] = intended_at(slot);
        binentry::append_request(bufs[k], *(*c.msgs)[i], i);
        batch[k].push_back(i);
      }
      for (size_t kk = 0; kk < cs.size(); ++kk) {
        if (batch[kk].empty()) continue;
        BinConn& c = cs[kk];
        const auto t = Clock::now();
        for (size_t j : batch[kk]) {
          c.sent_at[j] = t;
          if (t > c.intended[j])
            c.st.late_ns_max =
                std::max(c.st.late_ns_max, static_cast<uint64_t>((t - c.intended[j]).count()));
        }
        c.st.sent += batch[kk].size();
        g_sent.fetch_add(batch[kk].size(), std::memory_order_relaxed);
        if (!send_all(c.fd, bufs[kk].data(), bufs[kk].size())) {
          report_send_failure(c.target, batch[kk].front(), c.msgs->size(), c.st);
          failed[kk] = true;
        }
        bufs[kk].clear();
        batch[kk].clear();
      }
      // The next tick. A sender that fell behind has sent everything due in this
      // batch; it keeps the period from now rather than firing missed ticks back to back.
      tick += std::chrono::nanoseconds(tick_ns);
      if (tick < now) tick = now + std::chrono::nanoseconds(tick_ns);
    }
  }
  sent_all = true;
  for (auto& c : cs)
    if (c.fd >= 0) ::shutdown(c.fd, SHUT_WR);
  reader.join();
  for (auto& c : cs) {
    if (c.fd >= 0) ::close(c.fd);
    const uint64_t missing = c.msgs->size() - c.answered;
    if (missing) {
      c.st.errors += missing;
      g_errors.fetch_add(missing, std::memory_order_relaxed);
    }
  }
}

// --trace: header {magic, record size, records, warmup per connection}, then one
// record per request answered with events: {symbol, 0, sequence number on its
// connection (its client tag), sent ns, answered ns} (steady_clock).
int64_t ns_since_epoch(Clock::time_point t) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
}

bool write_trace(const std::string& path, const std::vector<BinConn>& cs, size_t warmup) {
  struct Rec {
    uint32_t sym, pad;
    uint64_t seq;
    int64_t sent, got;
  };
  static_assert(sizeof(Rec) == 32);
  std::vector<Rec> recs;
  for (const auto& c : cs)
    for (size_t i = 0; i < c.got_at.size(); ++i)
      if (c.got_at[i] != Clock::time_point{})
        recs.push_back({c.sym, 0, i, ns_since_epoch(c.sent_at[i]), ns_since_epoch(c.got_at[i])});
  std::FILE* f = std::fopen(path.c_str(), "wb");
  if (!f) return false;
  const uint64_t head[4] = {0x31494C43'44524F45ULL /* "EORDCLI1" */, sizeof(Rec), recs.size(),
                            warmup};
  bool ok = std::fwrite(head, sizeof head, 1, f) == 1;
  if (ok && !recs.empty())
    ok = std::fwrite(recs.data(), sizeof(Rec), recs.size(), f) == recs.size();
  return std::fclose(f) == 0 && ok;
}

std::string pct(const LatencyHistogram& h, const char* name) {
  char buf[256];
  std::snprintf(buf, sizeof buf,
                "    \"%s\": {\"p50_ns\": %llu, \"p90_ns\": %llu, \"p99_ns\": %llu, "
                "\"p999_ns\": %llu, \"max_ns\": %llu, \"mean_ns\": %.1f, \"count\": %llu}",
                name, static_cast<unsigned long long>(h.percentile(50)),
                static_cast<unsigned long long>(h.percentile(90)),
                static_cast<unsigned long long>(h.percentile(99)),
                static_cast<unsigned long long>(h.percentile(99.9)),
                static_cast<unsigned long long>(h.max()), h.mean(),
                static_cast<unsigned long long>(h.count()));
  return buf;
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  g_wait_sleep = a.wait == "sleep";
  g_binary_stall = std::chrono::nanoseconds(static_cast<int64_t>(a.binary_stall_s * 1e9));
  std::vector<Message> msgs = read_input(a.input, a.count);
  // Group by symbol, preserving order within each symbol.
  std::map<SymbolId, std::vector<const Message*>> by_symbol;
  for (const Message& m : msgs) by_symbol[m.symbol].push_back(&m);
  size_t workers = by_symbol.size();
  double per_thread_rate = a.rate > 0 ? a.rate / static_cast<double>(workers) : 0;
  size_t per_thread_warmup = a.warmup / std::max<size_t>(workers, 1);
  OrderId id_span = 1;
  for (const Message& m : msgs) id_span = std::max({id_span, m.order_id + 1, m.orig_order_id + 1});

  std::fprintf(stderr, "loadgen: %zu messages, %zu symbols -> %zu worker threads, %zu targets, "
               "mode %s, offered rate %.0f msgs/s\n",
               msgs.size(), workers, workers, a.targets.size(), a.mode.c_str(), a.rate);

  std::vector<Stats> stats(workers);
  std::vector<std::thread> threads;
  // The shared and tick binary clients open every connection before the start is
  // stamped (since 2026-12-25), as a client connects before it trades: one connect per
  // symbol in a row costs 24 round trips across hosts, which a start stamped first
  // turned into a backlog sent at the start of every run. connect_ns in the JSON is
  // that time; 0 for the clients that connect in their own threads.
  std::vector<BinConn> shared;
  const bool shared_binary =
      a.mode == "binary" && (a.binary_client == "shared" || a.binary_client == "tick");
  const auto connect_begin = Clock::now();
  if (shared_binary) {
    for (auto& [sym, list] : by_symbol) {
      BinConn c;
      c.msgs = &list;
      c.sym = sym;
      c.target = a.targets[sym % a.targets.size()];
      c.fd = connect_tcp(c.target);
      if (c.fd < 0) std::fprintf(stderr, "loadgen: cannot connect for symbol %u\n", sym);
      if (c.fd >= 0) set_send_timeout(c.fd);
      shared.push_back(std::move(c));
    }
  }
  const auto connect_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - connect_begin).count();
  auto start = Clock::now() + std::chrono::milliseconds(300);  // let channels connect
  // The wall clock (system_clock) minus steady_clock, read once: the JSON's unix times.
  const auto wall_minus_steady =
      std::chrono::system_clock::now().time_since_epoch() - Clock::now().time_since_epoch();
  if (a.start_at_unix_ms) {
    // --start-at-unix-ms: every cell of an aggregate run starts at one wall-clock
    // instant. Too late to connect first (under 300 ms away) is a failed run, not a late one.
    const auto at = std::chrono::milliseconds(a.start_at_unix_ms);
    const auto steady_at = std::chrono::duration_cast<Clock::duration>(at - wall_minus_steady);
    if (Clock::time_point(steady_at) < Clock::now() + std::chrono::milliseconds(300)) {
      std::fprintf(stderr, "loadgen: --start-at-unix-ms %lld is under 300 ms away or past\n",
                   static_cast<long long>(a.start_at_unix_ms));
      return 1;
    }
    start = Clock::time_point(steady_at);
  }
  auto unix_ns = [&](Clock::time_point t) {
    return static_cast<long long>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                      t.time_since_epoch() + wall_minus_steady)
                                      .count());
  };
  int id = 0;
  if (shared_binary) {
    // --pace file: every message's (connection, index on it) in input order, sent at
    // the total rate; connection k is symbol k of by_symbol (the loop above).
    std::vector<std::pair<uint32_t, uint32_t>> order;
    if (a.pace == "file") {
      std::map<SymbolId, uint32_t> conn_of;
      for (auto& [sym, list] : by_symbol)
        conn_of.emplace(sym, static_cast<uint32_t>(conn_of.size()));
      std::vector<uint32_t> next_index(conn_of.size(), 0);
      order.reserve(msgs.size());
      for (const Message& m : msgs) {
        const uint32_t k = conn_of.at(m.symbol);
        order.emplace_back(k, next_index[k]++);
      }
    }
    threads.emplace_back(run_binary_shared, std::ref(shared),
                         a.pace == "file" ? a.rate : per_thread_rate, per_thread_warmup, start,
                         !a.trace.empty(), std::move(order),
                         static_cast<int64_t>(a.binary_tick_us * 1e3));
  }
  // --stream-client callback: stream k is symbol k's; pacer p drives the streams of
  // target p % targets when there is one pacer per target, else streams k % pacers.
  std::vector<std::unique_ptr<CallbackStream>> cb_streams;
  if (a.stream_client == "callback") {
    const size_t pacers = std::min(a.stream_pacers ? a.stream_pacers : a.targets.size(), workers);
    std::vector<std::vector<CallbackStream*>> sets(pacers);
    std::vector<std::shared_ptr<grpc::Channel>> shared_channel(a.targets.size());
    for (auto& [sym, list] : by_symbol) {
      const size_t t = sym % a.targets.size();
      std::shared_ptr<grpc::Channel> channel;
      if (a.stream_channels == "per-target") {
        // One channel, so one connection, per target: ids from 1,000,000 never
        // collide with a per-symbol channel's.
        if (!shared_channel[t])
          shared_channel[t] = make_channel(a.targets[t], 1'000'000 + static_cast<int>(t));
        channel = shared_channel[t];
      } else {
        channel = make_channel(a.targets[t], id);
      }
      cb_streams.push_back(std::make_unique<CallbackStream>(list, std::move(channel),
                                                            per_thread_warmup, a.rate <= 0));
      sets[(a.stream_pacers ? static_cast<size_t>(id) : t) % pacers].push_back(
          cb_streams.back().get());
      ++id;
    }
    for (size_t p = 0; p < pacers; ++p)
      threads.emplace_back(run_stream_pacer, sets[p], static_cast<int>(p), per_thread_rate, start);
    a.stream_pacers = pacers;
  }
  for (auto& [sym, list] : by_symbol) {
    if (!shared.empty() || !cb_streams.empty()) break;
    const std::string& target = a.targets[sym % a.targets.size()];
    Stats& st = stats[static_cast<size_t>(id)];
    if (a.mode == "unary")
      threads.emplace_back(run_unary, std::cref(list), std::cref(target), id, per_thread_rate,
                           per_thread_warmup, start, a.loops, id_span, std::ref(st));
    else if (a.mode == "stream")
      threads.emplace_back(run_stream, std::cref(list), std::cref(target), id, per_thread_rate,
                           per_thread_warmup, start, std::ref(st));
    else
      threads.emplace_back(run_binary, std::cref(list), std::cref(target), id, per_thread_rate,
                           per_thread_warmup, start, std::ref(st));
    ++id;
  }
  std::atomic<bool> finished{false};
  std::thread progress;
  if (a.progress_s > 0)
    progress = std::thread([&] {
      auto next = start;
      while (!finished.load()) {
        next += std::chrono::milliseconds(static_cast<int64_t>(a.progress_s * 1000));
        while (!finished.load() && Clock::now() < next) std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (finished.load()) break;
        double el = std::chrono::duration<double>(Clock::now() - start).count();
        std::fprintf(stderr, "progress %.0f s: sent %llu, accepted %llu, rejects %llu, errors %llu\n", el,
                     static_cast<unsigned long long>(g_sent.load()), static_cast<unsigned long long>(g_accepted.load()),
                     static_cast<unsigned long long>(g_rejects.load()),
                     static_cast<unsigned long long>(g_errors.load()));
      }
    });
  for (auto& t : threads) t.join();
  for (size_t k = 0; k < shared.size(); ++k) stats[k] = shared[k].st;
  for (size_t k = 0; k < cb_streams.size(); ++k) stats[k] = cb_streams[k]->finish();
  // The run ends here, at the last answer: writing the trace (2,000,000 records took
  // ~77 ms on a hosted runner) and joining the progress thread are not part of it.
  auto end = Clock::now();
  if (!a.trace.empty() && !write_trace(a.trace, shared, per_thread_warmup)) {
    std::perror(a.trace.c_str());
    return 1;
  }
  finished = true;
  if (progress.joinable()) progress.join();
  double seconds = std::chrono::duration<double>(end - start).count();

  Stats total;
  for (const Stats& s : stats) total.merge(s);
  double achieved = static_cast<double>(total.sent) / seconds;

  std::string json = "{\n";
  json += "  \"mode\": \"" + a.mode + "\",\n";
  json += "  \"wait\": \"" + a.wait + "\",\n";
  json += "  \"binary_client\": \"" + a.binary_client + "\",\n";
  json += "  \"binary_tick_us\": " + std::to_string(a.binary_tick_us) + ",\n";
  json += "  \"binary_sends\": " + std::to_string(g_binary_sends.load()) + ",\n";
  json += "  \"pace\": \"" + a.pace + "\",\n";
  json += "  \"stream_client\": \"" + a.stream_client + "\",\n";
  json += "  \"stream_pacers\": " + std::to_string(a.stream_pacers) + ",\n";
  json += "  \"stream_channels\": \"" + a.stream_channels + "\",\n";
  json += "  \"targets\": " + std::to_string(a.targets.size()) + ",\n";
  json += "  \"workers\": " + std::to_string(workers) + ",\n";
  json += "  \"messages\": " + std::to_string(total.sent) + ",\n";
  json += "  \"warmup\": " + std::to_string(a.warmup) + ",\n";
  json += "  \"offered_rate\": " + std::to_string(a.rate) + ",\n";
  json += "  \"achieved_rate\": " + std::to_string(achieved) + ",\n";
  json += "  \"seconds\": " + std::to_string(seconds) + ",\n";
  // start (message 0 due) and end (every sender and reader done: the last answer) on
  // the wall clock, for windows that span runners (ten_shards_aggregate.py)
  json += "  \"start_unix_ns\": " + std::to_string(unix_ns(start)) + ",\n";
  json += "  \"end_unix_ns\": " + std::to_string(unix_ns(end)) + ",\n";
  // the start on steady_clock, the clock of --trace's times (tests check sends against it)
  json += "  \"start_steady_ns\": " + std::to_string(ns_since_epoch(start)) + ",\n";
  json += "  \"errors\": " + std::to_string(total.errors) + ",\n";
  json += "  \"status_frames\": " + std::to_string(total.status_frames) + ",\n";
  json += "  \"streams_failed\": " + std::to_string(total.streams_failed) + ",\n";
  json += "  \"binary_stalled_connections\": " + std::to_string(total.stalled) + ",\n";
  json += "  \"binary_send_stalled_connections\": " + std::to_string(total.send_stalled) + ",\n";
  json += "  \"events\": " + std::to_string(total.events) + ",\n";
  json += "  \"trades\": " + std::to_string(total.trades) + ",\n";
  json += "  \"rejects\": " + std::to_string(total.rejects) + ",\n";
  json += "  \"max_behind_schedule_ns\": " + std::to_string(total.late_ns_max) + ",\n";
  json += "  \"connect_ns\": " + std::to_string(shared_binary ? connect_ns : 0) + ",\n";
  json += "  \"loops\": " + std::to_string(a.loops) + ",\n";
  json += "  \"accepted\": " + std::to_string(g_accepted.load()) + ",\n";
  json += pct(total.rtt, "rtt") + ",\n";
  json += pct(total.response, "response_time") + "\n";
  json += "}\n";

  std::fprintf(stderr,
               "sent %llu in %.2f s = %.0f msgs/s (offered %.0f), errors %llu, rejects %llu, "
               "trades %llu\n  rtt      p50 %llu p99 %llu p99.9 %llu max %llu ns\n  response "
               "p50 %llu p99 %llu p99.9 %llu max %llu ns\n",
               static_cast<unsigned long long>(total.sent), seconds, achieved, a.rate,
               static_cast<unsigned long long>(total.errors),
               static_cast<unsigned long long>(total.rejects),
               static_cast<unsigned long long>(total.trades),
               static_cast<unsigned long long>(total.rtt.percentile(50)),
               static_cast<unsigned long long>(total.rtt.percentile(99)),
               static_cast<unsigned long long>(total.rtt.percentile(99.9)),
               static_cast<unsigned long long>(total.rtt.max()),
               static_cast<unsigned long long>(total.response.percentile(50)),
               static_cast<unsigned long long>(total.response.percentile(99)),
               static_cast<unsigned long long>(total.response.percentile(99.9)),
               static_cast<unsigned long long>(total.response.max()));
  if (!a.json.empty()) {
    std::ofstream f(a.json);
    f << json;
  } else {
    std::fputs(json.c_str(), stdout);
  }
  return total.errors || total.status_frames || total.streams_failed || total.stalled ||
                 total.send_stalled
             ? 1
             : 0;
}
