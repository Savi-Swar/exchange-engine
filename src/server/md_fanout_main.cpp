// md_fanout: market-data fan-out latency for N gRPC subscribers of one shard.
//
//   md_fanout --target 127.0.0.1:50051 --subscribers 1000 --rate 1000 --seconds 20
//             [--symbols 4] [--channels 10] [--json out.json] [--trace out.csv]
//
// One process opens N SubscribeMarketData streams (gRPC callback API, so N
// streams need no N threads) and, once every stream has its snapshot, sends
// orders with Submit at --rate. Each Submit response carries the engine
// sequence numbers its order produced; every update a subscriber receives
// carries the sequence number that caused it. Latency is subscriber receive
// time minus order send time, per (subscriber, update): the time from an order
// leaving a client to every screen showing its effect. Response time is
// measured from the intended (paced) send time, so a server that falls behind
// shows up as queueing rather than as a lower rate.
//
// Orders cycle through four kinds at the touch (buy 100, sell 101, sell 100,
// buy 101; two accounts) so each produces a level update and every other one a
// trade, and the book stays small. Completeness: every subscriber must receive
// every update its orders caused. The expected count comes from the Submit
// responses alone (each Trade event is one level change and one trade tick; an
// order whose remainder rests is one more level change), so a feed that loses
// the same update for every subscriber still fails; a subscriber the server
// drops as too slow is counted too.
//
// --client callback (default) reads every stream through the callback API,
// whose threads gRPC owns. --client cq reads them through the completion-queue
// API: --cq-threads queues, one thread each, stream i on queue i mod T, so
// --cq-threads 1 is one client thread for all N streams.
//
// --client udp --udp GROUP:PORT reads the shard's UDP feed (exchange_server
// --md-udp GROUP:PORT) instead of gRPC streams: N sockets, each joined to the
// multicast group, so the kernel hands each a copy of every packet, read by
// --udp-threads threads (socket i on thread i mod T; epoll on Linux, poll
// elsewhere). Latency is measured the same way. UDP has no snapshot and no
// retransmission: a gap in a socket's packet sequence counts as that
// subscriber dropped, so a run with any loss is INCOMPLETE.
//
// --client ws --ws HOST:PORT reads the external leg: N websocket connections to
// md_ws_gateway (which subscribes to the shard's gRPC stream and serves every
// client from one poll() thread), read by --ws-threads threads (connection i on
// thread i mod T; epoll on Linux, poll elsewhere). A connection is ready once
// it has every symbol's snapshot; latency is measured the same way, from each
// l2 or trade frame's engine sequence. A close frame from the gateway (its slow
// consumer cut-off), EOF or a malformed frame counts as that subscriber dropped.
#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <netinet/tcp.h>
#include <poll.h>  // --udp-wait sweep everywhere; the reader loop off Linux
#include <sys/resource.h>
#if defined(__linux__)
#include <sys/epoll.h>
#endif

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/histogram.h"
#include "exchange/md_udp.h"

namespace xv1 = exchange::v1;
using Clock = std::chrono::steady_clock;

namespace {

int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}

struct Args {
  std::string target = "127.0.0.1:50051";
  int subscribers = 100;
  int channels = 10;
  double rate = 1000;
  double seconds = 10;
  uint32_t symbols = 4;
  std::string json;
  std::string
      trace;  // per update: send, Submit return, first/p50/p99/last receive (steady_clock ns)
  std::string udp_passes;           // per UDP reader pass: thread, wake, sockets ready, end (CSV)
  std::string client = "callback";  // or "cq", "udp", "ws"
  int cq_threads = 1;
  std::string udp;  // GROUP:PORT of the shard's --md-udp feed (--client udp)
  int udp_threads = 1;
  std::string udp_wait = "epoll";  // or "sweep": spin over the sockets, no epoll (sweep_loop)
  std::string ws;  // HOST:PORT of md_ws_gateway (--client ws)
  int ws_threads = 1;
};

[[noreturn]] void usage() {
  std::fprintf(
      stderr,
      "usage: md_fanout --target H:P [--subscribers N] [--channels C] [--rate R] "
      "[--seconds S] [--symbols K] [--json out] [--trace out.csv] "
      "[--client callback|cq|udp|ws] [--cq-threads T] [--udp GROUP:PORT] [--udp-threads T] "
      "[--udp-wait epoll|sweep] [--udp-passes out.csv] [--ws HOST:PORT] [--ws-threads T]\n");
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
    if (s == "--target") a.target = next();
    else if (s == "--subscribers") a.subscribers = std::atoi(next().c_str());
    else if (s == "--channels") a.channels = std::atoi(next().c_str());
    else if (s == "--rate") a.rate = std::atof(next().c_str());
    else if (s == "--seconds") a.seconds = std::atof(next().c_str());
    else if (s == "--symbols") a.symbols = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--json") a.json = next();
    else if (s == "--trace")
      a.trace = next();
    else if (s == "--client")
      a.client = next();
    else if (s == "--cq-threads")
      a.cq_threads = std::atoi(next().c_str());
    else if (s == "--udp")
      a.udp = next();
    else if (s == "--udp-threads")
      a.udp_threads = std::atoi(next().c_str());
    else if (s == "--udp-wait")
      a.udp_wait = next();
    else if (s == "--udp-passes")
      a.udp_passes = next();
    else if (s == "--ws")
      a.ws = next();
    else if (s == "--ws-threads")
      a.ws_threads = std::atoi(next().c_str());
    else usage();
  }
  if (a.subscribers < 1 || a.channels < 1 || a.rate <= 0 || a.seconds <= 0 || a.symbols == 0) usage();
  if ((a.client != "callback" && a.client != "cq" && a.client != "udp" && a.client != "ws") ||
      a.cq_threads < 1)
    usage();
  if ((a.client == "ws") != !a.ws.empty() || a.ws_threads < 1) usage();
  if (a.client == "ws" && a.ws.find(':') == std::string::npos) usage();
  if ((a.client == "udp") != !a.udp.empty() || a.udp_threads < 1) usage();
  if (!a.udp_passes.empty() && a.client != "udp") usage();
  if (a.udp_wait != "epoll" && a.udp_wait != "sweep") usage();
  if (a.udp_wait != "epoll" && a.client != "udp") usage();
  if (a.client == "udp" && a.udp.find(':') == std::string::npos) usage();
  return a;
}

struct Arrival {
  uint64_t seq;
  int64_t t_ns;
};

// What one subscriber received: the bookkeeping both client kinds share. Only
// the thread reading its stream touches it until the stream is finished.
struct Recorder {
  explicit Recorder(std::atomic<int>* ready) : ready_(ready) { arrivals_.reserve(1 << 16); }
  void on_batch(const xv1::MarketDataBatch& b) {
    const int64_t t = now_ns();
    if (!got_first_) {
      got_first_ = true;
      ready_->fetch_add(1);
    }
    if (b.flags() & 1) dropped_ = true;
    for (const auto& u : b.updates())
      if (u.type() == 0 || u.type() == 1) arrivals_.push_back({u.seq(), t});  // level, trade
  }
  void on_updates(const std::vector<exchange::MdUpdate>& v, int64_t t) {
    for (const auto& u : v)
      if (u.type == exchange::MdType::Level || u.type == exchange::MdType::Trade)
        arrivals_.push_back({u.seq, t});
  }
  std::atomic<int>* ready_;
  bool got_first_ = false;
  bool dropped_ = false;
  std::vector<Arrival> arrivals_;
};

class Subscriber : public grpc::ClientReadReactor<xv1::MarketDataBatch> {
 public:
  Subscriber(xv1::Exchange::Stub* stub, std::atomic<int>* ready) : rec_(ready) {
    stub->async()->SubscribeMarketData(&ctx_, &req_, this);
    StartRead(&batch_);
    StartCall();
  }

  void OnReadDone(bool ok) override {
    if (!ok) return;  // OnDone follows
    rec_.on_batch(batch_);
    batch_.Clear();
    StartRead(&batch_);
  }

  void OnDone(const grpc::Status& s) override {
    std::lock_guard<std::mutex> g(mu_);
    status_ = s;
    done_ = true;
    cv_.notify_all();
  }

  void cancel() { ctx_.TryCancel(); }
  void wait() {
    std::unique_lock<std::mutex> lk(mu_);
    cv_.wait(lk, [&] { return done_; });
  }
  const Recorder& rec() const { return rec_; }

 private:
  grpc::ClientContext ctx_;
  xv1::MarketDataRequest req_;
  xv1::MarketDataBatch batch_;
  Recorder rec_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool done_ = false;
  grpc::Status status_;
};

// --client cq: one stream on a completion queue. The queue's thread calls
// proceed() for each of its completions (the stream itself is the tag).
class CqSubscriber {
 public:
  CqSubscriber(xv1::Exchange::Stub* stub, grpc::CompletionQueue* cq, std::atomic<int>* ready)
      : rec_(ready) {
    reader_ = stub->PrepareAsyncSubscribeMarketData(&ctx_, req_, cq);
    reader_->StartCall(this);
  }
  // False once the stream has finished (its last completion).
  bool proceed(bool ok) {
    if (state_ == State::Finishing) return false;
    if (state_ == State::Reading && ok) {
      rec_.on_batch(batch_);
      batch_.Clear();
    }
    if (!ok) {  // the call failed to start, or the stream ended or was cancelled
      state_ = State::Finishing;
      reader_->Finish(&status_, this);
      return true;
    }
    state_ = State::Reading;
    reader_->Read(&batch_, this);
    return true;
  }
  void cancel() { ctx_.TryCancel(); }
  const Recorder& rec() const { return rec_; }

 private:
  enum class State { Starting, Reading, Finishing };
  grpc::ClientContext ctx_;
  xv1::MarketDataRequest req_;
  xv1::MarketDataBatch batch_;
  std::unique_ptr<grpc::ClientAsyncReader<xv1::MarketDataBatch>> reader_;
  State state_ = State::Starting;
  grpc::Status status_;
  Recorder rec_;
};

// One completion-queue thread: runs until every stream on its queue has finished.
void cq_loop(grpc::CompletionQueue* cq, int live) {
  void* tag = nullptr;
  bool ok = false;
  while (live > 0 && cq->Next(&tag, &ok))
    if (!static_cast<CqSubscriber*>(tag)->proceed(ok)) --live;
}

// --client udp: one socket joined to the feed's multicast group. Non-blocking;
// its thread drains it on every readiness event.
class UdpSub {
 public:
  UdpSub(const std::string& group, int port, std::atomic<int>* ready) : rec_(ready) {
    fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
    int one = 1;
    ::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
#ifdef SO_REUSEPORT
    ::setsockopt(fd_, SOL_SOCKET, SO_REUSEPORT, &one, sizeof one);
#endif
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    ::inet_pton(AF_INET, group.c_str(), &addr.sin_addr);  // bound to the group: only its packets
    ip_mreq mreq{};
    mreq.imr_multiaddr = addr.sin_addr;
    mreq.imr_interface.s_addr = htonl(INADDR_ANY);
    ok_ = fd_ >= 0 && ::bind(fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) == 0 &&
          ::setsockopt(fd_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof mreq) == 0 &&
          ::fcntl(fd_, F_SETFL, ::fcntl(fd_, F_GETFL) | O_NONBLOCK) == 0;
    if (ok_) {
      rec_.got_first_ = true;  // no snapshot on UDP: ready once joined
      ready->fetch_add(1);
    }
  }
  ~UdpSub() {
    if (fd_ >= 0) ::close(fd_);
  }
  UdpSub(const UdpSub&) = delete;
  UdpSub& operator=(const UdpSub&) = delete;
  bool ok() const { return ok_; }
  int fd() const { return fd_; }
  void drain() {
    char buf[2048];
    for (;;) {
      const ssize_t n = ::recv(fd_, buf, sizeof buf, 0);
      if (n <= 0) return;
      const int64_t t = now_ns();
      exchange::MdPacketHeader h{};
      upd_.clear();
      if (!exchange::decode_packet(buf, static_cast<size_t>(n), h, upd_)) {
        ++malformed_;
        continue;
      }
      if (have_seq_ && h.packet_seq != last_seq_ + 1) {
        if (h.packet_seq > last_seq_ + 1)
          gaps_ += h.packet_seq - last_seq_ - 1;
        else
          ++reordered_;
      }
      have_seq_ = true;
      last_seq_ = h.packet_seq;
      ++packets_;
      rec_.on_updates(upd_, t);
    }
  }
  bool done() const { return false; }  // a datagram socket has no end of stream
  // Loss of any kind means this subscriber missed updates.
  void settle() { rec_.dropped_ = gaps_ > 0 || reordered_ > 0 || malformed_ > 0; }
  const Recorder& rec() const { return rec_; }
  uint64_t packets() const { return packets_; }
  uint64_t gaps() const { return gaps_; }

 private:
  int fd_ = -1;
  bool ok_ = false;
  Recorder rec_;
  std::vector<exchange::MdUpdate> upd_;
  bool have_seq_ = false;
  uint64_t last_seq_ = 0, packets_ = 0, gaps_ = 0, reordered_ = 0, malformed_ = 0;
};

// --client ws: one websocket connection to md_ws_gateway. The constructor connects
// and does the HTTP upgrade blocking (5 s receive timeout); after that the socket is
// non-blocking and its thread drains it on every readiness event, like UdpSub.
// Frames from the server are unmasked; the client sends nothing after the upgrade.
class WsSub {
 public:
  WsSub(const std::string& host, int port, uint32_t symbols, std::atomic<int>* ready)
      : rec_(ready), symbols_(symbols) {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    ::inet_pton(AF_INET, host.c_str(), &addr.sin_addr);
    if (fd_ < 0 || ::connect(fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) != 0)
      return;
    int one = 1;
    ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    timeval tv{5, 0};
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    const std::string req = "GET / HTTP/1.1\r\nHost: " + host +
                            "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                            "Sec-WebSocket-Version: 13\r\n\r\n";
    for (size_t off = 0; off < req.size();) {
      const ssize_t n = ::send(fd_, req.data() + off, req.size() - off, 0);
      if (n <= 0) return;
      off += static_cast<size_t>(n);
    }
    std::string got;
    char buf[4096];
    size_t end;
    while ((end = got.find("\r\n\r\n")) == std::string::npos) {
      const ssize_t n = ::recv(fd_, buf, sizeof buf, 0);
      if (n <= 0 || got.size() > 16384) return;
      got.append(buf, static_cast<size_t>(n));
    }
    if (got.rfind("HTTP/1.1 101", 0) != 0) return;
    in_ = got.substr(end + 4);  // frames that came with the response (the snapshot)
    ok_ = ::fcntl(fd_, F_SETFL, ::fcntl(fd_, F_GETFL) | O_NONBLOCK) == 0;
    if (ok_) parse(now_ns());
  }
  ~WsSub() {
    if (fd_ >= 0) ::close(fd_);
  }
  WsSub(const WsSub&) = delete;
  WsSub& operator=(const WsSub&) = delete;
  bool ok() const { return ok_; }
  int fd() const { return fd_; }
  void drain() {
    char buf[65536];
    for (;;) {
      const ssize_t n = ::recv(fd_, buf, sizeof buf, 0);
      if (n == 0) eof_ = true;
      if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
        err_ = true;  // e.g. a reset
      if (n <= 0) return;
      in_.append(buf, static_cast<size_t>(n));
      parse(now_ns());
    }
  }
  // EOF or a socket error: nothing more will arrive, so its reader stops polling it
  // (the descriptor would stay readable and spin the loop).
  bool done() const { return eof_ || err_; }
  // A close from the gateway (slow consumer), EOF, a socket error or a bad frame:
  // updates missed.
  void settle() { rec_.dropped_ = closed_ || eof_ || err_ || malformed_ > 0; }
  const Recorder& rec() const { return rec_; }
  uint64_t frames() const { return frames_; }
  bool closed() const { return closed_; }

 private:
  // Every complete frame in in_, stamped with the receive time of the read that
  // completed it.
  void parse(int64_t t) {
    size_t off = 0;
    for (;;) {
      const size_t avail = in_.size() - off;
      if (avail < 2) break;
      const auto* p = reinterpret_cast<const uint8_t*>(in_.data() + off);
      const uint8_t opcode = p[0] & 0x0f;
      uint64_t len = p[1] & 0x7f;
      size_t hdr = 2;
      if (p[1] & 0x80) {  // a server must not mask
        ++malformed_;
        off = in_.size();
        break;
      }
      if (len == 126) {
        if (avail < 4) break;
        len = static_cast<uint64_t>(p[2]) << 8 | p[3];
        hdr = 4;
      } else if (len == 127) {
        if (avail < 10) break;
        len = 0;
        for (int i = 0; i < 8; ++i) len = len << 8 | p[2 + i];
        hdr = 10;
      }
      if (avail < hdr + len) break;
      const std::string_view payload(in_.data() + off + hdr, static_cast<size_t>(len));
      off += hdr + static_cast<size_t>(len);
      ++frames_;
      // md_ws_gateway never fragments a message (FIN set, no continuation frames);
      // a fragment is counted as malformed, so a server that does shows up as a
      // dropped subscriber instead of being misread.
      if (!(p[0] & 0x80) || opcode == 0x0) {
        ++malformed_;
        continue;
      }
      if (opcode == 0x1)
        on_text(payload, t);
      else if (opcode == 0x8)
        closed_ = true;
    }
    in_.erase(0, off);
  }
  // {"t":"l2"|"trade"|"snapshot_end"|...,"s":0,"seq":123,...}
  void on_text(std::string_view j, int64_t t) {
    const size_t a = j.find("\"t\":\"");
    if (a == std::string_view::npos) {
      ++malformed_;
      return;
    }
    const std::string_view type = j.substr(a + 5, j.find('"', a + 5) - (a + 5));
    if (type == "l2" || type == "trade") {
      const size_t s = j.find("\"seq\":");
      if (s == std::string_view::npos) {
        ++malformed_;
        return;
      }
      rec_.arrivals_.push_back({std::strtoull(j.data() + s + 6, nullptr, 10), t});
    } else if (type == "snapshot_end" && ++snaps_ == symbols_ && !rec_.got_first_) {
      rec_.got_first_ = true;
      rec_.ready_->fetch_add(1);
    }
  }

  int fd_ = -1;
  bool ok_ = false;
  Recorder rec_;
  uint32_t symbols_;
  uint32_t snaps_ = 0;
  std::string in_;
  bool closed_ = false, eof_ = false, err_ = false;
  uint64_t frames_ = 0, malformed_ = 0;
};

// One reader pass (--udp-passes): when the thread's wait returned, how many of its
// sockets were ready, and when it had drained them all.
struct UdpPass {
  int64_t t_wake, t_end;
  int ready;
};

// One reader thread for its sockets until `stop`; then one last drain of each.
// With `passes`, each wait that returned ready sockets is recorded. Sub is UdpSub
// or WsSub (fd() and drain()).
template <class Sub>
void reader_loop(std::vector<Sub*> subs, const std::atomic<bool>* stop,
                 std::vector<UdpPass>* passes) {
#if defined(__linux__)
  const int ep = ::epoll_create1(0);
  for (Sub* s : subs) {
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.ptr = s;
    ::epoll_ctl(ep, EPOLL_CTL_ADD, s->fd(), &ev);
  }
  std::vector<epoll_event> evs(subs.size());
  while (!stop->load(std::memory_order_relaxed)) {
    const int n = ::epoll_wait(ep, evs.data(), static_cast<int>(evs.size()), 50);
    const int64_t t_wake = passes && n > 0 ? now_ns() : 0;
    for (int i = 0; i < n; ++i) {
      Sub* s = static_cast<Sub*>(evs[static_cast<size_t>(i)].data.ptr);
      s->drain();
      if (s->done()) ::epoll_ctl(ep, EPOLL_CTL_DEL, s->fd(), nullptr);
    }
    if (passes && n > 0) passes->push_back({t_wake, now_ns(), n});
  }
  ::close(ep);
#else
  std::vector<pollfd> pfds;
  for (Sub* s : subs) pfds.push_back({s->fd(), POLLIN, 0});
  while (!stop->load(std::memory_order_relaxed)) {
    const int n = ::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 50);
    if (n <= 0) continue;
    const int64_t t_wake = passes ? now_ns() : 0;
    for (size_t i = 0; i < pfds.size(); ++i)
      if (pfds[i].revents & (POLLIN | POLLHUP | POLLERR)) {
        subs[i]->drain();
        if (subs[i]->done()) pfds[i].fd = -1;  // poll() skips a negative descriptor
      }
    if (passes) passes->push_back({t_wake, now_ns(), n});
  }
#endif
  for (Sub* s : subs)
    if (!s->done()) s->drain();
}

// --udp-wait sweep: no epoll and no sleep; the thread calls poll() with a zero timeout
// on all of its sockets, round after round, and drains the ready ones, until `stop`. A
// UDP socket nobody waits on (no blocked reader, no epoll entry; a zero-timeout poll
// registers no waiter) costs the sender no wake-up callback per copy: on loopback the
// kernel makes every subscriber's copy inside the shard's sendto, and with epoll each copy
// also runs the socket's callback there. The price is a reader thread that is always on
// a CPU. With `passes`, a round that found data is recorded: t_wake is when its poll
// returned, ready how many sockets it found.
void sweep_loop(std::vector<UdpSub*> subs, const std::atomic<bool>* stop,
                std::vector<UdpPass>* passes) {
  std::vector<pollfd> pfds;
  for (UdpSub* s : subs) pfds.push_back({s->fd(), POLLIN, 0});
  while (!stop->load(std::memory_order_relaxed)) {
    const int n = ::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 0);
    if (n <= 0) continue;
    const int64_t t_wake = passes ? now_ns() : 0;
    for (size_t i = 0; i < pfds.size(); ++i)
      if (pfds[i].revents & POLLIN) subs[i]->drain();
    if (passes) passes->push_back({t_wake, now_ns(), n});
  }
  for (UdpSub* s : subs) s->drain();
}

double cpu_s_self() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  return static_cast<double>(r.ru_utime.tv_sec + r.ru_stime.tv_sec) +
         static_cast<double>(r.ru_utime.tv_usec + r.ru_stime.tv_usec) / 1e6;
}

double load_avg_1m() {
  double l[3] = {0, 0, 0};
  return getloadavg(l, 3) > 0 ? l[0] : -1;
}

}  // namespace

int main(int argc, char** argv) {
  const Args a = parse(argc, argv);
  const double load_before = load_avg_1m();

  // Distinct channel args keep the channels on separate connections.
  std::vector<std::shared_ptr<grpc::Channel>> chans;
  std::vector<std::unique_ptr<xv1::Exchange::Stub>> stubs;
  for (int c = 0; c < a.channels; ++c) {
    grpc::ChannelArguments ca;
    ca.SetInt("md_fanout.channel", c);
    chans.push_back(grpc::CreateCustomChannel(a.target, grpc::InsecureChannelCredentials(), ca));
    stubs.push_back(xv1::Exchange::NewStub(chans.back()));
  }
  auto order_stub = xv1::Exchange::NewStub(grpc::CreateChannel(a.target, grpc::InsecureChannelCredentials()));

  std::atomic<int> ready{0};
  std::vector<std::unique_ptr<Subscriber>> subs;
  // Declared first so it is destroyed last: the streams (their ClientContexts
  // and calls) go before the queues they ran on.
  std::vector<std::unique_ptr<grpc::CompletionQueue>> cqs;
  std::vector<std::unique_ptr<CqSubscriber>> cq_subs;
  std::vector<std::thread> cq_threads;
  std::vector<std::unique_ptr<UdpSub>> udp_subs;
  std::vector<std::thread> udp_threads;
  std::atomic<bool> udp_stop{false};
  std::vector<std::vector<UdpPass>> udp_passes(static_cast<size_t>(a.udp_threads));
  std::vector<std::unique_ptr<WsSub>> ws_subs;
  const auto t_sub = Clock::now();
  if (a.client == "udp" || a.client == "ws") {  // one descriptor per subscriber
    rlimit nofile{};
    if (::getrlimit(RLIMIT_NOFILE, &nofile) == 0 && nofile.rlim_cur < nofile.rlim_max) {
      nofile.rlim_cur = std::min<rlim_t>(nofile.rlim_max, 65536);
      ::setrlimit(RLIMIT_NOFILE, &nofile);
    }
  }
  if (a.client == "ws") {
    const auto c = a.ws.rfind(':');
    const std::string host = a.ws.substr(0, c);
    const int port = std::atoi(a.ws.c_str() + c + 1);
    for (int i = 0; i < a.subscribers; ++i) {
      ws_subs.push_back(std::make_unique<WsSub>(host, port, a.symbols, &ready));
      if (!ws_subs.back()->ok()) {
        std::fprintf(stderr, "ws subscriber %d could not upgrade at %s: %s\n", i, a.ws.c_str(),
                     std::strerror(errno));
        return 1;
      }
    }
    for (int th = 0; th < a.ws_threads; ++th) {
      std::vector<WsSub*> mine;
      for (size_t i = static_cast<size_t>(th); i < ws_subs.size();
           i += static_cast<size_t>(a.ws_threads))
        mine.push_back(ws_subs[i].get());
      udp_threads.emplace_back(reader_loop<WsSub>, std::move(mine), &udp_stop, nullptr);
    }
  } else if (a.client == "udp") {
    const auto c = a.udp.rfind(':');
    const std::string group = a.udp.substr(0, c);
    const int port = std::atoi(a.udp.c_str() + c + 1);
    for (int i = 0; i < a.subscribers; ++i) {
      udp_subs.push_back(std::make_unique<UdpSub>(group, port, &ready));
      if (!udp_subs.back()->ok()) {
        std::fprintf(stderr, "udp subscriber %d could not join %s: %s\n", i, a.udp.c_str(),
                     std::strerror(errno));
        return 1;
      }
    }
    for (int th = 0; th < a.udp_threads; ++th) {
      std::vector<UdpSub*> mine;
      for (size_t i = static_cast<size_t>(th); i < udp_subs.size();
           i += static_cast<size_t>(a.udp_threads))
        mine.push_back(udp_subs[i].get());
      auto* pv = a.udp_passes.empty() ? nullptr : &udp_passes[static_cast<size_t>(th)];
      if (pv) pv->reserve(1 << 16);
      if (a.udp_wait == "sweep")
        udp_threads.emplace_back(sweep_loop, std::move(mine), &udp_stop, pv);
      else
        udp_threads.emplace_back(reader_loop<UdpSub>, std::move(mine), &udp_stop, pv);
    }
  } else if (a.client == "cq") {
    cq_subs.reserve(static_cast<size_t>(a.subscribers));
    for (int q = 0; q < a.cq_threads; ++q) cqs.push_back(std::make_unique<grpc::CompletionQueue>());
    for (int i = 0; i < a.subscribers; ++i)
      cq_subs.push_back(
          std::make_unique<CqSubscriber>(stubs[static_cast<size_t>(i % a.channels)].get(),
                                         cqs[static_cast<size_t>(i % a.cq_threads)].get(), &ready));
    for (int q = 0; q < a.cq_threads; ++q) {
      const int streams = a.subscribers / a.cq_threads + (q < a.subscribers % a.cq_threads ? 1 : 0);
      cq_threads.emplace_back(cq_loop, cqs[static_cast<size_t>(q)].get(), streams);
    }
  } else {
    subs.reserve(static_cast<size_t>(a.subscribers));
    for (int i = 0; i < a.subscribers; ++i)
      subs.push_back(
          std::make_unique<Subscriber>(stubs[static_cast<size_t>(i % a.channels)].get(), &ready));
  }
  while (ready.load() < a.subscribers && Clock::now() - t_sub < std::chrono::seconds(60))
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  const double subscribe_s = std::chrono::duration<double>(Clock::now() - t_sub).count();
  if (ready.load() < a.subscribers) {
    std::fprintf(stderr, "only %d of %d subscribers got a snapshot within 60 s\n", ready.load(), a.subscribers);
    return 1;
  }

  // Drive orders; remember when each engine sequence number's order was sent.
  std::unordered_map<uint64_t, int64_t> sent_at;
  std::unordered_map<uint64_t, std::pair<int64_t, int64_t>>
      submit_at;  // seq -> Submit call, return (--trace)
  const auto n = static_cast<uint64_t>(a.rate * a.seconds);
  uint64_t errors = 0;
  uint64_t expected = 0;  // level + trade updates each subscriber must receive
  exchange::LatencyHistogram rtt;
  const double cpu0 = cpu_s_self();
  const auto start = Clock::now();
  for (uint64_t k = 0; k < n; ++k) {
    const auto intended = start + std::chrono::nanoseconds(static_cast<int64_t>(1e9 * static_cast<double>(k) / a.rate));
    std::this_thread::sleep_until(intended);
    const int64_t t_intended = std::chrono::duration_cast<std::chrono::nanoseconds>(intended.time_since_epoch()).count();
    static constexpr xv1::OrderRequest::Side kSide[4] = {xv1::OrderRequest::BUY, xv1::OrderRequest::SELL,
                                                         xv1::OrderRequest::SELL, xv1::OrderRequest::BUY};
    static constexpr int64_t kPrice[4] = {100, 101, 100, 101};
    xv1::OrderRequest req;
    req.set_kind(xv1::OrderRequest::NEW);
    req.set_side(kSide[k % 4]);
    req.set_symbol(static_cast<uint32_t>((k / 4) % a.symbols));
    req.set_order_id(k + 1);
    req.set_account(k % 4 < 2 ? 1 : 2);
    req.set_price(kPrice[k % 4]);
    req.set_qty(1);
    xv1::OrderResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    const int64_t t0 = now_ns();
    if (!order_stub->Submit(&ctx, req, &resp).ok()) {
      ++errors;
      continue;
    }
    const int64_t t1 = now_ns();
    rtt.record(static_cast<uint64_t>(t1 - t0));
    int64_t accepted = 0, traded = 0;
    for (const auto& e : resp.events()) {
      sent_at[e.seq()] = t_intended;
      if (!a.trace.empty()) submit_at[e.seq()] = {t0, t1};
      if (e.type() == 0) accepted += static_cast<int64_t>(e.qty());  // Accepted
      if (e.type() == 2) {                                            // Trade: level change + tick
        traded += static_cast<int64_t>(e.qty());
        expected += 2;
      }
    }
    if (accepted > traded) ++expected;  // the remainder rests: one level change
  }
  const auto drive_end = Clock::now();
  const double drive_s = std::chrono::duration<double>(drive_end - start).count();
  // The drive on CLOCK_MONOTONIC (steady_clock on Linux), so mdfanout's CPU sampler,
  // which stamps its samples with time.monotonic(), can average over exactly this.
  auto mono_s = [](Clock::time_point t) {
    return std::chrono::duration<double>(t.time_since_epoch()).count();
  };
  const double drive_t0 = mono_s(start), drive_t1 = mono_s(drive_end);
  const double client_cpu_s = cpu_s_self() - cpu0;
  std::this_thread::sleep_for(std::chrono::milliseconds(1000));  // let the streams drain
  udp_stop.store(true);
  for (auto& th : udp_threads) th.join();
  if (!a.udp_passes.empty()) {
    std::ofstream pf(a.udp_passes);
    pf << "thread,t_wake_ns,t_end_ns,ready\n";
    for (size_t th = 0; th < udp_passes.size(); ++th)
      for (const UdpPass& p : udp_passes[th])
        pf << th << "," << p.t_wake << "," << p.t_end << "," << p.ready << "\n";
  }
  for (auto& s : udp_subs) s->settle();
  for (auto& s : ws_subs) s->settle();
  for (auto& s : subs) s->cancel();
  for (auto& s : cq_subs) s->cancel();
  for (auto& s : subs) s->wait();
  for (auto& th : cq_threads) th.join();
  for (auto& q : cqs) {
    q->Shutdown();
    void* tag = nullptr;
    bool ok = false;
    while (q->Next(&tag, &ok)) {
    }
  }
  const double load_after = load_avg_1m();
  std::vector<const Recorder*> recs;
  for (const auto& s : subs) recs.push_back(&s->rec());
  for (const auto& s : cq_subs) recs.push_back(&s->rec());
  for (const auto& s : udp_subs) recs.push_back(&s->rec());
  for (const auto& s : ws_subs) recs.push_back(&s->rec());
  uint64_t ws_frames = 0, ws_closed = 0;
  for (const auto& s : ws_subs) {
    ws_frames += s->frames();
    ws_closed += s->closed();
  }
  uint64_t udp_packets = 0, udp_gaps = 0;
  for (const auto& s : udp_subs) {
    udp_packets += s->packets();
    udp_gaps += s->gaps();
  }

  exchange::LatencyHistogram lat;
  std::unordered_map<uint64_t, std::pair<int64_t, int64_t>> spread;  // seq -> first, last arrival
  size_t dropped = 0, min_updates = SIZE_MAX, max_updates = 0;
  uint64_t unmatched = 0;
  for (const Recorder* s : recs) {
    dropped += s->dropped_;
    size_t counted = 0;
    for (const Arrival& r : s->arrivals_) {
      auto it = sent_at.find(r.seq);
      if (it == sent_at.end()) {
        ++unmatched;
        continue;
      }
      ++counted;
      lat.record(static_cast<uint64_t>(std::max<int64_t>(0, r.t_ns - it->second)));
      auto [sp, fresh] = spread.try_emplace(r.seq, r.t_ns, r.t_ns);
      if (!fresh) {
        sp->second.first = std::min(sp->second.first, r.t_ns);
        sp->second.second = std::max(sp->second.second, r.t_ns);
      }
    }
    min_updates = std::min(min_updates, counted);
    max_updates = std::max(max_updates, counted);
  }
  exchange::LatencyHistogram skew;
  for (const auto& [seq, fl] : spread) skew.record(static_cast<uint64_t>(fl.second - fl.first));
  if (!a.trace.empty()) {
    // Every receive time of each update across subscribers, for the timing study:
    // where between the order's send and the last subscriber the time goes.
    std::unordered_map<uint64_t, std::vector<int64_t>> recv;
    for (const Recorder* s : recs)
      for (const Arrival& r : s->arrivals_)
        if (sent_at.count(r.seq)) recv[r.seq].push_back(r.t_ns);
    std::ofstream tf(a.trace);
    tf << "seq,t_intended_ns,t_submit_ns,t_submit_done_ns,recv_n,t_first_ns,t_p50_ns,t_p99_ns,t_"
          "last_ns\n";
    for (auto& [seq, v] : recv) {
      std::sort(v.begin(), v.end());
      auto at = [&](double q) {
        return v[static_cast<size_t>(q * static_cast<double>(v.size() - 1))];
      };
      const auto sub = submit_at.count(seq) ? submit_at[seq] : std::pair<int64_t, int64_t>{0, 0};
      tf << seq << "," << sent_at[seq] << "," << sub.first << "," << sub.second << "," << v.size()
         << "," << v.front() << "," << at(0.5) << "," << at(0.99) << "," << v.back() << "\n";
    }
  }

  auto us = [](uint64_t ns) { return static_cast<double>(ns) / 1000.0; };
  std::printf(
      "md_fanout (%s client, %d threads): %d subscribers (%.2f s to subscribe), %llu orders at "
      "%.0f/s offered in %.2f s, "
      "%llu errors, load %.1f -> %.1f\n",
      a.client.c_str(),
      a.client == "cq"    ? a.cq_threads
      : a.client == "udp" ? a.udp_threads
      : a.client == "ws"  ? a.ws_threads
                          : 0,
      a.subscribers, subscribe_s, static_cast<unsigned long long>(n), a.rate, drive_s,
      static_cast<unsigned long long>(errors), load_before, load_after);
  std::printf("  order send to subscriber receive: p50 %.1f p99 %.1f p99.9 %.1f max %.1f us over %llu deliveries\n",
              us(lat.percentile(50)), us(lat.percentile(99)), us(lat.percentile(99.9)), us(lat.max()),
              static_cast<unsigned long long>(lat.count()));
  const bool complete = !dropped && min_updates == expected && max_updates == expected;
  std::printf("  updates per subscriber: expected %llu, received %zu..%zu (%s); client CPU %.2f s over %.2f s drive\n",
              static_cast<unsigned long long>(expected), min_updates, max_updates, complete ? "complete" : "INCOMPLETE",
              client_cpu_s, drive_s);
  std::printf("  first to last subscriber per update: p50 %.1f p99 %.1f max %.1f us; per subscriber %zu..%zu "
              "updates, %zu dropped, %llu unmatched\n",
              us(skew.percentile(50)), us(skew.percentile(99)), us(skew.max()), min_updates, max_updates, dropped,
              static_cast<unsigned long long>(unmatched));
  if (!a.json.empty()) {
    std::ofstream j(a.json);
    j << "{\"subscribers\": " << a.subscribers << ", \"channels\": " << a.channels
      << ", \"client\": \"" << a.client
      << "\", \"cq_threads\": " << (a.client == "cq" ? a.cq_threads : 0)
      << ", \"udp_threads\": " << (a.client == "udp" ? a.udp_threads : 0) << ", \"udp_wait\": \""
      << (a.client == "udp" ? a.udp_wait : std::string()) << "\""
      << ", \"udp_packets\": " << udp_packets << ", \"udp_gaps\": " << udp_gaps
      << ", \"ws_threads\": " << (a.client == "ws" ? a.ws_threads : 0)
      << ", \"ws_frames\": " << ws_frames << ", \"ws_closed\": " << ws_closed
      << ", \"offered_rate\": " << a.rate << ", \"orders\": " << n << ", \"drive_s\": " << drive_s
      << ", \"drive_t0_mono_s\": " << std::fixed << std::setprecision(6) << drive_t0
      << ", \"drive_t1_mono_s\": " << drive_t1 << std::defaultfloat << std::setprecision(6)
      << ", \"subscribe_s\": " << subscribe_s << ", \"errors\": " << errors
      << ", \"deliveries\": " << lat.count()
      << ", \"latency_us\": {\"p50\": " << us(lat.percentile(50))
      << ", \"p99\": " << us(lat.percentile(99)) << ", \"p999\": " << us(lat.percentile(99.9))
      << ", \"max\": " << us(lat.max()) << "}, \"skew_us\": {\"p50\": " << us(skew.percentile(50))
      << ", \"p99\": " << us(skew.percentile(99)) << ", \"max\": " << us(skew.max())
      << "}, \"order_rtt_us\": {\"p50\": " << us(rtt.percentile(50))
      << ", \"p99\": " << us(rtt.percentile(99))
      << "}, \"min_updates_per_subscriber\": " << min_updates
      << ", \"max_updates_per_subscriber\": " << max_updates
      << ", \"expected_updates_per_subscriber\": " << expected
      << ", \"complete\": " << (complete ? "true" : "false")
      << ", \"client_cpu_s\": " << client_cpu_s << ", \"dropped_subscribers\": " << dropped
      << ", \"unmatched_updates\": " << unmatched << ", \"load_avg_1m_before\": " << load_before
      << ", \"load_avg_1m_after\": " << load_after << "}\n";
  }
  return (errors || !complete) ? 1 : 0;
}
