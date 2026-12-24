// The TCP side of binary order entry (binary_entry.h, DESIGN.md section 17).
//
// One acceptor thread and K worker threads (`--binary-threads`). The acceptor
// hands connection i to worker i mod K; each worker runs a poll() loop over its
// own connections. Per readable connection and pass it makes one recv of at most
// 64 KiB, parses every complete request in it, and calls the handler once with
// the whole batch; the handler appends one response per request. The worker then
// sends what it can and keeps the rest for POLLOUT. A connection with more than
// kMaxOut bytes unsent is not read until it drains, so a client that pipelines
// without reading cannot grow the server's memory or starve the others. A
// malformed frame (binentry::Parse::Bad) closes the connection after the requests
// before it in the same read are answered.
//
// Replicated shards construct it with an AsyncHandler instead: the handler starts
// each request (a Raft proposal) and returns, and each request is finished later,
// exactly once, by `finish` from any thread (the Raft loop). A connection's
// responses are released in request order whatever order they finish in: one that
// finishes early waits in `Ordered::early`. Released frames reach the worker
// through its wake pipe. A connection with kMaxInFlight requests started and not
// yet released is not read until some are. When a connection closes, requests
// still in flight run to their end with no one to answer (a Raft entry may still
// commit), which is what a client sees as a dropped connection: outcome unknown.
#pragma once

#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "server/binary_entry.h"
#include "server/order_trace.h"

namespace exchange::net {

// The wire a BasicBinaryServer speaks: its request type, a parser for one frame
// from the front of a buffer (binentry::Parse), and the symbol the order trace
// records for a connection. binentry::Codec is order entry (EBO1);
// auction/auction_entry.h has the auction one (EBA1).
template <class Codec>
class BasicBinaryServer {
 public:
  using Request = typename Codec::Request;
  // Called on a worker thread with one connection's batch, in arrival order.
  // Must append exactly one response frame per request to `out`.
  using Handler = std::function<void(const Request* reqs, size_t n, std::string& out)>;
  static constexpr size_t kReadChunk = 64 * 1024;
  static constexpr size_t kMaxOut = 1 << 20;
  static constexpr uint64_t kMaxInFlight = 4096;  // async: started, not yet released

  // One connection's responses in an async server.
  struct Ordered {
    std::mutex mu;
    uint64_t issued = 0;                    // requests started (worker thread only)
    std::atomic<uint64_t> released{0};      // requests whose response is in `ready` or sent
    std::map<uint64_t, std::string> early;  // finished before an earlier request
    std::string ready;                      // released frames the worker has not taken
    std::atomic<bool> has_ready{false};
    bool closed = false;
    int wake_w = -1;  // the owning worker's wake pipe
  };
  // Starts requests first .. first + n - 1 of connection `to`; each must later be
  // passed to finish() exactly once (possibly before this returns).
  using AsyncHandler = std::function<void(const Request* reqs, size_t n,
                                          const std::shared_ptr<Ordered>& to, uint64_t first)>;

  BasicBinaryServer(Handler h, unsigned threads)
      : handler_(std::move(h)), workers_(threads ? threads : 1) {}
  BasicBinaryServer(AsyncHandler h, unsigned threads)
      : async_(std::move(h)), workers_(threads ? threads : 1) {}

  // Any thread: request `seq` of `to` is answered with `frame` (one response or
  // status frame). Released at once if every earlier request already was.
  static void finish(const std::shared_ptr<Ordered>& to, uint64_t seq, std::string_view frame) {
    std::lock_guard<std::mutex> g(to->mu);
    if (to->closed) return;
    uint64_t next = to->released.load(std::memory_order_relaxed);
    if (seq != next) {
      to->early.emplace(seq, std::string(frame));
      return;
    }
    to->ready.append(frame);
    ++next;
    for (auto it = to->early.begin(); it != to->early.end() && it->first == next;
         it = to->early.erase(it), ++next)
      to->ready += it->second;
    to->released.store(next, std::memory_order_relaxed);
    // Under the lock: the worker marks `closed` before its pipe can go away.
    if (!to->has_ready.exchange(true)) {
      const char c = 0;
      (void)!::write(to->wake_w, &c, 1);
    }
  }
  ~BasicBinaryServer() { stop(); }
  BasicBinaryServer(const BasicBinaryServer&) = delete;
  BasicBinaryServer& operator=(const BasicBinaryServer&) = delete;

  bool bind(int port, std::string* err) {
    lfd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (lfd_ < 0) return fail(err, "socket");
    int one = 1;
    ::setsockopt(lfd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = htons(static_cast<uint16_t>(port));
    sa.sin_addr.s_addr = htonl(INADDR_ANY);
    if (::bind(lfd_, reinterpret_cast<sockaddr*>(&sa), sizeof sa) != 0) return fail(err, "bind");
    if (::listen(lfd_, 1024) != 0) return fail(err, "listen");
    set_nonblock(lfd_);
    return true;
  }

  void start() {
    for (auto& w : workers_) {
      w = std::make_unique<Worker>();
      int p[2];
      if (::pipe(p) != 0) std::abort();
      w->wake_r = p[0];
      w->wake_w = p[1];
      set_nonblock(p[0]);
      set_nonblock(p[1]);
    }
    int p[2];
    if (::pipe(p) != 0) std::abort();
    stop_r_ = p[0];
    stop_w_ = p[1];
    for (size_t i = 0; i < workers_.size(); ++i)
      workers_[i]->th = std::thread([this, i] { work(i); });
    acceptor_ = std::thread([this] { accept_loop(); });
  }

  void stop() {
    if (!acceptor_.joinable()) return;
    stopping_ = true;
    const char c = 0;
    (void)!::write(stop_w_, &c, 1);
    acceptor_.join();
    for (auto& w : workers_) {
      w->wake();
      w->th.join();
      ::close(w->wake_r);
      ::close(w->wake_w);
    }
    ::close(stop_r_);
    ::close(stop_w_);
    if (lfd_ >= 0) ::close(lfd_);
    lfd_ = -1;
  }

  uint64_t connections() const { return connections_.load(); }
  uint64_t requests() const { return requests_.load(); }
  uint64_t malformed() const { return malformed_.load(); }
  uint64_t paused() const { return paused_.load(); }  // passes a connection was not read: kMaxOut
  // Batches the worker took trace times for (diagnostics: 0 unless an order trace was
  // installed when the pass began; the test of the off path reads it)
  uint64_t stamped_batches() const { return stamped_.load(); }

 private:
  struct Conn {
    int fd;
    std::string in, out;
    size_t out_off = 0;
    bool dead = false;
    bool eof = false;                // the client shut down its sending side; answers still go out
    std::shared_ptr<Ordered> ord{};  // async servers only
    uint32_t trace_sym = UINT32_MAX;  // order trace: the symbol of its first request
    size_t pending() const { return out.size() - out_off; }
    // Every request answered and every answer sent.
    bool idle() const {
      return pending() == 0 &&
             (!ord || (ord->issued == ord->released.load(std::memory_order_relaxed) &&
                       !ord->has_ready.load()));
    }
    bool readable() const {
      return !eof && pending() < kMaxOut &&
             (!ord || ord->issued - ord->released.load(std::memory_order_relaxed) < kMaxInFlight);
    }
  };
  // Marks a connection's responses closed: finish() drops them from now on.
  static void close_ordered(Conn& c) {
    if (!c.ord) return;
    std::lock_guard<std::mutex> g(c.ord->mu);
    c.ord->closed = true;
  }
  // Moves released frames into the connection's send buffer. Returns how many
  // requests are released so far if it moved any, else 0 (the order trace).
  static uint64_t take_ready(Conn& c) {
    if (!c.ord || !c.ord->has_ready.load()) return 0;
    std::lock_guard<std::mutex> g(c.ord->mu);
    c.out += c.ord->ready;
    c.ord->ready.clear();
    c.ord->has_ready.store(false);
    return c.ord->released.load(std::memory_order_relaxed);
  }
  struct Worker {
    std::thread th;
    int wake_r = -1, wake_w = -1;
    std::mutex mu;
    std::vector<int> fresh;
    void wake() {
      const char c = 0;
      (void)!::write(wake_w, &c, 1);
    }
  };

  static bool fail(std::string* err, const char* what) {
    if (err) *err = std::string(what) + ": " + std::strerror(errno);
    return false;
  }
  static void set_nonblock(int fd) { ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL) | O_NONBLOCK); }

  void accept_loop() {
    pthread_setname_np(
#ifdef __APPLE__
        "bin-accept"
#else
        pthread_self(), "bin-accept"
#endif
    );
    size_t next = 0;
    pollfd p[2] = {{lfd_, POLLIN, 0}, {stop_r_, POLLIN, 0}};
    while (!stopping_) {
      if (::poll(p, 2, -1) < 0 && errno != EINTR) break;
      if (p[1].revents) break;
      for (;;) {
        const int fd = ::accept(lfd_, nullptr, nullptr);
        if (fd < 0) break;
        int one = 1;
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
        ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
        set_nonblock(fd);
        ++connections_;
        Worker& w = *workers_[next++ % workers_.size()];
        {
          std::lock_guard<std::mutex> g(w.mu);
          w.fresh.push_back(fd);
        }
        w.wake();
      }
    }
  }

  static void flush(Conn& c) {
    while (c.pending() > 0) {
#ifdef MSG_NOSIGNAL
      const ssize_t n = ::send(c.fd, c.out.data() + c.out_off, c.pending(), MSG_NOSIGNAL);
#else
      const ssize_t n = ::send(c.fd, c.out.data() + c.out_off, c.pending(), 0);
#endif
      if (n > 0) {
        c.out_off += static_cast<size_t>(n);
        continue;
      }
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
      if (n < 0 && errno == EINTR) continue;
      c.dead = true;
      return;
    }
    if (c.pending() == 0) {
      c.out.clear();
      c.out_off = 0;
      if (c.eof && c.idle()) c.dead = true;  // half-closed and nothing left to answer
    } else if (c.out_off > kMaxOut) {
      c.out.erase(0, c.out_off);
      c.out_off = 0;
    }
  }

  // One recv, every complete request in it, one handler call, then a send.
  // t_pass: when this pass's poll returned, nonzero only while an order trace is on.
  void on_readable(Conn& c, std::vector<Request>& reqs, std::vector<char>& buf, int64_t t_pass) {
    const ssize_t n = ::recv(c.fd, buf.data(), buf.size(), 0);
    // The order trace's Batch record (unreplicated servers): one test per batch, outside
    // the per-request loops, and false for good when no trace was set at start-up.
    const int64_t t_recv = t_pass != 0 ? OrderTrace::now_ns() : 0;
    if (n == 0) {
      // No more requests. A replicated shard may still owe answers (a client that
      // half-closes after its last send reads them): close once they are sent.
      c.eof = true;
      if (c.idle()) c.dead = true;
      return;
    }
    if (n < 0) {
      if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) c.dead = true;
      return;
    }
    c.in.append(buf.data(), static_cast<size_t>(n));
    reqs.clear();
    size_t off = 0;
    bool bad = false;
    for (;;) {
      Request r;
      size_t used = 0;
      const auto st = Codec::parse(reinterpret_cast<const unsigned char*>(c.in.data()) + off,
                                   c.in.size() - off, r, used);
      if (st == binentry::Parse::NeedMore) break;
      if (st == binentry::Parse::Bad) {
        bad = true;
        break;
      }
      reqs.push_back(r);
      off += used;
    }
    c.in.erase(0, off);
    int64_t t_applied = 0;  // set only for a traced synchronous batch
    if (!reqs.empty()) {
      requests_ += reqs.size();
      if (c.trace_sym == UINT32_MAX) c.trace_sym = Codec::trace_symbol(reqs[0]);
      if (async_) {
        const uint64_t first = c.ord->issued;
        c.ord->issued += reqs.size();
        async_(reqs.data(), reqs.size(), c.ord, first);
        take_ready(c);  // what finished inline (a follower's NotLeader)
      } else {
        handler_(reqs.data(), reqs.size(), c.out);
        if (t_pass != 0) t_applied = OrderTrace::now_ns();
      }
    }
    flush(c);
    if (t_applied != 0) {  // stamped: the pass saw a trace installed (never on the off path)
      if (auto* tr = order_trace())
        tr->add(
            {TraceKind::Batch,
             0,
             0,
             Codec::trace_symbol(reqs[0]),
             reqs.size(),
             reqs[0].client_tag,
             {t_pass, t_recv, t_applied, OrderTrace::now_ns(), static_cast<int64_t>(c.pending())}});
      stamped_.fetch_add(1, std::memory_order_relaxed);  // after the record
    }
    if (bad) {
      ++malformed_;
      c.dead = true;
    }
  }

  void work(size_t idx) {
    const std::string name = "bin-work-" + std::to_string(idx);
#ifdef __APPLE__
    pthread_setname_np(name.c_str());
#else
    pthread_setname_np(pthread_self(), name.c_str());
#endif
    Worker& w = *workers_[idx];
    std::vector<std::unique_ptr<Conn>> conns;
    std::vector<pollfd> pfds;
    std::vector<Request> reqs;
    std::vector<char> buf(kReadChunk);
    std::vector<int> fresh;
    for (;;) {
      pfds.clear();
      pfds.push_back({w.wake_r, POLLIN, 0});
      for (auto& c : conns) {
        short ev = 0;
        if (c->readable())
          ev |= POLLIN;
        else
          ++paused_;
        if (c->pending() > 0) ev |= POLLOUT;
        pfds.push_back({c->fd, ev, 0});
      }
      if (::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), -1) < 0 && errno != EINTR) break;
      // Batch records are for the unreplicated (synchronous) path; one test per pass.
      const int64_t t_pass = !async_ && order_trace() ? OrderTrace::now_ns() : 0;
      if (pfds[0].revents) {
        char drain[64];
        while (::read(w.wake_r, drain, sizeof drain) > 0) {
        }
        if (stopping_) break;
        {
          std::lock_guard<std::mutex> g(w.mu);
          fresh.swap(w.fresh);
        }
        // Appended after the polled ones: pfds[i + 1] still matches conns[i].
        const size_t polled = conns.size();
        for (int fd : fresh) {
          conns.push_back(std::make_unique<Conn>(Conn{fd, {}, {}}));
          if (async_) {
            conns.back()->ord = std::make_shared<Ordered>();
            conns.back()->ord->wake_w = w.wake_w;
          }
        }
        fresh.clear();
        // Responses released since the last pass (the wake may have been for them).
        auto* tr = order_trace();
        for (size_t i = 0; i < polled; ++i) {
          const int64_t t_take = tr ? OrderTrace::now_ns() : 0;
          const uint64_t released = take_ready(*conns[i]);
          if (conns[i]->pending() > 0 && !conns[i]->dead) flush(*conns[i]);
          // The send's end: all of it unless the socket was full (then the rest
          // goes out on a later POLLOUT, later than this record says).
          if (tr && released)
            tr->add({TraceKind::Flush,
                     0,
                     0,
                     conns[i]->trace_sym,
                     0,
                     released,
                     {t_take, OrderTrace::now_ns(), 0, 0, 0}});
        }
        serve(conns, pfds, polled, reqs, buf, t_pass);
      } else {
        serve(conns, pfds, conns.size(), reqs, buf, t_pass);
      }
      std::erase_if(conns, [](const std::unique_ptr<Conn>& c) {
        if (c->dead) {
          close_ordered(*c);
          ::close(c->fd);
        }
        return c->dead;
      });
    }
    for (auto& c : conns) {
      close_ordered(*c);
      ::close(c->fd);
    }
    std::lock_guard<std::mutex> g(w.mu);
    for (int fd : w.fresh) ::close(fd);
  }

  void serve(std::vector<std::unique_ptr<Conn>>& conns, const std::vector<pollfd>& pfds,
             size_t polled, std::vector<Request>& reqs, std::vector<char>& buf, int64_t t_pass) {
    for (size_t i = 0; i < polled; ++i) {
      Conn& c = *conns[i];
      const short re = pfds[i + 1].revents;
      if (!re) continue;
      if (re & POLLOUT) flush(c);
      if (c.dead) continue;
      if (pfds[i + 1].events & POLLIN) {
        if (re & (POLLIN | POLLHUP | POLLERR)) on_readable(c, reqs, buf, t_pass);
      } else if (re & (POLLHUP | POLLERR)) {
        c.dead = true;
      }
    }
  }

  Handler handler_;
  AsyncHandler async_;
  std::vector<std::unique_ptr<Worker>> workers_;
  std::thread acceptor_;
  int lfd_ = -1, stop_r_ = -1, stop_w_ = -1;
  std::atomic<bool> stopping_{false};
  std::atomic<uint64_t> connections_{0}, requests_{0}, malformed_{0}, paused_{0}, stamped_{0};
};

using BinaryServer = BasicBinaryServer<binentry::Codec>;

}  // namespace exchange::net
