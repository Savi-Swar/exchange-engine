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
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "server/binary_entry.h"

namespace exchange::net {

class BinaryServer {
 public:
  // Called on a worker thread with one connection's batch, in arrival order.
  // Must append exactly one response frame per request to `out`.
  using Handler = std::function<void(const binentry::Request* reqs, size_t n, std::string& out)>;
  static constexpr size_t kReadChunk = 64 * 1024;
  static constexpr size_t kMaxOut = 1 << 20;

  BinaryServer(Handler h, unsigned threads)
      : handler_(std::move(h)), workers_(threads ? threads : 1) {}
  ~BinaryServer() { stop(); }
  BinaryServer(const BinaryServer&) = delete;
  BinaryServer& operator=(const BinaryServer&) = delete;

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

 private:
  struct Conn {
    int fd;
    std::string in, out;
    size_t out_off = 0;
    bool dead = false;
    size_t pending() const { return out.size() - out_off; }
  };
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
    } else if (c.out_off > kMaxOut) {
      c.out.erase(0, c.out_off);
      c.out_off = 0;
    }
  }

  // One recv, every complete request in it, one handler call, then a send.
  void on_readable(Conn& c, std::vector<binentry::Request>& reqs, std::vector<char>& buf) {
    const ssize_t n = ::recv(c.fd, buf.data(), buf.size(), 0);
    if (n == 0) {
      c.dead = true;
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
      binentry::Request r;
      size_t used = 0;
      const auto st = binentry::parse_request(
          reinterpret_cast<const unsigned char*>(c.in.data()) + off, c.in.size() - off, r, used);
      if (st == binentry::Parse::NeedMore) break;
      if (st == binentry::Parse::Bad) {
        bad = true;
        break;
      }
      reqs.push_back(r);
      off += used;
    }
    c.in.erase(0, off);
    if (!reqs.empty()) {
      requests_ += reqs.size();
      handler_(reqs.data(), reqs.size(), c.out);
    }
    flush(c);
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
    std::vector<binentry::Request> reqs;
    std::vector<char> buf(kReadChunk);
    std::vector<int> fresh;
    for (;;) {
      pfds.clear();
      pfds.push_back({w.wake_r, POLLIN, 0});
      for (auto& c : conns) {
        short ev = 0;
        if (c->pending() < kMaxOut)
          ev |= POLLIN;
        else
          ++paused_;
        if (c->pending() > 0) ev |= POLLOUT;
        pfds.push_back({c->fd, ev, 0});
      }
      if (::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), -1) < 0 && errno != EINTR) break;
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
        for (int fd : fresh) conns.push_back(std::make_unique<Conn>(Conn{fd, {}, {}}));
        fresh.clear();
        serve(conns, pfds, polled, reqs, buf);
      } else {
        serve(conns, pfds, conns.size(), reqs, buf);
      }
      std::erase_if(conns, [](const std::unique_ptr<Conn>& c) {
        if (c->dead) ::close(c->fd);
        return c->dead;
      });
    }
    for (auto& c : conns) ::close(c->fd);
    std::lock_guard<std::mutex> g(w.mu);
    for (int fd : w.fresh) ::close(fd);
  }

  void serve(std::vector<std::unique_ptr<Conn>>& conns, const std::vector<pollfd>& pfds,
             size_t polled, std::vector<binentry::Request>& reqs, std::vector<char>& buf) {
    for (size_t i = 0; i < polled; ++i) {
      Conn& c = *conns[i];
      const short re = pfds[i + 1].revents;
      if (!re) continue;
      if (re & POLLOUT) flush(c);
      if (c.dead) continue;
      if (pfds[i + 1].events & POLLIN) {
        if (re & (POLLIN | POLLHUP | POLLERR)) on_readable(c, reqs, buf);
      } else if (re & (POLLHUP | POLLERR)) {
        c.dead = true;
      }
    }
  }

  Handler handler_;
  std::vector<std::unique_ptr<Worker>> workers_;
  std::thread acceptor_;
  int lfd_ = -1, stop_r_ = -1, stop_w_ = -1;
  std::atomic<bool> stopping_{false};
  std::atomic<uint64_t> connections_{0}, requests_{0}, malformed_{0}, paused_{0};
};

}  // namespace exchange::net
