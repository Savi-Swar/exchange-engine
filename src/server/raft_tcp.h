// Raft messages between replicas over plain TCP (--raft-tcp, DESIGN.md 17.7).
//
// A frame is a 4-byte little-endian length and a serialized exchange.v1.RaftMessage,
// the message the gRPC path sends. Each replica listens on its own address; a peer's
// sender thread connects to it and writes frames, and one reader thread per
// accepted connection parses them and hands each message on (RaftHost::step, the
// same call the gRPC handler makes). Messages go one way on a connection: a
// replica's answers travel on its own connection to the peer.
//
// Loss is fine (Raft retries), so neither side retries a frame: a failed connect,
// send or read ends the connection and the next message opens a new one.
//
// Limits (DESIGN.md 17.7): a frame is at most kMaxFrame; every connection has TCP
// keepalive and a user timeout, so a peer that goes silent is dropped on both
// ends; a host name is looked up on a helper thread, waited for no longer than
// the connect's own bound.
#pragma once

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "exchange.pb.h"

namespace exchange::raft_tcp {

// The largest frame either end accepts: 1 MiB. State images do not come this way
// (they go by the unary Step call); the largest message that does is an
// AppendEntries of raft::kMaxMergedEntries (1,024) entries of one 48-byte order,
// about 75 KiB (raft_tcp_test pins it under kMaxFrame / 8). A reader allocates at
// most this much for one connection.
inline constexpr uint32_t kMaxFrame = 1u << 20;

// Per-connection TCP settings: how long sent data may go unacknowledged
// (TCP_USER_TIMEOUT on Linux, TCP_RXT_CONNDROPTIME in whole seconds on macOS), and
// keepalive probes on an idle connection (first after `keepalive_idle_s`, then
// every `keepalive_intvl_s`, dropped after `keepalive_cnt` unanswered). Defaults:
// a silent peer is dropped about 2 s after a send, or 4 s into an idle read.
struct Options {
  int user_timeout_ms = 2000;
  int keepalive_idle_s = 1;
  int keepalive_intvl_s = 1;
  int keepalive_cnt = 3;
  // Before a send on a connection already open, check that the peer has not closed
  // it (Sender::send). Off only in tests, to reach the resend on its own.
  bool check_before_send = true;
};

inline void keep_alive(int fd, const Options& o) {
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof one);
#ifdef TCP_KEEPIDLE
  setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &o.keepalive_idle_s, sizeof(int));
#elif defined(TCP_KEEPALIVE)
  setsockopt(fd, IPPROTO_TCP, TCP_KEEPALIVE, &o.keepalive_idle_s, sizeof(int));
#endif
#ifdef TCP_KEEPINTVL
  setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &o.keepalive_intvl_s, sizeof(int));
#endif
#ifdef TCP_KEEPCNT
  setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &o.keepalive_cnt, sizeof(int));
#endif
#ifdef TCP_USER_TIMEOUT
  const unsigned ut = static_cast<unsigned>(o.user_timeout_ms);
  setsockopt(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, &ut, sizeof ut);
#elif defined(TCP_RXT_CONNDROPTIME)
  const int secs = (o.user_timeout_ms + 999) / 1000;
  setsockopt(fd, IPPROTO_TCP, TCP_RXT_CONNDROPTIME, &secs, sizeof secs);
#endif
}

// Split "host:port"; false if there is no port.
inline bool split_addr(const std::string& a, std::string* host, std::string* port) {
  const size_t c = a.rfind(':');
  if (c == std::string::npos || c + 1 == a.size()) return false;
  *host = a.substr(0, c);
  *port = a.substr(c + 1);
  if (host->size() >= 2 && host->front() == '[' && host->back() == ']')
    *host = host->substr(1, host->size() - 2);
  return true;
}

// Test only (EXCHANGE_TEST_SMALL_WINDOWS=1): small socket buffers, so a stopped
// peer blocks its senders' writes after a few KiB instead of some megabytes.
inline void small_buffers(int fd) {
  const char* v = std::getenv("EXCHANGE_TEST_SMALL_WINDOWS");
  if (!(v && *v == '1')) return;
  int n = 4096;
  setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &n, sizeof n);
  setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &n, sizeof n);
}

inline void no_delay(int fd) {
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
}

#ifdef MSG_NOSIGNAL
inline constexpr int kSendFlags = MSG_NOSIGNAL;
#else
inline constexpr int kSendFlags = 0;
#endif

// Append one frame for `m` to `out`; false (and nothing appended) if `m` is over
// kMaxFrame, which no reader would take.
inline bool append_frame(const exchange::v1::RaftMessage& m, std::string* out) {
  const size_t n = m.ByteSizeLong();
  if (n > kMaxFrame) return false;
  const size_t at = out->size();
  out->resize(at + 4 + n);
  const auto len = static_cast<uint32_t>(n);
  auto* p = reinterpret_cast<unsigned char*>(out->data() + at);
  p[0] = static_cast<unsigned char>(len);
  p[1] = static_cast<unsigned char>(len >> 8);
  p[2] = static_cast<unsigned char>(len >> 16);
  p[3] = static_cast<unsigned char>(len >> 24);
  (void)m.SerializeWithCachedSizesToArray(p + 4);
  return true;
}

// host:port to a socket address. A numeric host is parsed here. A name is looked
// up (`lookup`, getaddrinfo by default) on a helper thread that is waited for at
// most `ms`: a lookup still running then is left to finish, and its answer is
// kept for the next call, which also falls back to the last answer that worked.
class Resolver {
 public:
  struct Addr {
    sockaddr_storage sa{};
    socklen_t len = 0;
  };
  using Lookup = std::function<bool(const std::string& host, const std::string& port, Addr*)>;

  static bool getaddrinfo_lookup(const std::string& host, const std::string& port, Addr* out) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (::getaddrinfo(host.c_str(), port.c_str(), &hints, &res) != 0 || !res) return false;
    std::memcpy(&out->sa, res->ai_addr, res->ai_addrlen);
    out->len = res->ai_addrlen;
    ::freeaddrinfo(res);
    return true;
  }

  Resolver(std::string addr, Lookup lookup)
      : addr_(std::move(addr)),
        lookup_(lookup ? std::move(lookup) : Lookup(getaddrinfo_lookup)),
        st_(std::make_shared<State>()) {}

  bool resolve(int ms, Addr* out) {
    std::string host, port;
    if (!split_addr(addr_, &host, &port)) return false;
    if (numeric(host, port, out)) return true;
    std::unique_lock<std::mutex> lk(st_->mu);
    if (!st_->running) {
      st_->running = true;
      const uint64_t gen = ++st_->started;
      std::thread([st = st_, lookup = lookup_, host, port, gen] {
        Addr a;
        const bool ok = lookup(host, port, &a);
        std::lock_guard<std::mutex> g(st->mu);
        st->running = false;
        st->finished = gen;
        if (ok) {
          st->last = a;
          st->have = true;
        }
        st->cv.notify_all();
      }).detach();
    }
    const uint64_t want = st_->started;
    st_->cv.wait_for(lk, std::chrono::milliseconds(ms), [&] { return st_->finished >= want; });
    if (!st_->have) return false;  // a failed or slow lookup: the last good answer
    *out = st_->last;
    return true;
  }

 private:
  struct State {
    std::mutex mu;
    std::condition_variable cv;
    bool running = false, have = false;
    uint64_t started = 0, finished = 0;
    Addr last;
  };

  static bool numeric(const std::string& host, const std::string& port, Addr* out) {
    char* end = nullptr;
    const unsigned long p = std::strtoul(port.c_str(), &end, 10);
    if (port.empty() || *end || p > 65535) return false;
    auto* v4 = reinterpret_cast<sockaddr_in*>(&out->sa);
    auto* v6 = reinterpret_cast<sockaddr_in6*>(&out->sa);
    if (::inet_pton(AF_INET, host.c_str(), &v4->sin_addr) == 1) {
      v4->sin_family = AF_INET;
      v4->sin_port = htons(static_cast<uint16_t>(p));
      out->len = sizeof(sockaddr_in);
      return true;
    }
    if (::inet_pton(AF_INET6, host.c_str(), &v6->sin6_addr) == 1) {
      v6->sin6_family = AF_INET6;
      v6->sin6_port = htons(static_cast<uint16_t>(p));
      out->len = sizeof(sockaddr_in6);
      return true;
    }
    return false;
  }

  std::string addr_;
  Lookup lookup_;
  std::shared_ptr<State> st_;
};

// Parse every whole frame at the front of buf[0, n), calling on(message) for each.
// Returns the bytes consumed, or -1 for a frame that is too long or does not parse.
inline long parse_frames(const char* buf, size_t n,
                         const std::function<void(const exchange::v1::RaftMessage&)>& on,
                         exchange::v1::RaftMessage* scratch) {
  size_t at = 0;
  while (n - at >= 4) {
    const auto* p = reinterpret_cast<const unsigned char*>(buf + at);
    const uint32_t len =
        uint32_t{p[0]} | uint32_t{p[1]} << 8 | uint32_t{p[2]} << 16 | uint32_t{p[3]} << 24;
    if (len > kMaxFrame) return -1;
    if (n - at - 4 < len) break;
    if (!scratch->ParseFromArray(buf + at + 4, static_cast<int>(len))) return -1;
    on(*scratch);
    at += 4 + len;
  }
  return static_cast<long>(at);
}

// One peer's outbound connection, owned by that peer's sender thread. Another
// thread may call abort() (the loop's watchdog, stop()) to end a connect or a
// send that does not return.
class Sender {
 public:
  explicit Sender(std::string addr, Options opts = {}, Resolver::Lookup lookup = nullptr)
      : opts_(opts), resolver_(std::move(addr), std::move(lookup)) {}
  ~Sender() { close(); }

  // Write all of `bytes`, connecting first if there is no connection.
  // `connect_ms` bounds the connect. False: the connection is gone (and with it
  // whatever part of `bytes` the peer did not get).
  bool send(const std::string& bytes, int connect_ms) {
    // A connection the peer closed (it restarted, or died) still takes a write:
    // the bytes go into our buffer and the peer's kernel answers with a reset, so
    // they are lost without an error, and so is the next send, which only then
    // fails. Followers write to each other only in an election, so their
    // connection is often older than the peer's last restart, and an election
    // lost its first pre-vote round that way (bench/predictions/2026-12-21-failover.md
    // outcome). Check first, connect again if it is closed. The check narrows the
    // window and does not close it: a peer that dies between the check and the
    // write still loses that batch, and the resend below saves the one after it.
    if (opts_.check_before_send && fd() >= 0 && peer_closed()) {
      close();
      ++stale_;
    }
    const bool reused = fd() >= 0;
    if (write_all(bytes, connect_ms)) return true;
    // A connection opened before this call that fails now most likely ended at the
    // peer since: send the batch once more on a new one. Not after abort() (the
    // loop's watchdog or stop() ended it on purpose), and not when the connection
    // was new, so a peer that is down costs one connect, not two. Frames the peer
    // took before the failure may arrive twice; Raft ignores a repeated message.
    if (!reused || aborted()) return false;
    ++resent_;
    return write_all(bytes, connect_ms);
  }

  // From any thread: make a blocked connect or send return (it then fails).
  void abort() {
    std::lock_guard<std::mutex> g(mu_);
    aborted_ = true;
    if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
  }

  // From any thread: abort(), and refuse every connect from now on (stopping).
  void stop() {
    std::lock_guard<std::mutex> g(mu_);
    stopped_ = aborted_ = true;
    if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
  }

  void close() {
    std::lock_guard<std::mutex> g(mu_);
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
  }

  uint64_t connects() const { return connects_; }
  // Connections found closed by the peer before a send, and replaced.
  uint64_t stale() const { return stale_; }
  // Batches sent a second time, on a new connection, after a reused one failed.
  uint64_t resent() const { return resent_; }

 private:
  // Write all of `bytes`, connecting first if there is no connection. False: the
  // connection is gone (closed here) with whatever part of `bytes` the peer missed.
  bool write_all(const std::string& bytes, int connect_ms) {
    if (fd() < 0 && !connect(connect_ms)) return false;
    const int f = fd();
    size_t at = 0;
    while (at < bytes.size()) {
      const ssize_t w = ::send(f, bytes.data() + at, bytes.size() - at, kSendFlags);
      if (w > 0) {
        at += static_cast<size_t>(w);
        continue;
      }
      if (w < 0 && errno == EINTR) continue;
      close();
      return false;
    }
    return true;
  }

  bool aborted() {
    std::lock_guard<std::mutex> g(mu_);
    return aborted_;
  }

  // The peer never writes on this connection (messages go one way), so anything
  // readable means it closed (EOF) or reset it. Data would be a peer we do not
  // understand: not a connection to keep either.
  bool peer_closed() {
    const int f = fd();
    if (f < 0) return false;
    char c;
    const ssize_t r = ::recv(f, &c, 1, MSG_PEEK | MSG_DONTWAIT);
    if (r < 0) return errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR;
    return true;
  }

  int fd() {
    std::lock_guard<std::mutex> g(mu_);
    return fd_;
  }

  bool connect(int connect_ms) {
    Resolver::Addr ra;
    if (!resolver_.resolve(connect_ms, &ra)) return false;
    const int s = ::socket(ra.sa.ss_family, SOCK_STREAM, 0);
    if (s < 0) return false;
    {
      std::lock_guard<std::mutex> g(mu_);
      if (stopped_) {
        ::close(s);
        return false;
      }
      fd_ = s;
      aborted_ = false;
    }
    small_buffers(s);
    const int fl = ::fcntl(s, F_GETFL, 0);
    ::fcntl(s, F_SETFL, fl | O_NONBLOCK);
    int rc = ::connect(s, reinterpret_cast<const sockaddr*>(&ra.sa), ra.len);
    if (rc != 0 && errno == EINPROGRESS) {
      pollfd p{s, POLLOUT, 0};
      rc = ::poll(&p, 1, connect_ms) == 1 ? 0 : -1;
      int err = 0;
      socklen_t len = sizeof err;
      if (rc == 0 && (::getsockopt(s, SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0)) rc = -1;
    }
    bool aborted;
    {
      std::lock_guard<std::mutex> g(mu_);
      aborted = aborted_;
    }
    if (rc != 0 || aborted) {
      close();
      return false;
    }
    ::fcntl(s, F_SETFL, fl & ~O_NONBLOCK);
    no_delay(s);
    keep_alive(s, opts_);
    ++connects_;
    return true;
  }

  Options opts_;
  Resolver resolver_;
  std::mutex mu_;
  int fd_ = -1;
  bool aborted_ = false;
  bool stopped_ = false;
  std::atomic<uint64_t> connects_{0};
  std::atomic<uint64_t> stale_{0};
  std::atomic<uint64_t> resent_{0};
};

// Accepts peers' connections on one address; one reader thread per connection.
class Listener {
 public:
  using OnMessage = std::function<void(const exchange::v1::RaftMessage&)>;

  // Binds and listens; false (with the reason on stderr) if it cannot.
  bool start(const std::string& addr, OnMessage on, Options opts = {}) {
    on_ = std::move(on);
    opts_ = opts;
    std::string host, port;
    if (!split_addr(addr, &host, &port)) return fail(addr, "no port");
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    addrinfo* res = nullptr;
    if (::getaddrinfo(host.empty() ? nullptr : host.c_str(), port.c_str(), &hints, &res) != 0 ||
        !res)
      return fail(addr, "cannot resolve");
    fd_ = ::socket(res->ai_family, SOCK_STREAM, 0);
    int one = 1;
    if (fd_ >= 0) setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    if (fd_ >= 0) small_buffers(fd_);  // accepted sockets inherit it (Linux)
    const bool ok =
        fd_ >= 0 && ::bind(fd_, res->ai_addr, res->ai_addrlen) == 0 && ::listen(fd_, 16) == 0;
    ::freeaddrinfo(res);
    if (!ok) return fail(addr, std::strerror(errno));
    // Non-blocking: a connection reset between poll() and accept() makes accept()
    // return EAGAIN instead of waiting for the next connection (and stop()).
    ::fcntl(fd_, F_SETFL, ::fcntl(fd_, F_GETFL) | O_NONBLOCK);
    acceptor_ = std::thread([this] { accept_loop(); });
    return true;
  }

  // Close the listener and every connection, and wait for the threads.
  void stop() {
    {
      std::lock_guard<std::mutex> g(mu_);
      if (stopping_) return;
      stopping_ = true;
      if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
      for (auto& c : conns_) ::shutdown(c->fd, SHUT_RDWR);
    }
    if (acceptor_.joinable()) acceptor_.join();
    std::vector<std::unique_ptr<Conn>> conns;
    {
      std::lock_guard<std::mutex> g(mu_);
      conns.swap(conns_);
    }
    for (auto& c : conns) {
      if (c->t.joinable()) c->t.join();
      ::close(c->fd);
    }
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
  }

  ~Listener() { stop(); }

  uint64_t accepted() const { return accepted_; }
  // Connections held, ended ones not yet reaped included (tests: reaping).
  size_t held() {
    std::lock_guard<std::mutex> g(mu_);
    return conns_.size();
  }
  // Connections whose reader is still running (tests: a dropped peer).
  size_t live() {
    std::lock_guard<std::mutex> g(mu_);
    size_t n = 0;
    for (const auto& c : conns_) n += !c->done;
    return n;
  }

 private:
  struct Conn {
    int fd;
    std::atomic<bool> done{false};
    std::thread t;
  };

  static void name_thread(const char* name) {
#ifdef __APPLE__
    pthread_setname_np(name);
#else
    pthread_setname_np(pthread_self(), name);
#endif
  }

  bool fail(const std::string& addr, const char* why) {
    std::fprintf(stderr, "exchange_server: --raft-tcp %s: %s\n", addr.c_str(), why);
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
    return false;
  }

  void accept_loop() {
    name_thread("raft-tcp-acc");
    for (;;) {
      // Polled with a timeout: a shutdown of the listening socket does not wake a
      // blocked accept on every platform (macOS).
      pollfd pf{fd_, POLLIN, 0};
      const int ready = ::poll(&pf, 1, 100);
      {
        std::lock_guard<std::mutex> g(mu_);
        if (stopping_) return;
      }
      if (ready <= 0) continue;
      const int c = ::accept(fd_, nullptr, nullptr);
      std::lock_guard<std::mutex> g(mu_);
      if (stopping_) {
        if (c >= 0) ::close(c);
        return;
      }
      if (c < 0) {  // EAGAIN, EINTR, ECONNABORTED, EMFILE...: the next poll, a little later
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      // A blocking read: macOS hands on the listener's O_NONBLOCK, Linux does not.
      ::fcntl(c, F_SETFL, ::fcntl(c, F_GETFL) & ~O_NONBLOCK);
      no_delay(c);
      small_buffers(c);
      keep_alive(c, opts_);
      ++accepted_;
      reap_locked();
      auto conn = std::make_unique<Conn>();
      conn->fd = c;
      Conn* p = conn.get();
      conn->t = std::thread([this, p] { read_loop(p); });
      conns_.push_back(std::move(conn));
    }
  }

  // Under mu_: join and drop connections whose reader has ended.
  void reap_locked() {
    for (size_t i = 0; i < conns_.size();) {
      if (!conns_[i]->done) {
        ++i;
        continue;
      }
      conns_[i]->t.join();
      ::close(conns_[i]->fd);
      conns_[i] = std::move(conns_.back());
      conns_.pop_back();
    }
  }

  void read_loop(Conn* c) {
    name_thread("raft-tcp-read");
    std::vector<char> buf(256 << 10);
    size_t have = 0;
    exchange::v1::RaftMessage m;
    for (;;) {
      if (have == buf.size()) buf.resize(buf.size() * 2);
      const ssize_t r = ::recv(c->fd, buf.data() + have, buf.size() - have, 0);
      if (r < 0 && errno == EINTR) continue;
      if (r <= 0) break;
      have += static_cast<size_t>(r);
      const long used = parse_frames(buf.data(), have, on_, &m);
      if (used < 0) break;
      std::memmove(buf.data(), buf.data() + used, have - static_cast<size_t>(used));
      have -= static_cast<size_t>(used);
      // A frame longer than the buffer: grow to hold it (kMaxFrame bounds it).
      if (have >= 4) {
        const auto* p = reinterpret_cast<const unsigned char*>(buf.data());
        const size_t need = 4 + (uint32_t{p[0]} | uint32_t{p[1]} << 8 | uint32_t{p[2]} << 16 |
                                 uint32_t{p[3]} << 24);
        if (need > buf.size()) buf.resize(need);
      }
    }
    ::shutdown(c->fd, SHUT_RDWR);
    c->done = true;
  }

  OnMessage on_;
  Options opts_;
  int fd_ = -1;
  std::mutex mu_;
  bool stopping_ = false;
  std::vector<std::unique_ptr<Conn>> conns_;
  std::thread acceptor_;
  std::atomic<uint64_t> accepted_{0};
};

}  // namespace exchange::raft_tcp
