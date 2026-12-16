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

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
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

// The largest frame a reader accepts. State images do not come this way (they go
// by the unary Step call); an AppendEntries carries at most the pipeline window.
inline constexpr uint32_t kMaxFrame = 64u << 20;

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

// Append one frame for `m` to `out`.
inline void append_frame(const exchange::v1::RaftMessage& m, std::string* out) {
  const size_t n = m.ByteSizeLong();
  const size_t at = out->size();
  out->resize(at + 4 + n);
  const auto len = static_cast<uint32_t>(n);
  auto* p = reinterpret_cast<unsigned char*>(out->data() + at);
  p[0] = static_cast<unsigned char>(len);
  p[1] = static_cast<unsigned char>(len >> 8);
  p[2] = static_cast<unsigned char>(len >> 16);
  p[3] = static_cast<unsigned char>(len >> 24);
  (void)m.SerializeWithCachedSizesToArray(p + 4);
}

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
  explicit Sender(std::string addr) : addr_(std::move(addr)) {}
  ~Sender() { close(); }

  // Write all of `bytes`, connecting first if there is no connection.
  // `connect_ms` bounds the connect. False: the connection is gone (and with it
  // whatever part of `bytes` the peer did not get).
  bool send(const std::string& bytes, int connect_ms) {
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

 private:
  int fd() {
    std::lock_guard<std::mutex> g(mu_);
    return fd_;
  }

  bool connect(int connect_ms) {
    std::string host, port;
    if (!split_addr(addr_, &host, &port)) return false;
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (::getaddrinfo(host.c_str(), port.c_str(), &hints, &res) != 0 || !res) return false;
    const int s = ::socket(res->ai_family, SOCK_STREAM, 0);
    if (s < 0) {
      ::freeaddrinfo(res);
      return false;
    }
    {
      std::lock_guard<std::mutex> g(mu_);
      if (stopped_) {
        ::close(s);
        ::freeaddrinfo(res);
        return false;
      }
      fd_ = s;
      aborted_ = false;
    }
    small_buffers(s);
    const int fl = ::fcntl(s, F_GETFL, 0);
    ::fcntl(s, F_SETFL, fl | O_NONBLOCK);
    int rc = ::connect(s, res->ai_addr, res->ai_addrlen);
    ::freeaddrinfo(res);
    if (rc != 0 && errno == EINPROGRESS) {
      // In slices, checking aborted_: a shutdown does not wake a connecting
      // socket's poll on macOS, so abort() and stop() are seen here instead.
      const auto end = std::chrono::steady_clock::now() + std::chrono::milliseconds(connect_ms);
      rc = -1;
      for (;;) {
        {
          std::lock_guard<std::mutex> g(mu_);
          if (aborted_) break;
        }
        const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
                              end - std::chrono::steady_clock::now())
                              .count();
        if (left <= 0) break;
        pollfd p{s, POLLOUT, 0};
        const int n = ::poll(&p, 1, static_cast<int>(std::min<long long>(left, 10)));
        if (n == 1) {
          rc = 0;
          break;
        }
        if (n < 0 && errno != EINTR) break;
      }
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
    ++connects_;
    return true;
  }

  std::string addr_;
  std::mutex mu_;
  int fd_ = -1;
  bool aborted_ = false;
  bool stopped_ = false;
  std::atomic<uint64_t> connects_{0};
};

// Accepts peers' connections on one address; one reader thread per connection.
class Listener {
 public:
  using OnMessage = std::function<void(const exchange::v1::RaftMessage&)>;

  // Binds and listens; false (with the reason on stderr) if it cannot.
  bool start(const std::string& addr, OnMessage on) {
    on_ = std::move(on);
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
      if (c < 0) {  // EINTR, ECONNABORTED, EMFILE...: the next poll, a little later
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      no_delay(c);
      small_buffers(c);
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
  int fd_ = -1;
  std::mutex mu_;
  bool stopping_ = false;
  std::vector<std::unique_ptr<Conn>> conns_;
  std::thread acceptor_;
  std::atomic<uint64_t> accepted_{0};
};

}  // namespace exchange::raft_tcp
