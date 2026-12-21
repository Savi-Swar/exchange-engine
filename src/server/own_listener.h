// OwnListener: the server's own accept() loop in front of a gRPC server.
//
// gRPC's EventEngine listener (posix_engine_listener.cc, gRPC 1.85.4 and master
// on 2026-12-10) shuts its acceptor down for good when accept() returns a
// connection whose peer address it cannot turn into a URI. On macOS a
// connection the client reset while it waited in the accept queue comes back
// with an empty address, so one such client left the server accepting nothing
// again (tools/tests/test_listener.py; found as a Raft follower that never
// rejoined after a 120 s SIGSTOP).
//
// Here we run the accept() loop ourselves and hand each socket to gRPC through
// ServerBuilder::experimental().AddExternalConnectionAcceptor. What keeps the
// server accepting is that gRPC's external-connection path fails one connection
// at a time: when it cannot read a socket's peer address it closes that socket
// and returns an error, and the listener (ours) goes on (1.85.4
// PosixEngineListenerImpl::HandleExternalConnection, 1.51.1
// ExternalConnectionHandler::Handle; stderr shows "HandleExternalConnection:
// peer not connected"). Before the hand-over we also drop sockets accept() or
// getpeername() returns without a usable TCP address (counted in dropped()), but
// that is only a pre-check: a socket can be reset between it and gRPC's own
// getpeername (in the verifier's run on macOS all 5 resets passed it and were
// closed by gRPC). A failed accept() is counted, logged (the first and
// every 1000th) and retried after 10 ms; the loop never stops listening.
//
// Sockets are prepared as gRPC's own accept path prepares them: non-blocking and
// close-on-exec (accept4 on Linux), TCP_NODELAY, no SIGPIPE. Not applied: a
// GRPC_ARG_SOCKET_MUTATOR (none is configured here) and 1.51's drop of new
// connections under memory pressure.
//
// Use, in this order (gRPC's ExternalConnectionAcceptorImpl::HandleNewConnection
// neither takes nor closes a socket handed to it before the server starts or
// after it shuts down; the socket leaks and its client hangs):
//   bind() before building, attach() to the builder, start() after BuildAndStart()
//   succeeded, stop() before Server::Shutdown(). The destructor calls stop().
// No SO_REUSEPORT: a second server on a taken port fails to bind (as with
// GRPC_ARG_ALLOW_REUSEPORT 0).
#pragma once

#include <arpa/inet.h>
#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/server_builder.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <thread>

namespace exchange::net {

class OwnListener {
 public:
  OwnListener() = default;
  OwnListener(const OwnListener&) = delete;
  OwnListener& operator=(const OwnListener&) = delete;
  ~OwnListener() {
    stop();
    if (fd_ >= 0) ::close(fd_);
  }

  // Binds 0.0.0.0:port and listens. False, with the reason in *err, on failure.
  bool bind(int port, std::string* err) {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ < 0) return fail("socket", err);
    const int one = 1;
    ::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    ::fcntl(fd_, F_SETFD, FD_CLOEXEC);
    ::fcntl(fd_, F_SETFL, ::fcntl(fd_, F_GETFL) | O_NONBLOCK);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons(static_cast<uint16_t>(port));
    if (::bind(fd_, reinterpret_cast<sockaddr*>(&a), sizeof a) != 0) return fail("bind", err);
    if (::listen(fd_, SOMAXCONN) != 0) return fail("listen", err);
    return true;
  }

  // Registers the external acceptor; call before BuildAndStart().
  void attach(grpc::ServerBuilder& b) {
    acceptor_ = b.experimental().AddExternalConnectionAcceptor(
        grpc::ServerBuilder::experimental_type::ExternalConnectionType::FROM_FD,
        grpc::InsecureServerCredentials());
  }

  // Starts the accept thread. Must come after BuildAndStart() succeeded: gRPC
  // leaks a socket handed to it before the server started.
  void start() {
    stop_.store(false);
    if (wake_[0] < 0 && ::pipe(wake_) != 0) wake_[0] = wake_[1] = -1;  // then: 200 ms polls
    thread_ = std::thread([this] { run(); });
  }

  // Stops accepting. Must come before Server::Shutdown(): gRPC leaks a socket
  // handed to it after shutdown. Connections still queued are reset at exit.
  // A byte on the wake pipe ends the accept thread's poll at once (a pod's shard
  // stops ~0.1 s sooner than with the 200 ms poll alone; k8s/podkill_phases.py).
  void stop() {
    stop_.store(true);
    if (wake_[1] >= 0) {
      const char b = 1;
      [[maybe_unused]] const ssize_t w = ::write(wake_[1], &b, 1);
    }
    if (thread_.joinable()) thread_.join();
    for (int& f : wake_) {
      if (f >= 0) ::close(f);
      f = -1;
    }
  }

  uint64_t accepted() const { return accepted_.load(); }
  // Sockets dropped because their peer address was not a usable TCP address.
  uint64_t dropped() const { return dropped_.load(); }
  uint64_t accept_errors() const { return accept_errors_.load(); }

  // One stderr line with the counts, if anything was dropped or failed.
  void report(const char* who) const {
    if (!dropped() && !accept_errors()) return;
    std::fprintf(stderr,
                 "%s listener: %llu accepted, %llu dropped (no peer address), %llu accept errors\n",
                 who, static_cast<unsigned long long>(accepted()),
                 static_cast<unsigned long long>(dropped()),
                 static_cast<unsigned long long>(accept_errors()));
  }

  // True if a peer address is one gRPC can name: AF_INET/AF_INET6 of full length.
  static bool usable_peer(const sockaddr_storage& ss, socklen_t len) {
    if (ss.ss_family == AF_INET) return len >= static_cast<socklen_t>(sizeof(sockaddr_in));
    if (ss.ss_family == AF_INET6) return len >= static_cast<socklen_t>(sizeof(sockaddr_in6));
    return false;
  }

 private:
  bool fail(const char* what, std::string* err) {
    if (err) *err = std::string(what) + ": " + std::strerror(errno);
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
    return false;
  }

  void run() {
    while (!stop_.load()) {
      pollfd p[2] = {{fd_, POLLIN, 0}, {wake_[0], POLLIN, 0}};
      // stop() writes to the wake pipe; the 200 ms timeout is the fallback without one
      const int n = ::poll(p, wake_[0] >= 0 ? 2 : 1, 200);
      if (n <= 0 || stop_.load()) continue;
      for (;;) {  // drain what is queued
        sockaddr_storage ss{};
        socklen_t len = sizeof ss;
#ifdef __linux__
        const int c = ::accept4(fd_, reinterpret_cast<sockaddr*>(&ss), &len,
                                SOCK_NONBLOCK | SOCK_CLOEXEC);  // no fork race
#else
        const int c = ::accept(fd_, reinterpret_cast<sockaddr*>(&ss), &len);
#endif
        if (c < 0) {
          if (errno == EAGAIN || errno == EWOULDBLOCK) break;
          if (errno == EINTR || errno == ECONNABORTED) continue;
          // EMFILE, ENFILE, ENOBUFS, ...: back off, keep listening
          const uint64_t n_err = ++accept_errors_;
          if (n_err == 1 || n_err % 1000 == 0)
            std::fprintf(stderr, "listener: accept failed (%s), %llu so far; still listening\n",
                         std::strerror(errno), static_cast<unsigned long long>(n_err));
          std::this_thread::sleep_for(std::chrono::milliseconds(10));
          break;
        }
        handle(c, ss, len);
      }
    }
  }

  void handle(int c, sockaddr_storage ss, socklen_t len) {
    // A connection reset before we accepted it may come back with no address
    // (macOS); ask the socket itself, and drop it if it still has none.
    if (!usable_peer(ss, len)) {
      len = sizeof ss;
      std::memset(&ss, 0, sizeof ss);
      if (::getpeername(c, reinterpret_cast<sockaddr*>(&ss), &len) != 0 || !usable_peer(ss, len)) {
        ::close(c);
        ++dropped_;
        return;
      }
    }
    const int one = 1;
#ifndef __linux__  // accept4 set both on Linux
    ::fcntl(c, F_SETFD, FD_CLOEXEC);
    ::fcntl(c, F_SETFL, ::fcntl(c, F_GETFL) | O_NONBLOCK);
#endif
    ::setsockopt(c, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
    ::setsockopt(c, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    grpc::experimental::ExternalConnectionAcceptor::NewConnectionParameters params;
    params.listener_fd = fd_;
    params.fd = c;
    acceptor_->HandleNewConnection(&params);  // gRPC owns c from here (closes it on failure)
    ++accepted_;
  }

  int fd_ = -1;
  int wake_[2] = {-1, -1};  // stop() -> accept thread
  std::unique_ptr<grpc::experimental::ExternalConnectionAcceptor> acceptor_;
  std::thread thread_;
  std::atomic<bool> stop_{false};
  std::atomic<uint64_t> accepted_{0}, dropped_{0}, accept_errors_{0};
};

}  // namespace exchange::net
