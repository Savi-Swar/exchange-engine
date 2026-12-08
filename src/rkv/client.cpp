#include "rkv/client.h"

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <random>
#include <stdexcept>
#include <thread>
#include <type_traits>

namespace rkv {

const char* error_kind_name(ErrorKind k) {
  switch (k) {
    case ErrorKind::Rejected:
      return "rejected";
    case ErrorKind::Unavailable:
      return "unavailable";
    case ErrorKind::WrongCluster:
      return "wrong_cluster";
    case ErrorKind::WrongShard:
      return "wrong_shard";
    case ErrorKind::Frozen:
      return "frozen";
    case ErrorKind::TooLarge:
      return "too_large";
  }
  return "unknown";
}

namespace {

#ifdef MSG_NOSIGNAL
constexpr int kSendFlags = MSG_NOSIGNAL;
#else
constexpr int kSendFlags = 0;  // SO_NOSIGPIPE is set on the socket instead
#endif

// Milliseconds left until `until`, rounded up, for poll(); 0 if past.
int poll_ms(Clock::time_point until) {
  const auto left = until - Clock::now();
  if (left <= Clock::duration::zero()) return 0;
  const auto ms = std::chrono::ceil<std::chrono::milliseconds>(left).count();
  return static_cast<int>(std::min<long long>(ms, 1 << 30));
}

// Wait for `events` on fd until `until`. False on timeout or poll error.
bool wait_fd(int fd, short events, Clock::time_point until, std::string& why) {
  while (true) {
    pollfd p{fd, events, 0};
    const int n = ::poll(&p, 1, poll_ms(until));
    if (n > 0) return true;
    if (n == 0) {
      why = "timed out";
      return false;
    }
    if (errno != EINTR) {
      why = std::string("poll: ") + std::strerror(errno);
      return false;
    }
  }
}

int connect_to(const std::string& addr, Clock::time_point until, std::string& why) {
  const auto colon = addr.rfind(':');
  if (colon == std::string::npos || colon == 0 || colon + 1 == addr.size()) {
    why = "bad address " + addr;
    return -1;
  }
  std::string host = addr.substr(0, colon);
  if (host.size() >= 2 && host.front() == '[' && host.back() == ']') {
    host = host.substr(1, host.size() - 2);
  }
  const std::string port = addr.substr(colon + 1);
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  if (const int rc = ::getaddrinfo(host.c_str(), port.c_str(), &hints, &res); rc != 0) {
    why = "resolve " + addr + ": " + ::gai_strerror(rc);
    return -1;
  }
  int fd = -1;
  for (addrinfo* ai = res; ai != nullptr && fd < 0; ai = ai->ai_next) {
    fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) continue;
    const int fl = ::fcntl(fd, F_GETFL, 0);
    ::fcntl(fd, F_SETFL, fl | O_NONBLOCK);
    int one = 1;
#ifdef SO_NOSIGPIPE
    ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    bool ok = ::connect(fd, ai->ai_addr, ai->ai_addrlen) == 0;
    if (!ok && errno == EINPROGRESS && wait_fd(fd, POLLOUT, until, why)) {
      int err = 0;
      socklen_t len = sizeof err;
      ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len);
      ok = err == 0;
      if (!ok) why = std::strerror(err);
    } else if (!ok && errno != EINPROGRESS) {
      why = std::strerror(errno);
    }
    if (!ok) {
      ::close(fd);
      fd = -1;
    }
  }
  ::freeaddrinfo(res);
  if (fd < 0 && why.empty()) why = "connect failed";
  return fd;
}

bool write_all(int fd, ByteSpan b, Clock::time_point until, std::string& why) {
  std::size_t off = 0;
  while (off < b.size()) {
    const ssize_t n = ::send(fd, b.data() + off, b.size() - off, kSendFlags);
    if (n > 0) {
      off += static_cast<std::size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      if (!wait_fd(fd, POLLOUT, until, why)) return false;
      continue;
    }
    why = std::string("send: ") + std::strerror(errno);
    return false;
  }
  return true;
}

bool read_exact(int fd, std::uint8_t* out, std::size_t n, Clock::time_point until,
                std::string& why) {
  std::size_t off = 0;
  while (off < n) {
    const ssize_t r = ::recv(fd, out + off, n - off, 0);
    if (r > 0) {
      off += static_cast<std::size_t>(r);
      continue;
    }
    if (r == 0) {
      why = "connection closed";
      return false;
    }
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      if (!wait_fd(fd, POLLIN, until, why)) return false;
      continue;
    }
    why = std::string("recv: ") + std::strerror(errno);
    return false;
  }
  return true;
}

// One frame off the socket, decoded. False (with `why`) on any I/O or format error.
// The body buffer is sized from the header before the body arrives (up to
// kMaxFrame), as in storage's reference transport: a known limit.
bool read_message(int fd, Clock::time_point until, Message& out, std::string& why) {
  std::uint8_t hdr[4];
  if (!read_exact(fd, hdr, 4, until, why)) return false;
  auto len = frame_body_len(ByteSpan(hdr, 4));
  if (!len) {
    why = len.error;
    return false;
  }
  Bytes body(*len.value);
  if (!read_exact(fd, body.data(), body.size(), until, why)) return false;
  auto m = decode_body(body);
  if (!m) {
    why = m.error;
    return false;
  }
  out = std::move(*m.value);
  return true;
}

bool send_message(int fd, const Message& m, Clock::time_point until, std::string& why) {
  auto f = encode(m);
  if (!f) {
    why = f.error;
    return false;
  }
  return write_all(fd, *f.value, until, why);
}

std::uint64_t random_session() {
  std::random_device rd;
  std::uint64_t v = 0;
  while (v == 0) v = (static_cast<std::uint64_t>(rd()) << 32) ^ rd();
  return v;
}

}  // namespace

Client::Client(ClientOptions opts) : opts_(std::move(opts)) {
  if (opts_.addrs.empty()) throw std::invalid_argument("rkv::Client needs at least one address");
  session_id_ = opts_.session_id != 0 ? opts_.session_id : random_session();
  configured_ = opts_.addrs.size();
}

Client::~Client() {
  close_conn();
}

void Client::close_conn() {
  if (fd_ >= 0) ::close(fd_);
  fd_ = -1;
}

void Client::rotate() {
  close_conn();
  cur_ = (cur_ + 1) % opts_.addrs.size();
}

void Client::switch_to(const std::string& addr) {
  close_conn();
  const auto it = std::find(opts_.addrs.begin(), opts_.addrs.end(), addr);
  if (it != opts_.addrs.end()) {
    cur_ = static_cast<std::size_t>(it - opts_.addrs.begin());
  } else {
    if (opts_.addrs.size() - configured_ >= kMaxHinted) {
      opts_.addrs.erase(opts_.addrs.begin() + static_cast<std::ptrdiff_t>(configured_));
    }
    opts_.addrs.push_back(addr);
    cur_ = opts_.addrs.size() - 1;
  }
}

void Client::pause(std::chrono::milliseconds& backoff, Clock::time_point deadline) {
  const auto left = deadline - Clock::now();
  if (left <= Clock::duration::zero()) return;
  const auto d = std::min<Clock::duration>(backoff, left);
  if (opts_.on_backoff) {
    opts_.on_backoff(std::chrono::ceil<std::chrono::milliseconds>(d));
  }
  std::this_thread::sleep_for(d);
  backoff = std::min(backoff * 2, opts_.backoff_max);
}

bool Client::ensure_conn(Clock::time_point until, std::string& why, bool& foreign) {
  foreign = false;
  if (fd_ >= 0) return true;
  const auto connect_until = std::min(until, Clock::now() + opts_.connect_timeout);
  const int fd = connect_to(opts_.addrs[cur_], connect_until, why);
  if (fd < 0) return false;
  if (opts_.cluster != 0) {
    Message m;
    if (!send_message(fd, Hello{opts_.cluster}, until, why) || !read_message(fd, until, m, why)) {
      ::close(fd);
      why = "hello: " + why;
      return false;
    }
    const auto* h = std::get_if<Hello>(&m);
    if (h == nullptr) {
      ::close(fd);
      why = "hello: the server answered with another frame";
      return false;
    }
    if (h->cluster != opts_.cluster) {
      ::close(fd);
      foreign = true;
      why = opts_.addrs[cur_] + " is in cluster " + std::to_string(h->cluster) + ", not " +
            std::to_string(opts_.cluster);
      return false;
    }
  }
  fd_ = fd;
  return true;
}

Client::Attempt Client::attempt(const Request& req, Clock::time_point deadline, Response& out,
                                std::string& why) {
  const auto until = std::min(deadline, Clock::now() + opts_.rpc_timeout);
  bool foreign = false;
  if (!ensure_conn(until, why, foreign)) return foreign ? Attempt::Foreign : Attempt::ConnError;
  if (!send_message(fd_, req, until, why)) {
    close_conn();
    return Attempt::ConnError;
  }
  while (true) {
    Message m;
    if (!read_message(fd_, until, m, why)) {
      close_conn();
      return Attempt::ConnError;
    }
    auto* r = std::get_if<Response>(&m);
    if (r == nullptr) {
      close_conn();
      why = "expected a response frame";
      return Attempt::ConnError;
    }
    if (r->id != req.id) continue;  // a stale reply to an earlier attempt
    out = std::move(*r);
    return Attempt::Reply;
  }
}

Outcome<ResponseBody> Client::call(RequestKind kind, Clock::time_point deadline) {
  using O = Outcome<ResponseBody>;
  std::optional<Session> session;
  const bool write = std::holds_alternative<Put>(kind) || std::holds_alternative<Delete>(kind);
  // One seq per write, kept by every retry below; taken only once the request
  // is known to fit.
  if (write && opts_.session_trailer) session = Session{session_id_, seq_ + 1};
  // A frame over the limit would fail every attempt: refuse it before sending.
  // The id is counted at its widest, so no later attempt can cross the limit.
  if (const std::size_t len = request_frame_len(Request{~std::uint64_t{0}, kind, session});
      len > opts_.max_frame) {
    return O{ClientError{ErrorKind::TooLarge,
                         "request frame of " + std::to_string(len) +
                             " bytes exceeds the limit of " + std::to_string(opts_.max_frame) +
                             " bytes",
                         {}}};
  }
  if (write) ++seq_;
  auto backoff = opts_.backoff_initial;
  std::size_t hops = 0;
  std::string last = "no attempt before the deadline";
  bool last_foreign = false;
  while (Clock::now() < deadline) {
    Request req{next_id_++, kind, session};
    Response resp;
    std::string why;
    const Attempt a = attempt(req, deadline, resp, why);
    if (a != Attempt::Reply) {
      last = opts_.addrs[cur_] + ": " + why;
      last_foreign = a == Attempt::Foreign;
      hops = 0;
      rotate();
      pause(backoff, deadline);
      continue;
    }
    last_foreign = false;
    if (auto* nl = std::get_if<NotLeader>(&resp.body)) {
      if (!nl->hint.empty()) {
        last = "redirected to " + nl->hint;
        switch_to(nl->hint);
        // Hints alone could bounce between stale nodes, or name new ones
        // forever: after more hints than the configured list holds, back off
        // like any other miss. Counted against the configured list, which
        // hints never grow.
        if (++hops > configured_) {
          hops = 0;
          pause(backoff, deadline);
        }
        continue;
      }
      last = opts_.addrs[cur_] + " knows no leader";
      hops = 0;
      rotate();
      pause(backoff, deadline);
      continue;
    }
    if (std::holds_alternative<Timeout>(resp.body)) {
      last = opts_.addrs[cur_] + " timed out";
      hops = 0;
      rotate();
      pause(backoff, deadline);
      continue;
    }
    if (auto* e = std::get_if<Error>(&resp.body)) {
      return O{ClientError{ErrorKind::Rejected, e->message, {}}};
    }
    if (auto* w = std::get_if<WrongShard>(&resp.body)) {
      return O{ClientError{ErrorKind::WrongShard,
                           "key belongs to shard " + std::to_string(w->shard) +
                               " (sharded routing is not implemented)",
                           *w}};
    }
    if (auto* f = std::get_if<Frozen>(&resp.body)) {
      return O{ClientError{ErrorKind::Frozen,
                           "shard is merging into " + std::to_string(f->into) +
                               " (sharded routing is not implemented)",
                           *f}};
    }
    return O{std::move(resp.body)};
  }
  if (last_foreign) return O{ClientError{ErrorKind::WrongCluster, last, {}}};
  return O{ClientError{ErrorKind::Unavailable, last, {}}};
}

namespace {

ClientError unexpected(const ResponseBody& b) {
  return ClientError{ErrorKind::Rejected, std::string("unexpected response ") + body_name(b), {}};
}

}  // namespace

Outcome<Unit> Client::put(const Bytes& key, const Bytes& value, Clock::time_point deadline) {
  auto r = call(Put{key, value}, deadline);
  if (!r.ok()) return {r.error()};
  if (std::holds_alternative<Ok>(r.value())) return {Unit{}};
  return {unexpected(r.value())};
}

Outcome<Unit> Client::del(const Bytes& key, Clock::time_point deadline) {
  auto r = call(Delete{key}, deadline);
  if (!r.ok()) return {r.error()};
  if (std::holds_alternative<Ok>(r.value())) return {Unit{}};
  return {unexpected(r.value())};
}

Outcome<std::optional<Bytes>> Client::get(const Bytes& key, Clock::time_point deadline) {
  auto r = call(Get{key}, deadline);
  if (!r.ok()) return {r.error()};
  if (const auto* v = std::get_if<Value>(&r.value())) return {v->value};
  return {unexpected(r.value())};
}

Outcome<Kvs> Client::scan(const Bytes& start, const std::optional<Bytes>& end, std::uint64_t limit,
                          Clock::time_point deadline) {
  auto r = call(Scan{start, end.value_or(Bytes{}), limit}, deadline);
  if (!r.ok()) return {r.error()};
  if (const auto* k = std::get_if<Kvs>(&r.value())) return {*k};
  return {unexpected(r.value())};
}

}  // namespace rkv
