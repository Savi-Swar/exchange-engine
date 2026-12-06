// FIX 4.4 initiator for the C++ SDK: the twin of sdk/python/exchange_sdk/fix.py.
//
//   exchange_sdk::fix::FixClient c("A1001");
//   c.connect("127.0.0.1", 9878, 5.0);
//   c.logon(/*reset=*/true);
//   c.new_order("o1", "SYM0", '1', 10, 100, '1');
//   auto er = c.recv(2.0);       // ExecutionReport (TestRequests answered inside)
//   c.logout();
//
// Two layers, like the gateway's (src/fix): FixWire is the network-free part
// (outbound framing and MsgSeqNum, inbound parsing and the sequence rules the
// Python client applies, TestRequest answers), unit-tested in
// tests/fix_bot_test.cpp; FixClient puts it on a blocking TCP socket with poll()
// timeouts. Framing and checksums are src/fix/fix_message.h, the same code the
// gateway parses with. Like the Python client it keeps its own sequence numbers
// so a caller can break them on purpose (badfix), and it does no resend: the
// gateway never needs one from a client that does not drop messages.
#pragma once

#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <deque>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "fix/fix_message.h"

namespace exchange_sdk::fix {

using exchange::fix::Message;
namespace tag = exchange::fix::tag;

// No message within the caller's timeout (fix.py FixTimeout).
struct FixTimeout : std::runtime_error {
  using std::runtime_error::runtime_error;
};
// The gateway closed the connection, a socket call failed, or a write could not
// finish within the timeout (fix.py raises ConnectionError / OSError).
struct FixClosed : std::runtime_error {
  using std::runtime_error::runtime_error;
};

using Fields = std::vector<std::pair<int, std::string>>;

inline int64_t unix_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
      .count();
}
inline std::string fix_ts() { return exchange::fix::utc_timestamp(unix_ms()); }

class FixWire {
 public:
  explicit FixWire(std::string sender, std::string target = "EXCHANGE")
      : sender_(std::move(sender)), target_(std::move(target)) {}

  uint64_t seq = 1;     // next outbound MsgSeqNum
  uint64_t in_seq = 1;  // next expected inbound MsgSeqNum
  bool auto_admin = true;

  const std::string& sender() const { return sender_; }

  // Header 35, 49, 56, 34, 52 [, 43, 122], then the body fields in order (fix.py
  // _frame). `seq_override` sends that number and leaves `seq` alone.
  std::string frame(std::string_view type, const Fields& fields, std::optional<uint64_t> seq_override = std::nullopt,
                    bool poss_dup = false) {
    Message m;
    m.set(tag::MsgType, type);
    m.set(tag::SenderCompID, sender_);
    m.set(tag::TargetCompID, target_);
    m.set(tag::MsgSeqNum, seq_override ? *seq_override : seq);
    m.set(tag::SendingTime, fix_ts());
    if (poss_dup) {
      m.set(tag::PossDupFlag, "Y");
      m.set(tag::OrigSendingTime, fix_ts());
    }
    for (const auto& [t, v] : fields) m.set(t, v);
    if (!seq_override) ++seq;
    return m.encode();
  }

  void feed(std::string_view bytes) { in_.append(bytes); }

  // The next complete inbound message, with the inbound sequence rules applied;
  // a TestRequest is answered (queued for take_outbound) and not returned while
  // auto_admin is on. Throws FixClosed on bytes that do not parse: the gateway
  // only sends well-formed messages, so that is a broken stream.
  std::optional<Message> next() {
    for (;;) {
      Message m;
      size_t used = 0;
      std::string err;
      const auto st = exchange::fix::parse(in_, m, used, &err);
      if (st == exchange::fix::ParseStatus::Incomplete) return std::nullopt;
      if (st == exchange::fix::ParseStatus::Malformed) throw FixClosed("malformed FIX from the gateway: " + err);
      in_.erase(0, used);
      const auto n = m.get_int(tag::MsgSeqNum);
      const bool dup = m.get_or(tag::PossDupFlag) == "Y";
      if (n) {
        const auto s = static_cast<uint64_t>(*n);
        if (!dup && s == in_seq)
          ++in_seq;
        else if (dup && s >= in_seq)
          in_seq = s + 1;  // a PossDup resend of something not seen
      }
      if (m.type() == "4" && m.get_or(tag::GapFillFlag) == "Y")
        if (auto ns = m.get_int(tag::NewSeqNo)) in_seq = static_cast<uint64_t>(*ns);
      if (auto_admin && m.type() == "1") {
        out_ += frame("0", {{tag::TestReqID, std::string(m.get_or(tag::TestReqID))}});
        continue;
      }
      return m;
    }
  }

  // Bytes next() queued (TestRequest answers), cleared.
  std::string take_outbound() { return std::exchange(out_, {}); }
  size_t buffered() const { return in_.size(); }

 private:
  std::string sender_, target_;
  std::string in_, out_;
};

class FixClient {
 public:
  explicit FixClient(std::string sender, std::string target = "EXCHANGE", int heartbeat = 30)
      : wire(std::move(sender), std::move(target)), heartbeat_(heartbeat) {}
  FixClient(const FixClient&) = delete;
  FixClient& operator=(const FixClient&) = delete;
  ~FixClient() { close(); }

  FixWire wire;
  std::deque<Message> inbox;  // what expect() skipped

  // `timeout_s` bounds connect, every write, and recv/expect when no timeout is given.
  void connect(const std::string& host, int port, double timeout_s) {
    timeout_s_ = timeout_s;
    addrinfo hints{}, *res = nullptr;
    hints.ai_socktype = SOCK_STREAM;
    const std::string p = std::to_string(port);
    if (getaddrinfo(host.c_str(), p.c_str(), &hints, &res) != 0 || !res) throw FixClosed("resolve " + host);
    fd_ = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    const bool ok = fd_ >= 0 && ::connect(fd_, res->ai_addr, res->ai_addrlen) == 0;
    const int e = errno;
    freeaddrinfo(res);
    if (!ok) {
      close();
      throw FixClosed("connect " + host + ":" + p + ": " + std::strerror(e));
    }
    int one = 1;
    ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  }
  int fd() const { return fd_; }

  void send(std::string_view type, const Fields& fields, std::optional<uint64_t> seq_override = std::nullopt,
            bool poss_dup = false) {
    send_raw(wire.frame(type, fields, seq_override, poss_dup));
  }
  void send_raw(std::string_view data) {
    size_t off = 0;
    const auto end = deadline(timeout_s_);
    while (off < data.size()) {
      pollfd pf{fd_, POLLOUT, 0};
      const int ms = ms_left(end);
      if (ms <= 0 || ::poll(&pf, 1, ms) <= 0) throw FixClosed("write timed out");
      const ssize_t n = ::send(fd_, data.data() + off, data.size() - off, kNoSignal);
      if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
      if (n <= 0) throw FixClosed(std::string("write failed: ") + std::strerror(errno));
      off += static_cast<size_t>(n);
    }
  }

  // Next inbound message of any type within `timeout_s` (negative: the client's).
  Message recv(double timeout_s = -1) {
    const auto end = deadline(timeout_s < 0 ? timeout_s_ : timeout_s);
    for (;;) {
      auto m = wire.next();
      flush_admin();
      if (m) return std::move(*m);
      const int ms = ms_left(end);
      if (ms < 0) throw FixTimeout("no FIX message within timeout");
      pollfd pf{fd_, POLLIN, 0};
      const int r = ::poll(&pf, 1, ms);
      if (r < 0 && errno == EINTR) continue;
      if (r == 0) throw FixTimeout("no FIX message within timeout");
      char buf[65536];
      const ssize_t n = ::recv(fd_, buf, sizeof buf, 0);
      if (n < 0 && (errno == EINTR || errno == EAGAIN)) continue;
      if (n == 0) throw FixClosed("gateway closed the connection");
      if (n < 0) throw FixClosed(std::string("read failed: ") + std::strerror(errno));
      wire.feed(std::string_view(buf, static_cast<size_t>(n)));
    }
  }

  // Next message of `type`; others go to inbox (fix.py expect, without tag filters).
  Message expect(std::string_view type, double timeout_s = -1) {
    const auto end = deadline(timeout_s < 0 ? timeout_s_ : timeout_s);
    for (;;) {
      const double left = std::chrono::duration<double>(end - std::chrono::steady_clock::now()).count();
      Message m = recv(std::max(0.01, left));
      if (m.type() == type) return m;
      inbox.push_back(std::move(m));
    }
  }

  Message logon(bool reset = false, int heartbeat = -1) {
    Fields f{{tag::EncryptMethod, "0"}, {tag::HeartBtInt, std::to_string(heartbeat < 0 ? heartbeat_ : heartbeat)}};
    if (reset) {
      f.push_back({tag::ResetSeqNumFlag, "Y"});
      wire.seq = 1;
      wire.in_seq = 1;
    }
    send("A", f);
    return expect("A");
  }

  // The gateway's Logout answer, or nullopt if none came (closed or timed out).
  std::optional<Message> logout() {
    try {
      send("5", {});
      return expect("5");
    } catch (const FixTimeout&) {
    } catch (const FixClosed&) {
    }
    return std::nullopt;
  }

  // price < 0: a market order (40=1, no 44).
  void new_order(const std::string& cl, const std::string& symbol, char side, int64_t qty, int64_t price,
                 char tif = '1') {
    Fields f{{tag::ClOrdID, cl},
             {tag::Symbol, symbol},
             {tag::Side, std::string(1, side)},
             {tag::OrderQty, std::to_string(qty)},
             {tag::OrdType, price >= 0 ? "2" : "1"},
             {tag::TimeInForce, std::string(1, tif)},
             {tag::TransactTime, fix_ts()}};
    if (price >= 0) f.push_back({tag::Price, std::to_string(price)});
    send("D", f);
  }
  void cancel(const std::string& cl, const std::string& orig, const std::string& symbol, char side) {
    send("F", {{tag::ClOrdID, cl},
               {tag::OrigClOrdID, orig},
               {tag::Symbol, symbol},
               {tag::Side, std::string(1, side)},
               {tag::TransactTime, fix_ts()}});
  }

  void close() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
  }

 private:
#ifdef MSG_NOSIGNAL
  static constexpr int kNoSignal = MSG_NOSIGNAL;
#else
  static constexpr int kNoSignal = 0;  // macOS: the host ignores SIGPIPE
#endif
  static std::chrono::steady_clock::time_point deadline(double s) {
    return std::chrono::steady_clock::now() +
           std::chrono::duration_cast<std::chrono::steady_clock::duration>(std::chrono::duration<double>(s));
  }
  static int ms_left(std::chrono::steady_clock::time_point end) {
    const double s = std::chrono::duration<double>(end - std::chrono::steady_clock::now()).count();
    return s < 0 ? -1 : static_cast<int>(std::ceil(s * 1000));
  }
  void flush_admin() {
    std::string out = wire.take_outbound();
    if (!out.empty()) send_raw(out);
  }

  int fd_ = -1;
  int heartbeat_;
  double timeout_s_ = 3.0;
};

}  // namespace exchange_sdk::fix
