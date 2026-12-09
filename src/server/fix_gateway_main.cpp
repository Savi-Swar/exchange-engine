// fix_gateway: FIX 4.4 acceptor in front of the gRPC shards.
//
//   fix_gateway --port 9878 --targets h:p[,h:p...] --symbols N [--comp-id EXCHANGE]
//               [--gateway-id 1]
//
// One poll() thread owns every TCP session. Each inbound application message
// becomes one Message, is routed to shard (symbol % shards) with a synchronous
// Submit, and the events that come back become ExecutionReports (35=8) or
// OrderCancelRejects (35=9) on the originating session, plus fill reports on
// the resting side when that order also entered through this gateway.
//
// Identity: SenderCompID is the account. "A<n>" (n in 1..65279) is account n;
// the first logon of any other CompID allocates an AccountId from 0xFF01 up. The
// account drives self-trade prevention. ClOrdID is unique per session;
// the gateway maps it to an engine OrderId of the form ((0xFF00 | gateway_id) << 48) | n
// (gateway_id 0..255) so ids never collide with other gateways, SDK clients
// ((account << 48) | n, account < 0xFF00) or the load generator.
//
// Fills on a resting order whose aggressor came from another front end (a gRPC
// client, another gateway) never pass through this gateway's Submit calls, so the
// gateway also holds one SubscribeExecutions stream per shard (all accounts) and
// reports a trade from it when the resting order is ours and the aggressor is not;
// trades our own orders aggressed are reported from the Submit response. The two
// paths never report the same fill. It subscribes before it listens.
//
// Symbols are "SYM<n>" or plain "<n>" with n < --symbols. OrdType 1 (market) or
// 2 (limit); TimeInForce 0 (Day) and 1 (GTC) map to GTC, 3 to IOC. Prices and
// quantities are integers (ticks, lots) exactly as the engine sees them.
#include <grpcpp/grpcpp.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cmath>
#include <condition_variable>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/types.h"
#include "fix/fix_message.h"
#include "server/channel_args.h"
#include "fix/fix_session.h"

using namespace exchange;
namespace xv1 = exchange::v1;
namespace tag = fix::tag;
namespace msg = fix::msg;

namespace {

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

struct Args {
  int port = 9878;
  std::vector<std::string> targets;
  uint32_t symbols = 0;
  std::string comp_id = "EXCHANGE";
  uint64_t gateway_id = 1;
  int heartbeat_default_s = 30;
  // Per-session throttle: a token bucket refilled at max_msg_rate per second holding
  // at most msg_burst, for new orders, replaces and anything else application-level.
  // Cancels have their own, larger bucket: they only take risk off, so a session that
  // has run out of order tokens can still pull its orders. A message that finds its
  // bucket empty gets a BusinessMessageReject and never reaches a shard. A rate of 0
  // turns that bucket off.
  double max_msg_rate = 1000;
  double msg_burst = 200;
  double max_cancel_rate = 5000;
  double cancel_burst = 1000;
  // A session whose unread replies exceed this is disconnected (a client that sends
  // and never reads would otherwise grow the gateway's memory without bound).
  size_t max_out_bytes = 16u << 20;
  // A message whose BodyLength passes this ends its session at the header, before
  // the body is read (fix::SessionConfig::max_body_bytes). Without it a peer could
  // declare any length and the session would buffer it, 8 KB per pass.
  size_t max_msg_bytes = 64 * 1024;
  // Deadline on each Submit to a shard. A Submit that runs out of it may still have
  // been applied (a slow shard, or a replicated entry committed after the deadline).
  int64_t submit_deadline_ms = 2000;
  // Work per poll pass before the loop goes back to poll(): reads stop once a pass has
  // spent this long (Submits included), and the next pass starts where it stopped.
  // Bounds how long a new connection waits to be accepted and logged on. 0 = no cap.
  int64_t pass_budget_ms = 50;
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: fix_gateway --port P --targets h:p[,h:p...] --symbols N [--comp-id ID] "
               "[--gateway-id G] [--max-msg-rate PER_S (0 = off)] [--msg-burst N] "
               "[--max-cancel-rate PER_S (0 = off)] [--cancel-burst N] [--max-out-bytes B] "
               "[--max-msg-bytes B] [--submit-deadline-ms MS] [--pass-budget-ms MS (0 = off)]\n");
  std::exit(2);
}

// Strict number for a limit flag: the whole argument must parse as a finite value >= 0.
// A typo must stop the gateway, never turn a limit off (atof("abc") is 0).
double limit_arg(const char* flag, const std::string& v) {
  char* end = nullptr;
  errno = 0;
  double d = std::strtod(v.c_str(), &end);
  if (v.empty() || end != v.c_str() + v.size() || errno != 0 || !std::isfinite(d) || d < 0) {
    std::fprintf(stderr, "fix_gateway: %s needs a number >= 0, got '%s'\n", flag, v.c_str());
    std::exit(2);
  }
  return d;
}

Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    auto next = [&] {
      if (i + 1 >= argc) usage();
      return std::string(argv[++i]);
    };
    if (s == "--port")
      a.port = std::atoi(next().c_str());
    else if (s == "--targets") {
      std::string t = next();
      size_t pos = 0;
      while (pos <= t.size()) {
        size_t c = t.find(',', pos);
        if (c == std::string::npos) c = t.size();
        a.targets.push_back(t.substr(pos, c - pos));
        pos = c + 1;
      }
    } else if (s == "--symbols")
      a.symbols = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--comp-id")
      a.comp_id = next();
    else if (s == "--gateway-id")
      a.gateway_id = static_cast<uint64_t>(std::atoll(next().c_str()));
    else if (s == "--max-msg-rate")
      a.max_msg_rate = limit_arg("--max-msg-rate", next());
    else if (s == "--msg-burst")
      a.msg_burst = limit_arg("--msg-burst", next());
    else if (s == "--max-cancel-rate")
      a.max_cancel_rate = limit_arg("--max-cancel-rate", next());
    else if (s == "--cancel-burst")
      a.cancel_burst = limit_arg("--cancel-burst", next());
    else if (s == "--submit-deadline-ms")
      a.submit_deadline_ms = static_cast<int64_t>(limit_arg("--submit-deadline-ms", next()));
    else if (s == "--pass-budget-ms")
      a.pass_budget_ms = static_cast<int64_t>(limit_arg("--pass-budget-ms", next()));
    else if (s == "--max-out-bytes")
      a.max_out_bytes = static_cast<size_t>(limit_arg("--max-out-bytes", next()));
    else if (s == "--max-msg-bytes")
      a.max_msg_bytes = static_cast<size_t>(limit_arg("--max-msg-bytes", next()));
    else
      usage();
  }
  if (a.targets.empty() || a.symbols == 0 || a.gateway_id > 0xFF) usage();
  if (a.msg_burst < 1 || a.cancel_burst < 1 || a.max_out_bytes == 0 || a.max_msg_bytes == 0 ||
      a.submit_deadline_ms < 1) {
    std::fprintf(stderr,
                 "fix_gateway: --msg-burst and --cancel-burst must be >= 1, --max-out-bytes, "
                 "--max-msg-bytes and --submit-deadline-ms > 0\n");
    std::exit(2);
  }
  return a;
}

int64_t now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

bool parse_symbol(std::string_view s, uint32_t symbols, SymbolId& out) {
  if (s.size() > 3 && (s.substr(0, 3) == "SYM" || s.substr(0, 3) == "sym")) s.remove_prefix(3);
  uint32_t v = 0;
  auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
  if (ec != std::errc() || p != s.data() + s.size() || v >= symbols) return false;
  out = v;
  return true;
}

const char* reject_text(RejectReason r) {
  switch (r) {
    case RejectReason::None: return "none";
    case RejectReason::UnknownOrder: return "unknown order";
    case RejectReason::DuplicateOrder: return "duplicate order id";
    case RejectReason::BadQty: return "bad quantity";
    case RejectReason::BadPrice: return "bad price";
    case RejectReason::PriceOutOfBand: return "price outside band";
    case RejectReason::BadReplaceQty: return "replace quantity not above filled quantity";
    case RejectReason::UnknownSymbol: return "unknown symbol";
  }
  return "rejected";
}

// FIX OrdRejReason (103) for an engine reject.
int ord_rej_reason(RejectReason r) {
  switch (r) {
    case RejectReason::UnknownSymbol: return 1;
    case RejectReason::DuplicateOrder: return 6;
    case RejectReason::PriceOutOfBand: return 3;  // order exceeds limit
    default: return 99;
  }
}

const char* cancel_text(CancelReason r) {
  switch (r) {
    case CancelReason::User: return "";
    case CancelReason::Ioc: return "IOC remainder cancelled";
    case CancelReason::MarketRemainder: return "market order exhausted liquidity";
    case CancelReason::SelfTrade: return "self-trade prevention";
  }
  return "";
}

std::string decimal(int64_t num, int64_t den) {  // avg price with 4 decimals
  if (den == 0) return "0";
  int64_t whole = num / den, frac = (num % den) * 10000 / den;
  char buf[48];
  std::snprintf(buf, sizeof buf, "%lld.%04lld", static_cast<long long>(whole),
                static_cast<long long>(frac));
  return buf;
}

struct OrderRec {
  int conn_id;
  std::string cl_ord_id;
  std::string symbol_str;
  SymbolId symbol;
  Side side;
  char ord_type;  // '1' market, '2' limit
  char tif;       // FIX TimeInForce char as received
  Price price;
  Qty qty;        // total
  Qty cum = 0;
  int64_t notional = 0;
};

int64_t steady_us() {
  using namespace std::chrono;
  return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}

struct Bucket {
  double tokens = 0;      // filled to the burst at accept
  int64_t refill_us = 0;  // steady-clock time of the last refill
  // Takes one token; false when empty. A rate of 0 means no limit.
  bool take(double rate, double burst) {
    if (rate <= 0) return true;
    int64_t now = steady_us();
    tokens = std::min(burst, tokens + static_cast<double>(now - refill_us) * rate / 1e6);
    refill_us = now;
    if (tokens < 1) return false;
    tokens -= 1;
    return true;
  }
};

struct Conn {
  int id;
  int fd;
  std::unique_ptr<fix::Session> session;
  std::string wbuf;
  AccountId account = 0;
  std::unordered_map<std::string, OrderId> cl_to_id;
  // Every ClOrdID this session has sent on a new order or replace, live or not: a
  // resend of one (say after a PendingNew) is a duplicate, never a second order.
  std::unordered_set<std::string> used_cl;
  bool closing = false;
  Bucket orders;   // new orders, replaces, other application messages
  Bucket cancels;  // cancels only
};

class Gateway {
 public:
  explicit Gateway(Args a) : args_(std::move(a)) {
    for (auto& t : args_.targets) {
      grpc::ChannelArguments ca = exchange::net::client_channel_args();  // a restarted shard: back within 0.5 s
      ca.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 10'000);
      stubs_.push_back(xv1::Exchange::NewStub(grpc::CreateCustomChannel(t, grpc::InsecureChannelCredentials(), ca)));
    }
  }

  int run() {
    int pipefd[2];
    if (pipe(pipefd) != 0) return 1;
    fcntl(pipefd[0], F_SETFL, O_NONBLOCK);
    wake_fd_ = pipefd[1];
    for (size_t i = 0; i < args_.targets.size(); ++i) readers_.emplace_back([this, i] { reader(i); });
    {  // every shard's stream is up (its first batch or heartbeat arrived) before we listen
      std::unique_lock<std::mutex> lk(q_mu_);
      q_cv_.wait_for(lk, std::chrono::seconds(5), [&] { return subscribed_ == args_.targets.size(); });
      if (subscribed_ != args_.targets.size())
        std::fprintf(stderr, "fix_gateway: only %zu of %zu execution streams up; continuing\n", subscribed_,
                     args_.targets.size());
    }
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(args_.port));
    if (bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0 || listen(lfd, 64) != 0) {
      std::perror("bind/listen");
      return 1;
    }
    fcntl(lfd, F_SETFL, O_NONBLOCK);
    std::fprintf(stderr, "fix_gateway %s listening on 0.0.0.0:%d, %zu shard(s), %u symbols\n",
                 args_.comp_id.c_str(), args_.port, stubs_.size(), args_.symbols);
    std::fflush(stderr);

    int64_t window_start = now_ms(), loop_max_ms = 0, busy_ms = 0;
    while (!g_stop) {
      std::vector<pollfd> pfds;
      pfds.push_back({lfd, POLLIN, 0});
      pfds.push_back({pipefd[0], POLLIN, 0});
      for (auto& c : conns_) pfds.push_back({c->fd, static_cast<short>(POLLIN | (c->wbuf.empty() ? 0 : POLLOUT)), 0});
      int n = poll(pfds.data(), static_cast<nfds_t>(pfds.size()), 100);
      const int64_t work_t0 = now_ms();  // one pass of work after poll returns
      int64_t now = now_ms();
      if (n > 0) {
        if (pfds[0].revents & POLLIN) accept_one(lfd, now);
        if (pfds[1].revents & POLLIN) {
          char buf[256];
          while (read(pipefd[0], buf, sizeof buf) > 0) {
          }
        }
        for (size_t i = 2; i < pfds.size(); ++i)
          if (pfds[i].revents & POLLOUT) flush(*conns_[i - 2]);
        // Sessions not yet logged on first: a Logon costs no Submit, and its client is
        // waiting on a timeout (at the 200-bot rung, late-starting bots timed out on
        // logon). Then the others, starting where the last pass stopped, until
        // --pass-budget-ms of work: what is left stays readable (level-triggered) and is
        // read next pass, after poll() has looked at the listener again. A connection
        // accepted in this pass has no pollfd yet and is read next pass.
        for (size_t i = 2; i < pfds.size(); ++i) {
          Conn* c = conns_[i - 2].get();
          if (!c->session->logged_on() && (pfds[i].revents & (POLLIN | POLLHUP | POLLERR))) {
            read_from(*c, now);
            pfds[i].revents = 0;
          }
        }
        const size_t m = pfds.size() - 2;
        size_t next_start = m ? (rr_start_ + 1) % m : 0;
        for (size_t k = 0; k < m; ++k) {
          const size_t j = (rr_start_ + k) % m;
          if (!(pfds[j + 2].revents & (POLLIN | POLLHUP | POLLERR))) continue;
          if (args_.pass_budget_ms > 0 && now_ms() - work_t0 >= args_.pass_budget_ms) {
            ++budget_cutoffs_;
            next_start = j;  // this one goes first next pass
            break;
          }
          read_from(*conns_[j], now);
        }
        rr_start_ = next_start;
      }
      drain_drop_copy();
      for (auto& c : conns_) {
        c->session->on_timer(now);
        pump(*c);
      }
      // Every 10 s: one line of load and stall counters on stderr, for long runs.
      loop_max_ms = std::max(loop_max_ms, now_ms() - work_t0);
      busy_ms += now_ms() - work_t0;  // the loop's share of the window spent working, not polling
      if (now_ms() - window_start >= 10'000) {
        std::fprintf(stderr,
                     "fix_gateway stats: sessions %zu orders %llu exec_reports %llu drop_copy_fills %llu "
                     "sync_waits %llu sync_wait_ms_total %llu sync_wait_ms_max %lld sync_timeouts %llu "
                     "loop_max_ms %lld busy_ms %lld window_ms %lld submits %llu submit_us_total %llu "
                     "submit_us_max %lld budget_cutoffs %llu\n",
                     conns_.size(), static_cast<unsigned long long>(orders_total_),
                     static_cast<unsigned long long>(exec_reports_), static_cast<unsigned long long>(drop_copy_fills_),
                     static_cast<unsigned long long>(sync_waits_), static_cast<unsigned long long>(sync_wait_ms_total_),
                     static_cast<long long>(sync_wait_ms_max_), static_cast<unsigned long long>(drop_copy_sync_timeouts_),
                     static_cast<long long>(loop_max_ms), static_cast<long long>(busy_ms),
                     static_cast<long long>(now_ms() - window_start), static_cast<unsigned long long>(submits_),
                     static_cast<unsigned long long>(submit_us_total_), static_cast<long long>(submit_us_max_),
                     static_cast<unsigned long long>(budget_cutoffs_));
        std::fflush(stderr);
        window_start = now_ms();
        loop_max_ms = 0;
        busy_ms = 0;
        sync_wait_ms_max_ = 0;
        submit_us_max_ = 0;
      }
      std::erase_if(conns_, [&](const std::unique_ptr<Conn>& c) {
        if (!c->session->should_disconnect() && !c->closing) return false;
        flush(*c);
        if (!c->session->last_error().empty())
          std::fprintf(stderr, "session %s closed: %s\n", c->session->target_comp_id().c_str(),
                       c->session->last_error().c_str());
        close(c->fd);
        for (auto& [cl, id] : c->cl_to_id) orders_.erase(id);  // orders stay live on the book
        return true;
      });
    }
    close(lfd);
    stop_readers_ = true;
    {
      std::lock_guard<std::mutex> lk(q_mu_);
      for (auto* ctx : reader_ctx_)
        if (ctx) ctx->TryCancel();
    }
    for (auto& t : readers_) t.join();
    std::printf("{\"sessions_total\": %llu, \"orders\": %llu, \"exec_reports\": %llu, \"cancel_rejects\": %llu, "
                "\"rpc_errors\": %llu, \"drop_copy_fills\": %llu, \"drop_copy_reconnects\": %llu, "
                "\"drop_copy_sync_timeouts\": %llu, \"throttle_rejects\": %llu, \"slow_consumer_closes\": %llu, "
                "\"ambiguous_submits\": %llu, \"pending_resolved\": %llu, \"pending_unresolved\": %llu, "
                "\"pending_dropped\": %llu, \"pending_refusals\": %llu, \"ambiguous_cancels\": %llu, \"ambiguous_replaces\": %llu, "
                "\"pending_x_resolved\": %llu, \"pending_x_too_late\": %llu, \"pending_x_unresolved\": %llu, "
                "\"pending_x_refusals\": %llu, \"budget_cutoffs\": %llu, \"submits\": %llu, \"submit_us_total\": %llu}\n",
                static_cast<unsigned long long>(sessions_total_), static_cast<unsigned long long>(orders_total_),
                static_cast<unsigned long long>(exec_reports_), static_cast<unsigned long long>(cancel_rejects_),
                static_cast<unsigned long long>(rpc_errors_), static_cast<unsigned long long>(drop_copy_fills_),
                static_cast<unsigned long long>(drop_copy_reconnects_.load()),
                static_cast<unsigned long long>(drop_copy_sync_timeouts_),
                static_cast<unsigned long long>(throttle_rejects_),
                static_cast<unsigned long long>(slow_consumer_closes_),
                static_cast<unsigned long long>(ambiguous_submits_),
                static_cast<unsigned long long>(pending_resolved_),
                static_cast<unsigned long long>(std::count_if(pending_.begin(), pending_.end(),
                                                              [](const auto& p) { return !p.second.seen; })),
                static_cast<unsigned long long>(pending_dropped_),
                static_cast<unsigned long long>(pending_refusals_),
                static_cast<unsigned long long>(ambiguous_cancels_),
                static_cast<unsigned long long>(ambiguous_replaces_),
                static_cast<unsigned long long>(pending_x_resolved_),
                static_cast<unsigned long long>(pending_x_too_late_),
                static_cast<unsigned long long>(pending_x_.size()),
                static_cast<unsigned long long>(pending_x_refusals_),
                static_cast<unsigned long long>(budget_cutoffs_), static_cast<unsigned long long>(submits_),
                static_cast<unsigned long long>(submit_us_total_));
    return 0;
  }

 private:
  void accept_one(int lfd, int64_t now) {
    for (;;) {
      int fd = accept(lfd, nullptr, nullptr);
      if (fd < 0) return;
      fcntl(fd, F_SETFL, O_NONBLOCK);
      int one = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
      auto c = std::make_unique<Conn>();
      c->id = next_conn_id_++;
      c->fd = fd;
      c->orders = {args_.msg_burst, steady_us()};
      c->cancels = {args_.cancel_burst, steady_us()};
      fix::SessionConfig cfg;
      cfg.sender_comp_id = args_.comp_id;
      cfg.default_heartbeat_ms = args_.heartbeat_default_s * 1000;
      cfg.max_body_bytes = args_.max_msg_bytes;
      Conn* raw = c.get();
      c->session = std::make_unique<fix::Session>(cfg, now, [this, raw](const fix::Message& m) { on_app(*raw, m); });
      conns_.push_back(std::move(c));
      ++sessions_total_;
    }
  }

  // One bounded read per connection per poll pass. Every message turns into a
  // synchronous Submit, so draining a connection until a short read let one client
  // that keeps its socket full (pipelined orders) hold the poll thread indefinitely
  // and starve every other session. poll() is level-triggered: what is left is read
  // on the next pass, after every other ready connection has had its turn.
  static constexpr size_t kReadQuantum = 8192;  // ~40 NewOrderSingles

  void read_from(Conn& c, int64_t now) {
    char buf[kReadQuantum];
    ssize_t r = read(c.fd, buf, sizeof buf);
    if (r > 0) {
      c.session->on_bytes(std::string_view(buf, static_cast<size_t>(r)), now);
      pump(c);
    } else if (r == 0) {
      c.closing = true;
    } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
      c.closing = true;
    }
  }

  void pump(Conn& c) {
    if (c.session->has_outbound()) {
      c.wbuf += c.session->take_outbound();
      flush(c);
      if (c.wbuf.size() > args_.max_out_bytes && !c.closing) {
        std::fprintf(stderr, "session %s closed: %zu unread reply bytes (slow consumer)\n",
                     c.session->target_comp_id().c_str(), c.wbuf.size());
        ++slow_consumer_closes_;
        c.wbuf.clear();  // never going to be read; do not try to flush it on close
        c.closing = true;
      }
    }
  }

  void flush(Conn& c) {
    while (!c.wbuf.empty()) {
      ssize_t w = write(c.fd, c.wbuf.data(), c.wbuf.size());
      if (w > 0) {
        c.wbuf.erase(0, static_cast<size_t>(w));
      } else {
        if (w < 0 && errno != EAGAIN && errno != EWOULDBLOCK) c.closing = true;
        return;
      }
    }
  }

  AccountId account_for(Conn& c) {
    if (c.account) return c.account;
    const std::string& comp = c.session->target_comp_id();
    auto it = accounts_.find(comp);
    if (it == accounts_.end()) {
      AccountId a = explicit_account(comp);
      if (a == 0) a = kAllocatedBase + ++allocated_;
      it = accounts_.emplace(comp, a).first;
    }
    c.account = it->second;
    return c.account;
  }

  // "A<n>" with n in 1..65279 (the SDK's account range) trades as account n, so a
  // harness running FIX and gRPC clients side by side knows who is who. Any other
  // CompID gets an account above that range, in order of first logon.
  static AccountId explicit_account(const std::string& comp) {
    if (comp.size() < 2 || comp.size() > 6 || comp[0] != 'A') return 0;
    uint32_t n = 0;
    auto [p, ec] = std::from_chars(comp.data() + 1, comp.data() + comp.size(), n);
    if (ec != std::errc() || p != comp.data() + comp.size() || n == 0 || n >= kAllocatedBase) return 0;
    return n;
  }
  static constexpr AccountId kAllocatedBase = 0xFF00;

  uint64_t id_prefix() const { return 0xFF00 | args_.gateway_id; }
  OrderId alloc_id() { return (id_prefix() << 48) | ++id_counter_; }

  // ---- application layer -------------------------------------------------

  bool admit(Conn& c, std::string_view type) {
    if (type == msg::OrderCancelRequest) return c.cancels.take(args_.max_cancel_rate, args_.cancel_burst);
    return c.orders.take(args_.max_msg_rate, args_.msg_burst);
  }

  void on_app(Conn& c, const fix::Message& m) {
    std::string_view t = m.type();
    if (c.closing) return;  // slow consumer being dropped: do no more work for it
    if (!admit(c, t)) {
      fix::Message r;  // BusinessMessageReject; the message never reaches a shard
      r.set(tag::MsgType, "j");
      if (auto s = m.get_int(tag::MsgSeqNum)) r.set(tag::RefSeqNum, *s);
      r.set(tag::RefMsgType, t);
      if (m.has(tag::ClOrdID)) r.set(379, m.get_or(tag::ClOrdID));  // BusinessRejectRefID
      r.set(380, 0);  // Other
      r.set(tag::Text, "throttle limit exceeded");
      c.session->send_app(r, now_ms());
      ++throttle_rejects_;
      return;
    }
    if (t == msg::NewOrderSingle) return on_new(c, m);
    if (t == msg::OrderCancelRequest) return on_cancel(c, m);
    if (t == msg::OrderCancelReplaceRequest) return on_replace(c, m);
    fix::Message r;  // BusinessMessageReject
    r.set(tag::MsgType, "j");
    if (auto s = m.get_int(tag::MsgSeqNum)) r.set(tag::RefSeqNum, *s);
    r.set(tag::RefMsgType, t);
    r.set(380, 3);  // unsupported message type
    r.set(tag::Text, "unsupported message type");
    c.session->send_app(r, now_ms());
  }

  // Common ExecutionReport skeleton for an order we track.
  fix::Message er(const OrderRec& o, OrderId engine_id, char exec_type, char status) {
    fix::Message e;
    e.set(tag::MsgType, msg::ExecutionReport);
    e.set(tag::OrderID, static_cast<int64_t>(engine_id));
    e.set(tag::ClOrdID, o.cl_ord_id);
    e.set(tag::ExecID, static_cast<int64_t>(++exec_id_));
    e.set(tag::ExecType, exec_type);
    e.set(tag::OrdStatus, status);
    e.set(tag::Symbol, o.symbol_str);
    e.set(tag::Side, o.side == Side::Buy ? '1' : '2');
    e.set(tag::OrderQty, o.qty);
    e.set(tag::OrdType, o.ord_type);
    if (o.ord_type == '2') e.set(tag::Price, o.price);
    e.set(tag::TimeInForce, o.tif);
    e.set(tag::LeavesQty, std::max<Qty>(0, o.qty - o.cum));
    e.set(tag::CumQty, o.cum);
    e.set(tag::AvgPx, decimal(o.notional, o.cum));
    e.set(tag::TransactTime, fix::utc_timestamp(now_ms()));
    return e;
  }

  void send(Conn& c, fix::Message m) {
    c.session->send_app(std::move(m), now_ms());
    ++exec_reports_;
  }

  void reject_new(Conn& c, const fix::Message& in, int reason, std::string_view text) {
    fix::Message e;
    e.set(tag::MsgType, msg::ExecutionReport);
    e.set(tag::OrderID, "NONE");
    e.set(tag::ClOrdID, in.get_or(tag::ClOrdID));
    e.set(tag::ExecID, static_cast<int64_t>(++exec_id_));
    e.set(tag::ExecType, '8');
    e.set(tag::OrdStatus, '8');
    if (in.has(tag::Symbol)) e.set(tag::Symbol, in.get_or(tag::Symbol));
    if (in.has(tag::Side)) e.set(tag::Side, in.get_or(tag::Side));
    if (in.has(tag::OrderQty)) e.set(tag::OrderQty, in.get_or(tag::OrderQty));
    e.set(tag::LeavesQty, 0);
    e.set(tag::CumQty, 0);
    e.set(tag::AvgPx, 0);
    e.set(tag::OrdRejReason, reason);
    e.set(tag::Text, text);
    e.set(tag::TransactTime, fix::utc_timestamp(now_ms()));
    send(c, std::move(e));
  }

  void cancel_reject(Conn& c, const fix::Message& in, char response_to, int reason, std::string_view text,
                     std::string_view order_id = "NONE", char status = '8') {
    fix::Message r;
    r.set(tag::MsgType, msg::OrderCancelReject);
    r.set(tag::OrderID, order_id);
    r.set(tag::ClOrdID, in.get_or(tag::ClOrdID));
    r.set(tag::OrigClOrdID, in.get_or(tag::OrigClOrdID));
    r.set(tag::OrdStatus, status);
    r.set(tag::CxlRejResponseTo, response_to);
    r.set(tag::CxlRejReason, reason);
    r.set(tag::Text, text);
    r.set(tag::TransactTime, fix::utc_timestamp(now_ms()));
    c.session->send_app(std::move(r), now_ms());
    ++cancel_rejects_;
  }

  struct PendingReplace {
    OrderId old_id = 0, new_id = 0;
    std::string orig_cl;
  };
  // Poll thread only: cancels and replaces whose Submit ran out of its deadline, by the
  // order they act on, with a copy of the request so the late outcome is reported as the
  // response would have been.
  struct PendingX {
    MsgKind kind = MsgKind::Cancel;
    int conn_id = 0;
    fix::Message in;
    PendingReplace rep;
    bool seen = false;
  };

  enum class Sent { Ok, Failed, Unknown };

  // Failed: the shard did not apply it (refused, or unreachable). Unknown: the
  // deadline passed, and the shard may still have applied it or may yet apply it.
  Sent submit3(const Message& m, xv1::OrderResponse& resp) {
    xv1::OrderRequest req;
    req.set_kind(static_cast<xv1::OrderRequest::Kind>(m.kind));
    req.set_side(static_cast<xv1::OrderRequest::Side>(m.side));
    req.set_tif(static_cast<xv1::OrderRequest::Tif>(m.tif));
    req.set_symbol(m.symbol);
    req.set_order_id(m.order_id);
    req.set_orig_order_id(m.orig_order_id);
    req.set_account(m.account);
    req.set_price(m.price);
    req.set_qty(m.qty);
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(args_.submit_deadline_ms));
    // Blocking, inside the poll loop: every session's orders wait for this round trip.
    const auto s0 = std::chrono::steady_clock::now();
    // Test hook: every Submit takes this much longer, as on a starved machine.
    static const long test_delay_ms = [] {
      const char* d = std::getenv("FIX_GATEWAY_TEST_SUBMIT_DELAY_MS");
      return d ? std::atol(d) : 0L;
    }();
    if (test_delay_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(test_delay_ms));
    grpc::Status st = stubs_[m.symbol % stubs_.size()]->Submit(&ctx, req, &resp);
    const auto us =
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - s0).count();
    ++submits_;
    submit_us_total_ += static_cast<uint64_t>(us);
    submit_us_max_ = std::max<int64_t>(submit_us_max_, us);
    if (!st.ok()) {
      ++rpc_errors_;
      std::fprintf(stderr, "Submit to shard %zu failed: %s\n", m.symbol % stubs_.size(), st.error_message().c_str());
      return st.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED ? Sent::Unknown : Sent::Failed;
    }
    return Sent::Ok;
  }

  void watch_target(OrderId id, bool on) {  // a resting order a cancel or replace is about to hit
    std::lock_guard<std::mutex> lk(q_mu_);
    if (on) watch_x_.insert(id);
    else watch_x_.erase(id);
  }

  void on_new(Conn& c, const fix::Message& in) {
    std::string cl = std::string(in.get_or(tag::ClOrdID));
    if (cl.empty()) return reject_new(c, in, 99, "missing ClOrdID");
    if (c.cl_to_id.count(cl) || c.used_cl.count(cl)) return reject_new(c, in, 6, "duplicate ClOrdID");
    SymbolId sym;
    if (!parse_symbol(in.get_or(tag::Symbol), args_.symbols, sym)) return reject_new(c, in, 1, "unknown symbol");
    std::string_view side_s = in.get_or(tag::Side);
    if (side_s != "1" && side_s != "2") return reject_new(c, in, 99, "Side must be 1 or 2");
    auto qty = in.get_int(tag::OrderQty);
    if (!qty || *qty <= 0) return reject_new(c, in, 99, "OrderQty must be a positive integer");
    std::string_view ot = in.get_or(tag::OrdType, "2");
    if (ot != "1" && ot != "2") return reject_new(c, in, 99, "OrdType must be 1 (market) or 2 (limit)");
    Price price = 0;
    if (ot == "2") {
      auto p = in.get_int(tag::Price);
      if (!p || *p <= 0) return reject_new(c, in, 99, "limit order needs a positive integer Price");
      price = *p;
    }
    std::string_view tif_s = in.get_or(tag::TimeInForce, "0");
    TimeInForce tif;
    if (tif_s == "0" || tif_s == "1") tif = TimeInForce::GTC;
    else if (tif_s == "3") tif = TimeInForce::IOC;
    else return reject_new(c, in, 99, "TimeInForce must be 0, 1 or 3");

    OrderId id = alloc_id();
    OrderRec rec{c.id, cl, std::string(in.get_or(tag::Symbol)), sym, side_s == "1" ? Side::Buy : Side::Sell,
                 ot[0], tif_s[0], price, *qty};
    orders_[id] = rec;
    c.cl_to_id[cl] = id;
    c.used_cl.insert(cl);
    ++orders_total_;

    Message m{};
    m.kind = MsgKind::New;
    m.side = rec.side;
    m.tif = tif;
    m.symbol = sym;
    m.order_id = id;
    m.account = account_for(c);
    m.price = price;
    m.qty = *qty;
    xv1::OrderResponse resp;
    {  // watched before it can reach the shard, so no event of it can slip past the reader
      std::lock_guard<std::mutex> lk(q_mu_);
      watch_.insert(id);
    }
    Sent sent = submit3(m, resp);
    if (sent == Sent::Unknown) {
      // The shard may have it. Never reject (the client would re-send while the order
      // lives: two orders); answer PendingNew and resolve from the drop copy, which
      // carries this order's Accepted/Rejected/Trade/Cancelled events like any other.
      ++ambiguous_submits_;
      pending_[id] = Pending{shard_of(m), false};
      fix::Message e = er(rec, id, 'A', 'A');
      e.set(tag::Text, "shard did not answer in time; outcome follows");
      send(c, std::move(e));
      return;
    }
    {
      std::lock_guard<std::mutex> lk(q_mu_);
      watch_.erase(id);  // the response is the outcome; drain_drop_copy drops any copy
    }
    if (sent == Sent::Failed) {
      orders_.erase(id);
      c.cl_to_id.erase(cl);
      return reject_new(c, in, 99, "shard unavailable");
    }
    dispatch(resp, MsgKind::New, &in, &c, m);
  }

  // A PendingNew order the shard may not have yet: a cancel or replace sent now could
  // reach it first and be refused as an unknown order (which the reject path reports
  // as filled) while the order then goes live. Refuse it here instead; the client
  // retries once the order's outcome arrives.
  bool pending_new(OrderId id) const {
    auto p = pending_.find(id);
    return p != pending_.end() && !p->second.seen;
  }
  // The pending cancel or replace that `id` is the target of, or whose replacement it
  // is (a replace's new id is live in orders_ before the shard has applied it).
  const PendingX* pending_x_for(OrderId id) const {
    if (auto px = pending_x_.find(id); px != pending_x_.end()) return &px->second;
    if (auto r = rep_by_new_.find(id); r != rep_by_new_.end())
      if (auto px = pending_x_.find(r->second); px != pending_x_.end()) return &px->second;
    return nullptr;
  }

  void reject_pending(Conn& c, const fix::Message& in, char response_to, OrderId id) {
    ++pending_refusals_;
    cancel_reject(c, in, response_to, 99, "order is pending new; retry after its outcome", std::to_string(id), 'A');
  }

  // 102=3 (FIX: already in PendingCancel or PendingReplace), with that pending status.
  void reject_pending_x(Conn& c, const fix::Message& in, char response_to, OrderId id, const PendingX& px) {
    ++pending_x_refusals_;
    cancel_reject(c, in, response_to, 3, "order is pending cancel or replace", std::to_string(id),
                  px.kind == MsgKind::Cancel ? '6' : 'E');
  }

  void on_cancel(Conn& c, const fix::Message& in) {
    std::string orig = std::string(in.get_or(tag::OrigClOrdID));
    auto it = c.cl_to_id.find(orig);
    if (it == c.cl_to_id.end()) return cancel_reject(c, in, '1', 1, "unknown order");
    OrderId id = it->second;
    auto rit = orders_.find(id);
    if (rit == orders_.end()) return cancel_reject(c, in, '1', 1, "unknown order");
    if (pending_new(id)) return reject_pending(c, in, '1', id);
    if (const PendingX* px = pending_x_for(id)) return reject_pending_x(c, in, '1', id, *px);
    Message m{};
    m.kind = MsgKind::Cancel;
    m.symbol = rit->second.symbol;
    m.order_id = id;
    xv1::OrderResponse resp;
    watch_target(id, true);
    Sent sent = submit3(m, resp);
    if (sent == Sent::Unknown) {
      // The shard may cancel it yet: PendingCancel, and the drop copy's Cancelled (or a
      // fill that completes the order first) gives the outcome.
      ++ambiguous_cancels_;
      pending_x_[id] = PendingX{MsgKind::Cancel, c.id, in, {}, false};
      fix::Message e = er(rit->second, id, '6', '6');
      e.put(tag::ClOrdID, in.get_or(tag::ClOrdID));
      e.set(tag::OrigClOrdID, rit->second.cl_ord_id);
      e.set(tag::Text, "shard did not answer in time; outcome follows");
      send(c, std::move(e));
      return;
    }
    watch_target(id, false);
    if (sent == Sent::Failed) return cancel_reject(c, in, '1', 99, "shard unavailable", std::to_string(id));
    dispatch(resp, MsgKind::Cancel, &in, &c, m);
  }

  void on_replace(Conn& c, const fix::Message& in) {
    std::string orig = std::string(in.get_or(tag::OrigClOrdID));
    std::string cl = std::string(in.get_or(tag::ClOrdID));
    auto it = c.cl_to_id.find(orig);
    if (it == c.cl_to_id.end()) return cancel_reject(c, in, '2', 1, "unknown order");
    if (cl.empty() || c.cl_to_id.count(cl) || c.used_cl.count(cl))
      return cancel_reject(c, in, '2', 99, "ClOrdID missing or duplicate");
    OrderId old_id = it->second;
    auto rit = orders_.find(old_id);
    if (rit == orders_.end()) return cancel_reject(c, in, '2', 1, "unknown order");
    if (pending_new(old_id)) return reject_pending(c, in, '2', old_id);
    if (const PendingX* px = pending_x_for(old_id)) return reject_pending_x(c, in, '2', old_id, *px);
    const OrderRec& old = rit->second;
    auto qty = in.get_int(tag::OrderQty);
    auto price = in.get_int(tag::Price);
    if (!qty || *qty <= 0) return cancel_reject(c, in, '2', 99, "OrderQty must be a positive integer", std::to_string(old_id));
    if (!price || *price <= 0) return cancel_reject(c, in, '2', 99, "Price must be a positive integer", std::to_string(old_id));
    OrderId new_id = alloc_id();
    // Pre-register the new id so a Replaced event (and fills on it) resolve.
    OrderRec nrec = old;
    nrec.cl_ord_id = cl;
    nrec.price = *price;
    nrec.qty = *qty;
    pending_replace_ = {old_id, new_id, orig};
    orders_[new_id] = nrec;
    c.cl_to_id[cl] = new_id;
    c.used_cl.insert(cl);

    Message m{};
    m.kind = MsgKind::Replace;
    m.symbol = old.symbol;
    m.order_id = new_id;
    m.orig_order_id = old_id;
    m.price = *price;
    m.qty = *qty;
    xv1::OrderResponse resp;
    watch_target(old_id, true);
    {
      std::lock_guard<std::mutex> lk(q_mu_);
      watch_.insert(new_id);  // its Rejected, or its trades as the aggressor once re-entered
    }
    Sent sent = submit3(m, resp);
    if (sent == Sent::Unknown) {
      // PendingReplace; the drop copy's Replaced or Rejected (or a fill that completes
      // the old order first) gives the outcome, reported as the response would have been.
      ++ambiguous_replaces_;
      pending_x_[old_id] = PendingX{MsgKind::Replace, c.id, in, pending_replace_, false};
      rep_by_new_[new_id] = old_id;
      fix::Message e = er(orders_.at(old_id), old_id, 'E', 'E');
      e.put(tag::ClOrdID, cl);
      e.set(tag::OrigClOrdID, orig);
      e.set(tag::Text, "shard did not answer in time; outcome follows");
      send(c, std::move(e));
      return;
    }
    watch_target(old_id, false);
    {
      std::lock_guard<std::mutex> lk(q_mu_);
      watch_.erase(new_id);
    }
    if (sent == Sent::Failed) {
      orders_.erase(new_id);
      c.cl_to_id.erase(cl);
      return cancel_reject(c, in, '2', 99, "shard unavailable", std::to_string(old_id));
    }
    dispatch(resp, MsgKind::Replace, &in, &c, m);
  }

  Conn* conn_by_id(int id) {
    for (auto& c : conns_)
      if (c->id == id && !c->session->should_disconnect()) return c.get();
    return nullptr;
  }

  // Turn the engine's events into FIX messages. `in`/`c` are the request that
  // caused them (for reject attribution); fills may go to other sessions.
  void dispatch(const xv1::OrderResponse& resp, MsgKind kind, const fix::Message* in, Conn* c,
                const Message& req) {
    // A new order never rested before this response: nothing of it is in flight.
    sync_drop_copy(resp, shard_of(req), kind == MsgKind::New ? req.order_id : 0);
    for (const auto& ev : resp.events()) dispatch_event(ev, kind, in, c);
  }

  void dispatch_event(const xv1::Event& ev, MsgKind kind, const fix::Message* in, Conn* c) {
    {
      auto type = static_cast<EventType>(ev.type());
      switch (type) {
        case EventType::Accepted: {
          auto it = orders_.find(ev.id1());
          if (it == orders_.end()) break;
          if (Conn* oc = conn_by_id(it->second.conn_id)) send(*oc, er(it->second, ev.id1(), '0', '0'));
          break;
        }
        case EventType::Rejected: {
          auto reason = static_cast<RejectReason>(ev.aux());
          if (kind == MsgKind::New) {
            auto it = orders_.find(ev.id1());
            if (it != orders_.end()) {
              if (Conn* oc = conn_by_id(it->second.conn_id)) {
                fix::Message e = er(it->second, ev.id1(), '8', '8');
                e.put(tag::OrderID, "NONE");
                e.set(tag::OrdRejReason, ord_rej_reason(reason));
                e.set(tag::Text, reject_text(reason));
                send(*oc, std::move(e));
                oc->cl_to_id.erase(it->second.cl_ord_id);
              }
              orders_.erase(it);
            }
          } else if (c && in) {
            if (kind == MsgKind::Replace) {
              orders_.erase(pending_replace_.new_id);
              c->cl_to_id.erase(std::string(in->get_or(tag::ClOrdID)));
            }
            // UnknownOrder here means it filled or was cancelled between our
            // map lookup and the engine; report it as such.
            char status = reason == RejectReason::UnknownOrder ? '2' : '0';
            cancel_reject(*c, *in, kind == MsgKind::Cancel ? '1' : '2', reason == RejectReason::UnknownOrder ? 1 : 99,
                          reject_text(reason), std::to_string(kind == MsgKind::Cancel ? ev.id1() : pending_replace_.old_id),
                          status);
          }
          break;
        }
        case EventType::Trade: {
          for (OrderId id : {ev.id1(), ev.id2()}) report_fill(id, ev.price(), ev.qty());
          break;
        }
        case EventType::Cancelled: {
          auto it = orders_.find(ev.id1());
          if (it == orders_.end()) break;
          OrderRec& o = it->second;
          auto reason = static_cast<CancelReason>(ev.aux());
          if (Conn* oc = conn_by_id(o.conn_id)) {
            fix::Message e = er(o, ev.id1(), '4', '4');
            e.put(tag::LeavesQty, 0);
            if (reason == CancelReason::User && kind == MsgKind::Cancel && in) {
              e.put(tag::ClOrdID, in->get_or(tag::ClOrdID));
              e.set(tag::OrigClOrdID, o.cl_ord_id);
            } else if (reason != CancelReason::User) {
              e.set(tag::Text, cancel_text(reason));
            }
            send(*oc, std::move(e));
            oc->cl_to_id.erase(o.cl_ord_id);
          }
          orders_.erase(it);
          break;
        }
        case EventType::Replaced: {
          auto nit = orders_.find(ev.id2());
          auto oit = orders_.find(ev.id1());
          if (nit == orders_.end()) break;
          OrderRec& n = nit->second;
          if (oit != orders_.end()) {
            n.cum = oit->second.cum;
            n.notional = oit->second.notional;
          }
          n.price = ev.price();
          n.qty = ev.qty();
          if (Conn* oc = conn_by_id(n.conn_id)) {
            fix::Message e = er(n, ev.id2(), '5', n.cum > 0 ? '1' : '0');
            e.set(tag::OrigClOrdID, pending_replace_.orig_cl);
            send(*oc, std::move(e));
            oc->cl_to_id.erase(pending_replace_.orig_cl);
          }
          if (oit != orders_.end()) orders_.erase(oit);
          break;
        }
        case EventType::Status:  // the answer to a query, read where it was sent
          break;
      }
    }
  }

  size_t shard_of(const Message& m) const { return m.symbol % stubs_.size(); }

  // A resting order of ours can be filled by another front end (drop copy, async) and
  // then cancelled or replaced by us (Submit response, sync). The Cancelled/Replaced
  // event erases the order here, so a fill with a lower seq still in flight on the
  // drop copy would find no order and never be reported. Before handling such an
  // event, wait until this shard's drop copy has passed its seq (the stream carries
  // every event of the shard in seq order, including that one), then drain it.
  void sync_drop_copy(const xv1::OrderResponse& resp, size_t shard, OrderId fresh) {
    uint64_t need = 0;
    for (const auto& ev : resp.events()) {
      auto type = static_cast<EventType>(ev.type());
      if (type != EventType::Cancelled && type != EventType::Replaced) continue;
      if (ev.id1() == fresh || !orders_.count(ev.id1())) continue;
      need = std::max<uint64_t>(need, ev.seq());
    }
    if (need == 0) return;
    const int64_t w0 = now_ms();
    {
      std::unique_lock<std::mutex> lk(q_mu_);
      size_drop_copy_state();
      // A stream that is down never catches up: don't stall every session on it
      // (fills during the gap are lost either way; see drop_copy_reconnects).
      q_cv_.wait_for(lk, std::chrono::milliseconds(500),
                     [&] { return last_seq_[shard] >= need || !stream_up_[shard]; });
      if (last_seq_[shard] < need) ++drop_copy_sync_timeouts_;  // down or slow: a fill may go unreported
    }
    const int64_t waited = now_ms() - w0;
    ++sync_waits_;
    sync_wait_ms_total_ += static_cast<uint64_t>(waited);
    sync_wait_ms_max_ = std::max(sync_wait_ms_max_, waited);
    drain_drop_copy();
  }

  void size_drop_copy_state() {  // caller holds q_mu_
    if (last_seq_.size() < args_.targets.size()) {
      last_seq_.resize(args_.targets.size(), 0);
      stream_up_.resize(args_.targets.size(), 0);
    }
  }

  void report_fill(OrderId id, int64_t price, int64_t qty) {
    auto it = orders_.find(id);
    if (it == orders_.end()) return;
    OrderRec& o = it->second;
    o.cum += qty;
    o.notional += price * qty;
    bool done = o.cum >= o.qty;
    if (Conn* oc = conn_by_id(o.conn_id)) {
      fix::Message e = er(o, id, 'F', done ? '2' : '1');
      e.set(tag::LastQty, qty);
      e.set(tag::LastPx, price);
      send(*oc, std::move(e));
      if (done) oc->cl_to_id.erase(o.cl_ord_id);
    }
    if (done) {
      orders_.erase(it);
      resolve_too_late(id, '2');
    }
  }

  // A cancel or replace still pending on an order that is gone: it can no longer apply.
  void resolve_too_late(OrderId old_id, char status) {
    auto px = pending_x_.find(old_id);
    if (px == pending_x_.end() || px->second.seen) return;
    PendingX p = std::move(px->second);
    pending_x_.erase(px);
    ++pending_x_too_late_;
    Conn* c = conn_by_id(p.conn_id);
    if (c)
      cancel_reject(*c, p.in, p.kind == MsgKind::Cancel ? '1' : '2', 0, "too late: the order is already done",
                    std::to_string(old_id), status);
    if (p.kind == MsgKind::Replace) drop_replacement(p, c);
    watch_target(old_id, false);
  }

  void drop_replacement(const PendingX& p, Conn* c) {  // the replace never applied
    orders_.erase(p.rep.new_id);
    rep_by_new_.erase(p.rep.new_id);
    if (c) c->cl_to_id.erase(std::string(p.in.get_or(tag::ClOrdID)));
    std::lock_guard<std::mutex> lk(q_mu_);
    watch_.erase(p.rep.new_id);
  }

  bool ours(OrderId id) const { return (id >> 48) == id_prefix(); }

  // Drop copy: one shard's SubscribeExecutions (all accounts). Trades whose maker is
  // one of our orders and whose aggressor is not go to the poll thread; everything
  // else reaches FIX sessions through the Submit responses.
  void reader(size_t shard) {
    bool first = true;
    // Test hook: hold every (re)subscription between the stop check and the context
    // registration, so a test can stop the gateway inside that window.
    const char* hold = std::getenv("FIX_GATEWAY_TEST_REGISTER_DELAY_MS");
    const long hold_ms = hold ? std::atol(hold) : 0;
    // Test hook: deliver each batch that carries a trade late, so our own Submit
    // responses (a cancel, say) overtake drop-copy fills sequenced before them.
    const char* lag = std::getenv("FIX_GATEWAY_TEST_DROP_COPY_DELAY_MS");
    const long lag_ms = lag ? std::atol(lag) : 0;
    while (!stop_readers_) {
      if (hold_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(hold_ms));
      grpc::ClientContext ctx;
      {
        std::lock_guard<std::mutex> lk(q_mu_);
        if (reader_ctx_.size() < args_.targets.size()) reader_ctx_.resize(args_.targets.size(), nullptr);
        reader_ctx_[shard] = &ctx;
        // a restarted shard with a fresh log starts its seq again from 1
        size_drop_copy_state();
        last_seq_[shard] = 0;
        // run() may have set the flag and cancelled the registered contexts between our
        // loop check and this registration; cancel our own so Read returns and join() does
        // not hang (TryCancel before the call starts cancels it when it starts)
        if (stop_readers_) ctx.TryCancel();
      }
      xv1::ExecutionRequest req;
      auto stream = stubs_[shard]->SubscribeExecutions(&ctx, req);
      xv1::ExecutionBatch batch;
      while (!stop_readers_ && stream->Read(&batch)) {
        if (lag_ms > 0 && std::any_of(batch.events().begin(), batch.events().end(), [](const xv1::Event& e) {
              return static_cast<EventType>(e.type()) == EventType::Trade;
            }))
          std::this_thread::sleep_for(std::chrono::milliseconds(lag_ms));
        uint64_t max_seq = 0;
        std::lock_guard<std::mutex> lk(q_mu_);
        size_t before = q_.size();
        for (const auto& ev : batch.events()) {
          max_seq = std::max<uint64_t>(max_seq, ev.seq());
          if (maker_fill(ev) || watched(ev)) q_.push_back(ev);
        }
        stream_up_[shard] = 1;
        if (max_seq > last_seq_[shard]) {
          last_seq_[shard] = max_seq;
          q_cv_.notify_all();
        }
        if (first) {
          first = false;
          ++subscribed_;
          q_cv_.notify_all();
        }
        if (q_.size() != before) {
          char c = 1;
          (void)!write(wake_fd_, &c, 1);
        }
      }
      grpc::Status st = stream->Finish();
      {
        std::lock_guard<std::mutex> lk(q_mu_);
        reader_ctx_[shard] = nullptr;
        stream_up_[shard] = 0;
        q_cv_.notify_all();  // release a dispatch waiting on this stream
      }
      if (stop_readers_) break;
      ++drop_copy_reconnects_;  // fills on our resting orders during the gap are not reported
      std::fprintf(stderr, "fix_gateway: execution stream from shard %zu ended (%s); resubscribing\n", shard,
                   st.error_message().c_str());
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
  }

  // A fill on a resting order of ours by someone else's aggressor.
  bool maker_fill(const xv1::Event& ev) const {
    return static_cast<EventType>(ev.type()) == EventType::Trade && ours(ev.id1()) && !ours(ev.id2());
  }

  // An event of a new order's own processing whose Submit outcome is (or may become)
  // unknown: its Accepted/Rejected, its trades as the aggressor, its IOC or market
  // remainder cancelled. Later events of a resting order (fills as maker, a user
  // cancel, a replace) never match, so they are not reported twice. Caller holds q_mu_.
  // Also the Cancelled/Replaced of a resting order a cancel or replace is aimed at
  // (`watch_x_`); a replace's Rejected and re-entry trades carry its new id (`watch_`).
  bool watched(const xv1::Event& ev) const {
    if (watch_.empty() && watch_x_.empty()) return false;
    switch (static_cast<EventType>(ev.type())) {
      case EventType::Accepted:
      case EventType::Rejected:
        return watch_.count(ev.id1()) > 0;
      case EventType::Trade:
        return watch_.count(ev.id2()) > 0;
      case EventType::Cancelled: {
        auto r = static_cast<CancelReason>(ev.aux());
        if ((r == CancelReason::Ioc || r == CancelReason::MarketRemainder) && watch_.count(ev.id1()) > 0) return true;
        return watch_x_.count(ev.id1()) > 0;
      }
      case EventType::Replaced:
        return watch_x_.count(ev.id1()) > 0;
      default:
        return false;
    }
  }

  void drain_drop_copy() {
    std::deque<xv1::Event> q;
    {
      std::lock_guard<std::mutex> lk(q_mu_);
      q.swap(q_);
    }
    for (const auto& ev : q) {
      if (maker_fill(ev)) {
        ++drop_copy_fills_;
        report_fill(ev.id1(), ev.price(), ev.qty());
        continue;
      }
      auto type = static_cast<EventType>(ev.type());
      if (resolve_target(ev, type)) continue;
      if (type == EventType::Replaced) continue;  // its replace answered: the response had it
      if (type == EventType::Cancelled) {
        auto r = static_cast<CancelReason>(ev.aux());
        if (r != CancelReason::Ioc && r != CancelReason::MarketRemainder) continue;  // ditto, a cancel
      }
      // An order whose Submit answered: the response already carried this event.
      OrderId x = type == EventType::Trade ? ev.id2() : ev.id1();
      auto pit = pending_.find(x);
      if (pit == pending_.end()) continue;
      if (!pit->second.seen) {
        pit->second.seen = true;
        ++pending_resolved_;
      }
      dispatch_event(ev, MsgKind::New, nullptr, nullptr);
    }
    // Stop watching orders that are gone (filled, cancelled, rejected, session closed).
    // A resting one stays watched; none of its later events match `watched`.
    for (auto it = pending_.begin(); it != pending_.end();) {
      if (orders_.count(it->first)) {
        ++it;
        continue;
      }
      if (!it->second.seen) ++pending_dropped_;  // its session went away first
      {
        std::lock_guard<std::mutex> lk(q_mu_);
        watch_.erase(it->first);
      }
      it = pending_.erase(it);
    }
    // A pending cancel/replace whose order went away other than by a fill (a fill
    // resolves it in report_fill): cancelled by the venue, or its session closed.
    for (auto it = pending_x_.begin(); it != pending_x_.end();) {
      OrderId old_id = it->first;
      ++it;
      if (!orders_.count(old_id)) resolve_too_late(old_id, '4');
    }
    // A replaced order that rests (or is gone) no longer needs its re-entry watched.
    for (auto it = rep_by_new_.begin(); it != rep_by_new_.end();) {
      if (pending_x_.count(it->second) || orders_.count(it->first)) {
        ++it;
        continue;
      }
      {
        std::lock_guard<std::mutex> lk(q_mu_);
        watch_.erase(it->first);
      }
      it = rep_by_new_.erase(it);
    }
  }

  // The outcome of a cancel or replace whose Submit timed out: its target's Cancelled
  // or Replaced, the replace's Rejected, or the replacement's trades as the aggressor.
  // Reported exactly as the Submit response would have been. False: not one of ours.
  bool resolve_target(const xv1::Event& ev, EventType type) {
    if (pending_x_.empty() && rep_by_new_.empty()) return false;
    OrderId old_id = 0;
    if (type == EventType::Cancelled || type == EventType::Replaced) {
      old_id = ev.id1();
    } else if (type == EventType::Rejected || type == EventType::Trade) {
      auto r = rep_by_new_.find(type == EventType::Trade ? ev.id2() : ev.id1());
      if (r == rep_by_new_.end()) return false;
      if (type == EventType::Trade) {  // the re-entered order crossed: report both sides
        dispatch_event(ev, MsgKind::Replace, nullptr, nullptr);
        return true;
      }
      old_id = r->second;
    }
    auto px = pending_x_.find(old_id);
    if (px == pending_x_.end() || px->second.seen) return false;
    px->second.seen = true;
    PendingX p = std::move(px->second);
    // The venue cancelled the old order first (self-trade): the replace cannot apply.
    const bool too_late = p.kind == MsgKind::Replace && type == EventType::Cancelled;
    ++(too_late ? pending_x_too_late_ : pending_x_resolved_);
    pending_x_.erase(px);
    watch_target(old_id, false);
    Conn* c = conn_by_id(p.conn_id);
    pending_replace_ = p.rep;
    dispatch_event(ev, p.kind, &p.in, c);
    if (too_late && c)
      cancel_reject(*c, p.in, '2', 0, "too late: the order is already done", std::to_string(old_id), '4');
    if (p.kind == MsgKind::Replace && type != EventType::Replaced) drop_replacement(p, c);
    return true;
  }

  PendingReplace pending_replace_;

  Args args_;
  std::vector<std::unique_ptr<xv1::Exchange::Stub>> stubs_;
  std::vector<std::unique_ptr<Conn>> conns_;
  std::unordered_map<OrderId, OrderRec> orders_;
  std::unordered_map<std::string, AccountId> accounts_;
  AccountId allocated_ = 0;
  int next_conn_id_ = 1;
  uint64_t id_counter_ = 0, exec_id_ = 0;
  uint64_t sessions_total_ = 0, orders_total_ = 0, exec_reports_ = 0, cancel_rejects_ = 0, rpc_errors_ = 0;
  uint64_t throttle_rejects_ = 0, slow_consumer_closes_ = 0;
  // Drop copy readers -> poll thread.
  std::vector<std::thread> readers_;
  std::vector<grpc::ClientContext*> reader_ctx_;
  std::mutex q_mu_;
  std::condition_variable q_cv_;
  std::deque<xv1::Event> q_;               // maker fills and watched events, in stream order
  std::unordered_set<OrderId> watch_;      // new orders whose drop-copy events we keep
  // Poll thread only: new orders whose Submit ran out of its deadline.
  struct Pending {
    size_t shard = 0;
    bool seen = false;  // the drop copy has delivered one of its events
  };
  std::unordered_map<OrderId, Pending> pending_;
  uint64_t ambiguous_submits_ = 0, pending_resolved_ = 0, pending_dropped_ = 0, pending_refusals_ = 0;
  std::unordered_set<OrderId> watch_x_;  // under q_mu_: resting orders a cancel/replace is aimed at
  // Poll thread only: by the order a timed-out cancel/replace acts on (PendingX above).
  std::unordered_map<OrderId, PendingX> pending_x_;
  std::unordered_map<OrderId, OrderId> rep_by_new_;  // replacement id -> the order it replaces
  uint64_t ambiguous_cancels_ = 0, ambiguous_replaces_ = 0, pending_x_resolved_ = 0, pending_x_too_late_ = 0,
           pending_x_refusals_ = 0;
  size_t subscribed_ = 0;
  int wake_fd_ = -1;
  std::atomic<bool> stop_readers_{false};
  std::atomic<uint64_t> drop_copy_reconnects_{0};
  uint64_t drop_copy_fills_ = 0;
  std::vector<uint64_t> last_seq_;  // per shard: highest event seq the drop copy has delivered
  std::vector<char> stream_up_;     // per shard: the current subscription has delivered a batch
  uint64_t drop_copy_sync_timeouts_ = 0;
  uint64_t sync_waits_ = 0, sync_wait_ms_total_ = 0;
  int64_t sync_wait_ms_max_ = 0;  // per 10 s stats window
  uint64_t submits_ = 0, submit_us_total_ = 0;  // blocking Submit round trips, cumulative
  int64_t submit_us_max_ = 0;                   // per 10 s stats window
  size_t rr_start_ = 0;         // the connection that reads first in the next pass
  uint64_t budget_cutoffs_ = 0;  // passes that stopped reading at --pass-budget-ms
};

}  // namespace

int main(int argc, char** argv) {
  exchange::net::poll_client_channels_often();  // before gRPC initializes
  Args a = parse_args(argc, argv);
  signal(SIGINT, on_signal);
  signal(SIGTERM, on_signal);
  signal(SIGPIPE, SIG_IGN);
  Gateway g(a);
  return g.run();
}
