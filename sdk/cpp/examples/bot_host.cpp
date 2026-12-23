// sdk_bot_host: several competition bots in one compiled process, the C++
// twin of `python -m exchange_sdk.botproc --kind host` (sdk/python).
//
//   sdk_bot_host --targets h:p,h:p --symbols 8 --seconds 630 --day 0
//       --group '[{"kind": "mm", "account": 1001, "seed": 10010}, ...]'
//       --md grpc|ws --ws ws://127.0.0.1:8080/ --rate-limit 1000 --tick-ms 50 --out DIR
//       [--fix 127.0.0.1:9878]
//   (one command line; no trailing backslashes here, GCC reads them as -Wcomment)
//
// Same participant, same report: the strategies, Account bookkeeping and book
// are ports of the Python ones (exchange_sdk/bot_core.h); each member writes
// DIR/<account>.json with the fields botproc's host mode writes, plus
// "host_impl": "cpp". The process shape differs where that is the point:
//   - one market data feed per shard (or one websocket) for the whole group,
//   - one drop-copy stream per shard carrying every member's account (the
//     server routes each event to it once; it goes to every hosted account the
//     event's order ids name), instead of one stream per bot per shard,
//   - one gRPC channel per shard shared by every member.
// Each bot still runs its ticks on its own thread and blocks on its own
// Submit calls, so a slow order holds up only that bot, as in Python.
//
// Order entry follows the Python ExchangeClient: each attempt has a 0.5 s
// deadline inside a 2 s budget; UNAVAILABLE is retried within the budget, any
// other failure ends the call. A New whose call failed has an unknown outcome:
// it stays open as pending until the drop copy settles it or 6 s pass.
// Start and end are gated on drop-copy heartbeats (empty batches): trading
// starts once every shard's stream has delivered one, and the results are
// read once each has delivered two after the last bot stopped.
//
// FIX members (kinds `fix` and `badfix`, which need --fix host:port) are ports of
// botproc.py's FixTrader and run_badfix: each runs on its own thread over its own
// FIX session (exchange_sdk/fix_client.h, CompID A<account>), and a `fix` trader
// reads the group's websocket books, so a group with one needs --md ws. They
// write botproc's FIX result shapes. A group may mix them with gRPC kinds; the
// drop copy carries only the gRPC members' accounts (FIX fills come back as
// ExecutionReports).
//
// SIGTERM ends the day early: every bot cancels its orders and reports.
//
// A day in parts (compete-week --parts, sdk/python/exchange_sdk/compete_carry.py):
// --part K moves the order ids into part K's range, --keep-orders stops the gRPC
// bots without cancelling (a part before the day's last), --adopt FILE gives each
// member the orders, position and cash its account carries in, before the drop copy
// starts, and --sync DIR is the part barrier: write DIR/ready.<pid> once the drop
// copy is subscribed and trade only after DIR/go exists; after a SIGTERM, once the
// bots have stopped, write DIR/stopped.<pid> and drain only after DIR/drain exists.
#include <arpa/inet.h>
#include <grpcpp/grpcpp.h>
#include <netdb.h>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <deque>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <regex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange_sdk/bot_core.h"
#include "exchange_sdk/client.h"
#include "exchange_sdk/fix_bot.h"
#include "exchange_sdk/fix_client.h"

using namespace exchange_sdk;
using namespace exchange_sdk::bots;
using Clock = std::chrono::steady_clock;

namespace {

std::atomic<bool> g_term{false};
void on_term(int) { g_term.store(true); }

double now_s() { return std::chrono::duration<double>(Clock::now().time_since_epoch()).count(); }

// The part barrier (--sync DIR): write DIR/<mine>.<pid>, then wait for DIR/<theirs>.
// Returns the seconds waited, or -1 after `timeout_s` without it.
double sync_step(const std::string& dir, const char* mine, const char* theirs, double timeout_s) {
  {
    std::ofstream(dir + "/" + mine + "." + std::to_string(::getpid()));
  }
  const std::string path = dir + "/" + theirs;
  const double t0 = now_s();
  struct stat st{};
  while (::stat(path.c_str(), &st) != 0) {
    if (now_s() - t0 > timeout_s) return -1;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  return now_s() - t0;
}

// The adopt file (compete_carry.write_adopt): "O account id symbol side price qty filled"
// and "P account symbol position cash" lines.
struct Carried {
  std::vector<OpenOrder> open;
  std::map<SymbolId, int64_t> position, cash;
};
std::map<AccountId, Carried> read_adopt(const std::string& path) {
  std::ifstream f(path);
  if (!f) throw std::invalid_argument("cannot read --adopt " + path);
  std::map<AccountId, Carried> out;
  std::string line;
  while (std::getline(f, line)) {
    if (line.empty()) continue;
    std::istringstream is(line);
    std::string tag;
    unsigned long long acct = 0;
    is >> tag >> acct;
    auto& c = out[static_cast<AccountId>(acct)];
    if (tag == "O") {
      unsigned long long id = 0, sym = 0, side = 0;
      long long px = 0, qty = 0, filled = 0;
      is >> id >> sym >> side >> px >> qty >> filled;
      if (!is || side > 1) throw std::invalid_argument("bad --adopt line: " + line);
      c.open.push_back(OpenOrder{static_cast<OrderId>(id), static_cast<SymbolId>(sym),
                                 side == 0 ? Side::Buy : Side::Sell, static_cast<Price>(px),
                                 static_cast<Qty>(qty), static_cast<Qty>(filled)});
    } else if (tag == "P") {
      unsigned long long sym = 0;
      long long pos = 0, cash = 0;
      is >> sym >> pos >> cash;
      if (!is) throw std::invalid_argument("bad --adopt line: " + line);
      c.position[static_cast<SymbolId>(sym)] = pos;
      c.cash[static_cast<SymbolId>(sym)] = cash;
    } else {
      throw std::invalid_argument("bad --adopt line: " + line);
    }
  }
  return out;
}

struct Args {
  std::vector<std::string> targets;
  uint32_t symbols = 8;
  double seconds = 30;
  uint64_t day = 0;
  uint64_t part = 0;  // part of the day (--parts): order ids and nothing else
  bool keep_orders = false;
  std::string sync;   // part barrier directory
  std::string adopt;  // carried orders, positions and cash (compete_carry.write_adopt)
  int rate_limit = 200;
  int tick_ms = 0;
  double badfix_delay_s = 0;  // badfix members wait this long (or the day) before their cases
  std::string md = "grpc";
  std::string ws;
  std::string fix;  // host:port of fix_gateway, for fix and badfix members
  std::string group;
  std::string out;
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: sdk_bot_host --targets h:p[,h:p...] --group JSON --out DIR [--symbols N] "
               "[--seconds S] "
               "[--day D] [--rate-limit R] [--tick-ms T] [--badfix-delay-s S] [--md grpc|ws] [--ws "
               "ws://host:port/] [--fix host:port]\n"
               "       [--part K] [--keep-orders] [--sync DIR] [--adopt FILE]\n");
  std::exit(2);
}

std::vector<std::string> split(const std::string& s, char c) {
  std::vector<std::string> out;
  size_t p = 0;
  while (p <= s.size()) {
    size_t e = s.find(c, p);
    if (e == std::string::npos) e = s.size();
    if (e > p) out.push_back(s.substr(p, e - p));
    p = e + 1;
  }
  return out;
}

Args parse(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string k = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) usage();
      return argv[++i];
    };
    if (k == "--targets")
      a.targets = split(next(), ',');
    else if (k == "--symbols")
      a.symbols = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (k == "--seconds")
      a.seconds = std::atof(next().c_str());
    else if (k == "--day")
      a.day = std::strtoull(next().c_str(), nullptr, 10);
    else if (k == "--part")
      a.part = std::strtoull(next().c_str(), nullptr, 10);
    else if (k == "--keep-orders")
      a.keep_orders = true;
    else if (k == "--sync")
      a.sync = next();
    else if (k == "--adopt")
      a.adopt = next();
    else if (k == "--rate-limit")
      a.rate_limit = std::atoi(next().c_str());
    else if (k == "--tick-ms")
      a.tick_ms = std::atoi(next().c_str());
    else if (k == "--badfix-delay-s")
      a.badfix_delay_s = std::atof(next().c_str());
    else if (k == "--md")
      a.md = next();
    else if (k == "--ws")
      a.ws = next();
    else if (k == "--fix")
      a.fix = next();
    else if (k == "--group")
      a.group = next();
    else if (k == "--out")
      a.out = next();
    else
      usage();
  }
  if (a.targets.empty() || a.group.empty() || a.out.empty() || a.symbols == 0) usage();
  if (a.md != "grpc" && a.md != "ws") usage();
  if (a.day > 255 || a.part > 3) usage();  // ids: day in bits 40..47, part in 38..39
  if (!(a.badfix_delay_s >= 0) || std::isinf(a.badfix_delay_s)) usage();  // nan fails the first test
  if (a.md == "ws" && a.ws.empty()) usage();
  for (const auto& t : a.targets)
    if (t.find('|') != std::string::npos) {
      std::fprintf(stderr, "sdk_bot_host: replica groups (a|b|c) are not supported; give one address per shard\n");
      std::exit(2);
    }
  return a;
}

struct Member {
  std::string kind;
  AccountId account;
  uint64_t seed;
  int tick_ms = 0;  // this member's decision interval (think time); 0 = --tick-ms, then the bot's own
};

// The orchestrator's json.dumps of [{"kind": ..., "account": ..., "seed": ..., "tick_ms": ...}]
// ("tick_ms" optional).
std::vector<Member> parse_group(const std::string& s) {
  std::vector<Member> out;
  static const std::regex obj(R"(\{[^}]*\})");
  for (auto it = std::sregex_iterator(s.begin(), s.end(), obj); it != std::sregex_iterator(); ++it) {
    const std::string o = it->str();
    Member m{std::string(detail::json_field(o, "kind")), static_cast<AccountId>(detail::json_int(o, "account")),
             static_cast<uint64_t>(detail::json_int(o, "seed")), static_cast<int>(detail::json_int(o, "tick_ms", 0))};
    if (m.kind.empty() || m.account == 0 || m.tick_ms < 0) throw std::invalid_argument("bad group member: " + o);
    out.push_back(m);
  }
  if (out.empty()) throw std::invalid_argument("empty group");
  return out;
}

std::string json_escape(const std::string& s) {
  std::string o;
  for (char c : s) {
    if (c == '"' || c == '\\') {
      o += '\\';
      o += c;
    } else if (static_cast<unsigned char>(c) < 0x20) {
      char b[8];
      std::snprintf(b, sizeof b, "\\u%04x", static_cast<unsigned>(static_cast<unsigned char>(c)));
      o += b;
    } else {
      o += c;
    }
  }
  return o;
}

// -- shared venue state ---------------------------------------------------------
struct Venue {
  std::vector<std::unique_ptr<xv1::Exchange::Stub>> stubs;  // one per shard, shared by every bot
  std::vector<std::shared_ptr<grpc::Channel>> channels;
  std::mutex books_mu;
  std::vector<L2Book> books;
  std::atomic<uint64_t> md_updates{0};
  std::atomic<bool> md_dropped{false};
  std::atomic<bool> stopping{false};
  std::atomic<bool> trading{false};  // bot threads running: a drop-copy gap may now lose events
  std::atomic<uint64_t> md_reconnects{0}, exec_reconnects{0};

  size_t shard_of(SymbolId s) const { return s % stubs.size(); }

  L2Book book(SymbolId s) {
    std::lock_guard<std::mutex> lk(books_mu);
    if (s >= books.size()) return L2Book{s, {}, {}, {}, 0, 0};
    return books[s];
  }
  std::map<SymbolId, double> marks() {
    std::lock_guard<std::mutex> lk(books_mu);
    std::map<SymbolId, double> out;
    for (const auto& b : books) {
      if (auto m = b.mid())
        out[b.symbol] = *m;
      else if (b.last_trade_px)
        out[b.symbol] = static_cast<double>(*b.last_trade_px);
    }
    return out;
  }
};

// -- one bot's view: OrderCtx (bot_core.h) over the shared venue -------------
class HostCtx final : public OrderCtx {
 public:
  HostCtx(Venue& v, AccountId account, uint64_t id_base, int rate_limit)
      : OrderCtx(account, id_base, rate_limit), v_(v) {
    now = now_s();
  }

  L2Book book(SymbolId s) override { return v_.book(s); }

  uint64_t ticks = 0;  // on_tick calls so far (bot_thread only; read after it is joined)
  // What --adopt gave this account, read back from its state right after adopting
  // (JSON; the harness compares it with the carry): open orders, their remaining
  // quantity, the position.
  std::string adopted = "null";

 private:
  static std::string code_name(grpc::StatusCode c) {
    switch (c) {
      case grpc::StatusCode::DEADLINE_EXCEEDED:
        return "DEADLINE_EXCEEDED";
      case grpc::StatusCode::UNAVAILABLE:
        return "UNAVAILABLE";
      case grpc::StatusCode::CANCELLED:
        return "CANCELLED";
      default:
        return "code " + std::to_string(static_cast<int>(c));
    }
  }

  // Per attempt 0.5 s, 2 s in all; UNAVAILABLE retried within the budget. Any
  // failure leaves the outcome unknown: a deadline may have been applied.
  std::vector<Event> submit(const OrderMsg& m) override {
    xv1::OrderRequest r;
    r.set_symbol(m.symbol);
    r.set_order_id(m.order_id);
    if (m.kind == OrderMsg::New) {
      r.set_kind(xv1::OrderRequest::NEW);
      r.set_side(m.side == Side::Buy ? xv1::OrderRequest::BUY : xv1::OrderRequest::SELL);
      r.set_tif(m.tif == TimeInForce::GTC ? xv1::OrderRequest::GTC : xv1::OrderRequest::IOC);
      r.set_account(m.account);
      r.set_price(m.price);
      r.set_qty(m.qty);
    } else {
      r.set_kind(xv1::OrderRequest::CANCEL);
    }
    auto* stub = v_.stubs[v_.shard_of(m.symbol)].get();
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    for (int attempt = 1;; ++attempt) {
      auto left = deadline - Clock::now();
      auto per = std::clamp<Clock::duration>(left, std::chrono::milliseconds(50), std::chrono::milliseconds(500));
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::duration_cast<std::chrono::system_clock::duration>(per));
      xv1::OrderResponse resp;
      grpc::Status st = stub->Submit(&ctx, r, &resp);
      if (st.ok()) {
        std::vector<Event> out;
        out.reserve(static_cast<size_t>(resp.events_size()));
        for (const auto& e : resp.events()) out.push_back(from_proto(e));
        return out;
      }
      const auto code = st.error_code();
      if (code != grpc::StatusCode::UNAVAILABLE || Clock::now() >= deadline) throw OutcomeUnknown(code_name(code));
      std::this_thread::sleep_for(std::chrono::microseconds(std::min(50'000, 2'000 * attempt)));
    }
  }

  Venue& v_;
};

// -- market data: gRPC stream per shard -----------------------------------------
// One server stream's current context, so the main thread can cancel whichever
// attempt is running. A stream that ends is resubscribed until the host stops:
// at start 13 hosts and the Python bots all connect at once, and a stream whose
// first connect failed used to end at once and never come back (ladder run
// 47609339330, 100 bots: one host lost shard 1's feed and drop copy).
struct StreamSlot {
  std::mutex mu;
  grpc::ClientContext* cur = nullptr;
  bool cancelled = false;

  // Registers ctx as the running attempt; false once the host is stopping.
  bool begin(grpc::ClientContext* ctx) {
    std::lock_guard<std::mutex> lk(mu);
    if (cancelled) return false;
    ctx->set_wait_for_ready(true);  // wait for the channel to connect, do not fail fast
    cur = ctx;
    return true;
  }
  void end() {
    std::lock_guard<std::mutex> lk(mu);
    cur = nullptr;
  }
  void cancel() {
    std::lock_guard<std::mutex> lk(mu);
    cancelled = true;
    if (cur) cur->TryCancel();
  }
};

void retry_pause(const Venue& v, int attempt) {
  const auto pause = std::chrono::milliseconds(std::min(1000, 50 * attempt));
  const auto until = Clock::now() + pause;
  while (!v.stopping && Clock::now() < until) std::this_thread::sleep_for(std::chrono::milliseconds(10));
}

void md_grpc_thread(Venue& v, size_t shard, StreamSlot& slot) {
  for (int attempt = 1; !v.stopping; ++attempt) {
    grpc::ClientContext ctx;
    if (!slot.begin(&ctx)) return;
    xv1::MarketDataRequest req;  // no symbols = every symbol on the shard
    req.set_depth(10);
    auto reader = v.stubs[shard]->SubscribeMarketData(&ctx, req);
    xv1::MarketDataBatch b;
    bool first = true;
    while (reader->Read(&b)) {
      std::lock_guard<std::mutex> lk(v.books_mu);
      if (first && attempt > 1) {  // a resubscription starts with a fresh snapshot
        for (auto& bk : v.books)
          if (bk.symbol % v.stubs.size() == shard) bk = L2Book{bk.symbol, {}, {}, bk.last_trade_px, 0, bk.updates};
      }
      first = false;
      for (const auto& u : b.updates()) {
        if (u.symbol() < v.books.size())
          v.books[u.symbol()].apply(u.type(), u.side(), u.price(), u.qty(), u.seq());
      }
      v.md_updates += static_cast<uint64_t>(b.updates_size());
      if (b.flags() & 1) v.md_dropped = true;
    }
    const grpc::Status st = reader->Finish();
    slot.end();
    if (v.stopping) return;
    ++v.md_reconnects;
    std::fprintf(stderr, "market data stream for shard %zu ended (%d %s); resubscribing\n", shard,
                 static_cast<int>(st.error_code()), st.error_message().c_str());
    retry_pause(v, attempt);
  }
}

// -- market data: md_ws_gateway (RFC 6455 client, text frames) -------------------
class WsClient {
 public:
  // ws://host:port/path
  bool connect(const std::string& url, std::string& err) {
    if (url.rfind("ws://", 0) != 0) return err = "not a ws:// url", false;
    std::string rest = url.substr(5);
    size_t slash = rest.find('/');
    std::string hostport = rest.substr(0, slash);
    path_ = slash == std::string::npos ? "/" : rest.substr(slash);
    size_t colon = hostport.rfind(':');
    std::string host = hostport.substr(0, colon), port = colon == std::string::npos ? "80" : hostport.substr(colon + 1);
    addrinfo hints{}, *res = nullptr;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host.c_str(), port.c_str(), &hints, &res) != 0 || !res) return err = "resolve " + hostport, false;
    fd_ = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    const bool ok = fd_ >= 0 && ::connect(fd_, res->ai_addr, res->ai_addrlen) == 0;
    freeaddrinfo(res);
    if (!ok) return err = "connect " + hostport + ": " + std::strerror(errno), false;
    std::string hs = "GET " + path_ + " HTTP/1.1\r\nHost: " + hostport +
                     "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                     "Sec-WebSocket-Key: c2RrX2JvdF9ob3N0X2tleQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    if (!send_all(hs)) return err = "handshake write failed", false;
    const auto end = Clock::now() + std::chrono::seconds(10);
    while (buf_.find("\r\n\r\n") == std::string::npos) {
      if (Clock::now() > end || !fill(200)) {
        if (Clock::now() > end || closed_) return err = "handshake timed out or closed", false;
      }
    }
    const size_t hdr_end = buf_.find("\r\n\r\n") + 4;
    if (buf_.compare(0, 12, "HTTP/1.1 101") != 0) return err = "handshake refused: " + buf_.substr(0, buf_.find("\r\n")), false;
    buf_.erase(0, hdr_end);
    return true;
  }

  // The next complete text message, or nullopt after `wait_ms` with none
  // (closed() says whether the peer went away).
  std::optional<std::string> next(int wait_ms) {
    for (;;) {
      if (auto m = parse_frame()) return m;
      if (closed_) return std::nullopt;
      if (!fill(wait_ms)) return std::nullopt;
    }
  }
  bool closed() const { return closed_; }
  ~WsClient() {
    if (fd_ >= 0) ::close(fd_);
  }

 private:
  bool send_all(const std::string& s) {
    size_t off = 0;
    while (off < s.size()) {
      ssize_t n = ::send(fd_, s.data() + off, s.size() - off, 0);
      if (n <= 0) return false;
      off += static_cast<size_t>(n);
    }
    return true;
  }
  // Reads what is available within wait_ms; false if nothing arrived.
  bool fill(int wait_ms) {
    pollfd p{fd_, POLLIN, 0};
    if (::poll(&p, 1, wait_ms) <= 0) return false;
    char tmp[65536];
    ssize_t n = ::recv(fd_, tmp, sizeof tmp, 0);
    if (n <= 0) {
      closed_ = true;
      return false;
    }
    buf_.append(tmp, static_cast<size_t>(n));
    return true;
  }
  // Client frames must be masked (RFC 6455 5.3).
  void send_control(uint8_t opcode, const std::string& payload) {
    std::string f;
    f.push_back(static_cast<char>(0x80 | opcode));
    f.push_back(static_cast<char>(0x80 | (payload.size() & 0x7f)));
    const uint8_t mask[4] = {0x12, 0x34, 0x56, 0x78};
    f.append(reinterpret_cast<const char*>(mask), 4);
    for (size_t i = 0; i < payload.size(); ++i) f.push_back(static_cast<char>(payload[i] ^ static_cast<char>(mask[i % 4])));
    send_all(f);
  }
  std::optional<std::string> parse_frame() {
    for (;;) {
      if (buf_.size() < 2) return std::nullopt;
      const auto* p = reinterpret_cast<const uint8_t*>(buf_.data());
      const bool fin = p[0] & 0x80;
      const uint8_t op = p[0] & 0x0f;
      const bool masked = p[1] & 0x80;
      uint64_t len = p[1] & 0x7f;
      size_t hdr = 2;
      if (len == 126) {
        if (buf_.size() < 4) return std::nullopt;
        len = (uint64_t{p[2]} << 8) | p[3];
        hdr = 4;
      } else if (len == 127) {
        if (buf_.size() < 10) return std::nullopt;
        len = 0;
        for (int i = 0; i < 8; ++i) len = (len << 8) | p[2 + i];
        hdr = 10;
      }
      const size_t mask_at = hdr;
      if (masked) hdr += 4;
      if (buf_.size() < hdr + len) return std::nullopt;
      std::string payload = buf_.substr(hdr, static_cast<size_t>(len));
      if (masked)
        for (size_t i = 0; i < payload.size(); ++i) payload[i] = static_cast<char>(payload[i] ^ buf_[mask_at + i % 4]);
      buf_.erase(0, hdr + static_cast<size_t>(len));
      if (op == 0x8) {
        closed_ = true;
        return std::nullopt;
      }
      if (op == 0x9) {
        send_control(0xA, payload);
        continue;
      }
      if (op == 0xA) continue;
      partial_ += payload;
      if (!fin) continue;
      std::string m;
      m.swap(partial_);
      return m;
    }
  }

  int fd_ = -1;
  std::string path_, buf_, partial_;
  bool closed_ = false;
};

void md_ws_thread(Venue& v, const std::string& url, std::atomic<uint64_t>& frames) {
  WsClient ws;
  std::string err;
  if (!ws.connect(url, err)) {
    v.md_dropped = true;
    std::fprintf(stderr, "websocket feed: %s\n", err.c_str());
    return;
  }
  while (!v.stopping) {
    auto m = ws.next(500);
    if (!m) {
      if (ws.closed()) break;
      continue;
    }
    ++frames;
    auto msg = parse_ws_frame(*m);
    if (!msg || msg->symbol >= v.books.size()) continue;
    std::lock_guard<std::mutex> lk(v.books_mu);
    if (msg->kind == WsMsg::Begin)  // a fresh snapshot replaces whatever the book held
      v.books[msg->symbol] = L2Book{msg->symbol, {}, {}, {}, msg->seq, 0};
    else
      v.books[msg->symbol].apply(msg->mtype, msg->side, msg->price, msg->qty, msg->seq);
  }
  if (!v.stopping) {
    v.md_dropped = true;
    std::fprintf(stderr, "websocket feed closed\n");
  }
}

// -- drop copy: one stream per shard, every hosted account --------------------------
struct DropCopy {
  std::mutex mu;
  std::condition_variable cv;
  std::vector<std::vector<double>> beats;  // shard -> heartbeat receive times
  std::atomic<bool> dropped{false};

  // Until every shard's stream has n heartbeats after `since`.
  bool wait_beats(size_t n, double since, double timeout_s) {
    std::unique_lock<std::mutex> lk(mu);
    return cv.wait_for(lk, std::chrono::duration<double>(timeout_s), [&] {
      for (const auto& b : beats) {
        size_t c = 0;
        for (double t : b) c += t > since;
        if (c < n) return false;
      }
      return true;
    });
  }
};

void exec_thread(Venue& v, size_t shard, StreamSlot& slot, const std::vector<AccountId>& accounts,
                 const std::map<AccountId, HostCtx*>& by_account, DropCopy& dc) {
  for (int attempt = 1; !v.stopping; ++attempt) {
    grpc::ClientContext ctx;
    if (!slot.begin(&ctx)) return;
    xv1::ExecutionRequest req;
    for (AccountId a : accounts) req.add_accounts(a);
    auto reader = v.stubs[shard]->SubscribeExecutions(&ctx, req);
    xv1::ExecutionBatch b;
    while (reader->Read(&b)) {
      if (b.events_size() == 0) {
        std::lock_guard<std::mutex> lk(dc.mu);
        dc.beats[shard].push_back(now_s());
        dc.cv.notify_all();
        continue;
      }
      for (const auto& pe : b.events()) {
        const Event e = from_proto(pe);
        // The event's ids name the accounts it touches: id1 always, id2 for a
        // trade's taker or a replace's new id (same account as id1 then).
        const AccountId a1 = account_of(e.id1);
        auto it = by_account.find(a1);
        if (it != by_account.end()) it->second->state.apply(e);
        if (e.type == EventType::Trade) {
          const AccountId a2 = account_of(e.id2);
          if (a2 != a1) {
            auto it2 = by_account.find(a2);
            if (it2 != by_account.end()) it2->second->state.apply(e);
          }
        }
      }
      if (b.flags() & 1) dc.dropped = true;
    }
    const grpc::Status st = reader->Finish();
    slot.end();
    if (v.stopping) return;
    // No resume point in the protocol: once bots trade, a gap may have lost events.
    if (v.trading) dc.dropped = true;
    ++v.exec_reconnects;
    std::fprintf(stderr, "drop copy for shard %zu ended (%d %s)%s; resubscribing\n", shard,
                 static_cast<int>(st.error_code()), st.error_message().c_str(),
                 v.trading ? " while trading" : " before trading");
    retry_pause(v, attempt);
  }
}

void bot_thread(Bot& bot, HostCtx& ctx, std::atomic<bool>& stop, bool keep_orders) {
  const auto period = std::chrono::milliseconds(bot.tick_ms);
  auto nxt = Clock::now();
  while (!stop) {
    ctx.now = now_s();
    ctx.state.expire_pending(ctx.now, OrderCtx::kPendingExpiryS);
    ++ctx.ticks;
    try {
      bot.on_tick(ctx);
    } catch (const std::exception& ex) {
      ctx.log(std::string("on_tick raised: ") + ex.what());
    }
    nxt += period;
    const auto now = Clock::now();
    if (nxt > now) {
      // Sleep in short steps so a stop is seen within 50 ms.
      while (!stop && Clock::now() < nxt)
        std::this_thread::sleep_for(std::min<Clock::duration>(nxt - Clock::now(), std::chrono::milliseconds(50)));
    } else {
      nxt = now;
    }
  }
  if (keep_orders) return;  // a part that is not the day's last: the orders stay
  try {
    bot.on_stop(ctx);
  } catch (const std::exception& ex) {
    ctx.log(std::string("on_stop raised: ") + ex.what());
  }
}

// -- FIX members (botproc.py FixTrader.run and run_badfix) -------------------------
namespace fixc = exchange_sdk::fix;

bool is_fix_kind(const std::string& k) { return k == "fix" || k == "badfix"; }

std::pair<std::string, int> host_port(const std::string& hp) {
  const size_t c = hp.rfind(':');
  if (c == std::string::npos) throw std::invalid_argument("--fix wants host:port, got " + hp);
  return {hp.substr(0, c), std::atoi(hp.c_str() + c + 1)};
}

void send_fix(fixc::FixClient& c, const FixOrder& o) {
  if (o.kind == FixOrder::New)
    c.new_order(o.cl, o.symbol, o.side, o.qty, o.price, o.tif);
  else
    c.cancel(o.cl, o.orig, o.symbol, o.side);
}

// Noise-style trading over FIX for the day; the JSON up to (not including) "error".
constexpr int kFixDrainS = 10;  // within the 30 s compete-week allows past --seconds

std::string run_fix_trader(const Member& m, const Args& a, Venue& v, const std::atomic<bool>& stop,
                           const std::atomic<uint64_t>& ws_frames) {
  const auto [host, port] = host_port(a.fix);
  fixc::FixClient c("A" + std::to_string(m.account));
  c.connect(host, port, 5.0);
  FixTrader t(m.account, a.symbols, m.seed, "d" + std::to_string(a.day) + "f");
  auto pump = [&](double wait) {
    try {
      for (;;) {
        t.handle(c.recv(wait));
        wait = 0.0005;
      }
    } catch (const fixc::FixTimeout&) {
    }
  };
  c.logon(/*reset=*/true);
  // Fixed-period ticks: at most one order and one cancel per tick, however fast the
  // replies come back; a tick that fell more than a period behind does not burst.
  const int tick_ms = m.tick_ms ? m.tick_ms : (a.tick_ms ? a.tick_ms : 50);
  const auto period = std::chrono::duration<double>(tick_ms / 1000.0);
  const auto end = Clock::now() + std::chrono::duration<double>(a.seconds);
  auto nxt = Clock::now();
  uint64_t ticks = 0;
  while (Clock::now() < end && !stop) {
    ++ticks;
    for (const auto& o : t.tick([&](SymbolId s) { return v.book(s); })) send_fix(c, o);
    nxt += std::chrono::duration_cast<Clock::duration>(period);
    double left = 0;
    while ((left = std::chrono::duration<double>(nxt - Clock::now()).count()) > 0) pump(left);
    if (-left > period.count()) nxt = Clock::now();
  }
  for (const auto& o : t.cancel_all()) send_fix(c, o);
  // Every report for what was sent: wait for each in-flight order and each resting
  // order's cancel, then a quiet second for stragglers. A loaded gateway answers
  // seconds late, so a quiet second alone ended sessions with reports still queued
  // (accepted short of the shard log by exactly the orders still in flight).
  const auto drain_end = Clock::now() + std::chrono::seconds(kFixDrainS);
  try {
    while ((t.inflight_count() > 0 || t.open_count() > 0) && Clock::now() < drain_end)
      t.handle(c.recv(std::max(0.01, std::chrono::duration<double>(drain_end - Clock::now()).count())));
    for (;;) t.handle(c.recv(1.0));
  } catch (const fixc::FixTimeout&) {
  }
  c.logout();
  c.close();
  return "{\"front\":\"fix\",\"md\":\"ws\",\"row\":" + t.row_json() +
         ",\"md_updates\":" + std::to_string(ws_frames.load()) + ",\"md_dropped\":" + (v.md_dropped ? "true" : "false") +
         ",\"inflight_at_end\":" + std::to_string(t.inflight_count()) + ",\"ticks\":" + std::to_string(ticks) +
         ",\"tick_ms\":" + std::to_string(tick_ms);
}

std::string fmt1(double x);

// The health check's answer deadline, and how long it waits to time a late answer.
// The deadline is compared in whole milliseconds, the number the report carries
// (botproc.py does the same).
constexpr long kHealthDeadlineMs = 1500;
constexpr double kHealthWaitS = 10.0;

// Malformed FIX, each case on its own connection; the outcome is what the gateway did.
// The cases start after --badfix-delay-s (at most the day); cases_at_s and health_ms
// say when they ran and how long the clean session's order took to be answered.
std::string run_badfix(const Member& m, const Args& a, const std::atomic<bool>& stop) {
  const auto t0 = Clock::now();
  const auto since = [](Clock::time_point t) { return std::chrono::duration<double>(Clock::now() - t).count(); };
  const double delay = std::min(std::max(a.badfix_delay_s, 0.0), a.seconds);
  while (since(t0) < delay && !stop) std::this_thread::sleep_for(std::chrono::milliseconds(50));
  const double cases_at = since(t0);
  const auto [host, port] = host_port(a.fix);
  const std::string comp = "A" + std::to_string(m.account);
  std::vector<std::pair<std::string, std::string>> cases;
  auto outcome = [](fixc::FixClient& c, double wait) -> std::string {
    try {
      const auto r = c.recv(wait);
      const std::string_view ty = r.type();
      if (ty == "3") return "reject";
      if (ty == "5") return "logout";
      if (ty == "j") return "business_reject";
      if (ty == "8") return "exec_report";
      return "msg:" + std::string(ty);
    } catch (const fixc::FixTimeout&) {
      return "ignored";
    } catch (const fixc::FixClosed&) {
      return "closed";
    }
  };
  {  // 1. garbage before logon
    fixc::FixClient c(comp);
    c.connect(host, port, 3.0);
    std::random_device rd;
    std::string junk(256, '\0');
    for (auto& ch : junk) ch = static_cast<char>(rd() & 0xff);
    std::string res;
    try {
      c.send_raw(junk);
      pollfd pf{c.fd(), POLLIN, 0};
      char b = 0;
      if (::poll(&pf, 1, 2000) <= 0)
        res = "ignored";
      else
        res = ::recv(c.fd(), &b, 1, 0) > 0 ? "answered" : "closed";
    } catch (const fixc::FixClosed&) {
      res = "closed";
    }
    cases.emplace_back("garbage_before_logon", res);
  }
  {  // 2. bad checksum after logon, then a valid order on the same session
    fixc::FixClient c(comp);
    c.connect(host, port, 3.0);
    c.logon(true);
    exchange::fix::Message bad;
    const std::pair<int, std::string> body[] = {{35, "D"},   {49, comp},  {56, "EXCHANGE"}, {34, std::to_string(c.wire.seq)},
                                                {11, "x1"},  {55, "SYM0"}, {54, "1"},       {38, "1"},
                                                {40, "2"},   {44, "1"},    {59, "1"}};
    for (const auto& [tg, val] : body) bad.set(tg, val);
    std::string raw = bad.encode();
    raw.replace(raw.size() - 4, 4, "999\x01");
    c.send_raw(raw);
    cases.emplace_back("bad_checksum", outcome(c, 1.0));
    std::string res;
    try {
      c.new_order("x2", "SYM0", '1', 1, 1, '3');
      res = outcome(c, 1.5);
    } catch (const fixc::FixClosed&) {
      res = "closed";
    }
    cases.emplace_back("valid_after_bad_checksum", res);
  }
  {  // 3. missing required tag (no Symbol)
    fixc::FixClient c(comp);
    c.connect(host, port, 3.0);
    c.logon(true);
    c.send("D", {{11, "x3"}, {54, "1"}, {38, "1"}, {40, "2"}, {44, "1"}, {59, "1"}});
    cases.emplace_back("missing_symbol", outcome(c, 1.5));
  }
  {  // 4. sequence number too low without PossDupFlag
    fixc::FixClient c(comp);
    c.connect(host, port, 3.0);
    c.logon(true);
    c.send("0", {}, /*seq_override=*/1);
    cases.emplace_back("seq_too_low", outcome(c, 1.5));
  }
  {  // 5. oversized message (1 MB of a text field)
    fixc::FixClient c(comp);
    c.connect(host, port, 3.0);
    c.logon(true);
    std::string res;
    try {
      c.send("D", {{11, "x5"}, {55, "SYM0"}, {54, "1"}, {38, "1"}, {40, "2"}, {44, "1"}, {59, "1"},
                   {58, std::string(size_t{1} << 20, 'x')}});
      res = outcome(c, 1.5);
    } catch (const fixc::FixClosed&) {
      res = "closed";
    }
    cases.emplace_back("oversized", res);
  }
  // The gateway still serves a clean session afterwards.
  std::this_thread::sleep_for(std::chrono::duration<double>(std::min(1.0, a.seconds)));
  bool healthy = false;
  long health_ms = -1;  // order sent to its execution report; -1 = none within kHealthWaitS
  {
    fixc::FixClient c(comp);
    c.connect(host, port, 3.0);
    try {
      c.logon(true);
      const auto sent = Clock::now();
      c.new_order("ok1", "SYM0", '1', 1, 1, '3');
      const bool answered = outcome(c, kHealthWaitS) == "exec_report";
      if (answered) health_ms = std::lround(since(sent) * 1000);
      healthy = answered && health_ms <= kHealthDeadlineMs;
      c.logout();
    } catch (const fixc::FixTimeout&) {
      healthy = false;
    } catch (const fixc::FixClosed&) {
      healthy = false;
    }
  }
  std::string cj = "{";
  for (const auto& [k, val] : cases) cj += (cj.size() > 1 ? ",\"" : "\"") + k + "\":\"" + json_escape(val) + "\"";
  cj += "}";
  return "{\"front\":\"fix\",\"md\":null,\"cases\":" + cj + ",\"healthy_after\":" + (healthy ? "true" : "false") +
         ",\"badfix_delay_s\":" + fmt1(delay) + ",\"cases_at_s\":" + fmt1(cases_at) +
         ",\"health_ms\":" + (health_ms < 0 ? std::string("null") : std::to_string(health_ms)) +
         ",\"row\":null";
}

// One FIX member's thread: its result body, or the error it raised.
void fix_member_thread(const Member& m, const Args& a, Venue& v, const std::atomic<bool>& stop,
                       const std::atomic<uint64_t>& ws_frames, std::string& out) {
  try {
    out = (m.kind == "fix" ? run_fix_trader(m, a, v, stop, ws_frames) : run_badfix(m, a, stop)) + ",\"error\":null";
  } catch (const fixc::FixTimeout& ex) {
    out = "{\"row\":null,\"error\":\"" + json_escape(std::string("FixTimeout('") + ex.what() + "')") + "\"";
  } catch (const fixc::FixClosed& ex) {
    out = "{\"row\":null,\"error\":\"" + json_escape(std::string("ConnectionError('") + ex.what() + "')") + "\"";
  } catch (const std::exception& ex) {
    out = "{\"row\":null,\"error\":\"" + json_escape(ex.what()) + "\"";
  }
}

double cpu_s() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
  return static_cast<double>(r.ru_utime.tv_sec + r.ru_stime.tv_sec) +
         static_cast<double>(r.ru_utime.tv_usec + r.ru_stime.tv_usec) / 1e6;
}
double peak_rss_mb() {
  rusage r{};
  getrusage(RUSAGE_SELF, &r);
#ifdef __APPLE__
  return static_cast<double>(r.ru_maxrss) / (1 << 20);
#else
  return static_cast<double>(r.ru_maxrss) / (1 << 10);
#endif
}

std::string fmt2(double x) {
  char b[64];
  std::snprintf(b, sizeof b, "%.2f", x);
  return b;
}
std::string fmt1(double x) {
  char b[64];
  std::snprintf(b, sizeof b, "%.1f", x);
  return b;
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  std::signal(SIGTERM, on_term);
  std::signal(SIGPIPE, SIG_IGN);
  const double t_start = now_s();
  std::vector<Member> group;
  try {
    group = parse_group(a.group);
  } catch (const std::exception& ex) {
    std::fprintf(stderr, "sdk_bot_host: %s\n", ex.what());
    return 2;
  }

  auto write_member = [&](const Member& m, const std::string& body) {
    std::ofstream f(a.out + "/" + std::to_string(m.account) + ".json");
    f << body;
  };
  auto host_tail = [&](const Member& m) {
    return ",\"kind\":\"" + json_escape(m.kind) + "\",\"account\":" + std::to_string(m.account) +
           ",\"host_cpu_s\":" + fmt2(cpu_s()) + ",\"wall_s\":" + fmt1(now_s() - t_start) +
           ",\"peak_rss_mb\":" + fmt1(peak_rss_mb()) + ",\"host_impl\":\"cpp\"}";
  };

  try {
    Venue v;
    for (const auto& t : a.targets) {
      grpc::ChannelArguments ca;
      ca.SetMaxReceiveMessageSize(-1);
      v.channels.push_back(grpc::CreateCustomChannel(t, grpc::InsecureChannelCredentials(), ca));
      v.stubs.push_back(xv1::Exchange::NewStub(v.channels.back()));
    }
    for (uint32_t s = 0; s < a.symbols; ++s) v.books.push_back(L2Book{s, {}, {}, {}, 0, 0});

    // gRPC strategy bots share the drop copy; FIX members each have their own session.
    std::vector<Member> grpc_members, fix_members;
    for (const auto& m : group) (is_fix_kind(m.kind) ? fix_members : grpc_members).push_back(m);
    if (!fix_members.empty() && a.fix.empty()) throw std::invalid_argument("fix and badfix members need --fix host:port");
    for (const auto& m : fix_members)
      if (m.kind == "fix" && a.md != "ws") throw std::invalid_argument("fix members read the websocket feed: --md ws");

    std::vector<std::unique_ptr<Bot>> bots;
    std::vector<std::unique_ptr<HostCtx>> ctxs;
    std::map<AccountId, HostCtx*> by_account;
    std::vector<AccountId> accounts;
    for (const auto& m : grpc_members) {
      bots.push_back(make_bot(m.kind, m.account, a.symbols, m.seed));
      if (m.tick_ms)
        bots.back()->tick_ms = m.tick_ms;
      else if (a.tick_ms)
        bots.back()->tick_ms = a.tick_ms;
      ctxs.push_back(
          std::make_unique<HostCtx>(v, m.account, (a.day << 40) | (a.part << 38), a.rate_limit));
      by_account[m.account] = ctxs.back().get();
      accounts.push_back(m.account);
    }

    if (!a.adopt.empty()) {  // before the drop copy starts: a fill on these must count
      const auto carried = read_adopt(a.adopt);
      for (const auto& [acct, c] : carried)
        if (auto it = by_account.find(acct); it != by_account.end()) {
          it->second->state.adopt(c.open, c.position, c.cash);
          long long remaining = 0;
          const auto open = it->second->state.open_orders();
          for (const auto& o : open) remaining += static_cast<long long>(o.remaining());
          std::string pos = "{";
          for (const auto& [sym, p] : it->second->state.positions())
            pos +=
                (pos.size() > 1 ? ",\"" : "\"") + std::to_string(sym) + "\":" + std::to_string(p);
          it->second->adopted = "{\"orders\":" + std::to_string(open.size()) +
                                ",\"remaining\":" + std::to_string(remaining) +
                                ",\"position\":" + pos + "}}";
        }
    }

    // Feeds first, then a moment for snapshots (as BotRunner does).
    std::vector<std::unique_ptr<StreamSlot>> slots;
    std::vector<std::thread> feed_threads;
    std::atomic<uint64_t> ws_frames{0};
    std::thread ws_thread;
    if (a.md == "ws") {
      ws_thread = std::thread(md_ws_thread, std::ref(v), a.ws, std::ref(ws_frames));
    } else {
      for (size_t s = 0; s < v.stubs.size(); ++s) {
        slots.push_back(std::make_unique<StreamSlot>());
        feed_threads.emplace_back(md_grpc_thread, std::ref(v), s, std::ref(*slots.back()));
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    DropCopy dc;
    const bool any_grpc = !grpc_members.empty();
    if (any_grpc) {
      dc.beats.resize(v.stubs.size());
      for (size_t s = 0; s < v.stubs.size(); ++s) {
        slots.push_back(std::make_unique<StreamSlot>());
        feed_threads.emplace_back(exec_thread, std::ref(v), s, std::ref(*slots.back()), std::cref(accounts),
                                  std::cref(by_account), std::ref(dc));
      }
    }
    // Every drop-copy subscription registered before any order (a heartbeat proves it).
    // 15 s: under a loaded start a stream may need a few connect attempts.
    const bool ready = any_grpc ? dc.wait_beats(1, 0.0, 15.0) : true;
    // Nobody trades until every process of the part is subscribed.
    const double go_wait = a.sync.empty() ? 0.0 : sync_step(a.sync, "ready", "go", 300.0);

    std::atomic<bool> stop{false};
    std::vector<std::thread> bot_threads;
    v.trading = true;
    for (size_t i = 0; i < bots.size(); ++i)
      bot_threads.emplace_back(bot_thread, std::ref(*bots[i]), std::ref(*ctxs[i]), std::ref(stop),
                               a.keep_orders);
    std::vector<std::string> fix_results(fix_members.size());
    for (size_t i = 0; i < fix_members.size(); ++i)
      bot_threads.emplace_back(fix_member_thread, std::cref(fix_members[i]), std::cref(a), std::ref(v), std::cref(stop),
                               std::cref(ws_frames), std::ref(fix_results[i]));
    const auto end = Clock::now() + std::chrono::duration<double>(a.seconds);
    while (Clock::now() < end && !g_term) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    stop = true;
    for (auto& t : bot_threads) t.join();
    // Nobody drains until every process has stopped sending.
    const double drain_wait =
        (a.sync.empty() || !g_term) ? 0.0 : sync_step(a.sync, "stopped", "drain", 180.0);
    // Every Submit has returned, so every event is queued server-side; wait until
    // each stream has drained it (two heartbeats after this point).
    const bool drained = any_grpc ? dc.wait_beats(2, now_s(), 5.0) : true;
    v.stopping = true;
    for (auto& sl : slots) sl->cancel();
    for (auto& t : feed_threads) t.join();
    if (ws_thread.joinable()) ws_thread.join();

    const auto marks = v.marks();
    const double ran = std::min(a.seconds, now_s() - t_start);
    const std::string shared =
        std::string("{\"front\":\"grpc\",\"md\":\"") + a.md +
        "\",\"drop_copy_ready\":" + (ready ? "true" : "false") +
        ",\"drop_copy_drained\":" + (drained ? "true" : "false") +
        ",\"md_updates\":" + std::to_string(a.md == "ws" ? ws_frames.load() : v.md_updates.load()) +
        ",\"md_dropped\":" + (v.md_dropped ? "true" : "false") +
        ",\"vanished\":false,\"ran_s\":" + fmt1(ran) +
        ",\"host_bots\":" + std::to_string(group.size()) +
        ",\"drop_copy_dropped\":" + (dc.dropped ? "true" : "false") +
        ",\"md_reconnects\":" + std::to_string(v.md_reconnects.load()) +
        ",\"drop_copy_reconnects\":" + std::to_string(v.exec_reconnects.load()) +
        (a.sync.empty() ? std::string(",\"sync\":null")
                        : ",\"sync\":{\"go_wait_s\":" + fmt2(go_wait) +
                              ",\"go_timeout\":" + (go_wait < 0 ? "true" : "false") +
                              ",\"drain_wait_s\":" + fmt2(drain_wait) +
                              ",\"drain_timeout\":" + (drain_wait < 0 ? "true" : "false") + "}");
    for (size_t i = 0; i < grpc_members.size(); ++i) {
      HostCtx& c = *ctxs[i];
      const auto k = c.state.counters();
      std::string pos = "{";
      bool first = true;
      for (const auto& [sym, p] : c.state.positions()) {
        pos += (first ? "\"" : ",\"") + std::to_string(sym) + "\":" + std::to_string(p);
        first = false;
      }
      pos += "}";
      std::string logs = "[";
      first = true;
      for (const auto& l : c.last_logs()) {
        logs += (first ? "\"" : ",\"") + json_escape(l) + "\"";
        first = false;
      }
      logs += "]";
      const std::string row =
          "{\"account\":" + std::to_string(grpc_members[i].account) + ",\"name\":\"" +
          bots[i]->name + "\",\"pnl\":" + fmt2(c.state.pnl(marks)) + ",\"position\":" + pos +
          ",\"fills\":" + std::to_string(k.fills) + ",\"volume\":" + std::to_string(k.volume) +
          ",\"sent\":" + std::to_string(k.sent) + ",\"rejects\":" + std::to_string(k.rejects) +
          ",\"ticks\":" + std::to_string(c.ticks) +
          ",\"tick_ms\":" + std::to_string(bots[i]->tick_ms) +
          ",\"accepted\":" + std::to_string(k.accepted) +
          ",\"pending_unresolved\":" + std::to_string(k.unresolved + c.state.pending_count()) +
          ",\"open_orders\":" + std::to_string(c.state.open_count()) + ",\"adopted\":" + c.adopted +
          ",\"log\":" + logs + "}";
      write_member(grpc_members[i], shared + ",\"row\":" + row + ",\"error\":null" + host_tail(grpc_members[i]));
    }
    for (size_t i = 0; i < fix_members.size(); ++i) {
      std::string r = fix_results[i];
      r.insert(1, "\"host_bots\":" + std::to_string(group.size()) + ",\"ran_s\":" + fmt1(ran) + ",");
      write_member(fix_members[i], r + host_tail(fix_members[i]));
    }
  } catch (const std::exception& ex) {
    // Every member reports the host's failure, as botproc does.
    for (const auto& m : group)
      write_member(m, "{\"row\":null,\"error\":\"" + json_escape(ex.what()) + "\"" + host_tail(m));
    std::fprintf(stderr, "sdk_bot_host: %s\n", ex.what());
    return 0;
  }
  return 0;
}
