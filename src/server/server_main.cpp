// exchange_server: one shard. Owns an Engine over all symbols but accepts only
// symbols with symbol % shards == shard; others are rejected with UnknownSymbol.
//
// Quarter-1 simplification: gRPC handler threads serialize on one mutex around
// the engine. The matching itself is single-threaded (as designed); the mutex
// replaces the planned lock-free ring until the ring is measured to matter.
// The admitted input sequence and the event log are appended to files under
// --log-dir, so `replay <log-dir>/input.bin` must reproduce events.bin exactly.
//
//   exchange_server [--port 50051] [--shard 0] [--shards 1] [--symbols 1]
//                   [--log-dir DIR] [--book fast|map]
#include <grpcpp/ext/proto_server_reflection_plugin.h>
#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <tuple>
#include <unordered_map>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/engine.h"
#include "exchange/market_data.h"
#include "exchange/md_udp.h"
#include "exchange/risk.h"
#include "replica.h"

using namespace exchange;
namespace xv1 = exchange::v1;

namespace {

struct Args {
  int port = 50051;
  uint32_t shard = 0;
  uint32_t shards = 1;
  uint32_t symbols = 1;
  std::string log_dir;
  std::string book = "fast";
  bool echo = false;  // reference mode: no matching, just echo the tag
  std::string md_udp;  // host:port (unicast or multicast group) for the UDP feed
  size_t md_queue_max = 4096;  // batches buffered per gRPC subscriber before drop
  // Pre-trade risk limits applied to every account (0 = off). Rejects carry
  // RejectReason 8..11 and are in the event log, so `replay` needs the same
  // flags to reproduce a risk-enabled shard's log.
  RiskLimits risk;
  // Replicated mode: this process is replica `replica_id` of the group `replicas`
  // (host:port list, index = Raft node id). Submit goes through Raft; every
  // replica applies the committed sequence and writes identical logs.
  std::vector<std::string> replicas;
  uint32_t replica_id = 0;
  int raft_tick_ms = 5;
  bool raft_fsync = false;
  bool replicated() const { return !replicas.empty(); }
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: exchange_server [--port P] [--max-order-qty Q] [--max-notional N] [--max-position P] [--max-open-orders K] [--shard I] [--shards N] [--symbols K] "
               "[--log-dir DIR] [--book fast|map] [--echo] [--md-udp HOST:PORT]\n"
               "       [--replicas h:p,h:p,h:p --replica-id I [--raft-tick-ms N] [--raft-fsync]]\n");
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
    if (s == "--port")
      a.port = std::atoi(next().c_str());
    else if (s == "--shard")
      a.shard = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--shards")
      a.shards = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--symbols")
      a.symbols = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--log-dir")
      a.log_dir = next();
    else if (s == "--book")
      a.book = next();
    else if (s == "--echo")
      a.echo = true;
    else if (s == "--max-order-qty")
      a.risk.max_order_qty = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-notional")
      a.risk.max_notional = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-position")
      a.risk.max_position = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-open-orders")
      a.risk.max_open_orders = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--md-udp")
      a.md_udp = next();
    else if (s == "--replicas") {
      std::string t = next();
      size_t pos = 0;
      while (pos <= t.size()) {
        size_t c = t.find(',', pos);
        if (c == std::string::npos) c = t.size();
        a.replicas.push_back(t.substr(pos, c - pos));
        pos = c + 1;
      }
    } else if (s == "--replica-id")
      a.replica_id = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--raft-tick-ms")
      a.raft_tick_ms = std::atoi(next().c_str());
    else if (s == "--raft-fsync")
      a.raft_fsync = true;
    else
      usage();
  }
  if (a.shards == 0 || a.shard >= a.shards || a.symbols == 0) usage();
  if (a.replicated() && (a.replica_id >= a.replicas.size() || a.replicas.size() < 2 || a.echo)) usage();
  return a;
}

Message to_message(const xv1::OrderRequest& r) {
  Message m{};
  m.kind = static_cast<MsgKind>(r.kind());
  m.side = static_cast<Side>(r.side());
  m.tif = static_cast<TimeInForce>(r.tif());
  m.symbol = r.symbol();
  m.order_id = r.order_id();
  m.orig_order_id = r.orig_order_id();
  m.account = r.account();
  m.price = r.price();
  m.qty = r.qty();
  return m;
}

void to_proto(const Event& e, xv1::Event* out) {
  out->set_type(static_cast<uint32_t>(e.type));
  out->set_aux(e.aux);
  out->set_symbol(e.symbol);
  out->set_seq(e.seq);
  out->set_id1(e.id1);
  out->set_id2(e.id2);
  out->set_price(e.price);
  out->set_qty(e.qty);
}

class Logs {
 public:
  explicit Logs(const std::string& dir) {
    if (dir.empty()) return;
    input_ = std::fopen((dir + "/input.bin").c_str(), "wb");
    events_ = std::fopen((dir + "/events.bin").c_str(), "wb");
    if (!input_ || !events_) {
      std::perror("log-dir");
      std::exit(1);
    }
    std::setvbuf(input_, nullptr, _IOFBF, 1 << 20);
    std::setvbuf(events_, nullptr, _IOFBF, 1 << 20);
  }
  ~Logs() {
    if (input_) std::fclose(input_);
    if (events_) std::fclose(events_);
  }
  void write(const Message& m, const Event* ev, size_t n) {
    if (!input_) return;
    std::fwrite(&m, sizeof m, 1, input_);
    std::fwrite(ev, sizeof(Event), n, events_);
  }
  void flush() {
    if (input_) std::fflush(input_);
    if (events_) std::fflush(events_);
  }

 private:
  FILE* input_ = nullptr;
  FILE* events_ = nullptr;
};

// One gRPC market-data subscriber: a bounded queue of batches fed by the
// matching thread and drained by the stream's handler thread.
struct MdSubscriber {
  std::mutex mu;
  std::condition_variable cv;
  std::deque<std::vector<MdUpdate>> queue;
  std::vector<bool> wants;  // per symbol
  bool dropped = false;
  bool closed = false;
};

struct ExecSubscriber {
  std::mutex mu;
  std::condition_variable cv;
  std::deque<std::vector<Event>> queue;
  std::vector<AccountId> accounts;  // sorted; empty = all
  bool dropped = false;
  bool closed = false;
  bool wants(AccountId a) const {
    return accounts.empty() || std::binary_search(accounts.begin(), accounts.end(), a);
  }
};

// Who owns a live order, for the execution feed. Kept per symbol because order
// ids are unique per symbol only.
struct Own {
  AccountId account;
  Qty total;
  Qty filled;
};

template <class Eng>
class Service final : public xv1::Exchange::Service {
 public:
  Service(const Args& a)
      : args_(a), engine_(a.symbols, a.risk), logs_(a.log_dir), md_(a.symbols), own_(a.symbols) {
    if (!a.md_udp.empty()) {
      auto c = a.md_udp.find(':');
      if (c != std::string::npos)
        udp_ = std::make_unique<UdpPublisher>(a.md_udp.substr(0, c),
                                              std::atoi(a.md_udp.c_str() + c + 1));
    }
  }

  grpc::Status Submit(grpc::ServerContext* ctx, const xv1::OrderRequest* req,
                      xv1::OrderResponse* resp) override {
    return handle(ctx, *req, resp);
  }

  grpc::Status SubmitStream(grpc::ServerContext* ctx,
                            grpc::ServerReaderWriter<xv1::OrderResponse, xv1::OrderRequest>* stream)
      override {
    xv1::OrderRequest req;
    xv1::OrderResponse resp;
    while (stream->Read(&req)) {
      resp.Clear();
      grpc::Status st = handle(ctx, req, &resp);
      if (!st.ok()) return st;  // e.g. leadership moved: the client reconnects to the leader
      if (!stream->Write(resp)) break;
    }
    return grpc::Status::OK;
  }

  void attach(RaftHost* host) { host_ = host; }

  // Called by the Raft loop for every committed entry, on every replica.
  void apply_committed(const Message& m, std::vector<Event>& out) {
    std::lock_guard<std::mutex> g(mu_);
    apply_locked(m);
    out.assign(sink_.events.begin(), sink_.events.end());
  }

  grpc::Status Info(grpc::ServerContext*, const xv1::InfoRequest*, xv1::InfoResponse* r) override {
    std::lock_guard<std::mutex> g(mu_);
    r->set_shard(args_.shard);
    r->set_shards(args_.shards);
    r->set_symbols(args_.symbols);
    r->set_messages(messages_);
    r->set_events(events_);
    r->set_last_seq(sink_.next_seq() - 1);
    if (host_) {
      r->set_replica(args_.replica_id);
      switch (host_->role()) {
        case raft::Role::Leader: r->set_role("leader"); break;
        case raft::Role::Candidate: r->set_role("candidate"); break;
        case raft::Role::Follower: r->set_role("follower"); break;
      }
      r->set_leader(host_->leader_address());
      r->set_term(host_->term());
      r->set_commit_index(host_->commit_index());
    } else {
      r->set_role("standalone");
    }
    return grpc::Status::OK;
  }

  grpc::Status SubscribeMarketData(grpc::ServerContext* ctx, const xv1::MarketDataRequest* req,
                                   grpc::ServerWriter<xv1::MarketDataBatch>* writer) override {
    auto sub = std::make_shared<MdSubscriber>();
    sub->wants.assign(args_.symbols, req->symbols_size() == 0);
    for (uint32_t s : req->symbols())
      if (s < args_.symbols) sub->wants[s] = true;
    size_t depth = req->depth() ? req->depth() : 10;
    // Snapshot under the engine lock, then register so no update is missed.
    xv1::MarketDataBatch snap;
    {
      std::lock_guard<std::mutex> g(mu_);
      std::vector<MdUpdate> v;
      for (SymbolId s = 0; s < args_.symbols; ++s)
        if (sub->wants[s]) md_.snapshot(s, depth, v);
      for (const MdUpdate& u : v) md_to_proto(u, snap.add_updates());
      std::lock_guard<std::mutex> g2(subs_mu_);
      subs_.push_back(sub);
    }
    bool ok = writer->Write(snap);
    while (ok && !ctx->IsCancelled()) {
      std::vector<MdUpdate> batch;
      bool dropped;
      {
        std::unique_lock<std::mutex> lk(sub->mu);
        sub->cv.wait_for(lk, std::chrono::milliseconds(200),
                         [&] { return !sub->queue.empty() || sub->dropped; });
        dropped = sub->dropped;
        if (!sub->queue.empty()) {
          batch = std::move(sub->queue.front());
          sub->queue.pop_front();
        }
      }
      if (batch.empty() && !dropped) {
        xv1::MarketDataBatch hb;
        auto* u = hb.add_updates();
        u->set_type(static_cast<uint32_t>(MdType::Heartbeat));
        ok = writer->Write(hb);
        continue;
      }
      xv1::MarketDataBatch out;
      for (const MdUpdate& u : batch) md_to_proto(u, out.add_updates());
      if (dropped) out.set_flags(1);
      ok = writer->Write(out);
      if (dropped) break;
    }
    {
      std::lock_guard<std::mutex> g(subs_mu_);
      sub->closed = true;
      std::erase(subs_, sub);
    }
    return grpc::Status::OK;
  }

  grpc::Status SubscribeExecutions(grpc::ServerContext* ctx, const xv1::ExecutionRequest* req,
                                   grpc::ServerWriter<xv1::ExecutionBatch>* writer) override {
    auto sub = std::make_shared<ExecSubscriber>();
    for (uint32_t a : req->accounts()) sub->accounts.push_back(a);
    std::sort(sub->accounts.begin(), sub->accounts.end());
    {
      std::lock_guard<std::mutex> g(mu_);  // register at a message boundary
      std::lock_guard<std::mutex> g2(exec_subs_mu_);
      exec_subs_.push_back(sub);
    }
    bool ok = true;
    while (ok && !ctx->IsCancelled()) {
      std::vector<Event> batch;
      bool dropped;
      {
        std::unique_lock<std::mutex> lk(sub->mu);
        sub->cv.wait_for(lk, std::chrono::milliseconds(200),
                         [&] { return !sub->queue.empty() || sub->dropped; });
        dropped = sub->dropped;
        if (!sub->queue.empty()) {
          batch = std::move(sub->queue.front());
          sub->queue.pop_front();
        }
      }
      if (batch.empty() && !dropped) {
        ok = writer->Write(xv1::ExecutionBatch{});  // heartbeat: empty batch
        continue;
      }
      xv1::ExecutionBatch out;
      for (const Event& e : batch) to_proto(e, out.add_events());
      if (dropped) out.set_flags(1);
      ok = writer->Write(out);
      if (dropped) break;
    }
    {
      std::lock_guard<std::mutex> g(exec_subs_mu_);
      sub->closed = true;
      std::erase(exec_subs_, sub);
    }
    return grpc::Status::OK;
  }

  void flush() {
    std::lock_guard<std::mutex> g(mu_);
    logs_.flush();
  }

 private:
  grpc::Status handle(grpc::ServerContext* ctx, const xv1::OrderRequest& req, xv1::OrderResponse* resp) {
    resp->set_client_tag(req.client_tag());
    if (args_.echo) return grpc::Status::OK;  // transport-cost reference: no lock, no engine, no log
    Message m = to_message(req);
    if (host_) {
      std::vector<Event> events;
      std::string leader;
      auto deadline = ctx->deadline();
      auto budget = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::system_clock::now());
      if (budget.count() <= 0 || budget > std::chrono::seconds(5)) budget = std::chrono::seconds(5);
      switch (host_->submit(m, events, leader, budget)) {
        case RaftHost::Result::Applied:
          resp->mutable_events()->Reserve(static_cast<int>(events.size()));
          for (const Event& e : events) to_proto(e, resp->add_events());
          return grpc::Status::OK;
        case RaftHost::Result::NotLeader:
          ctx->AddTrailingMetadata("leader", leader);
          return grpc::Status(grpc::StatusCode::UNAVAILABLE, "not leader; leader=" + leader);
        case RaftHost::Result::Timeout:
          return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "not committed before deadline");
      }
    }
    std::lock_guard<std::mutex> g(mu_);
    apply_locked(m);
    resp->mutable_events()->Reserve(static_cast<int>(sink_.events.size()));
    for (const Event& e : sink_.events) to_proto(e, resp->add_events());
    return grpc::Status::OK;
  }

  // Under mu_: match, log, feed, drop copy. Leaves the events in sink_.
  void apply_locked(const Message& m) {
    sink_.clear();
    if (m.symbol % args_.shards != args_.shard || m.symbol >= args_.symbols) {
      sink_.rejected(m.symbol, m.order_id, RejectReason::UnknownSymbol);
    } else {
      engine_.apply(m, sink_);
    }
    logs_.write(m, sink_.events.data(), sink_.events.size());
    ++messages_;
    events_ += sink_.events.size();
    md_upd_.clear();
    md_.on_events(m, sink_.events.data(), sink_.events.size(), md_upd_);
    if (!md_upd_.empty()) publish_md(m.symbol);
    if (m.symbol < args_.symbols) route_executions(m);
  }

  // Called under mu_: UDP send (ordered by the engine mutex) and gRPC fan-out.
  void publish_md(SymbolId sym) {
    if (udp_) udp_->publish(md_upd_);
    std::lock_guard<std::mutex> g(subs_mu_);
    for (auto& sub : subs_) {
      if (sym >= sub->wants.size() || !sub->wants[sym]) continue;
      std::lock_guard<std::mutex> lk(sub->mu);
      if (sub->dropped) continue;
      if (sub->queue.size() >= args_.md_queue_max) {
        sub->dropped = true;
        sub->queue.clear();
      } else {
        sub->queue.push_back(md_upd_);
      }
      sub->cv.notify_one();
    }
  }

  // Called under mu_. Tracks order ownership from the message/event stream and
  // fans each event out to the execution subscribers of the accounts it touches.
  void route_executions(const Message& m) {
    auto& own = own_[m.symbol];
    exec_owners_.clear();
    exec_owners_.resize(sink_.events.size());
    for (size_t i = 0; i < sink_.events.size(); ++i) {
      const Event& e = sink_.events[i];
      auto& [a1, a2, has1, has2] = exec_owners_[i];
      has1 = has2 = false;
      auto owner = [&](OrderId id, AccountId& a, bool& has) {
        auto it = own.find(id);
        if (it != own.end()) {
          a = it->second.account;
          has = true;
        }
        return it;
      };
      switch (e.type) {
        case EventType::Accepted:
          own[e.id1] = Own{m.account, e.qty, 0};
          a1 = m.account;
          has1 = true;
          break;
        case EventType::Rejected:
          if (m.kind == MsgKind::New) {
            a1 = m.account;
            has1 = true;
          } else {
            owner(m.kind == MsgKind::Replace ? m.orig_order_id : e.id1, a1, has1);
          }
          break;
        case EventType::Trade: {
          auto it1 = owner(e.id1, a1, has1);
          if (it1 != own.end() && (it1->second.filled += e.qty) >= it1->second.total) own.erase(it1);
          auto it2 = owner(e.id2, a2, has2);
          if (it2 != own.end() && (it2->second.filled += e.qty) >= it2->second.total) own.erase(it2);
          break;
        }
        case EventType::Cancelled: {
          auto it = owner(e.id1, a1, has1);
          if (it != own.end()) own.erase(it);
          break;
        }
        case EventType::Replaced: {
          auto it = owner(e.id1, a1, has1);
          if (it != own.end()) {
            own[e.id2] = Own{it->second.account, e.qty, it->second.filled};
            own.erase(it);
          }
          break;
        }
      }
    }
    std::lock_guard<std::mutex> g(exec_subs_mu_);
    if (exec_subs_.empty()) return;
    for (auto& sub : exec_subs_) {
      std::vector<Event> batch;
      for (size_t i = 0; i < sink_.events.size(); ++i) {
        const auto& [a1, a2, has1, has2] = exec_owners_[i];
        if ((has1 && sub->wants(a1)) || (has2 && sub->wants(a2))) batch.push_back(sink_.events[i]);
      }
      if (batch.empty()) continue;
      std::lock_guard<std::mutex> lk(sub->mu);
      if (sub->dropped) continue;
      if (sub->queue.size() >= args_.md_queue_max) {
        sub->dropped = true;
        sub->queue.clear();
      } else {
        sub->queue.push_back(std::move(batch));
      }
      sub->cv.notify_one();
    }
  }

  static void md_to_proto(const MdUpdate& u, xv1::MarketDataUpdate* out) {
    out->set_type(static_cast<uint32_t>(u.type));
    out->set_side(u.side);
    out->set_symbol(u.symbol);
    out->set_seq(u.seq);
    out->set_price(u.price);
    out->set_qty(u.qty);
  }

  Args args_;
  RaftHost* host_ = nullptr;
  std::mutex mu_;
  RiskEngine<Eng> engine_;  // pre-trade checks in front of the matching engine
  EventSink sink_;
  Logs logs_;
  uint64_t messages_ = 0;
  uint64_t events_ = 0;
  MarketDataBuilder md_;
  std::vector<MdUpdate> md_upd_;
  std::unique_ptr<UdpPublisher> udp_;
  std::mutex subs_mu_;
  std::vector<std::shared_ptr<MdSubscriber>> subs_;
  std::vector<std::unordered_map<OrderId, Own>> own_;
  std::vector<std::tuple<AccountId, AccountId, bool, bool>> exec_owners_;
  std::mutex exec_subs_mu_;
  std::vector<std::shared_ptr<ExecSubscriber>> exec_subs_;
};

class RaftService final : public xv1::Raft::Service {
 public:
  explicit RaftService(RaftHost* h) : host_(h) {}
  grpc::Status Step(grpc::ServerContext*, const xv1::RaftMessage* m, xv1::RaftAck*) override {
    host_->step(*m);
    return grpc::Status::OK;
  }

 private:
  RaftHost* host_;
};

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

template <class Eng>
int serve(const Args& a) {
  Service<Eng> service(a);
  std::unique_ptr<RaftHost> host;
  std::unique_ptr<RaftService> raft_service;
  if (a.replicated()) {
    ReplicaConfig rc;
    rc.replicas = a.replicas;
    rc.id = a.replica_id;
    rc.tick_ms = a.raft_tick_ms;
    rc.dir = a.log_dir;
    rc.fsync = a.raft_fsync;
    host = std::make_unique<RaftHost>(rc, [&service](const Message& m, std::vector<Event>& out) {
      service.apply_committed(m, out);
    });
    service.attach(host.get());
    raft_service = std::make_unique<RaftService>(host.get());
  }
  grpc::EnableDefaultHealthCheckService(true);
  grpc::reflection::InitProtoReflectionServerBuilderPlugin();
  grpc::ServerBuilder b;
  std::string addr = "0.0.0.0:" + std::to_string(a.port);
  b.AddListeningPort(addr, grpc::InsecureServerCredentials());
  b.RegisterService(&service);
  if (raft_service) b.RegisterService(raft_service.get());
  std::unique_ptr<grpc::Server> server(b.BuildAndStart());
  if (!server) {
    std::fprintf(stderr, "failed to bind %s\n", addr.c_str());
    return 1;
  }
  if (host) host->start();
  std::fprintf(stderr, "exchange_server shard %u/%u, %u symbols, %s book%s, listening on %s%s\n",
               a.shard, a.shards, a.symbols, a.book.c_str(), a.echo ? ", ECHO MODE" : "",
               addr.c_str(),
               a.replicated() ? (", replica " + std::to_string(a.replica_id) + " of " +
                                 std::to_string(a.replicas.size()))
                                    .c_str()
                              : "");
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  while (!g_stop) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    service.flush();
  }
  server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
  if (host) {
    host->stop();
    std::fprintf(stderr,
                 "replica %u: applied %llu entries, %llu leader changes, %llu appends coalesced, "
                 "%llu sends failed\n",
                 a.replica_id, static_cast<unsigned long long>(host->applied()),
                 static_cast<unsigned long long>(host->leader_changes()),
                 static_cast<unsigned long long>(host->coalesced()),
                 static_cast<unsigned long long>(host->send_failures()));
  }
  service.flush();
  std::fprintf(stderr, "exchange_server shard %u stopped\n", a.shard);
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  return a.book == "map" ? serve<MapEngine>(a) : serve<FastEngine>(a);
}
