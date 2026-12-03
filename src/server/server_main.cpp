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
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>

#include "exchange.grpc.pb.h"
#include "exchange/engine.h"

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
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: exchange_server [--port P] [--shard I] [--shards N] [--symbols K] "
               "[--log-dir DIR] [--book fast|map] [--echo]\n");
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
    else
      usage();
  }
  if (a.shards == 0 || a.shard >= a.shards || a.symbols == 0) usage();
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

template <class Eng>
class Service final : public xv1::Exchange::Service {
 public:
  Service(const Args& a) : args_(a), engine_(a.symbols), logs_(a.log_dir) {}

  grpc::Status Submit(grpc::ServerContext*, const xv1::OrderRequest* req,
                      xv1::OrderResponse* resp) override {
    handle(*req, resp);
    return grpc::Status::OK;
  }

  grpc::Status SubmitStream(grpc::ServerContext*,
                            grpc::ServerReaderWriter<xv1::OrderResponse, xv1::OrderRequest>* stream)
      override {
    xv1::OrderRequest req;
    xv1::OrderResponse resp;
    while (stream->Read(&req)) {
      resp.Clear();
      handle(req, &resp);
      if (!stream->Write(resp)) break;
    }
    return grpc::Status::OK;
  }

  grpc::Status Info(grpc::ServerContext*, const xv1::InfoRequest*, xv1::InfoResponse* r) override {
    std::lock_guard<std::mutex> g(mu_);
    r->set_shard(args_.shard);
    r->set_shards(args_.shards);
    r->set_symbols(args_.symbols);
    r->set_messages(messages_);
    r->set_events(events_);
    r->set_last_seq(sink_.next_seq() - 1);
    return grpc::Status::OK;
  }

  void flush() {
    std::lock_guard<std::mutex> g(mu_);
    logs_.flush();
  }

 private:
  void handle(const xv1::OrderRequest& req, xv1::OrderResponse* resp) {
    if (args_.echo) {  // transport-cost reference: no lock, no engine, no log
      resp->set_client_tag(req.client_tag());
      return;
    }
    Message m = to_message(req);
    std::lock_guard<std::mutex> g(mu_);
    sink_.clear();
    if (m.symbol % args_.shards != args_.shard || m.symbol >= args_.symbols) {
      sink_.rejected(m.symbol, m.order_id, RejectReason::UnknownSymbol);
    } else {
      engine_.apply(m, sink_);
    }
    logs_.write(m, sink_.events.data(), sink_.events.size());
    ++messages_;
    events_ += sink_.events.size();
    resp->mutable_events()->Reserve(static_cast<int>(sink_.events.size()));
    for (const Event& e : sink_.events) to_proto(e, resp->add_events());
    resp->set_client_tag(req.client_tag());
  }

  Args args_;
  std::mutex mu_;
  Eng engine_;
  EventSink sink_;
  Logs logs_;
  uint64_t messages_ = 0;
  uint64_t events_ = 0;
};

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

template <class Eng>
int serve(const Args& a) {
  Service<Eng> service(a);
  grpc::EnableDefaultHealthCheckService(true);
  grpc::reflection::InitProtoReflectionServerBuilderPlugin();
  grpc::ServerBuilder b;
  std::string addr = "0.0.0.0:" + std::to_string(a.port);
  b.AddListeningPort(addr, grpc::InsecureServerCredentials());
  b.RegisterService(&service);
  std::unique_ptr<grpc::Server> server(b.BuildAndStart());
  if (!server) {
    std::fprintf(stderr, "failed to bind %s\n", addr.c_str());
    return 1;
  }
  std::fprintf(stderr, "exchange_server shard %u/%u, %u symbols, %s book%s, listening on %s\n",
               a.shard, a.shards, a.symbols, a.book.c_str(), a.echo ? ", ECHO MODE" : "",
               addr.c_str());
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  while (!g_stop) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    service.flush();
  }
  server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(2));
  service.flush();
  std::fprintf(stderr, "exchange_server shard %u stopped\n", a.shard);
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  return a.book == "map" ? serve<MapEngine>(a) : serve<FastEngine>(a);
}
