// exchange_sdk::Client: thin C++ SDK over the gRPC service. Header-only apart
// from the generated protobuf/gRPC code (link against exchange_proto).
//
//   exchange_sdk::Client c({"127.0.0.1:50051", "127.0.0.1:50052"}, /*account=*/7);
//   auto evs = c.new_order(/*symbol=*/0, Side::Buy, /*qty=*/10, /*price=*/100);
//   c.cancel(0, evs[0].id1);
//   auto sub = c.subscribe_executions([](const Event& e) { ... });   // drop copy thread
//   sub.stop();
//
// Routing and id allocation follow the Python SDK: shard = symbol % targets,
// order id = (account << 48) | n. Prices and quantities are the engine's
// integer ticks and lots.
#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/types.h"
#include "server/channel_args.h"

namespace exchange_sdk {

using exchange::AccountId;
using exchange::Event;
using exchange::EventType;
using exchange::MsgKind;
using exchange::OrderId;
using exchange::Price;
using exchange::Qty;
using exchange::Side;
using exchange::SymbolId;
using exchange::TimeInForce;
namespace xv1 = exchange::v1;

inline Event from_proto(const xv1::Event& e) {
  Event out{};
  out.type = static_cast<EventType>(e.type());
  out.aux = static_cast<uint8_t>(e.aux());
  out.symbol = e.symbol();
  out.seq = e.seq();
  out.id1 = e.id1();
  out.id2 = e.id2();
  out.price = e.price();
  out.qty = e.qty();
  return out;
}

// A running server-stream subscription; stop() cancels and joins.
class Subscription {
 public:
  Subscription() = default;
  Subscription(Subscription&&) = default;
  Subscription& operator=(Subscription&&) = default;
  ~Subscription() { stop(); }
  void stop() {
    if (ctx_) ctx_->TryCancel();
    if (thread_ && thread_->joinable()) thread_->join();
    thread_.reset();
  }
  bool dropped() const { return dropped_ && *dropped_; }

 private:
  friend class Client;
  std::unique_ptr<grpc::ClientContext> ctx_;
  std::unique_ptr<std::thread> thread_;
  std::shared_ptr<std::atomic<bool>> dropped_;
};

struct MdUpdate {
  uint32_t type;  // 0 level, 1 trade, 2 snapshot level, 3 heartbeat
  uint32_t side;
  SymbolId symbol;
  uint64_t seq;
  Price price;
  Qty qty;
};

class Client {
 public:
  Client(std::vector<std::string> targets, AccountId account,
         std::chrono::milliseconds timeout = std::chrono::seconds(2))
      : account_(account), timeout_(timeout) {
    if (targets.empty()) throw std::invalid_argument("need at least one target");
    if (account == 0 || account >= 0xFF00) throw std::invalid_argument("account must be in 1..65279");
    for (auto& t : targets) {
      // Capped reconnect backoff (server/channel_args.h): a restarted shard is reachable
      // again within 0.5 s of coming back.
      channels_.push_back(
          grpc::CreateCustomChannel(t, grpc::InsecureChannelCredentials(), exchange::net::client_channel_args()));
      stubs_.push_back(xv1::Exchange::NewStub(channels_.back()));
    }
  }

  AccountId account() const { return account_; }
  size_t shards() const { return stubs_.size(); }
  size_t shard_of(SymbolId s) const { return s % stubs_.size(); }
  OrderId next_id() { return (static_cast<OrderId>(account_) << 48) | ++counter_; }

  // Each call returns the events the engine produced, or throws grpc failure as std::runtime_error.
  std::vector<Event> new_order(SymbolId symbol, Side side, Qty qty, Price price = 0,
                               TimeInForce tif = TimeInForce::GTC, OrderId id = 0) {
    xv1::OrderRequest r;
    r.set_kind(xv1::OrderRequest::NEW);
    r.set_side(side == Side::Buy ? xv1::OrderRequest::BUY : xv1::OrderRequest::SELL);
    r.set_tif(tif == TimeInForce::GTC ? xv1::OrderRequest::GTC : xv1::OrderRequest::IOC);
    r.set_symbol(symbol);
    r.set_order_id(id ? id : next_id());
    r.set_account(account_);
    r.set_price(price);
    r.set_qty(qty);
    return submit(r);
  }
  std::vector<Event> cancel(SymbolId symbol, OrderId id) {
    xv1::OrderRequest r;
    r.set_kind(xv1::OrderRequest::CANCEL);
    r.set_symbol(symbol);
    r.set_order_id(id);
    return submit(r);
  }
  // qty is the new TOTAL quantity. On success events[0] is Replaced with id2 = new id.
  std::vector<Event> replace(SymbolId symbol, OrderId orig, Qty qty, Price price, OrderId id = 0) {
    xv1::OrderRequest r;
    r.set_kind(xv1::OrderRequest::REPLACE);
    r.set_symbol(symbol);
    r.set_order_id(id ? id : next_id());
    r.set_orig_order_id(orig);
    r.set_price(price);
    r.set_qty(qty);
    return submit(r);
  }

  // Status (DESIGN.md 14.3): one Status event, aux = OrderState. Ordered like an
  // order; an id the shard never accepted is fenced, so its late New is rejected.
  std::vector<Event> status(SymbolId symbol, OrderId id) {
    xv1::OrderRequest r;
    r.set_kind(xv1::OrderRequest::STATUS);
    r.set_symbol(symbol);
    r.set_order_id(id);
    return submit(r);
  }

  std::vector<Event> submit(const xv1::OrderRequest& r) {
    xv1::OrderResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + timeout_);
    grpc::Status st = stubs_[shard_of(r.symbol())]->Submit(&ctx, r, &resp);
    if (!st.ok()) throw std::runtime_error("Submit failed: " + st.error_message());
    std::vector<Event> out;
    out.reserve(static_cast<size_t>(resp.events_size()));
    for (const auto& e : resp.events()) out.push_back(from_proto(e));
    return out;
  }

  // Drop copy for this account on one shard; `on_event` runs on the subscription thread.
  Subscription subscribe_executions(std::function<void(const Event&)> on_event, size_t shard = 0) {
    Subscription s;
    s.ctx_ = std::make_unique<grpc::ClientContext>();
    s.dropped_ = std::make_shared<std::atomic<bool>>(false);
    auto* ctx = s.ctx_.get();
    auto dropped = s.dropped_;
    auto* stub = stubs_[shard].get();
    AccountId acct = account_;
    s.thread_ = std::make_unique<std::thread>([=, cb = std::move(on_event)] {
      xv1::ExecutionRequest req;
      req.add_accounts(acct);
      auto reader = stub->SubscribeExecutions(ctx, req);
      xv1::ExecutionBatch b;
      while (reader->Read(&b)) {
        for (const auto& e : b.events()) cb(from_proto(e));
        if (b.flags() & 1) *dropped = true;
      }
    });
    return s;
  }

  // Market data (snapshot then deltas) for the given symbols on one shard.
  Subscription subscribe_market_data(std::vector<SymbolId> symbols,
                                     std::function<void(const MdUpdate&)> on_update,
                                     size_t shard = 0, uint32_t depth = 10) {
    Subscription s;
    s.ctx_ = std::make_unique<grpc::ClientContext>();
    s.dropped_ = std::make_shared<std::atomic<bool>>(false);
    auto* ctx = s.ctx_.get();
    auto dropped = s.dropped_;
    auto* stub = stubs_[shard].get();
    s.thread_ = std::make_unique<std::thread>([=, cb = std::move(on_update), syms = std::move(symbols)] {
      xv1::MarketDataRequest req;
      for (auto sym : syms) req.add_symbols(sym);
      req.set_depth(depth);
      auto reader = stub->SubscribeMarketData(ctx, req);
      xv1::MarketDataBatch b;
      while (reader->Read(&b)) {
        for (const auto& u : b.updates())
          cb(MdUpdate{u.type(), u.side(), u.symbol(), u.seq(), u.price(), u.qty()});
        if (b.flags() & 1) *dropped = true;
      }
    });
    return s;
  }

 private:
  AccountId account_;
  std::chrono::milliseconds timeout_;
  std::vector<std::shared_ptr<grpc::Channel>> channels_;
  std::vector<std::unique_ptr<xv1::Exchange::Stub>> stubs_;
  std::atomic<uint64_t> counter_{0};
};

}  // namespace exchange_sdk
