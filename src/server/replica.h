// RaftHost: runs one raft::Node for a shard replica group inside exchange_server.
//
// Threads: one Raft loop thread owns the Node (ticks, inbound messages,
// proposals, persistence, outbound fan-out, applying committed entries); one
// sender thread per peer drains a bounded queue with short-deadline unary
// gRPC calls (loss is fine, Raft retries). gRPC handler threads only enqueue.
//
// Client path: submit() enqueues a proposal and waits on a promise that the
// loop fulfils when the entry at that index commits with the same payload.
// A leader change does not fail the proposal early: if the entry still
// commits under the new leader the client gets its events (no duplicate
// retry); if a different entry lands at that index the client is told to
// retry at the new leader. Only a client timeout leaves the outcome unknown.
//
// Persistence: raft.log is append-only (term, len, payload records); raft.meta
// holds current_term and voted_for; both live in the replica's log dir. On a
// log conflict the file is rewritten. fsync is optional (--raft-fsync) and off
// by default, which is stated in the results.
#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/types.h"
#include "raft/raft.h"
#include "raft/raft_log.h"

namespace exchange {

namespace xv1 = exchange::v1;

struct ReplicaConfig {
  std::vector<std::string> replicas;  // host:port of every replica, index = node id
  uint32_t id = 0;
  int tick_ms = 5;
  std::string dir;  // where raft.log / raft.meta live ("" = memory only)
  bool fsync = false;
  raft::Config raft;
};

class RaftHost {
 public:
  // apply(m, out): apply one committed message to the engine and fill its events.
  using Apply = std::function<void(const Message&, std::vector<Event>&)>;
  enum class Result { Applied, NotLeader, Timeout };

  RaftHost(ReplicaConfig cfg, Apply apply) : cfg_(std::move(cfg)), apply_(std::move(apply)) {
    std::vector<raft::NodeId> peers;
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i)
      if (i != cfg_.id) peers.push_back(i);
    uint64_t seed = 0x9E3779B97F4A7C15ull ^ (static_cast<uint64_t>(cfg_.id) << 32) ^
                    static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
    node_ = std::make_unique<raft::Node>(cfg_.id, peers, cfg_.raft, seed);
    load_persistent();
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i) {
      if (i == cfg_.id) {
        stubs_.push_back(nullptr);
        continue;
      }
      grpc::ChannelArguments ca;
      ca.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 1000);
      ca.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, 50);
      ca.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, 200);
      stubs_.push_back(xv1::Raft::NewStub(
          grpc::CreateCustomChannel(cfg_.replicas[i], grpc::InsecureChannelCredentials(), ca)));
    }
    for (size_t i = 0; i < cfg_.replicas.size(); ++i) peer_queues_.push_back(std::make_unique<PeerQueue>());
  }

  ~RaftHost() { stop(); }

  void start() {
    running_ = true;
    loop_ = std::thread([this] { loop(); });
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i)
      if (i != cfg_.id) senders_.emplace_back([this, i] { sender(i); });
  }

  void stop() {
    if (!running_.exchange(false)) return;
    cv_.notify_all();
    for (auto& q : peer_queues_) q->cv.notify_all();
    if (loop_.joinable()) loop_.join();
    for (auto& t : senders_)
      if (t.joinable()) t.join();
    senders_.clear();
  }

  // gRPC handler path: enqueue an inbound Raft message.
  void step(const xv1::RaftMessage& pm) {
    raft::Message m;
    m.type = static_cast<raft::MsgType>(pm.type());
    m.from = pm.from();
    m.to = pm.to();
    m.term = pm.term();
    m.last_log_index = pm.last_log_index();
    m.last_log_term = pm.last_log_term();
    m.ok = pm.ok();
    m.prev_log_index = pm.prev_log_index();
    m.prev_log_term = pm.prev_log_term();
    m.leader_commit = pm.leader_commit();
    m.match_index = pm.match_index();
    m.hint_index = pm.hint_index();
    m.entries.reserve(static_cast<size_t>(pm.entries_size()));
    for (const auto& e : pm.entries()) m.entries.push_back({e.term(), e.index(), e.payload()});
    {
      std::lock_guard<std::mutex> g(mu_);
      inbound_.push_back(std::move(m));
    }
    cv_.notify_one();
  }

  // Client path. Blocks until applied, told to redirect, or timeout.
  Result submit(const Message& m, std::vector<Event>& out, std::string& leader_hint,
                std::chrono::milliseconds timeout) {
    auto p = std::make_shared<Pending>();
    p->payload.assign(reinterpret_cast<const char*>(&m), sizeof m);
    auto fut = p->promise.get_future();
    {
      std::lock_guard<std::mutex> g(mu_);
      if (snapshot_role_ != raft::Role::Leader) {
        leader_hint = leader_address_locked();
        return Result::NotLeader;
      }
      proposals_.push_back(p);
    }
    cv_.notify_one();
    if (fut.wait_for(timeout) != std::future_status::ready) {
      std::lock_guard<std::mutex> g(mu_);
      p->abandoned = true;
      return Result::Timeout;
    }
    Outcome o = fut.get();
    if (!o.applied) {
      std::lock_guard<std::mutex> g(mu_);
      leader_hint = leader_address_locked();
      return Result::NotLeader;
    }
    out = std::move(o.events);
    return Result::Applied;
  }

  // Metrics (cheap snapshots refreshed by the loop).
  raft::Role role() const { return snapshot_role_; }
  raft::Term term() const { return snapshot_term_; }
  raft::Index commit_index() const { return snapshot_commit_; }
  std::string leader_address() {
    std::lock_guard<std::mutex> g(mu_);
    return leader_address_locked();
  }
  uint64_t applied() const { return applied_; }
  uint64_t leader_changes() const { return leader_changes_; }
  uint64_t coalesced() const { return coalesced_; }
  uint64_t send_failures() const { return send_failures_; }

 private:
  struct Outcome {
    bool applied = false;
    std::vector<Event> events;
  };
  struct Pending {
    std::string payload;
    std::promise<Outcome> promise;
    bool abandoned = false;
  };
  struct PeerQueue {
    std::mutex mu;
    std::condition_variable cv;
    std::deque<raft::Message> q;
  };

  std::string leader_address_locked() const {
    if (snapshot_leader_ && *snapshot_leader_ < cfg_.replicas.size()) return cfg_.replicas[*snapshot_leader_];
    return "";
  }

  void loop() {
    using Clock = std::chrono::steady_clock;
    auto next_tick = Clock::now() + std::chrono::milliseconds(cfg_.tick_ms);
    std::vector<raft::Message> inbound;
    std::vector<std::shared_ptr<Pending>> proposals;
    std::optional<raft::NodeId> last_leader;
    while (running_) {
      {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait_until(lk, next_tick, [&] { return !inbound_.empty() || !proposals_.empty() || !running_; });
        inbound.swap(inbound_);
        proposals.swap(proposals_);
      }
      auto now = Clock::now();
      while (now >= next_tick) {
        node_->tick();
        next_tick += std::chrono::milliseconds(cfg_.tick_ms);
      }
      for (const auto& m : inbound) node_->handle(m);
      inbound.clear();
      for (auto& p : proposals) {
        auto idx = node_->propose(p->payload);
        if (!idx) {
          p->promise.set_value(Outcome{});
          continue;
        }
        pending_[*idx] = std::move(p);
      }
      proposals.clear();
      // Persist before anything leaves this node (votes and log entries).
      if (node_->persist_dirty()) {
        persist();
        node_->clear_dirty();
      }
      for (auto& m : node_->take_outbound()) {
        auto& pq = *peer_queues_[m.to];
        std::lock_guard<std::mutex> g(pq.mu);
        if (pq.q.size() >= 4096) pq.q.pop_front();
        pq.q.push_back(std::move(m));
        pq.cv.notify_one();
      }
      for (auto& e : node_->take_committed()) {
        auto it = pending_.find(e.index);
        if (e.payload.size() == sizeof(Message)) {
          Message m;
          std::memcpy(&m, e.payload.data(), sizeof m);
          std::vector<Event> events;
          apply_(m, events);
          ++applied_;
          if (it != pending_.end()) {
            if (it->second->payload == e.payload) {
              it->second->promise.set_value(Outcome{true, std::move(events)});
            } else {
              it->second->promise.set_value(Outcome{});  // someone else's entry landed here
            }
            pending_.erase(it);
          }
        } else if (it != pending_.end()) {
          it->second->promise.set_value(Outcome{});
          pending_.erase(it);
        }
      }
      // Refresh snapshots for the handler threads.
      {
        std::lock_guard<std::mutex> g(mu_);
        snapshot_role_ = node_->role();
        snapshot_term_ = node_->term();
        snapshot_commit_ = node_->commit_index();
        snapshot_leader_ = node_->leader();
        if (snapshot_leader_ != last_leader) {
          if (snapshot_leader_) ++leader_changes_;
          last_leader = snapshot_leader_;
        }
      }
    }
    for (auto& [idx, p] : pending_) p->promise.set_value(Outcome{});
    pending_.clear();
  }

  void sender(uint32_t peer) {
    auto& pq = *peer_queues_[peer];
    while (running_) {
      std::deque<raft::Message> raw;
      {
        std::unique_lock<std::mutex> lk(pq.mu);
        pq.cv.wait(lk, [&] { return !pq.q.empty() || !running_; });
        raw.swap(pq.q);
      }
      // Coalesce: between two responses from this peer the leader's next_index
      // does not move, so consecutive AppendEntries carry nested windows from
      // the same start and the newest one (latest leader_commit, widest window)
      // subsumes the rest. If next_index did move, the peer already acknowledged
      // the dropped prefix. Votes and responses are all kept, in order.
      std::deque<raft::Message> batch;
      size_t last_append = raw.size();
      for (size_t i = raw.size(); i-- > 0;)
        if (raw[i].type == raft::MsgType::AppendEntries) {
          last_append = i;
          break;
        }
      for (size_t i = 0; i < raw.size(); ++i) {
        if (raw[i].type == raft::MsgType::AppendEntries && i != last_append) {
          ++coalesced_;
          continue;
        }
        batch.push_back(std::move(raw[i]));
      }
      for (const auto& m : batch) {
        xv1::RaftMessage pm;
        pm.set_type(static_cast<uint32_t>(m.type));
        pm.set_from(m.from);
        pm.set_to(m.to);
        pm.set_term(m.term);
        pm.set_last_log_index(m.last_log_index);
        pm.set_last_log_term(m.last_log_term);
        pm.set_ok(m.ok);
        pm.set_prev_log_index(m.prev_log_index);
        pm.set_prev_log_term(m.prev_log_term);
        pm.set_leader_commit(m.leader_commit);
        pm.set_match_index(m.match_index);
        pm.set_hint_index(m.hint_index);
        for (const auto& e : m.entries) {
          auto* pe = pm.add_entries();
          pe->set_term(e.term);
          pe->set_index(e.index);
          pe->set_payload(e.payload);
        }
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(100));
        ctx.set_wait_for_ready(false);
        xv1::RaftAck ack;
        grpc::Status st = stubs_[peer]->Step(&ctx, pm, &ack);
        if (!st.ok()) ++send_failures_;
      }
    }
  }

  // ---- persistence ------------------------------------------------------

  std::string log_path() const { return cfg_.dir + "/raft.log"; }
  std::string meta_path() const { return cfg_.dir + "/raft.meta"; }

  void load_persistent() {
    if (cfg_.dir.empty()) return;
    raft::PersistentState ps;
    if (FILE* f = std::fopen(meta_path().c_str(), "rb")) {
      uint64_t term = 0;
      uint32_t voted = 0;
      if (std::fread(&term, sizeof term, 1, f) == 1 && std::fread(&voted, sizeof voted, 1, f) == 1) {
        ps.current_term = term;
        if (voted) ps.voted_for = voted - 1;
      }
      std::fclose(f);
    }
    raft::LoadedLog loaded = raft::read_log(log_path());
    if (loaded.corrupt) {  // not a torn write: entries a quorum counted may be damaged
      std::fprintf(stderr,
                   "replica %u: raft.log fails its checksum after %zu good entries (byte %llu) "
                   "and more records follow; refusing to start. Restore this replica from a "
                   "healthy peer (delete its log dir) once the cause is understood.\n",
                   cfg_.id, loaded.entries.size(),
                   static_cast<unsigned long long>(loaded.good_bytes));
      std::exit(3);
    }
    if (loaded.torn) {  // crash mid-append: drop the partial record from the file too
      std::fprintf(stderr, "replica %u: torn raft.log tail, truncating to %llu bytes\n", cfg_.id,
                   static_cast<unsigned long long>(loaded.good_bytes));
      if (!raft::truncate_log(log_path(), loaded.good_bytes)) {
        std::perror("truncate raft.log");
        std::abort();  // appending behind garbage would lose entries on the next restart
      }
    }
    ps.log = std::move(loaded.entries);
    persisted_entries_ = ps.log.size();
    persisted_last_term_ = ps.log.empty() ? 0 : ps.log.back().term;
    persisted_term_ = ps.current_term;
    persisted_vote_ = ps.voted_for;
    if (!ps.log.empty() || ps.current_term) {
      std::fprintf(stderr, "replica %u restored term %llu, %zu log entries\n", cfg_.id,
                   static_cast<unsigned long long>(ps.current_term), ps.log.size());
      node_->restore(std::move(ps));
    }
    log_file_ = std::fopen(log_path().c_str(), "ab");
  }

  void persist() {
    if (cfg_.dir.empty()) return;
    const auto& ps = node_->persistent();
    if (ps.current_term != persisted_term_ || ps.voted_for != persisted_vote_) {
      std::string tmp = meta_path() + ".tmp";
      if (FILE* f = std::fopen(tmp.c_str(), "wb")) {
        uint64_t term = ps.current_term;
        uint32_t voted = ps.voted_for ? *ps.voted_for + 1 : 0;
        std::fwrite(&term, sizeof term, 1, f);
        std::fwrite(&voted, sizeof voted, 1, f);
        if (cfg_.fsync) fsync(fileno(f));
        std::fclose(f);
        std::rename(tmp.c_str(), meta_path().c_str());
      }
      persisted_term_ = ps.current_term;
      persisted_vote_ = ps.voted_for;
    }
    // Append-only fast path: the persisted prefix is unchanged.
    bool prefix_ok = ps.log.size() >= persisted_entries_ &&
                     (persisted_entries_ == 0 || ps.log[persisted_entries_ - 1].term == persisted_last_term_);
    if (!prefix_ok) {  // conflict truncated our log: rewrite
      if (log_file_) std::fclose(log_file_);
      log_file_ = std::fopen(log_path().c_str(), "wb");
      persisted_entries_ = 0;
      ++rewrites_;
    }
    if (!log_file_) return;
    for (size_t i = persisted_entries_; i < ps.log.size(); ++i)
      raft::append_entry(log_file_, ps.log[i].term, ps.log[i].payload);
    if (ps.log.size() != persisted_entries_) {
      std::fflush(log_file_);
      if (cfg_.fsync) fsync(fileno(log_file_));
      persisted_entries_ = ps.log.size();
      persisted_last_term_ = ps.log.back().term;
    }
  }

  ReplicaConfig cfg_;
  Apply apply_;
  std::unique_ptr<raft::Node> node_;
  std::vector<std::unique_ptr<xv1::Raft::Stub>> stubs_;
  std::vector<std::unique_ptr<PeerQueue>> peer_queues_;
  std::thread loop_;
  std::vector<std::thread> senders_;
  std::atomic<bool> running_{false};

  std::mutex mu_;
  std::condition_variable cv_;
  std::vector<raft::Message> inbound_;
  std::vector<std::shared_ptr<Pending>> proposals_;
  std::map<raft::Index, std::shared_ptr<Pending>> pending_;  // loop thread only

  std::atomic<raft::Role> snapshot_role_{raft::Role::Follower};
  std::atomic<raft::Term> snapshot_term_{0};
  std::atomic<raft::Index> snapshot_commit_{0};
  std::optional<raft::NodeId> snapshot_leader_;  // under mu_
  std::atomic<uint64_t> applied_{0}, leader_changes_{0}, send_failures_{0}, rewrites_{0}, coalesced_{0};

  FILE* log_file_ = nullptr;
  size_t persisted_entries_ = 0;
  raft::Term persisted_last_term_ = 0;
  raft::Term persisted_term_ = 0;
  std::optional<raft::NodeId> persisted_vote_;
};

}  // namespace exchange
