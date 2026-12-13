// RaftHost: runs one raft::Node for a shard replica group inside exchange_server.
//
// Threads: one Raft loop thread owns the Node (ticks, inbound messages,
// proposals, persistence, outbound fan-out, applying committed entries); one
// sender thread per peer drains a bounded queue with short-deadline unary
// gRPC calls (loss is fine, Raft retries). gRPC handler threads only enqueue.
//
// Client path: submit() enqueues a proposal and returns; the loop calls its
// completion when the entry at that index commits with the same payload, or
// when it can tell the client to go elsewhere, or (checked every pass, so to
// within a tick) when the proposal's deadline passes. The completion runs on
// the loop thread, exactly once, and must not block (it finishes a gRPC call).
// A leader change does not fail the proposal early: if the entry still
// commits under the new leader the client gets its events (no duplicate
// retry); if a different entry lands at that index the client is told to
// retry at the new leader. Only a client timeout leaves the outcome unknown.
//
// Persistence goes through a raft::LogStore (raft/log_store.h): the host works
// out what changed since its last pass and the store keeps it. The default is
// raft::FileLogStore (raft/file_log_store.h): raft.log is append-only (term,
// len, crc, payload records), raft.meta holds current_term and voted_for, both
// in the replica's log dir; on a log conflict the file is rewritten. fsync is
// optional (--raft-fsync) and off by default, which is stated in the results.
//
// Snapshots: every `snapshot_every` applied entries the loop asks the host
// service for a state image (TakeSnapshot) and compacts the Raft log up to the
// last applied entry. raft.snap is written first, then raft.log is rewritten
// to start after it (raft_log.h). On restart the image is handed back to the
// service (Restore) before any entry is applied, and only the entries after it
// are replayed. A follower whose next entry was compacted away on the leader
// receives the image in an InstallSnapshot message (at most one in flight per
// peer every 200 ms) and restores it the same way.
#pragma once

#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/types.h"
#include "raft/file_log_store.h"
#include "raft/host_clock.h"
#include "raft/log_store.h"
#include "raft/raft.h"
#include "server/channel_args.h"

namespace exchange {

namespace xv1 = exchange::v1;

struct ReplicaConfig {
  std::vector<std::string> replicas;  // host:port of every replica, index = node id
  uint32_t id = 0;
  int tick_ms = 5;
  std::string dir;  // where raft.log / raft.meta live ("" = memory only)
  bool fsync = false;
  // With fsync: appended entries are written by the loop and synced by a second
  // thread; acknowledgements and the leader's own count wait for the sync
  // (raft::Config::durable_acks), heartbeats and everything else do not. The
  // term, the vote, a snapshot and a rewritten log are still synced by the loop
  // before anything leaves.
  bool fsync_async = false;
  // Where the Raft state is kept. Unset: raft::FileLogStore on `dir` with the
  // two fsync settings above, or memory only when `dir` is empty.
  std::shared_ptr<raft::LogStore> store;
  uint64_t snapshot_every = 0;  // applied entries between snapshots (0 = never compact)
  raft::Config raft;
};

class RaftHost {
 public:
  // apply(m, out): apply one committed message to the engine and fill its events.
  using Apply = std::function<void(const Message&, std::vector<Event>&)>;
  // take(): the state image after the last applied entry. restore(image): replace
  // the state machine with an image; false if it does not parse.
  using TakeSnapshot = std::function<std::string()>;
  using Restore = std::function<bool(const std::string&)>;
  enum class Result { Applied, NotLeader, Timeout };
  // Called once with the outcome; events are the entry's (Applied only) and
  // leader is the hint for NotLeader (may be empty).
  using Done = std::function<void(Result, std::vector<Event>&& events, const std::string& leader)>;

  RaftHost(ReplicaConfig cfg, Apply apply, TakeSnapshot take = {}, Restore restore = {})
      : cfg_(std::move(cfg)), apply_(std::move(apply)), take_(std::move(take)), restore_(std::move(restore)) {
    std::vector<raft::NodeId> peers;
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i)
      if (i != cfg_.id) peers.push_back(i);
    uint64_t seed = 0x9E3779B97F4A7C15ull ^ (static_cast<uint64_t>(cfg_.id) << 32) ^
                    static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
    store_ = cfg_.store;
    if (!store_ && !cfg_.dir.empty()) {
      raft::FileLogStore::Options o;
      o.dir = cfg_.dir;
      o.replica = cfg_.id;
      o.fsync = cfg_.fsync;
      o.fsync_async = cfg_.fsync_async;
      // Test only, a slow disk: each fsync of appended entries first sleeps the
      // milliseconds this file holds at that moment (missing or empty: none), so a
      // test can slow one replica's disk while the group runs.
      if (const char* f = std::getenv("EXCHANGE_TEST_FSYNC_DELAY_FILE")) o.fsync_delay_file = f;
      store_ = std::make_shared<raft::FileLogStore>(std::move(o));
    }
    // The store makes appended entries durable off this loop: acknowledge and
    // count only what it reports (set_durable() in loop()).
    cfg_.raft.durable_acks = store_ && store_->trailing_durability();
    node_ = std::make_unique<raft::Node>(cfg_.id, peers, cfg_.raft, seed);
    load_persistent();
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i) {
      if (i == cfg_.id) {
        stubs_.push_back(nullptr);
        continue;
      }
      stubs_.emplace_back();
      renew_channel(i);
    }
    for (size_t i = 0; i < cfg_.replicas.size(); ++i) peer_queues_.push_back(std::make_unique<PeerQueue>());
    last_image_sent_.resize(cfg_.replicas.size());
  }

  ~RaftHost() { stop(); }

  void start() {
    running_ = true;
    loop_ = std::thread([this] { loop(); });
    if (store_) store_->start([this] { durable_moved(); });
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i)
      if (i != cfg_.id) senders_.emplace_back([this, i] { sender(i); });
  }

  void stop() {
    if (!running_.exchange(false)) return;
    cv_.notify_all();
    for (auto& q : peer_queues_) q->cv.notify_all();
    if (loop_.joinable()) loop_.join();
    if (store_) store_->stop();  // waits for an fsync in flight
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
    m.snapshot = pm.snapshot();
    const auto now = std::chrono::steady_clock::now();
    {
      std::lock_guard<std::mutex> g(mu_);
      if (m.type == raft::MsgType::AppendEntries) {
        const auto ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count());
        if (pm.sent_steady_ns() != 0 && ns > pm.sent_steady_ns())
          append_delay_max_us_ =
              std::max<uint64_t>(append_delay_max_us_, (ns - pm.sent_steady_ns()) / 1000);
        // Gaps within one leader's term only: across terms the gap holds an
        // election, or a stretch when this replica led.
        if (last_append_ns_ != 0 && m.term == last_append_term_ && ns > last_append_ns_)
          append_gap_max_us_ =
              std::max<uint64_t>(append_gap_max_us_, (ns - last_append_ns_) / 1000);
        last_append_ns_ = ns;
        last_append_term_ = m.term;
        ++appends_received_;
      }
      inbound_.push_back({std::move(m), now});
    }
    cv_.notify_one();
  }

  // Client path: never blocks. `done` runs on the caller's thread if this replica
  // is not the leader (or is stopping), otherwise later on the loop thread.
  void submit(const Message& m, std::chrono::milliseconds timeout, Done done) {
    auto p = std::make_shared<Pending>();
    p->payload.assign(reinterpret_cast<const char*>(&m), sizeof m);
    p->deadline = std::chrono::steady_clock::now() + timeout;
    p->done = std::move(done);
    std::string hint;
    {
      std::lock_guard<std::mutex> g(mu_);
      if (running_ && snapshot_role_ == raft::Role::Leader) {
        proposals_.push_back(std::move(p));
        p = nullptr;
      } else {
        hint = leader_address_locked();
      }
    }
    if (p) return p->done(Result::NotLeader, {}, hint);
    cv_.notify_one();
  }

  // submit() for n messages under one lock and one wake (binary order entry hands
  // over a connection's whole read at once). make_done(i) gives message i's
  // completion; on a follower every completion runs here with NotLeader.
  template <class MakeDone>
  void submit_batch(const Message* ms, size_t n, std::chrono::milliseconds timeout,
                    MakeDone&& make_done) {
    std::vector<std::shared_ptr<Pending>> ps;
    ps.reserve(n);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (size_t i = 0; i < n; ++i) {
      auto p = std::make_shared<Pending>();
      p->payload.assign(reinterpret_cast<const char*>(&ms[i]), sizeof ms[i]);
      p->deadline = deadline;
      p->done = make_done(i);
      ps.push_back(std::move(p));
    }
    std::string hint;
    bool queued = false;
    {
      std::lock_guard<std::mutex> g(mu_);
      if (running_ && snapshot_role_ == raft::Role::Leader) {
        for (auto& p : ps) proposals_.push_back(std::move(p));
        queued = true;
      } else {
        hint = leader_address_locked();
      }
    }
    if (queued) return cv_.notify_one();
    for (auto& p : ps) p->done(Result::NotLeader, {}, hint);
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
  // AppendEntries arrivals at this replica (see InfoResponse): count, longest gap
  // between two, longest produced-to-received delay (same host only).
  uint64_t appends_received() const { return appends_received_; }
  uint64_t append_gap_max_us() const { return append_gap_max_us_; }
  uint64_t append_delay_max_us() const { return append_delay_max_us_; }
  uint64_t coalesced() const { return coalesced_; }
  uint64_t send_failures() const { return send_failures_; }
  raft::Index snapshot_index() const { return snapshot_index_; }
  uint64_t snapshots_taken() const { return snapshots_taken_; }
  uint64_t snapshots_installed() const { return snapshots_installed_; }
  uint64_t snapshot_max_us() const { return snapshot_max_us_; }
  uint64_t snapshot_bytes() const { return snapshot_bytes_; }
  // Election diagnostics (raft::Node::ElectionCounters), plus the timeout in
  // force now and the ticks this host's loop fed late (raft::HostClock).
  uint64_t pre_vote_rounds() const { return pre_vote_rounds_; }
  uint64_t pre_votes_refused_leader_alive() const { return pre_votes_refused_leader_alive_; }
  uint32_t last_fired_timeout() const { return last_fired_timeout_; }
  uint32_t effective_timeout() const { return effective_timeout_; }
  uint64_t dropped_ticks() const { return dropped_ticks_; }

 private:
  struct Pending {
    std::string payload;
    std::chrono::steady_clock::time_point deadline;
    Done done;
  };
  // Loop thread: the client is told to retry elsewhere (hint from the node itself,
  // which may be newer than the handler-thread snapshot).
  void redirect(Pending& p) {
    const auto l = node_->leader();
    p.done(Result::NotLeader, {},
           l && *l < cfg_.replicas.size() ? cfg_.replicas[*l] : std::string());
  }
  // A message for a peer and when the loop produced it (steady_clock ns).
  struct Outbound {
    raft::Message m;
    uint64_t produced_ns = 0;
  };
  struct PeerQueue {
    std::mutex mu;
    std::condition_variable cv;
    std::deque<Outbound> q;
  };

  std::string leader_address_locked() const {
    if (snapshot_leader_ && *snapshot_leader_ < cfg_.replicas.size()) return cfg_.replicas[*snapshot_leader_];
    return "";
  }

  void loop() {
    using Clock = std::chrono::steady_clock;
    raft::HostClock clock(Clock::now(), std::chrono::milliseconds(cfg_.tick_ms));
    std::vector<raft::HostClock::Inbound> inbound;
    std::vector<std::shared_ptr<Pending>> proposals;
    std::optional<raft::NodeId> last_leader;
    while (running_) {
      {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait_until(lk, clock.next_tick(), [&] {
          return !inbound_.empty() || !proposals_.empty() || !running_ || durable_moved_;
        });
        inbound.swap(inbound_);
        proposals.swap(proposals_);
      }
      // The store made more of the log durable: acknowledge and count it. Before
      // this pass's messages are handled, while the log is still exactly what the
      // last persist() wrote: a conflict handled below may replace entries the
      // store's sync covered (persist() then replaces the log and the store
      // starts again from nothing).
      if (durable_moved_.exchange(false)) node_->set_durable(store_->durable_index());
      auto now = Clock::now();
      clock.pass(*node_, inbound, now);
      for (auto& p : proposals) {
        auto idx = node_->propose(p->payload);
        if (!idx) {
          redirect(*p);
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
        if (m.type == raft::MsgType::InstallSnapshot) {  // heartbeats would resend it every tick
          auto& last = last_image_sent_[m.to];
          if (now - last < std::chrono::milliseconds(200)) continue;
          last = now;
        }
        auto& pq = *peer_queues_[m.to];
        const auto produced = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count());
        std::lock_guard<std::mutex> g(pq.mu);
        if (pq.q.size() >= 4096) pq.q.pop_front();
        pq.q.push_back({std::move(m), produced});
        pq.cv.notify_one();
      }
      // A state image (our own after a restart, or one the leader sent) replaces
      // the state machine before any later entry is applied.
      if (auto snap = node_->take_snapshot()) {
        if (!restore_ || !restore_(snap->data)) {
          std::fprintf(stderr, "replica %u: cannot load the state image at index %llu; stopping\n",
                       cfg_.id, static_cast<unsigned long long>(snap->index));
          std::exit(3);
        }
        if (snap->index != restored_own_index_) ++snapshots_installed_;
        snapshot_bytes_ = snap->data.size();
        restored_own_index_ = 0;
        // Proposals at or below it will never come back as entries here.
        for (auto it = pending_.begin(); it != pending_.end() && it->first <= snap->index;) {
          redirect(*it->second);
          it = pending_.erase(it);
        }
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
              it->second->done(Result::Applied, std::move(events), std::string());
            } else {
              redirect(*it->second);  // someone else's entry landed here
            }
            pending_.erase(it);
          }
        } else if (it != pending_.end()) {
          redirect(*it->second);
          pending_.erase(it);
        }
      }
      // Proposals whose client deadline passed: the outcome is unknown (the entry
      // may still commit; it is applied then with no one waiting for it).
      for (auto it = pending_.begin(); it != pending_.end();) {
        if (now >= it->second->deadline) {
          it->second->done(Result::Timeout, {}, std::string());
          it = pending_.erase(it);
        } else {
          ++it;
        }
      }
      if (cfg_.snapshot_every > 0 && take_ &&
          node_->last_applied() >= node_->snapshot_index() + cfg_.snapshot_every) {
        const auto t0 = Clock::now();
        std::string image = take_();
        const auto us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count());
        snapshot_max_us_ = std::max<uint64_t>(snapshot_max_us_, us);
        snapshot_bytes_ = image.size();
        node_->compact(node_->last_applied(), std::move(image));  // persisted on the next pass
        ++snapshots_taken_;
      }
      snapshot_index_ = node_->snapshot_index();
      // Refresh snapshots for the handler threads.
      {
        std::lock_guard<std::mutex> g(mu_);
        snapshot_role_ = node_->role();
        snapshot_term_ = node_->term();
        snapshot_commit_ = node_->commit_index();
        snapshot_leader_ = node_->leader();
        const auto& ec = node_->election_counters();
        pre_vote_rounds_ = ec.pre_vote_rounds;
        pre_votes_refused_leader_alive_ = ec.pre_votes_refused_leader_alive;
        last_fired_timeout_ = ec.last_fired_timeout;
        effective_timeout_ = node_->effective_timeout();
        dropped_ticks_ = clock.dropped_ticks();
        if (snapshot_leader_ != last_leader) {
          if (snapshot_leader_) ++leader_changes_;
          last_leader = snapshot_leader_;
        }
      }
    }
    for (auto& [idx, p] : pending_) redirect(*p);
    pending_.clear();
    {  // submit() refuses once running_ is false; these came before that
      std::lock_guard<std::mutex> g(mu_);
      proposals.swap(proposals_);
    }
    for (auto& p : proposals) redirect(*p);
  }

  // The store's thread: durable_index() moved. Wake the loop, which acknowledges
  // and counts what is durable now.
  void durable_moved() {
    {
      std::lock_guard<std::mutex> g(mu_);
      durable_moved_ = true;
    }
    cv_.notify_one();
  }

  // The peer's channel and stub; replaced only from the constructor and that
  // peer's sender thread.
  void renew_channel(uint32_t peer) {
    grpc::ChannelArguments ca = net::peer_channel_args();  // channel_args.h: why each value
    ca.SetMaxSendMessageSize(1 << 30);  // InstallSnapshot carries the whole state image
    stubs_[peer] = xv1::Raft::NewStub(
        grpc::CreateCustomChannel(cfg_.replicas[peer], grpc::InsecureChannelCredentials(), ca));
  }

  void sender(uint32_t peer) {
    // channel_args.h kPeerChannelRenewMs: after that long without a success, a new
    // channel (and with it a resolver with no backoff), at most that often.
    using Clock = std::chrono::steady_clock;
    const auto renew_after = std::chrono::milliseconds(net::kPeerChannelRenewMs);
    std::optional<Clock::time_point> failing_since;
    auto last_renew = Clock::now();
    auto& pq = *peer_queues_[peer];
    while (running_) {
      std::deque<Outbound> raw;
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
      // The same holds for InstallSnapshot: the newest image subsumes older ones.
      std::deque<Outbound> batch;
      size_t last_append = raw.size(), last_image = raw.size();
      for (size_t i = raw.size(); i-- > 0;) {
        if (raw[i].m.type == raft::MsgType::AppendEntries && last_append == raw.size())
          last_append = i;
        if (raw[i].m.type == raft::MsgType::InstallSnapshot && last_image == raw.size())
          last_image = i;
      }
      for (size_t i = 0; i < raw.size(); ++i) {
        if ((raw[i].m.type == raft::MsgType::AppendEntries && i != last_append) ||
            (raw[i].m.type == raft::MsgType::InstallSnapshot && i != last_image)) {
          ++coalesced_;
          continue;
        }
        batch.push_back(std::move(raw[i]));
      }
      for (const auto& out : batch) {
        const raft::Message& m = out.m;
        xv1::RaftMessage pm;
        pm.set_sent_steady_ns(out.produced_ns);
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
        if (!m.snapshot.empty()) pm.set_snapshot(m.snapshot);
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() +
                         std::chrono::milliseconds(m.snapshot.empty() ? 100 : 5000));
        ctx.set_wait_for_ready(false);
        xv1::RaftAck ack;
        grpc::Status st = stubs_[peer]->Step(&ctx, pm, &ack);
        if (st.ok()) {
          failing_since.reset();
        } else {
          ++send_failures_;
          auto now = Clock::now();
          if (!failing_since) failing_since = now;
          if (now - *failing_since >= renew_after && now - last_renew >= renew_after) {
            renew_channel(peer);
            last_renew = now;
          }
        }
      }
    }
  }

  // ---- persistence ------------------------------------------------------

  void load_persistent() {
    if (!store_) return;
    raft::PersistentState ps = store_->load();
    const raft::Index si = ps.snapshot_index;
    persisted_snapshot_index_ = si;
    restored_own_index_ = si;
    snapshot_index_ = si;
    persisted_entries_ = ps.log.size();
    persisted_last_term_ = ps.log.empty() ? 0 : ps.log.back().term;
    persisted_term_ = ps.current_term;
    persisted_vote_ = ps.voted_for;
    if (!ps.log.empty() || ps.current_term || si) {
      std::fprintf(stderr, "replica %u restored term %llu, snapshot at %llu, %zu log entries after it\n",
                   cfg_.id, static_cast<unsigned long long>(ps.current_term),
                   static_cast<unsigned long long>(si), ps.log.size());
      node_->restore(std::move(ps));
    }
  }

  // What changed since the last pass goes to the store, before anything leaves
  // this node. The store ends the process if it cannot keep a change.
  void persist() {
    if (!store_) return;
    const auto& ps = node_->persistent();
    if (ps.current_term != persisted_term_ || ps.voted_for != persisted_vote_) {
      store_->save_meta(ps.current_term, ps.voted_for);
      persisted_term_ = ps.current_term;
      persisted_vote_ = ps.voted_for;
    }
    // A new snapshot (compaction or one installed from the leader): store it,
    // then replace the log so that it starts after it.
    if (ps.snapshot_index != persisted_snapshot_index_) {
      store_->save_snapshot(ps.snapshot_index, ps.snapshot_term, ps.snapshot);
      persisted_snapshot_index_ = ps.snapshot_index;
      persisted_entries_ = ps.log.size() + 1;  // force the replacement below
      persisted_last_term_ = 0;
    }
    // Append-only fast path: the persisted prefix is unchanged.
    bool prefix_ok = ps.log.size() >= persisted_entries_ &&
                     (persisted_entries_ == 0 || ps.log[persisted_entries_ - 1].term == persisted_last_term_);
    if (!prefix_ok) {  // conflict truncated our log, or it was compacted: replace it whole
      store_->replace_log(ps.snapshot_index, ps.snapshot_term, ps.log);
      persisted_entries_ = ps.log.size();
      persisted_last_term_ = ps.log.empty() ? 0 : ps.log.back().term;
      ++rewrites_;
      node_->set_durable(node_->last_log_index());  // a replaced log is durable on return
      return;
    }
    if (ps.log.size() != persisted_entries_) {
      store_->append(ps.log, persisted_entries_, ps.snapshot_index + ps.log.size());
      persisted_entries_ = ps.log.size();
      persisted_last_term_ = ps.log.back().term;
    }
  }

  ReplicaConfig cfg_;
  Apply apply_;
  TakeSnapshot take_;
  Restore restore_;
  std::unique_ptr<raft::Node> node_;
  std::vector<std::unique_ptr<xv1::Raft::Stub>> stubs_;
  std::vector<std::unique_ptr<PeerQueue>> peer_queues_;
  std::thread loop_;
  std::vector<std::thread> senders_;
  std::shared_ptr<raft::LogStore> store_;  // null: memory only
  std::atomic<bool> durable_moved_{false};  // the store reported more of the log durable
  std::atomic<bool> running_{false};

  std::mutex mu_;
  std::condition_variable cv_;
  std::vector<raft::HostClock::Inbound> inbound_;
  std::vector<std::shared_ptr<Pending>> proposals_;
  std::map<raft::Index, std::shared_ptr<Pending>> pending_;  // loop thread only

  std::atomic<raft::Role> snapshot_role_{raft::Role::Follower};
  std::atomic<raft::Term> snapshot_term_{0};
  std::atomic<raft::Index> snapshot_commit_{0};
  std::optional<raft::NodeId> snapshot_leader_;  // under mu_
  std::atomic<uint64_t> applied_{0}, leader_changes_{0}, send_failures_{0}, rewrites_{0}, coalesced_{0};
  // Written under mu_ by step(), read without it by Info.
  std::atomic<uint64_t> appends_received_{0}, append_gap_max_us_{0}, append_delay_max_us_{0};
  uint64_t last_append_ns_ = 0;      // under mu_
  raft::Term last_append_term_ = 0;  // under mu_
  std::atomic<raft::Index> snapshot_index_{0};
  std::atomic<uint64_t> snapshots_taken_{0}, snapshots_installed_{0}, snapshot_max_us_{0}, snapshot_bytes_{0};
  std::atomic<uint64_t> pre_vote_rounds_{0}, pre_votes_refused_leader_alive_{0}, dropped_ticks_{0};
  std::atomic<uint32_t> last_fired_timeout_{0}, effective_timeout_{0};
  std::vector<std::chrono::steady_clock::time_point> last_image_sent_;  // loop thread only
  raft::Index restored_own_index_ = 0;       // the image loaded from disk at start (not "installed")
  raft::Index persisted_snapshot_index_ = 0;

  // What the store holds, as far as persist() needs it to see what changed.
  size_t persisted_entries_ = 0;
  raft::Term persisted_last_term_ = 0;
  raft::Term persisted_term_ = 0;
  std::optional<raft::NodeId> persisted_vote_;
};

}  // namespace exchange
