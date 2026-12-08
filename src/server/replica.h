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
// Persistence: raft.log is append-only (term, len, crc, payload records);
// raft.meta holds current_term and voted_for; both live in the replica's log
// dir. On a log conflict the file is rewritten. fsync is optional
// (--raft-fsync) and off by default, which is stated in the results.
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
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/types.h"
#include "raft/host_clock.h"
#include "raft/log_syncer.h"
#include "raft/raft.h"
#include "raft/raft_log.h"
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

  RaftHost(ReplicaConfig cfg, Apply apply, TakeSnapshot take = {}, Restore restore = {})
      : cfg_(std::move(cfg)), apply_(std::move(apply)), take_(std::move(take)), restore_(std::move(restore)) {
    std::vector<raft::NodeId> peers;
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i)
      if (i != cfg_.id) peers.push_back(i);
    uint64_t seed = 0x9E3779B97F4A7C15ull ^ (static_cast<uint64_t>(cfg_.id) << 32) ^
                    static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
    cfg_.raft.durable_acks = cfg_.fsync && cfg_.fsync_async && !cfg_.dir.empty();
    if (cfg_.raft.durable_acks)
      syncer_ = std::make_unique<raft::LogSyncer>(raft::LogSyncer::Hooks{
          [this](uint64_t gen) { return sync_log_file(gen); },
          [this] { sync_counted(); },
          [this] { sync_failed(); },
      });
    // Test only, a slow disk: each fsync of appended entries first sleeps the
    // milliseconds this file holds at that moment (missing or empty: none), so a
    // test can slow one replica's disk while the group runs.
    if (const char* f = std::getenv("EXCHANGE_TEST_FSYNC_DELAY_FILE")) fsync_delay_file_ = f;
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
    if (syncer_) syncer_->start();
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i)
      if (i != cfg_.id) senders_.emplace_back([this, i] { sender(i); });
  }

  void stop() {
    if (!running_.exchange(false)) return;
    cv_.notify_all();
    for (auto& q : peer_queues_) q->cv.notify_all();
    if (loop_.joinable()) loop_.join();
    if (syncer_) syncer_->stop();  // waits for an fsync in flight
    if (sync_file_fd_ >= 0) ::close(sync_file_fd_);
    sync_file_fd_ = -1;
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
    {
      std::lock_guard<std::mutex> g(mu_);
      inbound_.push_back({std::move(m), std::chrono::steady_clock::now()});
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
    raft::HostClock clock(Clock::now(), std::chrono::milliseconds(cfg_.tick_ms));
    std::vector<raft::HostClock::Inbound> inbound;
    std::vector<std::shared_ptr<Pending>> proposals;
    std::optional<raft::NodeId> last_leader;
    while (running_) {
      {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait_until(lk, clock.next_tick(), [&] {
          return !inbound_.empty() || !proposals_.empty() || !running_ || sync_ready_;
        });
        inbound.swap(inbound_);
        proposals.swap(proposals_);
      }
      // An fsync returned: acknowledge and count what it covers. Before this
      // pass's messages are handled, while the log is still exactly what the last
      // persist() wrote: a conflict handled below may replace entries the sync
      // covered (persist() then starts a new file and the syncer starts again).
      if (sync_ready_.exchange(false)) node_->set_durable(syncer_->done());
      auto now = Clock::now();
      clock.pass(*node_, inbound, now);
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
        if (m.type == raft::MsgType::InstallSnapshot) {  // heartbeats would resend it every tick
          auto& last = last_image_sent_[m.to];
          if (now - last < std::chrono::milliseconds(200)) continue;
          last = now;
        }
        auto& pq = *peer_queues_[m.to];
        std::lock_guard<std::mutex> g(pq.mu);
        if (pq.q.size() >= 4096) pq.q.pop_front();
        pq.q.push_back(std::move(m));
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
          it->second->promise.set_value(Outcome{});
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
    for (auto& [idx, p] : pending_) p->promise.set_value(Outcome{});
    pending_.clear();
  }

  // One fsync of appended entries (the test delay stands in for a slow disk).
  bool sync_fd(int fd) {
    if (!fsync_delay_file_.empty()) {
      int ms = 0;
      if (FILE* f = std::fopen(fsync_delay_file_.c_str(), "r")) {
        if (std::fscanf(f, "%d", &ms) != 1) ms = 0;
        std::fclose(f);
      }
      if (ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms));
    }
    return ::fsync(fd) == 0;
  }

  // durable_acks: raft::LogSyncer (raft/log_syncer.h) runs these on its own
  // thread whenever the loop has written past the last sync. The descriptor is
  // the syncer's own, and a new generation means the loop replaced the file (a
  // rewrite, which it syncs itself), so the path is opened again.
  bool sync_log_file(uint64_t gen) {
    if (sync_file_fd_ < 0 || sync_file_gen_ != gen) {
      if (sync_file_fd_ >= 0) ::close(sync_file_fd_);
      sync_file_fd_ = ::open(log_path().c_str(), O_WRONLY);
      sync_file_gen_ = gen;
    }
    const bool ok = sync_file_fd_ >= 0 && sync_fd(sync_file_fd_);
    if (!ok) sync_errno_ = errno;
    return ok;
  }
  void sync_counted() {  // wake the loop: it acknowledges and counts what the sync covers
    {
      std::lock_guard<std::mutex> g(mu_);
      sync_ready_ = true;
    }
    cv_.notify_one();
  }
  [[noreturn]] void sync_failed() {  // the kernel may have dropped the dirty pages
    errno = sync_errno_;
    std::perror("fsync raft.log");
    std::abort();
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
      // The same holds for InstallSnapshot: the newest image subsumes older ones.
      std::deque<raft::Message> batch;
      size_t last_append = raw.size(), last_image = raw.size();
      for (size_t i = raw.size(); i-- > 0;) {
        if (raw[i].type == raft::MsgType::AppendEntries && last_append == raw.size()) last_append = i;
        if (raw[i].type == raft::MsgType::InstallSnapshot && last_image == raw.size()) last_image = i;
      }
      for (size_t i = 0; i < raw.size(); ++i) {
        if ((raw[i].type == raft::MsgType::AppendEntries && i != last_append) ||
            (raw[i].type == raft::MsgType::InstallSnapshot && i != last_image)) {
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

  std::string log_path() const { return cfg_.dir + "/raft.log"; }
  std::string snap_path() const { return cfg_.dir + "/raft.snap"; }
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
    raft::LoadedSnapshot snap = raft::read_snapshot(snap_path());
    if (snap.corrupt) {  // written to a temp file and renamed: damage, not a crash
      std::fprintf(stderr, "replica %u: raft.snap is damaged; refusing to start. Restore this replica "
                   "from a healthy peer (delete its log dir).\n", cfg_.id);
      std::exit(3);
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
    // The log starts at or below the snapshot (it is rewritten only after the
    // snapshot is in place). Entries the snapshot covers are dropped; the one at
    // its index, if still there, must carry its term.
    const raft::Index si = snap.snapshot ? snap.snapshot->index : 0;
    const raft::Term st = snap.snapshot ? snap.snapshot->term : 0;
    bool consistent = loaded.base_index <= si && (loaded.base_index != si || loaded.base_term == st);
    for (auto& e : loaded.entries) {
      if (e.index == si && e.term != st) consistent = false;
      if (e.index > si) ps.log.push_back(std::move(e));
    }
    if (!consistent || (!ps.log.empty() && ps.log.front().index != si + 1)) {
      std::fprintf(stderr, "replica %u: raft.log (base %llu) does not continue raft.snap (index %llu); "
                   "refusing to start\n", cfg_.id, static_cast<unsigned long long>(loaded.base_index),
                   static_cast<unsigned long long>(si));
      std::exit(3);
    }
    if (snap.snapshot) {
      ps.snapshot_index = si;
      ps.snapshot_term = st;
      ps.snapshot = std::move(snap.snapshot->data);
    }
    if (loaded.base_index != si &&  // crashed between writing raft.snap and rewriting raft.log
        !raft::write_log(log_path(), si, st, ps.log, cfg_.fsync)) {
      std::perror("rewrite raft.log");
      std::abort();
    }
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
    open_log_for_append();
    // What was just read may have been written and not synced when the process
    // was killed; restore() counts every entry of it as durable, and the first
    // acknowledgement may cover it.
    // The file may also be new, so its directory entry is synced with it.
    if (cfg_.fsync && (::fsync(fileno(log_file_)) != 0 || !raft::sync_dir_of(log_path()))) {
      std::perror("fsync raft.log on start");
      std::abort();
    }
  }

  // Without the file nothing below is written, and persist() would go on
  // acknowledging entries that are in no log: stop instead.
  void open_log_for_append() {
    log_file_ = std::fopen(log_path().c_str(), "ab");
    if (!log_file_) {
      std::perror("open raft.log for append");
      std::abort();
    }
  }

  void persist() {
    if (cfg_.dir.empty()) return;
    const auto& ps = node_->persistent();
    if (ps.current_term != persisted_term_ || ps.voted_for != persisted_vote_) {
      // A vote that does not reach the disk could be given twice in one term.
      const std::string tmp = meta_path() + ".tmp";
      FILE* f = std::fopen(tmp.c_str(), "wb");
      const uint64_t term = ps.current_term;
      const uint32_t voted = ps.voted_for ? *ps.voted_for + 1 : 0;
      bool ok = f && std::fwrite(&term, sizeof term, 1, f) == 1 &&
                std::fwrite(&voted, sizeof voted, 1, f) == 1;
      if (f) ok = raft::sync_and_close(f, cfg_.fsync) && ok;
      if (!ok || !raft::replace_file(tmp, meta_path(), cfg_.fsync)) {
        std::perror("write raft.meta");
        std::abort();
      }
      persisted_term_ = ps.current_term;
      persisted_vote_ = ps.voted_for;
    }
    // A new snapshot (compaction or one installed from the leader): write it,
    // then rewrite the log to start after it.
    if (ps.snapshot_index != persisted_snapshot_index_) {
      if (!raft::write_snapshot(snap_path(), {ps.snapshot_index, ps.snapshot_term, ps.snapshot}, cfg_.fsync)) {
        std::perror("write raft.snap");
        std::abort();
      }
      persisted_snapshot_index_ = ps.snapshot_index;
      persisted_entries_ = ps.log.size() + 1;  // force the rewrite below
      persisted_last_term_ = 0;
    }
    // Append-only fast path: the persisted prefix is unchanged.
    bool prefix_ok = ps.log.size() >= persisted_entries_ &&
                     (persisted_entries_ == 0 || ps.log[persisted_entries_ - 1].term == persisted_last_term_);
    if (!prefix_ok) {  // conflict truncated our log, or it was compacted: rewrite it whole
      if (syncer_) syncer_->replaced();  // nothing known about the old file counts any more
      if (log_file_) std::fclose(log_file_);
      log_file_ = nullptr;
      if (!raft::write_log(log_path(), ps.snapshot_index, ps.snapshot_term, ps.log, cfg_.fsync)) {
        std::perror("rewrite raft.log");
        std::abort();
      }
      open_log_for_append();
      persisted_entries_ = ps.log.size();
      persisted_last_term_ = ps.log.empty() ? 0 : ps.log.back().term;
      ++rewrites_;
      node_->set_durable(node_->last_log_index());  // written and synced just now
      return;
    }
    for (size_t i = persisted_entries_; i < ps.log.size(); ++i)
      raft::append_entry(log_file_, ps.log[i].term, ps.log[i].payload);
    if (ps.log.size() != persisted_entries_) {
      // A write that failed must not be acknowledged: the fsync after it would
      // succeed over a file that lacks the entries.
      if (!raft::flush_ok(log_file_)) {
        std::perror("append raft.log");
        std::abort();
      }
      if (syncer_) {  // written; the syncer makes it durable
        syncer_->wrote(ps.snapshot_index + ps.log.size());
      } else if (cfg_.fsync && !sync_fd(fileno(log_file_))) {
        std::perror("fsync raft.log");  // as in sync_failed(): nothing after this can be trusted
        std::abort();
      }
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
  // durable_acks (fsync_async): see sync_log_file().
  std::unique_ptr<raft::LogSyncer> syncer_;  // set exactly when cfg_.raft.durable_acks
  int sync_file_fd_ = -1;       // the syncer thread's descriptor of raft.log
  uint64_t sync_file_gen_ = 0;  // and the file generation it was opened for
  int sync_errno_ = 0;          // of the last failed sync; syncer thread only
  std::atomic<bool> sync_ready_{false};
  std::string fsync_delay_file_;  // EXCHANGE_TEST_FSYNC_DELAY_FILE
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
  std::atomic<raft::Index> snapshot_index_{0};
  std::atomic<uint64_t> snapshots_taken_{0}, snapshots_installed_{0}, snapshot_max_us_{0}, snapshot_bytes_{0};
  std::atomic<uint64_t> pre_vote_rounds_{0}, pre_votes_refused_leader_alive_{0}, dropped_ticks_{0};
  std::atomic<uint32_t> last_fired_timeout_{0}, effective_timeout_{0};
  std::vector<std::chrono::steady_clock::time_point> last_image_sent_;  // loop thread only
  raft::Index restored_own_index_ = 0;       // the image loaded from disk at start (not "installed")
  raft::Index persisted_snapshot_index_ = 0;

  FILE* log_file_ = nullptr;
  size_t persisted_entries_ = 0;
  raft::Term persisted_last_term_ = 0;
  raft::Term persisted_term_ = 0;
  std::optional<raft::NodeId> persisted_vote_;
};

}  // namespace exchange
