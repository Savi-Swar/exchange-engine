// RaftHost: runs one raft::Node for a shard replica group inside exchange_server.
//
// Threads: one Raft loop thread owns the Node (ticks, inbound messages,
// proposals, persistence, outbound fan-out, applying committed entries); one
// sender thread per peer drains a bounded queue (loss is fine, Raft retries).
// gRPC handler threads only enqueue.
//
// Peer transport. Pipelined (the default, `ReplicaConfig::pipeline`): the node
// sends each peer only what is new (raft::Config::pipeline) and the sender
// writes to one client stream per peer (Raft.Pipe), so a message does not wait
// for the answer to the one before it. What it finds queued it merges first
// (raft/outbox.h). A write or an open that has not returned after 100 ms is
// cancelled by the loop and the stream is opened again with the next message,
// which is what the unary call's deadline does on the other path. A state image
// goes by a unary Step call either way, and so does everything to a peer whose
// build has no Pipe. Stop-and-wait (--raft-stop-and-wait): one unary Step call
// at a time per peer with a 100 ms deadline, and of the AppendEntries queued
// behind it only the newest is sent.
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
//
// The image copy (DESIGN.md 17.3, the default since 2026-12-13): with an
// ImageCopy set, the image is not made on the loop. An image thread keeps a
// second copy of the state machine: the loop hands it every committed entry after
// applying it (one locked push per pass), and every image it restores or
// installs. At each index of this replica's schedule (raft/image_schedule.h:
// every `snapshot_every` entries, at a phase that differs per replica, so that
// one replica of a group works on an image at a time) the thread serializes the
// copy at exactly that index, has the server flush its logs
// (ImageCopy::before_publish), has the store sync and publish the file
// (LogStore::publish_snapshot) and posts the image. The loop's next pass
// compacts the log to that index and hands the erased entries back to the
// thread to free; persist() then finds the snapshot stored and rewrites the log.
// The image's index trails the applied index by the queue, the serialization
// and the file's sync. `ReplicaConfig::image_on_loop` (--image-on-loop) keeps
// the old path, on the old schedule.
#pragma once

#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <pthread.h>
#include <unistd.h>

#include <algorithm>
#include <array>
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
#include "raft/files_v1/file_log_store.h"
#include "raft/host_clock.h"
#include "raft/image_schedule.h"
#include "raft/log_store.h"
#include "raft/outbox.h"
#include "raft/raft.h"
#include "raft/rewrite_profile.h"
#include "raft/slow_pass.h"
#include "raft/stage_stats.h"
#include "server/channel_args.h"
#include "server/order_trace.h"
#include "server/raft_tcp.h"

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
  // Without fsync: sync each stored image and rename new files over the old
  // ones (raft::FileLogStore::Options::rename_over), as before 2026-12-14.
  bool rename_over = false;
  // Which raft.log / raft.meta files (--raft-files): 1, the v1 store as before
  // 2026-12-23 (raft::files_v1::FileLogStore, refuses a v2 directory); 2, the v2
  // files (raft::FileLogStore: preallocated log, two-slot meta; converts v1
  // forward). v2 is the default since 2026-12-24, after the NVMe A/B scored it a
  // net win (bench/predictions/2026-12-23-raft-files-ab.md, Outcome).
  int raft_files = 2;
  // Where the Raft state is kept. Unset: the file store above on `dir` with the
  // two fsync settings above, or memory only when `dir` is empty.
  std::shared_ptr<raft::LogStore> store;
  uint64_t snapshot_every = 0;  // applied entries between snapshots (0 = never compact)
  // Make the image on the loop (TakeSnapshot) even when an ImageCopy is set.
  bool image_on_loop = false;
  // The image copy's schedule: images at the indexes congruent to this modulo
  // snapshot_every. Unset: raft::default_image_phase(id, replicas, snapshot_every).
  std::optional<uint64_t> image_phase;
  // Pipelined replication and a stream per peer (the header comment). Off:
  // stop-and-wait, as before 2026-12-14. Sets raft.pipeline.
  bool pipeline = true;
  // How long a sender may be inside one stream call before the loop cancels it:
  // the unary call's deadline. (A test sets it long, to stop a replica while a
  // write is still stopped.)
  int pipe_stuck_ms = 100;
  // One Raft-over-TCP address per replica (index = node id; server/raft_tcp.h).
  // This replica listens on its own whenever the list is given, on either path,
  // so a peer sending over TCP reaches it. Empty: no TCP at all.
  std::vector<std::string> tcp;
  // Pipelined only: send this replica's Raft messages over TCP to those addresses
  // (state images still go by Step). False: the Raft.Pipe stream.
  bool tcp_send = true;
  // Keepalive and user timeout of every Raft TCP connection, both ends.
  raft_tcp::Options tcp_opts;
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
  // The image thread's copy of the state machine (see the header comment). All
  // but verify run on the image thread only.
  struct ImageCopy {
    std::function<void(const Message&)> apply;        // one committed message
    std::function<bool(const std::string&)> restore;  // replace the copy's state
    std::function<std::string()> take;                // the copy's image now
    // Before an image is stored (the server flushes its logs: a restart from the
    // image keeps exactly the prefix of them it covers, so that prefix has to be
    // in the files before the image is the snapshot). It locks what it needs.
    std::function<void()> before_publish;
    // Test only (EXCHANGE_TEST_IMAGE_VERIFY=1), loop thread: true if the image
    // with the committed messages after it applied is the live state's image.
    std::function<bool(const std::string&, const std::vector<Message>&)> verify;
  };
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
    if (!store_ && !cfg_.dir.empty() && cfg_.raft_files == 1) {  // v1, as before 2026-12-23
      raft::files_v1::FileLogStore::Options o;
      o.dir = cfg_.dir;
      o.replica = cfg_.id;
      o.fsync = cfg_.fsync;
      o.fsync_async = cfg_.fsync_async;
      o.rename_over = cfg_.rename_over;
      // Test only, a slow disk: each fsync of appended entries first sleeps the
      // milliseconds this file holds at that moment (missing or empty: none), so a
      // test can slow one replica's disk while the group runs.
      if (const char* f = std::getenv("EXCHANGE_TEST_FSYNC_DELAY_FILE")) o.fsync_delay_file = f;
      store_ = std::make_shared<raft::files_v1::FileLogStore>(std::move(o));
    }
    if (!store_ && !cfg_.dir.empty()) {
      raft::FileLogStore::Options o;
      o.dir = cfg_.dir;
      o.replica = cfg_.id;
      o.fsync = cfg_.fsync;
      o.fsync_async = cfg_.fsync_async;
      o.rename_over = cfg_.rename_over;
      // Test only, a slow disk: each fsync of appended entries first sleeps the
      // milliseconds this file holds at that moment (missing or empty: none), so a
      // test can slow one replica's disk while the group runs.
      if (const char* f = std::getenv("EXCHANGE_TEST_FSYNC_DELAY_FILE")) o.fsync_delay_file = f;
      // Test only, the v2 files (raft/file_log_store.h): abort() at a named write
      // point ("name" or "name:N"), sleep inside each locked raft.log extension,
      // and a smaller extension step than 4 MiB.
      if (const char* v = std::getenv("EXCHANGE_TEST_KILL_POINT")) o.kill_point = v;
      if (const char* v = std::getenv("EXCHANGE_TEST_EXTEND_DELAY_MS"))
        o.extend_delay_ms = std::atoi(v);
      if (const char* v = std::getenv("EXCHANGE_TEST_LOG_STEP_BYTES"); v && *v)
        o.log_step = std::strtoull(v, nullptr, 10);
      store_ = std::make_shared<raft::FileLogStore>(std::move(o));
    }
    // The store makes appended entries durable off this loop: acknowledge and
    // count only what it reports (set_durable() in loop()).
    cfg_.raft.durable_acks = store_ && store_->trailing_durability();
    cfg_.raft.pipeline = cfg_.pipeline;
    node_ = std::make_unique<raft::Node>(cfg_.id, peers, cfg_.raft, seed);
    load_persistent();
    // Info reads these before start() (exchange_server answers gRPC first) and until
    // the loop's first pass ends, which refreshes them: the restored state, not the
    // zeros they start at (issue 214). No other thread runs yet.
    snapshot_role_ = node_->role();
    snapshot_term_ = node_->term();
    snapshot_commit_ = node_->commit_index();
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i) {
      if (i == cfg_.id) {
        stubs_.push_back(nullptr);
        continue;
      }
      stubs_.emplace_back();
      renew_channel(i);
    }
    for (size_t i = 0; i < cfg_.replicas.size(); ++i) {
      peer_queues_.push_back(std::make_unique<PeerQueue>());
      if (use_tcp() && i != cfg_.id)
        peer_queues_.back()->tcp = std::make_unique<raft_tcp::Sender>(cfg_.tcp[i], cfg_.tcp_opts);
    }
    last_image_sent_.resize(cfg_.replicas.size());
  }

  ~RaftHost() { stop(); }

  // Before start(). Used unless cfg.image_on_loop or snapshot_every == 0.
  void set_image_copy(ImageCopy c) { copy_ = std::move(c); }
  bool image_on_loop() const { return !use_copy_; }
  // Whether the store syncs each image and renames new files over the old ones.
  bool rename_over() const { return store_ && store_->renames_over(); }
  // The store's timings of each part of a log rewrite; null if it keeps none.
  const raft::RewriteProfile* rewrite_profile() const {
    return store_ ? store_->rewrite_profile() : nullptr;
  }
  // The store's syncs and raft.log extensions; null if it keeps none.
  const raft::StoreSyncStats* store_sync_stats() const {
    return store_ ? store_->sync_stats() : nullptr;
  }
  uint64_t image_phase() const { return image_phase_; }
  bool pipeline() const { return cfg_.pipeline; }

  void start() {
    use_copy_ = copy_.apply && copy_.restore && copy_.take && !cfg_.image_on_loop &&
                cfg_.snapshot_every > 0;
    if (use_copy_) {
      image_phase_ = (cfg_.image_phase ? *cfg_.image_phase
                                       : raft::default_image_phase(cfg_.id, cfg_.replicas.size(),
                                                                   cfg_.snapshot_every)) %
                     cfg_.snapshot_every;
      const char* v = std::getenv("EXCHANGE_TEST_IMAGE_VERIFY");
      verify_images_ = v && *v == '1' && copy_.verify;
      // Test only: stop without flushing anything right after the first image is
      // stored, the earliest point at which a restart loads it.
      const char* x = std::getenv("EXCHANGE_TEST_EXIT_AFTER_PUBLISH");
      exit_after_publish_ = x && *x == '1';
      image_thread_ = std::thread([this] { image_loop(); });
    }
    if (!cfg_.tcp.empty() &&
        !tcp_listener_.start(
            cfg_.tcp[cfg_.id], [this](const xv1::RaftMessage& m) { step(m); }, cfg_.tcp_opts))
      std::exit(2);
    running_ = true;
    started_ = true;
    // The store's thread first: the loop's first persist() may already hand it work.
    if (store_) store_->start([this] { durable_moved(); });
    loop_ = std::thread([this] { loop(); });
    for (uint32_t i = 0; i < cfg_.replicas.size(); ++i)
      if (i != cfg_.id) senders_.emplace_back([this, i] { sender(i); });
  }

  // As soon as a stop is decided, before anything that waits for the loop (the gRPC
  // server's Shutdown waits for every order the loop has not answered): a store
  // write retrying a store that is down then gives up after the store's grace,
  // and the loop ends and answers its waiting orders (NotLeader).
  void request_stop() {
    if (store_) store_->request_stop();
  }

  // Call request_stop() first (exchange_server does, before its gRPC shutdown): with
  // a store write pending on a store that is down, the join below waits until then.
  void stop() {
    if (!started_ || stopped_.exchange(true)) return;  // never started, or stopped
    running_ = false;
    cv_.notify_all();
    for (auto& q : peer_queues_) {
      q->cv.notify_all();
      // A sender inside a stream write returns now. One that opens a stream after
      // this sees running_ false under the same lock and does not.
      std::lock_guard<std::mutex> g(q->pipe_mu);
      if (q->ctx) q->ctx->TryCancel();
      if (q->tcp) q->tcp->stop();
    }
    tcp_listener_.stop();  // no step() after this
    if (loop_.joinable()) loop_.join();
    {
      std::lock_guard<std::mutex> g(img_mu_);
      img_stop_ = true;
    }
    img_cv_.notify_all();
    if (image_thread_.joinable()) image_thread_.join();
    if (store_) store_->stop();  // waits for an fsync or a queued store write in flight
    // A write the store's own thread gave up (the rkv store, unavailable through its
    // stop grace) ends the process as one the loop gave up. If the loop was still
    // running then, its next store call threw StoreStopped (below); if not, the
    // writer gave up during the join above.
    if (store_ && store_->abandoned()) store_write_abandoned_ = true;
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
      if (auto* tr = order_trace(); tr && traced(m.type))
        tr->add({TraceKind::In,
                 static_cast<uint8_t>(m.type),
                 static_cast<uint16_t>(m.from),
                 0,
                 trace_index(m),
                 m.entries.size(),
                 {static_cast<int64_t>(pm.sent_steady_ns()), OrderTrace::ns(now), 0, 0, 0}});
      inbound_.push_back({std::move(m), now});
    }
    cv_.notify_one();
  }

  // Client path: never blocks. `done` runs on the caller's thread if this replica
  // is not the leader (or is stopping), otherwise later on the loop thread.
  void submit(const Message& m, std::chrono::milliseconds timeout, Done done) {
    auto p = std::make_shared<Pending>();
    p->payload.assign(reinterpret_cast<const char*>(&m), sizeof m);
    p->submitted = std::chrono::steady_clock::now();
    p->deadline = p->submitted + timeout;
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
  // `trace_seq0`: message i's sequence number on its connection is trace_seq0 + i
  // (only the order trace reads it).
  template <class MakeDone>
  void submit_batch(const Message* ms, size_t n, std::chrono::milliseconds timeout,
                    MakeDone&& make_done, uint64_t trace_seq0 = 0) {
    std::vector<std::shared_ptr<Pending>> ps;
    ps.reserve(n);
    const auto submitted = std::chrono::steady_clock::now();
    const auto deadline = submitted + timeout;
    for (size_t i = 0; i < n; ++i) {
      auto p = std::make_shared<Pending>();
      p->payload.assign(reinterpret_cast<const char*>(&ms[i]), sizeof ms[i]);
      p->submitted = submitted;
      p->deadline = deadline;
      p->trace_seq = trace_seq0 + i;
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
  // Pipelined path: answers merged into a neighbour before they were sent, and
  // streams opened (one per peer unless one broke or was cancelled).
  uint64_t answers_merged() const { return answers_merged_; }
  uint64_t pipe_opens() const { return pipe_opens_; }
  bool use_tcp() const { return cfg_.pipeline && cfg_.tcp_send && !cfg_.tcp.empty(); }
  uint64_t tcp_connects() const {
    uint64_t n = 0;
    for (const auto& q : peer_queues_)
      if (q->tcp) n += q->tcp->connects();
    return n;
  }
  uint64_t tcp_accepted() const { return tcp_listener_.accepted(); }
  // The age of the oldest send to a peer still in progress, in ms (0: none).
  uint64_t send_busy_ms() const {
    const int64_t now = steady_ns();
    int64_t oldest = 0;
    for (const auto& q : peer_queues_) {
      const int64_t since = q->busy_since_ns.load(std::memory_order_relaxed);
      if (since != 0 && now > since) oldest = std::max(oldest, now - since);
    }
    return static_cast<uint64_t>(oldest / 1'000'000);
  }
  // Unary Step calls the senders made (pipelined: images, and a peer without Pipe).
  uint64_t step_calls() const { return step_calls_; }
  // AppendEntries the node produced and the entries copied into them, then the
  // ones a sender put on the wire (the rest were coalesced away). Diagnostics.
  uint64_t appends_built() const { return appends_built_; }
  uint64_t entries_built() const { return entries_built_; }
  uint64_t appends_sent() const { return appends_sent_; }
  uint64_t entries_sent() const { return entries_sent_; }
  // The senders' two steps, added up over the peers: count, total, histogram.
  struct StageSum {
    uint64_t count = 0, sum_ns = 0;
    std::array<uint64_t, raft::StageStat::kBuckets> hist{};
  };
  StageSum sender_stage(bool call) const {
    StageSum out;
    for (const auto& pq : peer_queues_) {
      if (!pq) continue;
      const raft::StageStat& s = call ? pq->call : pq->hold;
      out.count += s.count();
      out.sum_ns += s.sum_ns();
      for (std::size_t b = 0; b < raft::StageStat::kBuckets; ++b) out.hist[b] += s.in_bucket(b);
    }
    return out;
  }
  uint64_t send_failures() const { return send_failures_; }
  raft::Index snapshot_index() const { return snapshot_index_; }
  uint64_t snapshots_taken() const { return snapshots_taken_; }
  // stop() ended the loop with a store write abandoned (raft::StoreStopped).
  bool store_write_abandoned() const { return store_write_abandoned_; }
  uint64_t snapshots_installed() const { return snapshots_installed_; }
  uint64_t snapshot_max_us() const { return snapshot_max_us_; }
  uint64_t snapshot_bytes() const { return snapshot_bytes_; }
  // The longest loop time on one image this replica took (from serialization or
  // adoption to the end of the persist that wrote it), and the most entries an
  // adopted image trailed the applied index by (image copy only).
  uint64_t image_loop_max_us() const { return image_loop_max_us_; }
  uint64_t image_lag_max() const { return image_lag_max_; }
  // The loop's longest single step (diagnostics): the server's log flush before a
  // compaction to a copy's image, a compaction, a snapshot save, a log rewrite,
  // and an append of new entries to the store.
  uint64_t image_flush_max_us() const { return image_flush_max_us_; }
  uint64_t image_compact_max_us() const { return image_compact_max_us_; }
  uint64_t snapshot_save_max_us() const { return snapshot_save_max_us_; }
  uint64_t log_rewrite_max_us() const { return log_rewrite_max_us_; }
  uint64_t log_append_max_us() const { return log_append_max_us_; }
  // The loop's time per step since the start (raft/stage_stats.h). Diagnostics.
  const raft::StageStat& stage(raft::Stage s) const { return stages_[static_cast<std::size_t>(s)]; }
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
    std::chrono::steady_clock::time_point submitted, proposed;  // for the stage timings
    uint64_t trace_seq = 0;  // the order trace's key (with the payload's symbol)
    Done done;
  };
  // The messages the order trace follows, and the index each one carries.
  static bool traced(raft::MsgType t) {
    return t == raft::MsgType::AppendEntries || t == raft::MsgType::AppendEntriesResp;
  }
  static uint64_t trace_index(const raft::Message& m) {
    return m.type == raft::MsgType::AppendEntries ? m.prev_log_index + m.entries.size()
                                                  : m.match_index;
  }
  // Loop thread: the client is told to retry elsewhere (hint from the node itself,
  // which may be newer than the handler-thread snapshot).
  void redirect(Pending& p) {
    const auto l = node_->leader();
    p.done(Result::NotLeader, {},
           l && *l < cfg_.replicas.size() ? cfg_.replicas[*l] : std::string());
  }
  using Outbound = raft::Outbound;
  struct PeerQueue {
    std::mutex mu;
    std::condition_variable cv;
    std::deque<Outbound> q;
    // Written by this peer's sender thread only (diagnostics): how long a message
    // it sent had waited since the pass that produced it (one per message), and
    // each Step call or stream write, or over TCP each send of a whole batch (one
    // per batch: a batch can carry several messages to the peer).
    raft::StageStat hold, call;
    // The stream's call (pipelined path). The sender thread creates and destroys
    // it under pipe_mu; stop() and the loop's watchdog cancel it under pipe_mu.
    std::mutex pipe_mu;
    std::unique_ptr<grpc::ClientContext> ctx;
    // steady_clock ns since which the sender has been inside an open, a write or
    // a close of the stream (0: it is not).
    std::atomic<int64_t> busy_since_ns{0};
    // --raft-tcp: the connection to this peer (null for this replica and on the
    // gRPC path). Used by the sender thread; the loop's watchdog and stop() abort it.
    std::unique_ptr<raft_tcp::Sender> tcp;
  };
  static int64_t steady_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }

  std::string leader_address_locked() const {
    if (snapshot_leader_ && *snapshot_leader_ < cfg_.replicas.size()) return cfg_.replicas[*snapshot_leader_];
    return "";
  }

  // Thread names (diagnostics: e2e_profile.py groups CPU and run-queue wait by them).
  static void name_thread(const std::string& name) {
#ifdef __APPLE__
    pthread_setname_np(name.c_str());
#else
    pthread_setname_np(pthread_self(), name.c_str());
#endif
  }

  void loop() {
    name_thread("raft-loop");
    using Clock = std::chrono::steady_clock;
    raft::HostClock clock(Clock::now(), std::chrono::milliseconds(cfg_.tick_ms));
    std::vector<raft::HostClock::Inbound> inbound;
    std::vector<std::shared_ptr<Pending>> proposals;
    std::vector<ImageWork> img_batch;  // for the image thread, pushed once per pass
    std::optional<raft::NodeId> last_leader;
    while (running_) {
      const auto due = clock.next_tick();  // the latest this pass may wake (slow_)
      {
        std::unique_lock<std::mutex> lk(mu_);
        cv_.wait_until(lk, due, [&] {
          return !inbound_.empty() || !proposals_.empty() || !running_ || durable_moved_ ||
                 img_ready_flag_;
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
      if (slow_.on()) slow_.begin(due, now);
      if (cfg_.pipeline)
        cancel_stuck_pipes(
            std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count());
      if (auto* tr = order_trace())
        for (const auto& in : inbound)
          if (traced(in.msg.type))
            tr->add({TraceKind::Handle,
                     static_cast<uint8_t>(in.msg.type),
                     static_cast<uint16_t>(in.msg.from),
                     0,
                     trace_index(in.msg),
                     in.msg.entries.size(),
                     {OrderTrace::ns(in.at), OrderTrace::ns(now), 0, 0, 0}});
      clock.pass(*node_, inbound, now);
      for (auto& p : proposals) {
        auto idx = node_->propose(p->payload);
        if (!idx) {
          redirect(*p);
          continue;
        }
        stat(raft::Stage::Queue).add(now - p->submitted);
        p->proposed = now;
        pending_[*idx] = std::move(p);
      }
      proposals.clear();
      stat(raft::Stage::Step).add(Clock::now() - now);
      if (slow_.on()) slow_.add(raft::PassPart::Step, Clock::now() - now);
      // Persist before anything leaves this node (votes and log entries).
      if (node_->persist_dirty()) {
        const auto t0 = Clock::now();
        const bool own =
            own_image_ && node_->persistent().snapshot_index != persisted_snapshot_index_;
        try {
          persist();
        } catch (const raft::StoreStopped&) {
          // request_stop() came and the store gave up a write: the outbound below
          // never runs, and an order is answered only when its entry commits, later
          // in a pass, so the loop ends as a crash here would. (Entries a store makes
          // durable on its own thread may have left already; no acknowledgement or
          // count rests on them before durable_index() covers them.)
          store_write_abandoned_ = true;
          {  // submit() refuses from here; the drain below answers what came before
            std::lock_guard<std::mutex> g(mu_);
            running_ = false;
          }
          break;
        }
        node_->clear_dirty();
        if (own) {  // this pass wrote the image this replica took: the loop's share of it ends here
          own_image_ = false;
          const auto us = static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count());
          image_loop_max_us_ = std::max<uint64_t>(image_loop_max_us_, image_loop_us_ + us);
        }
      }
      auto outbound = node_->take_outbound();
      const auto t_send = Clock::now();
      for (auto& m : outbound) {
        if (m.type == raft::MsgType::AppendEntries) {
          ++appends_built_;
          entries_built_ += m.entries.size();
        }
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
      if (!outbound.empty()) stat(raft::Stage::Send).add(Clock::now() - t_send);
      if (slow_.on()) slow_.add(raft::PassPart::Send, Clock::now() - t_send);
      // A state image (our own after a restart, or one the leader sent) replaces
      // the state machine before any later entry is applied.
      if (auto snap = node_->take_snapshot()) {
        const auto t_restore = Clock::now();
        if (!restore_ || !restore_(snap->data)) {
          std::fprintf(stderr, "replica %u: cannot load the state image at index %llu; stopping\n",
                       cfg_.id, static_cast<unsigned long long>(snap->index));
          std::exit(3);
        }
        if (snap->index != restored_own_index_) ++snapshots_installed_;
        snapshot_bytes_ = snap->data.size();
        restored_own_index_ = 0;
        if (use_copy_) {
          ImageWork w;
          w.index = snap->index;
          w.term = snap->term;
          w.image = std::make_shared<const std::string>(std::move(snap->data));
          img_batch.push_back(std::move(w));
        }
        // Proposals at or below it will never come back as entries here.
        for (auto it = pending_.begin(); it != pending_.end() && it->first <= snap->index;) {
          redirect(*it->second);
          it = pending_.erase(it);
        }
        if (slow_.on()) slow_.add(raft::PassPart::Restore, Clock::now() - t_restore);
      }
      auto committed = node_->take_committed();
      const auto t_apply = Clock::now();
      for (auto& e : committed) {
        auto it = pending_.find(e.index);
        if (use_copy_) img_batch.push_back({e.index, e.term, e.payload, nullptr});
        if (e.payload.size() == sizeof(Message)) {
          Message m;
          std::memcpy(&m, e.payload.data(), sizeof m);
          std::vector<Event> events;
          apply_(m, events);
          ++applied_;
          if (it != pending_.end()) {
            if (it->second->payload == e.payload) {
              stat(raft::Stage::Commit).add(t_apply - it->second->proposed);
              it->second->done(Result::Applied, std::move(events), std::string());
              if (auto* tr = order_trace()) {
                const Pending& p = *it->second;
                tr->add({TraceKind::Entry,
                         0,
                         0,
                         m.symbol,
                         e.index,
                         p.trace_seq,
                         {OrderTrace::ns(p.submitted), OrderTrace::ns(p.proposed),
                          OrderTrace::ns(now), OrderTrace::now_ns(), 0}});
              }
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
      if (!committed.empty()) stat(raft::Stage::Apply).add(Clock::now() - t_apply);
      if (slow_.on()) slow_.add(raft::PassPart::Apply, Clock::now() - t_apply);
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
      if (!img_batch.empty()) {
        {
          std::lock_guard<std::mutex> g(img_mu_);
          for (auto& w : img_batch) img_q_.push_back(std::move(w));
        }
        img_cv_.notify_one();
        img_batch.clear();
      }
      if (!use_copy_ && cfg_.snapshot_every > 0 && take_ &&
          node_->last_applied() >= node_->snapshot_index() + cfg_.snapshot_every) {
        const auto t0 = Clock::now();
        std::string image = take_();
        const auto us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count());
        snapshot_max_us_ = std::max<uint64_t>(snapshot_max_us_, us);
        snapshot_bytes_ = image.size();
        const auto tc = Clock::now();
        node_->compact(node_->last_applied(), std::move(image));  // persisted on the next pass
        note_max(image_compact_max_us_, tc);
        ++snapshots_taken_;
        own_image_ = true;
        image_loop_us_ = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count());
        if (slow_.on()) slow_.add(raft::PassPart::Image, Clock::now() - t0);
      }
      if (use_copy_ && img_ready_flag_.exchange(false)) {
        const auto t_adopt = Clock::now();
        adopt_image();
        if (slow_.on()) slow_.add(raft::PassPart::Image, Clock::now() - t_adopt);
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
      stat(raft::Stage::Pass).add(Clock::now() - now);
      if (slow_.on()) {
        static constexpr char kRole[] = {'F', 'C', 'L'};
        raft::SlowPassLog::write_stderr(slow_.end(
            Clock::now(), cfg_.id, kRole[static_cast<std::size_t>(node_->role())], node_->term()));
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

  // Loop thread, every pass: a sender that has been inside a stream call for
  // cfg_.pipe_stuck_ms (a peer that takes no more bytes, a connection attempt that
  // does not end) gets its call cancelled. Its write then fails and it opens a
  // new stream with the next message.
  void cancel_stuck_pipes(int64_t now) {
    for (auto& pq : peer_queues_) {
      const int64_t since = pq->busy_since_ns.load(std::memory_order_relaxed);
      if (since == 0 || now - since < int64_t{cfg_.pipe_stuck_ms} * 1'000'000) continue;
      std::lock_guard<std::mutex> g(pq->pipe_mu);
      if (pq->busy_since_ns.load(std::memory_order_relaxed) != since) continue;
      if (pq->ctx) pq->ctx->TryCancel();
      if (pq->tcp) pq->tcp->abort();
    }
  }

  // A sender thread's stream to its peer.
  struct Pipe {
    std::unique_ptr<grpc::ClientWriter<xv1::RaftMessage>> w;
    xv1::RaftAck ack;
  };

  // Sender thread: end the stream, if there is one, and return its status. With
  // `cancel` the call is cancelled first (a stream that still works would
  // otherwise wait for the peer to answer the end of the writes).
  grpc::Status pipe_close(PeerQueue& pq, Pipe& pipe, bool cancel) {
    if (!pipe.w) return grpc::Status::OK;
    pq.busy_since_ns = steady_ns();
    if (cancel) pq.ctx->TryCancel();
    grpc::Status st = pipe.w->Finish();
    pipe.w.reset();
    {
      std::lock_guard<std::mutex> g(pq.pipe_mu);
      pq.ctx.reset();
    }
    pq.busy_since_ns = 0;
    return st;
  }

  // Sender thread: one message onto the peer's stream, opening it first if there
  // is none. False: the stream is gone and the message with it; `st` says why.
  // True says only that gRPC took the message, not that the peer has it.
  bool pipe_write(uint32_t peer, PeerQueue& pq, Pipe& pipe, const xv1::RaftMessage& pm,
                  grpc::Status* st) {
    pq.busy_since_ns = steady_ns();
    if (!pipe.w) {
      {
        std::lock_guard<std::mutex> g(pq.pipe_mu);
        if (!running_) {
          pq.busy_since_ns = 0;
          *st = grpc::Status(grpc::StatusCode::CANCELLED, "stopping");
          return false;
        }
        pq.ctx = std::make_unique<grpc::ClientContext>();
        pq.ctx->set_wait_for_ready(false);
      }
      pipe.ack.Clear();
      pipe.w = stubs_[peer]->Pipe(pq.ctx.get(), &pipe.ack);
      ++pipe_opens_;
    }
    const bool ok = pipe.w->Write(pm);
    pq.busy_since_ns = 0;
    if (ok) return true;
    *st = pipe_close(pq, pipe, /*cancel=*/false);  // a failed write: the call has ended
    return false;
  }

  // Sender thread: one unary Step call.
  grpc::Status step_unary(uint32_t peer, const xv1::RaftMessage& pm, int deadline_ms) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::milliseconds(deadline_ms));
    ctx.set_wait_for_ready(false);
    xv1::RaftAck ack;
    ++step_calls_;
    return stubs_[peer]->Step(&ctx, pm, &ack);
  }

  // Stop-and-wait path. Between two responses from this peer the leader's
  // next_index does not move, so consecutive AppendEntries carry nested windows
  // from the same start and the newest one (latest leader_commit, widest window)
  // subsumes the rest. If next_index did move, the peer already acknowledged
  // the dropped prefix. Votes and responses are all kept, in order.
  // The same holds for InstallSnapshot: the newest image subsumes older ones.
  void keep_newest_append(std::deque<Outbound>& raw) {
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
    raw.swap(batch);
  }

  void sender(uint32_t peer) {
    name_thread("raft-send-" + std::to_string(peer));
    // channel_args.h kPeerChannelRenewMs: after that long without a success, a new
    // channel (and with it a resolver with no backoff), at most that often.
    using Clock = std::chrono::steady_clock;
    const auto renew_after = std::chrono::milliseconds(net::kPeerChannelRenewMs);
    std::optional<Clock::time_point> failing_since;
    auto last_renew = Clock::now();
    auto& pq = *peer_queues_[peer];
    Pipe pipe;
    // False once the peer answered that it has no Pipe, until its channel is new.
    bool peer_has_pipe = true;
    // --raft-tcp: the frames of one batch, written with one send after the loop
    // below, and what the order trace records for each.
    std::string tcp_out;
    struct TcpSent {
      uint8_t type;
      uint64_t index, entries;
      int64_t produced_ns;
    };
    std::vector<TcpSent> tcp_sent;
    while (running_) {
      std::deque<Outbound> batch;
      {
        std::unique_lock<std::mutex> lk(pq.mu);
        pq.cv.wait(lk, [&] { return !pq.q.empty() || !running_; });
        batch.swap(pq.q);
      }
      if (cfg_.pipeline) {
        const raft::Merged n = raft::merge_for_stream(batch);
        coalesced_ += n.appends;
        answers_merged_ += n.answers;
      } else {
        keep_newest_append(batch);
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
        if (m.type == raft::MsgType::AppendEntries) {
          ++appends_sent_;
          entries_sent_ += m.entries.size();
        }
        const auto t_call = Clock::now();
        pq.hold.add(t_call.time_since_epoch() - std::chrono::nanoseconds(out.produced_ns));
        const bool image = m.type == raft::MsgType::InstallSnapshot;
        if (pq.tcp && !image) {
          if (!raft_tcp::append_frame(pm, &tcp_out)) {  // over kMaxFrame: never sent
            ++send_failures_;
            continue;
          }
          if (order_trace() && traced(m.type))
            tcp_sent.push_back({static_cast<uint8_t>(m.type), trace_index(m), m.entries.size(),
                                static_cast<int64_t>(out.produced_ns)});
          continue;
        }
        grpc::Status st;
        if (cfg_.pipeline && peer_has_pipe && !image) {
          // An older build has no Pipe: Step calls from the next message on. This
          // one is a failed send, like the ones the stream took before it said so.
          if (!pipe_write(peer, pq, pipe, pm, &st) &&
              st.error_code() == grpc::StatusCode::UNIMPLEMENTED)
            peer_has_pipe = false;
        } else {
          st = step_unary(peer, pm, image ? 5000 : 100);
        }
        const auto t_end = Clock::now();
        // Release: Info, reading call then hold, never sees this call without its hold.
        std::atomic_thread_fence(std::memory_order_release);
        pq.call.add(t_end - t_call);
        if (auto* tr = order_trace(); tr && traced(m.type))
          tr->add({TraceKind::Out,
                   static_cast<uint8_t>(m.type),
                   static_cast<uint16_t>(peer),
                   0,
                   trace_index(m),
                   m.entries.size(),
                   {static_cast<int64_t>(out.produced_ns), OrderTrace::ns(t_call),
                    OrderTrace::ns(t_end), 0, 0}});
        if (st.ok()) {
          failing_since.reset();
        } else {
          ++send_failures_;
          auto now = Clock::now();
          if (!failing_since) failing_since = now;
          if (now - *failing_since >= renew_after && now - last_renew >= renew_after) {
            pipe_close(pq, pipe, /*cancel=*/true);  // it holds the old channel
            renew_channel(peer);
            peer_has_pipe = true;
            last_renew = now;
          }
        }
      }
      if (!tcp_out.empty()) {
        // The whole batch in one send; a failure loses all of it, as a broken
        // stream loses what it took.
        const auto t_call = Clock::now();
        pq.busy_since_ns = OrderTrace::ns(t_call);
        const bool ok = pq.tcp->send(tcp_out, cfg_.pipe_stuck_ms);
        pq.busy_since_ns = 0;
        const auto t_end = Clock::now();
        // Release: Info, reading call then hold, never sees this call without its hold.
        std::atomic_thread_fence(std::memory_order_release);
        pq.call.add(t_end - t_call);
        if (auto* tr = order_trace())
          for (const auto& x : tcp_sent)
            tr->add({TraceKind::Out,
                     x.type,
                     static_cast<uint16_t>(peer),
                     0,
                     x.index,
                     x.entries,
                     {x.produced_ns, OrderTrace::ns(t_call), OrderTrace::ns(t_end), 0, 0}});
        if (ok) {
          failing_since.reset();
        } else {
          ++send_failures_;
          if (!failing_since) failing_since = t_end;
        }
        tcp_out.clear();
        tcp_sent.clear();
      }
    }
    pipe_close(pq, pipe, /*cancel=*/true);
  }

  // Loop thread: raise a step's longest time to the time since `t0`.
  static void note_max(std::atomic<uint64_t>& max_us, std::chrono::steady_clock::time_point t0) {
    const auto us = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - t0)
            .count());
    if (us > max_us) max_us = us;
  }

  // ---- the image copy -----------------------------------------------------

  // Loop thread: the image thread posted an image. Compact to it unless the log
  // already moved past it (an image installed meanwhile); persisted next pass.
  void adopt_image() {
    std::optional<raft::Snapshot> s;
    {
      std::lock_guard<std::mutex> g(img_mu_);
      s.swap(img_ready_);
    }
    if (!s || s->index <= node_->snapshot_index() || s->index > node_->last_applied()) return;
    const auto t0 = std::chrono::steady_clock::now();
    if (verify_images_) verify_image(*s);
    const uint64_t lag = node_->last_applied() - s->index;
    snapshot_bytes_ = s->data.size();
    const auto tc = std::chrono::steady_clock::now();
    std::vector<raft::Entry> erased;  // about snapshot_every heap blocks: freed by the image thread
    node_->compact(s->index, std::move(s->data), &erased);
    {
      std::lock_guard<std::mutex> g(img_mu_);
      img_garbage_.push_back(std::move(erased));
    }
    img_cv_.notify_one();
    note_max(image_compact_max_us_, tc);
    ++snapshots_taken_;
    image_lag_max_ = std::max<uint64_t>(image_lag_max_, lag);
    own_image_ = true;
    image_loop_us_ = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - t0)
            .count());
  }

  // Test only: the image plus the committed messages after it is the live state.
  void verify_image(const raft::Snapshot& s) {
    const auto& ps = node_->persistent();
    std::vector<Message> after;
    for (const auto& e : ps.log) {
      if (e.index <= s.index || e.index > node_->last_applied()) continue;
      if (e.payload.size() != sizeof(Message)) continue;
      Message m;
      std::memcpy(&m, e.payload.data(), sizeof m);
      after.push_back(m);
    }
    if (!copy_.verify(s.data, after)) {
      std::fprintf(stderr,
                   "replica %u: image verify FAILED at index %llu (%zu messages after it)\n",
                   cfg_.id, static_cast<unsigned long long>(s.index), after.size());
      std::exit(3);
    }
    ++images_verified_;
    std::fprintf(stderr, "replica %u: image at index %llu verified (%zu messages after it)\n",
                 cfg_.id, static_cast<unsigned long long>(s.index), after.size());
  }

  // The image thread: applies what the loop hands it to the copy, and images the
  // copy every snapshot_every entries.
  void image_loop() {
    name_thread("raft-image");
    raft::Index applied = 0;
    raft::Term term = 0;
    raft::Index due = raft::next_image_index(0, cfg_.snapshot_every, image_phase_);
    std::vector<ImageWork> batch;
    std::vector<std::vector<raft::Entry>> garbage;
    for (;;) {
      {
        std::unique_lock<std::mutex> lk(img_mu_);
        img_cv_.wait(lk, [&] { return img_stop_ || !img_q_.empty() || !img_garbage_.empty(); });
        if (img_stop_) return;
        batch.swap(img_q_);
        garbage.swap(img_garbage_);
      }
      garbage.clear();  // the entries the loop's compaction erased are freed here
      if (store_) store_->drop_replaced();  // and the log file its rewrite renamed aside
      for (auto& w : batch) {
        if (w.image) {  // the loop restored or installed this image
          if (!copy_.restore(*w.image)) {
            std::fprintf(
                stderr,
                "replica %u: the image copy cannot load the image at index %llu; stopping\n",
                cfg_.id, static_cast<unsigned long long>(w.index));
            std::exit(3);
          }
          applied = w.index;
          term = w.term;
          due = raft::next_image_index(applied, cfg_.snapshot_every, image_phase_);
          continue;
        }
        if (w.index <= applied) continue;
        if (w.payload.size() == sizeof(Message)) {
          Message m;
          std::memcpy(&m, w.payload.data(), sizeof m);
          copy_.apply(m);
        }
        applied = w.index;
        term = w.term;
        if (applied < due) continue;
        due = raft::next_image_index(applied, cfg_.snapshot_every, image_phase_);
        const auto t0 = std::chrono::steady_clock::now();
        std::string image = copy_.take();
        const auto us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                                  std::chrono::steady_clock::now() - t0)
                                                  .count());
        if (us > snapshot_max_us_) snapshot_max_us_ = us;  // only this thread writes it here
        // The server's logs first: every message the copy has applied the loop
        // applied before it, so after this flush the files hold the image's prefix.
        const auto tf = std::chrono::steady_clock::now();
        if (copy_.before_publish) copy_.before_publish();
        note_max(image_flush_max_us_, tf);
        // Synced and stored before the loop hears of it: the loop's own share is
        // then the compaction and the log rewrite, with the disk done with the image.
        if (store_) store_->publish_snapshot(applied, term, image);
        if (exit_after_publish_) std::_Exit(5);  // test only: a crash at this point
        {
          std::lock_guard<std::mutex> g(img_mu_);
          img_ready_ = raft::Snapshot{applied, term,
                                      std::move(image)};  // a newer one replaces an unread one
        }
        img_ready_flag_ = true;
        cv_.notify_one();
      }
      batch.clear();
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
  // The store may have renamed the old log file aside. Unlinking it is the
  // image thread's work when there is one (an empty batch of garbage wakes it).
  void drop_replaced_log() {
    if (!use_copy_) {
      store_->drop_replaced();
      return;
    }
    {
      std::lock_guard<std::mutex> g(img_mu_);
      img_garbage_.emplace_back();
    }
    img_cv_.notify_one();
  }

  void persist() {
    if (!store_) return;
    const auto& ps = node_->persistent();
    if (ps.current_term != persisted_term_ || ps.voted_for != persisted_vote_) {
      const auto t0 = std::chrono::steady_clock::now();
      store_->save_meta(ps.current_term, ps.voted_for);
      if (slow_.on()) slow_.add(raft::PassPart::Meta, std::chrono::steady_clock::now() - t0);
      persisted_term_ = ps.current_term;
      persisted_vote_ = ps.voted_for;
    }
    // A new snapshot (compaction or one installed from the leader): store it,
    // then replace the log so that it starts after it.
    if (ps.snapshot_index != persisted_snapshot_index_) {
      const auto t0 = std::chrono::steady_clock::now();
      store_->save_snapshot(ps.snapshot_index, ps.snapshot_term, ps.snapshot);
      note_max(snapshot_save_max_us_, t0);
      if (slow_.on()) slow_.add(raft::PassPart::Snapshot, std::chrono::steady_clock::now() - t0);
      // A compaction and nothing else: every persisted entry above the new snapshot
      // is still in the log (the node's entry at the last persisted index has the
      // term persisted there: Log Matching, as in the append test below). Then the
      // store may drop the covered entries without a rewrite (LogStore::compact()),
      // and what is new goes through append() below.
      const raft::Index old_last = persisted_snapshot_index_ + persisted_entries_;
      bool compacted = false;
      if (ps.snapshot_index <= old_last && persisted_entries_ > 0) {
        const raft::Index si = ps.snapshot_index;
        const bool kept = old_last == si
                              ? ps.snapshot_term == persisted_last_term_
                              : old_last - si <= ps.log.size() &&
                                    ps.log[old_last - si - 1].term == persisted_last_term_;
        if (kept) {
          const auto tc = std::chrono::steady_clock::now();
          compacted = store_->compact(si, ps.snapshot_term);
          if (compacted && slow_.on())
            slow_.add(raft::PassPart::Rewrite, std::chrono::steady_clock::now() - tc);
        }
      }
      if (compacted) {
        persisted_entries_ = old_last - ps.snapshot_index;
        if (persisted_entries_ == 0) persisted_last_term_ = 0;
        persisted_snapshot_index_ = ps.snapshot_index;
      } else {
        persisted_snapshot_index_ = ps.snapshot_index;
        persisted_entries_ = ps.log.size() + 1;  // force the replacement below
        persisted_last_term_ = 0;
      }
    }
    // Append-only fast path: the persisted prefix is unchanged.
    bool prefix_ok = ps.log.size() >= persisted_entries_ &&
                     (persisted_entries_ == 0 || ps.log[persisted_entries_ - 1].term == persisted_last_term_);
    if (!prefix_ok) {  // conflict truncated our log, or it was compacted: replace it whole
      // The run-queue wait is read outside the step's clock reads on both sides, so
      // every preemption inside the step is in the difference (one just outside may
      // be too, which only makes the difference larger).
      const std::optional<uint64_t> queued0 = raft::thread_run_delay_ns();
      const raft::StoreSyncStats* ss = store_->sync_stats();
      const uint64_t stalled0 = ss ? ss->extension_stalls.sum_ns() : 0;
      const auto t0 = std::chrono::steady_clock::now();
      store_->replace_log(ps.snapshot_index, ps.snapshot_term, ps.log);
      note_max(log_rewrite_max_us_, t0);
      const auto took = std::chrono::steady_clock::now() - t0;
      stat(raft::Stage::Rewrite).add(took);
      if (slow_.on()) {  // a wait for an extension in flight is the extend part, as in append
        const auto ext = std::chrono::nanoseconds(
            ss ? static_cast<int64_t>(ss->extension_stalls.sum_ns() - stalled0) : 0);
        slow_.add(raft::PassPart::Extend, ext);
        slow_.add(raft::PassPart::Rewrite, took - ext);
      }
      const std::optional<uint64_t> queued1 = raft::thread_run_delay_ns();
      if (queued0 && queued1 && *queued1 >= *queued0) {
        stat(raft::Stage::RewriteQueued)
            .add(std::chrono::nanoseconds(static_cast<int64_t>(*queued1 - *queued0)));
      }
      drop_replaced_log();
      persisted_entries_ = ps.log.size();
      persisted_last_term_ = ps.log.empty() ? 0 : ps.log.back().term;
      ++rewrites_;
      node_->set_durable(node_->last_log_index());  // a replaced log is durable on return
      return;
    }
    if (ps.log.size() != persisted_entries_) {
      const raft::StoreSyncStats* ss = store_->sync_stats();
      const uint64_t stalled0 = ss ? ss->extension_stalls.sum_ns() : 0;
      const auto t0 = std::chrono::steady_clock::now();
      store_->append(ps.log, persisted_entries_, ps.snapshot_index + ps.log.size());
      note_max(log_append_max_us_, t0);
      const auto took = std::chrono::steady_clock::now() - t0;
      stat(raft::Stage::Append).add(took);
      if (slow_.on()) {  // the wait for (or making of) a raft.log extension is its own part
        const auto ext = std::chrono::nanoseconds(
            ss ? static_cast<int64_t>(ss->extension_stalls.sum_ns() - stalled0) : 0);
        slow_.add(raft::PassPart::Extend, ext);
        slow_.add(raft::PassPart::Append, took - ext);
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
  // The image copy. img_q_, img_stop_ and img_ready_ under img_mu_.
  struct ImageWork {
    raft::Index index = 0;
    raft::Term term = 0;
    std::string payload;
    std::shared_ptr<const std::string> image;  // set: replace the copy's state with it
  };
  ImageCopy copy_;
  bool use_copy_ = false, verify_images_ = false, exit_after_publish_ = false;
  uint64_t image_phase_ = 0;  // set in start(), before the threads
  std::thread image_thread_;
  std::mutex img_mu_;
  std::condition_variable img_cv_;
  std::vector<ImageWork> img_q_;
  std::vector<std::vector<raft::Entry>> img_garbage_;  // under img_mu_: erased log entries to free
  bool img_stop_ = false;
  std::optional<raft::Snapshot> img_ready_;
  std::atomic<bool> img_ready_flag_{false};
  bool own_image_ = false;      // loop: the snapshot not yet persisted is one this replica took
  uint64_t image_loop_us_ = 0;  // loop: its serialization or adoption time
  std::atomic<uint64_t> image_loop_max_us_{0}, image_lag_max_{0}, images_verified_{0};
  std::atomic<uint64_t> image_flush_max_us_{0}, image_compact_max_us_{0}, snapshot_save_max_us_{0},
      log_rewrite_max_us_{0}, log_append_max_us_{0};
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
  std::atomic<uint64_t> appends_built_{0}, entries_built_{0}, appends_sent_{0}, entries_sent_{0};
  std::atomic<uint64_t> answers_merged_{0}, pipe_opens_{0}, step_calls_{0};
  raft_tcp::Listener tcp_listener_;  // --raft-tcp only
  // Written under mu_ by step(), read without it by Info.
  std::atomic<uint64_t> appends_received_{0}, append_gap_max_us_{0}, append_delay_max_us_{0};
  std::array<raft::StageStat, static_cast<std::size_t>(raft::Stage::kCount)> stages_;
  // EXCHANGE_RAFT_SLOW_PASS_MS: one stderr line per slow loop pass (raft/slow_pass.h).
  raft::SlowPassLog slow_ = raft::SlowPassLog::from_env();
  raft::StageStat& stat(raft::Stage s) { return stages_[static_cast<std::size_t>(s)]; }
  uint64_t last_append_ns_ = 0;      // under mu_
  raft::Term last_append_term_ = 0;  // under mu_
  std::atomic<raft::Index> snapshot_index_{0};
  std::atomic<bool> store_write_abandoned_{false};
  std::atomic<bool> started_{false}, stopped_{false};  // start() ran, stop() ran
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
