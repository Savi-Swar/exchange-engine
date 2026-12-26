// raft::LogStore in an rkv cluster (storage-engine), through rkv::Client: what a
// replica must not lose (term and vote, snapshot, log) kept as keys under one
// prefix per replica, so the replica's disk holds only input.bin/events.bin.
// Selected with exchange_server --store rkv://host:port,host:port/<ns>[?cluster=N].
//
// Keys (ASCII, so never the reserved pair 00 00), P = x/<ns>/<shard>/r<replica>/:
//   P meta                         term u64 LE | voted_for + 1 u32 LE (0: none)
//   P log/<index, 16 hex>          term u64 LE | payload
//   P snap                         manifest: index u64 | term u64 | length u64 |
//                                  chunk count u32 | crc32c of the image u32 (LE)
//   P snapc/<index 16 hex>/<part 8 hex>   the image in chunks (512 KiB by default)
//
// One writer thread sends every request from start() on (before it, the
// caller's thread does), from two queues. High: every method's job, in the order
// the methods were called. Low: single requests nobody on the Raft loop waits
// for, FIFO among themselves: the host's own image (publish_snapshot(), from the
// image thread) and garbage (entries a snapshot covers, chunks of no snapshot).
// After each high job the writer sends one low request, and low ones freely while
// the high queue is empty, so a high job waits for at most one low request and low
// work is never starved. save_meta(), save_snapshot() and replace_log() return
// once rkv acknowledged every request of their job; append() and compact() queue
// a job and return at once; append() so
// trailing_durability() is true and durable_index() is the last entry whose Put
// rkv acknowledged. The host then runs raft::Config::durable_acks, as for
// --raft-fsync-async: a replica acknowledges entries, and a leader counts itself
// toward a commit, only up to its durable_index(), so the loop sends entries
// before they are in rkv and a committed entry is still in rkv for a majority.
// A method that waits runs behind every append queued before it, so a
// truncation never lands ahead of the Puts it replaces. The orders are chosen so
// that a crash between any two requests leaves a state load() accepts and that
// this node legitimately had (tests/rkv_log_store_test.cpp checks every prefix;
// a request of the previous process that applies late breaks this, see Limits):
//   - append: Puts in ascending index order (a crash leaves a prefix).
//   - replace_log: first the stored entries above the last index where the
//     stored and the new log agree are deleted, top down; then the entry at the
//     snapshot index, if its term is not the snapshot's (load()'s mark of an
//     installed snapshot whose log was not yet replaced), is deleted; then the new
//     entries are Put, ascending. The other entries the snapshot covers are
//     deleted on the low queue, ascending. Nothing is overwritten in place (a
//     crash mid-overwrite would leave a higher term below a lower one, a log that
//     never existed).
//   - save_snapshot (high) and publish_snapshot (low): chunks, then the manifest
//     (the one Put that switches); the previous snapshot's chunks are then
//     deleted on the low queue. A publish finds at its manifest step whether a
//     snapshot at or past its index was stored meanwhile (an install); if so it
//     writes no manifest and deletes the chunks it wrote. save_snapshot() of a
//     snapshot already held (published, or older) sends nothing.
//   - compact(base): refused (false) unless a manifest at or past base is
//     acknowledged, so it never runs ahead of the snapshot that covers it. Its
//     high job sends nothing: the entries up to base leave what the store
//     remembers and their Deletes go on the low queue, ascending. A crash before
//     them leaves covered entries beside the manifest, which load() deletes.
// The store remembers what it stored (first index, the term at each index, the
// snapshot) from load() and its own writes, so it computes those differences
// without reading rkv.
//
// load(): an entry at the snapshot index with another term than the snapshot's
// means the process stopped after an installed snapshot was saved and before the
// conflicting log was replaced; the stored log is then dropped, as Raft's
// InstallSnapshot rule drops it. Entries at or below the snapshot index are
// garbage whatever their shape (a garbage collection under way leaves gaps among
// them) and are deleted. Entries above it must start at the snapshot index + 1
// with no gap. A gap there, a missing chunk, a bad crc or a malformed value is
// damage: a message and exit code 3. A covered entry lost to damage is no longer
// reported (they are garbage by Raft's rules); one case loses detection: the
// entry at the snapshot index lost to damage, not a crash, while the log it
// marked as replaced is still there. That log is then kept.
//
// Errors: Unavailable (and Timeout, which the client retries) is retried
// forever while the replica runs, with one stderr line every 5 s: the analogue of
// a hung disk. After request_stop() (RaftHost::request_stop(), the first thing
// exchange_server does once it stops) it is retried for Options::stop_grace
// from the first attempt that fails after it, then the write is abandoned as
// after a crash and the writer runs nothing queued behind it: abandoned() turns
// true and every later call throws StoreStopped. A waiting method's throw ends
// the host's loop; the host's stop() reads abandoned() after its join. Either
// way the process exits with exchange_server's kExitStopAbandonedWrite. Entries
// of an abandoned append may have left the node, but no acknowledgement or
// count rested on them. The write abandoned can be a low request too (an image
// chunk, its manifest, a garbage Delete), with the same exit; publish_snapshot()
// then returns, so the host's join of its image thread does not wait on it. A
// store that answers never sees
// the grace, and a store back within it completes the write: the stop is then
// clean. Rejected,
// WrongCluster, WrongShard and Frozen print a message and abort, and so does
// TooLarge: a request over the protocol's 256 MiB frame limit is refused by the
// client before sending, never retried. Snapshot chunks are at most chunk_bytes
// (512 KiB), so only a log entry that large can hit it.
//
// Limits. The host's own image and compaction cost its loop no rkv request
// (issue 213), but the loop still waits, behind any queued appends, for: a term
// or vote change (save_meta); a follower's installed image (save_snapshot, every
// chunk); a conflict replace (its tail Deletes, the mark and its Puts); and with
// --image-on-loop (not the default) its own image, saved by save_snapshot().
// load() at a restart deletes leftover covered entries one request each (up to
// --snapshot-every of them): a slow restart. Low work adds up to one rkv request
// (a 512 KiB chunk Put is the largest) to a high job's wait, and a compaction's
// Deletes finish at the writer's spare rate. rkv's own Put latency is the floor of every commit:
// entries count once a majority's Puts returned. No fencing: two processes started with the same
// shard and replica id write the same keys, and the same hole is open across a plain restart: a Put
// or Delete the previous process sent has another session id, so one still held by a stalled rkv
// node can apply after the new process's load() and its writes (an old-term Put over a new entry,
// or a Delete of one). That needs a request to outlive the restart, so it is rare, but nothing
// prevents it. A stop that abandons a write opens the same window a SIGKILL does: the abandoned
// request may still be held by an rkv node. stop() runs every queued high job and drops queued low
// requests (garbage load() removes; the host joins its image thread first). The cluster must be one
// rkv shard (the client does not route WrongShard). Not thread-safe: the Raft loop is the one
// caller (request_stop() and the image thread's publish_snapshot() excepted); the writer is the
// store's own.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft/log_store.h"
#include "rkv/client.h"

namespace rkv {

// rkv://host:port[,host:port...]/<ns>[?cluster=N]. <ns> is [A-Za-z0-9._-]+.
struct StoreUrl {
  std::deque<std::string> addrs;
  std::string ns;
  std::uint64_t cluster = 0;
};
Result<StoreUrl> parse_store_url(const std::string& url);

class RkvLogStore : public raft::LogStore {
 public:
  struct Options {
    ClientOptions client;  // addrs, cluster; the store sets nothing else
    std::string ns;
    std::uint32_t shard = 0;
    std::uint32_t replica = 0;
    std::size_t chunk_bytes = 512 * 1024;
    std::size_t scan_page = 1000;
    // One request's deadline; Unavailable after it is retried (forever).
    std::chrono::milliseconds attempt_timeout{5000};
    std::chrono::milliseconds report_every{5000};
    // After request_stop(): how long an unavailable store is retried, from the first
    // attempt that fails after it, before the write is abandoned (StoreStopped). No
    // retry runs past it; a store that answers never sees it.
    std::chrono::milliseconds stop_grace{2000};
    // Test only, a slow store: each Put of an appended entry first sleeps the
    // milliseconds this file holds at that moment (missing or empty: none).
    std::string put_delay_file;
  };

  explicit RkvLogStore(Options o);
  ~RkvLogStore() override;  // stops the writer; prints the put latency percentiles to stderr
  RkvLogStore(const RkvLogStore&) = delete;
  RkvLogStore& operator=(const RkvLogStore&) = delete;

  raft::PersistentState load() override;
  void save_meta(raft::Term term, const std::optional<raft::NodeId>& voted_for) override;
  void save_snapshot(raft::Index index, raft::Term term, const std::string& image) override;
  void replace_log(raft::Index base, raft::Term base_term,
                   const std::vector<raft::Entry>& log) override;
  void append(const std::vector<raft::Entry>& log, std::size_t from, raft::Index last) override;
  void request_stop() override;
  // The host's image thread: chunks, then the manifest, on the low queue; returns
  // once the manifest is in rkv (or the image was dropped: one at or past `index` is
  // held). The loop's later save_snapshot() of it sends nothing.
  bool publish_snapshot(raft::Index index, raft::Term term, const std::string& image) override;
  // False unless a snapshot at or past `base` is held (its manifest acknowledged).
  // Else queued, not waited for: drops the covered entries from what the store
  // remembers and deletes their keys on the low queue, ascending. Writes nothing
  // on the high queue.
  bool compact(raft::Index base, raft::Term base_term) override;

  // Trailing durability: after start(), append() queues the entries for the
  // writer thread and returns; durable_index() is the last index whose Put rkv
  // acknowledged (0: none since start() or the last replace_log()). Before
  // start() (load(), tools, tests) every method runs on the caller's thread.
  bool trailing_durability() const override { return true; }
  raft::Index durable_index() const override { return durable_.load(); }
  void start(std::function<void()> on_durable) override;
  void stop() override;
  bool abandoned() const override { return abandoned_.load(); }

  // Tests: waits until both queues are empty and the writer is between requests.
  void drain();
  // Tests: high jobs queued and not yet taken by the writer.
  std::size_t queued_high_jobs() {
    std::lock_guard<std::mutex> g(wmu_);
    return jobs_.size();
  }
  // Requests sent by a method the caller waited for (save_meta, save_snapshot,
  // replace_log) since start(): the requests the Raft loop waits on.
  std::uint64_t waited_meta_requests() const { return waited_[0].load(); }
  std::uint64_t waited_snapshot_requests() const { return waited_[1].load(); }
  std::uint64_t waited_replace_requests() const { return waited_[2].load(); }

  // Keys, for tests and tools.
  std::string prefix() const { return prefix_; }
  std::string meta_key() const { return prefix_ + "meta"; }
  std::string log_key(raft::Index i) const;
  std::string snap_key() const { return prefix_ + "snap"; }
  std::string chunk_key(raft::Index snap_index, std::uint32_t part) const;

  // Wall time of each Put, retries included (microseconds, the last 65536).
  const std::deque<std::uint32_t>& put_micros() const { return put_micros_; }

 private:
  ResponseBody must(RequestKind kind);
  void put(const std::string& key, Bytes value);
  void del(const std::string& key);
  std::optional<Bytes> get(const std::string& key);
  Kvs scan_page(const std::string& start, const std::string& end);
  [[noreturn]] void damaged(const std::string& what) const;
  std::optional<Clock::time_point> stop_requested_at() const;
  // Runs `fn` on the writer after everything queued before it, or here before
  // start(). wait: return once it ran. Throws raft::StoreStopped once the writer
  // gave up a write (abandoned()). `waited` (1 meta, 2 snapshot, 3 replace; 0 none)
  // names what the caller waits for, for the waited_*_requests() counts.
  void run(std::function<void()> fn, bool wait, int waited = 0);
  // One low-queue request (a Put or Delete, or none), run on the writer between high
  // jobs; run here at once before start(). Callable from the writer.
  void queue_low(std::function<void()> step);
  void writer_loop();
  // What the methods of the same names write, on the writer (or the caller's
  // thread before start()).
  void write_meta(raft::Term term, const std::optional<raft::NodeId>& voted_for);
  void write_snapshot(raft::Index index, raft::Term term, const std::string& image);
  void write_replacement(raft::Index base, raft::Term base_term,
                         const std::vector<raft::Entry>& log);
  void write_entries(const std::vector<raft::Entry>& fresh, raft::Index last);
  void write_compaction(raft::Index base, raft::Term base_term);
  void set_held(raft::Index index, raft::Term term);

  Options o_;
  std::unique_ptr<Client> client_;
  std::string prefix_;
  // What rkv holds for this replica, as far as this store wrote or read it.
  raft::Index first_ = 1;  // index of stored_terms_[0]
  std::deque<raft::Term> stored_terms_;
  raft::Index snap_index_ = 0;
  raft::Term snap_term_ = 0;
  std::uint32_t snap_chunks_ = 0;
  std::deque<std::uint32_t> put_micros_;
  std::uint64_t put_count_ = 0;
  std::uint32_t put_max_ = 0;
  // When request_stop() was called (steady clock, ns since its epoch); 0: not yet.
  std::atomic<std::int64_t> stop_at_ns_{0};

  // The writer. Every store write after start() runs on it, in the order the
  // methods were called; the fields above it are its own from then on (the caller
  // waits for every method but append()).
  //
  // Two queues. High (jobs_): every method's job, FIFO, as the methods were called.
  // Low (low_): single requests the caller does not wait on, FIFO among themselves:
  // the host's own image (publish_snapshot) and garbage (covered entries, chunks of
  // no snapshot). After each high job the writer runs one low request, and low runs
  // freely while high is empty: a high job waits at most one low request.
  std::thread writer_;
  std::atomic<bool> started_{false};  // start() to stop()
  std::function<void()> on_durable_;
  std::mutex wmu_;
  std::condition_variable wcv_;  // a job was queued, or stop()
  std::condition_variable dcv_;  // a job or a low request ran, or the writer ended
  std::deque<std::pair<std::uint64_t, std::function<void()>>> jobs_;
  std::deque<std::function<void()>> low_;
  bool low_due_ = false;  // a high job ran since the last low request
  bool busy_ = false;     // the writer is running a job or a request
  bool writer_done_ = false;
  std::uint64_t queued_ = 0, ran_ = 0;
  bool writer_stop_ = false;
  int waiting_kind_ = 0;  // the writer's: what the running high job's caller waits for
  std::atomic<std::uint64_t> waited_[3] = {0, 0, 0};
  std::atomic<std::uint64_t> published_{0}, compactions_{0};
  // The snapshot whose manifest rkv acknowledged, for the caller's checks.
  mutable std::mutex held_mu_;
  raft::Index held_index_ = 0;
  raft::Term held_term_ = 0;
  std::atomic<bool> abandoned_{false};
  std::atomic<raft::Index> durable_{0};
};

}  // namespace rkv
