// raft::LogStore on three files in one directory: raft.log, raft.meta and
// raft.snap (formats in raft/raft_log.h and raft/raft_meta.h, both version 2
// since 2026-12-23). The default store of a replica.
//
// With `fsync` every change is synced before the call returns, on the caller's
// thread. With `fsync_async` on top (--raft-fsync-async) the sync of appended
// entries moves to a raft::LogSyncer thread: append() returns once the entries
// are written, durable_index() says how far the syncer has got, and the term,
// the vote, a snapshot and a rewritten log are still synced by the caller. When
// the log is rewritten the syncer is told first (LogSyncer::replaced()), so a
// sync of the old file that is in flight counts for nothing in the new one.
//
// The syncs of the vote and append path need no journal commit (DESIGN.md 9,
// "raft.meta / raft.log v2"):
//
// - save_meta() overwrites one 4 KiB slot of the 8192-byte raft.meta in place
//   and fdatasyncs it: no temporary file, no rename, no directory fsync.
// - append() writes the records at the data end of raft.log, always below
//   `durable_end`, the size up to which the file holds written zeros that were
//   synced with the extension that wrote them, then fdatasyncs it (or hands it
//   to the syncer, which fdatasyncs too). The file's size does not change.
// - The file grows only by an extension: zeros written past the end, then an
//   fsync, under the append lock held exclusively, so that no append's write
//   and sync (they hold it shared, and so does the syncer around its sync) runs
//   while the inode's size is changing. The extender thread (started by
//   start()) extends by one step when the headroom (durable_end - data end)
//   falls below one step (4 MiB). An append that waits for the lock meanwhile
//   is an extension stall, counted with its time in sync_stats() (Info
//   raft_stages, and the slow-pass line's extend_us); so is an append larger
//   than the headroom, which extends the file itself first.
// - Each rewrite (compaction, a conflict, the start-up rewrite) writes the new
//   file with zeros up to 2 x max(step, bytes appended since the last rewrite)
//   past its data, so that with --snapshot-every bounding an interval, steady
//   state needs no extension at all.
//
// Directory fsyncs and renames remain only where a file is created, converted
// from v1 or rewritten. load() converts v1 files forward (the log first, then
// the meta; each logged once); nothing writes v1 any more, and a build from
// before v2 refuses the v2 log (exit 3).
//
// A write, flush or sync that fails ends the process. So does a log that
// cannot be opened for writing: without the file nothing would be written, and
// the replica would go on acknowledging entries that are in no log.
//
// Not thread-safe: one caller (the Raft loop), except publish_snapshot() and
// drop_replaced(), which the image thread calls. publish_snapshot() writes
// raft.snap.<index>.staged and makes it raft.snap unless a snapshot at or past
// that index is already there.
//
// How a new raft.snap or a rewritten raft.log takes its name:
//
// - Without `fsync` (the default): nothing is synced, and nothing is renamed
//   over an existing file. The old file is renamed aside (raft.snap.old,
//   raft.log.old.<n>), the new one renamed into the free name, and the old one
//   unlinked: an image's at once, a log's by drop_replaced(). On ext4 an fsync
//   of the image stalls the appends of every file on the filesystem, and a
//   rename over an existing file starts the new file's write-out inside the
//   call (bench/predictions/2026-12-14-files-without-replace.md). load() mends
//   a stop between the two renames: a missing file with an old one beside it
//   is that old one.
// - With `fsync`, or with `rename_over` (--raft-rename-over, the path until
//   2026-12-14): the new file is renamed over the old one. An image from
//   publish_snapshot() is synced first whatever `fsync` says, so that the
//   rename is short.
//
// No gRPC here, so the store is tested in the plain build
// (tests/log_store_test.cpp, tests/raft_files_v2_test.cpp).
#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft/log_store.h"
#include "raft/log_syncer.h"
#include "raft/raft.h"
#include "raft/raft_log.h"
#include "raft/raft_meta.h"
#include "raft/rewrite_profile.h"
#include "raft/stage_stats.h"

namespace raft {

class FileLogStore : public LogStore {
 public:
  using Clock = std::chrono::steady_clock;

  static constexpr uint64_t kDefaultLogStep = uint64_t{4} << 20;  // 4 MiB
  // The zeros a rewrite writes after the data on the caller's thread (the Raft
  // loop): at most a step. The extender thread preallocates the rest.
  static constexpr uint64_t kRewriteRoom = uint64_t{256} << 10;  // 256 KiB
  // The zeros the extender writes and syncs per hold of the append lock (at most
  // a step): what an append that meets an extension waits for, at most.
  static constexpr uint64_t kExtendChunk = uint64_t{256} << 10;  // 256 KiB
  // The smallest headroom step: a rewrite after an interval shorter than the
  // log step sizes the next step from that interval, down to this (or the log
  // step, if smaller). With a rewrite every few kilobytes of appends a 4 MiB step
  // made each rewrite ask for 8 MiB of written, synced zeros (offload 51438831487).
  static constexpr uint64_t kMinStep = uint64_t{256} << 10;  // 256 KiB

  // Test only: what the store did to raft.log and when (Options::io_trace).
  struct IoTrace {
    enum class Kind {
      AppendAsk,    // append() is about to take the append lock
      AppendBegin,  // holding it, with room: the records go at offset, len bytes
      AppendEnd,    // written and synced (or handed to the syncer); still holding it
      ExtendAsk,    // the loop asked the extender thread for an extension
      ExtendBegin,  // holding the lock exclusively: zeros from offset, len bytes
      ExtendEnd,    // written and synced; still holding it
      Rewrite,      // replace_log: data to offset; the loop wrote the file up to len
      SpareBegin,   // the extender starts raft.log.spare: len bytes of zeros
      SpareEnd,     // written (and synced with fsync); the next rewrite may take it
      CloseOld,     // the extender closed len descriptors of replaced raft.log files
      SyncBegin,    // the LogSyncer, holding the append lock shared, starts an fdatasync
      SyncEnd,      // and it returned; still holding the lock
    };
    Kind kind;
    uint64_t offset = 0, len = 0;
    uint64_t durable_end = 0;  // at that moment
    Clock::time_point t;
  };

  struct Options {
    std::string dir;
    uint32_t replica = 0;  // named in the messages of load()
    bool fsync = false;
    bool fsync_async = false;  // with fsync: appended entries are synced by a second thread
    // Without fsync: sync each published image and rename new files over the
    // old ones, as before 2026-12-14. With fsync that is what happens anyway.
    bool rename_over = false;
    // raft.log grows by this much per extension, and a rewrite leaves at least
    // two of it past the data. A multiple of 4 KiB (rounded up); tests use 64 KiB.
    uint64_t log_step = kDefaultLogStep;
    // Test only, a slow disk: each fsync of appended entries first sleeps the
    // milliseconds this file holds at that moment (missing or empty: none).
    std::string fsync_delay_file;
    // Test only: stands in for the fsync of appended entries (the delay file is
    // then not read). Runs on the syncer thread with fsync_async, else on the
    // caller's.
    std::function<bool(int fd)> sync_appended;
    // Test only: called between the two renames that put a new file in place,
    // with "image-aside" or "log-aside" (the old file is aside, the name free);
    // also at "spare-check" and "spare-filled" (the spare file).
    std::function<void(const char* point)> test_point;
    // Test only: the hand-off to the extender, both halves timed in a rewrite's open
    // part: "close" as close_later() queues an old raft.log, "wake" as ask_extender()
    // wakes the thread (also called from appends and nudge_extender). Its own hook:
    // tests count test_point's renames.
    std::function<void(const char* half)> handoff_hook;
    // Test only (EXCHANGE_TEST_EXTEND_DELAY_MS): each extension sleeps this long
    // while it holds the append lock, before it writes.
    int extend_delay_ms = 0;
    // Test only (EXCHANGE_TEST_KILL_POINT): "name" or "name:N". The store calls
    // abort() at the Nth time (1st by default) it reaches the write point
    // `name`; kill_point_names lists them.
    std::string kill_point;
    // Test only: each IoTrace event, from the thread that does it.
    std::function<void(const IoTrace&)> io_trace;
  };

  // The write points Options::kill_point can name.
  static constexpr const char* kill_point_names[] = {
      "meta-before-write",           // save_meta: nothing written yet
      "meta-half-slot",              // save_meta: the first 2048 of the slot's 4096 bytes written
      "meta-before-sync",            // save_meta: the slot written, not synced
      "log-header-only",             // append: the first new record's 16-byte header written
      "log-half-payload",            // append: that header and half its payload written
      "log-before-sync",             // append: every record written, not synced
      "extend-mid",                  // an extension: half its zeros written
      "convert-log-before-rename",   // load: the v2 log written to raft.log.tmp, not renamed
      "convert-between",             // load: the log converted, the v1 meta not yet
      "convert-meta-before-rename",  // load: the v2 meta written to its temp file, not renamed
      "create-between"               // load, a new replica: raft.log created, raft.meta not yet
  };

  explicit FileLogStore(Options o) : o_(std::move(o)) {
    o_.log_step = round_up(o_.log_step < 4096 ? 4096 : o_.log_step, 4096);
    step_ = o_.log_step;  // until a rewrite measures an interval
    if (!o_.kill_point.empty()) {
      const auto colon = o_.kill_point.find(':');
      kill_name_ = o_.kill_point.substr(0, colon);
      if (colon != std::string::npos)
        kill_at_ = std::strtoull(o_.kill_point.c_str() + colon + 1, nullptr, 10);
      if (kill_at_ == 0) kill_at_ = 1;
    }
    if (o_.fsync && o_.fsync_async)
      syncer_ = std::make_unique<LogSyncer>(LogSyncer::Hooks{
          [this](uint64_t gen) { return sync_log_file(gen); },
          [this] {
            if (on_durable_) on_durable_();
          },
          [this] { sync_failed(); },
      });
  }
  ~FileLogStore() override {
    stop();
    if (log_fd_ >= 0) ::close(log_fd_);
    if (meta_fd_ >= 0) ::close(meta_fd_);
  }
  FileLogStore(const FileLogStore&) = delete;
  FileLogStore& operator=(const FileLogStore&) = delete;

  std::string log_path() const { return o_.dir + "/raft.log"; }
  std::string spare_path() const { return o_.dir + "/raft.log.spare"; }
  // Where the extender builds a spare: only it opens this name, and it renames the
  // file to spare_path() once whole (and synced), in state Building, which the loop
  // never takes. The loop never opens this name.
  std::string spare_tmp_path() const { return spare_path() + ".tmp"; }
  std::string snap_path() const { return o_.dir + "/raft.snap"; }
  std::string meta_path() const { return o_.dir + "/raft.meta"; }
  std::string staged_path(Index index) const {
    return o_.dir + "/raft.snap." + std::to_string(index) + ".staged";
  }
  std::string old_snap_path() const { return snap_path() + ".old"; }
  static constexpr const char* kOldLogPrefix = "raft.log.old.";
  // Whether new files take their names without a sync and without a rename
  // over an existing file (the top of this file).
  bool swaps() const { return !o_.fsync && !o_.rename_over; }
  // No spare file on --raft-rename-over without --raft-fsync: there a rewrite
  // renames the new file over raft.log, and on ext4 (auto_da_alloc) a rename
  // over an existing name starts writeback of the new file inside rename(), on
  // the loop: megabytes of zeros left dirty, since nothing synced them. That
  // path writes the data and one chunk, and the extender grows the live file.
  bool spares() const { return o_.fsync || !o_.rename_over; }
  bool renames_over() const override { return !swaps(); }

  // For tests, from the caller's thread between calls: raft.log's data end,
  // size and durable end, and the slot the last save_meta() wrote.
  uint64_t data_end() const { return data_end_; }
  uint64_t file_size() const { return file_size_; }
  uint64_t durable_end() const { return durable_end_; }
  // Test only: the extender has caught up (the file holds the preallocation the
  // last rewrite asked for, and at least a step of synced zeros past the data).
  // Test only: a spare file is ready for the next rewrite.
  // For tests: wakes the extender as a rewrite would, to make a spare if none.
  void nudge_extender() { ask_extender(false); }

  bool spare_ready() {
    std::lock_guard<std::mutex> g(spare_mu_);
    return spare_state_ == SpareState::Ready;
  }
  bool preallocated() {
    std::shared_lock<std::shared_mutex> lk(append_mu_);
    std::lock_guard<std::mutex> f(fd_mu_);
    return file_size_ >= want_size_ && durable_end_ - data_end_ >= step_;
  }
  // For tests, from the caller's thread between calls: the headroom step now.
  uint64_t step() const { return step_; }
  int meta_slot() const { return meta_slot_; }
  uint64_t meta_seq() const { return meta_seq_; }

  // Staged images a crash left behind: never published, so never part of the state.
  void remove_staged() {
    std::error_code ec;
    for (const auto& f : std::filesystem::directory_iterator(o_.dir, ec)) {
      const std::string n = f.path().filename().string();
      if (n.rfind("raft.snap.", 0) == 0 && n.size() > 7 &&
          n.compare(n.size() - 7, 7, ".staged") == 0)
        std::filesystem::remove(f.path(), ec);
    }
  }

  PersistentState load() override {
    PersistentState ps;
    remove_staged();
    mend_swaps();
    std::remove(spare_path().c_str());      // a stop before a rewrite took it
    std::remove(spare_tmp_path().c_str());  // a stop while it was made
    const LoadedMeta meta = read_meta(meta_path());
    if (meta.kind == LoadedMeta::Kind::Damaged) {  // always created with a valid slot: damage
      std::fprintf(stderr,
                   "replica %u: raft.meta is damaged (%s); refusing to start. Restore this "
                   "replica from a healthy peer (delete its log dir).\n",
                   o_.replica, meta.why.c_str());
      std::exit(3);
    }
    LoadedSnapshot snap = read_snapshot(snap_path());
    if (snap.corrupt) {  // written to a temp file and renamed: damage, not a crash
      std::fprintf(stderr, "replica %u: raft.snap is damaged; refusing to start. Restore this replica "
                   "from a healthy peer (delete its log dir).\n", o_.replica);
      std::exit(3);
    }
    LoadedLog loaded = read_log(log_path());
    // This build converts the log before the meta and creates a new replica's log
    // before its meta, so a v2 meta beside a raft.log that is missing or not v2
    // (0 bytes, all zeros, a v1 log) is no state it leaves: damage. Loading it would
    // start an empty or short log under the saved term and drop entries silently.
    if (meta.kind == LoadedMeta::Kind::V2 && loaded.version != 2) {
      if (loaded.version == 0) {
        std::fprintf(stderr,
                     "replica %u: raft.meta is v2 but raft.log is missing; refusing to start. "
                     "Restore this replica from a healthy peer (delete its log dir).\n",
                     o_.replica);
      } else {
        std::error_code ec;
        const auto bytes = std::filesystem::file_size(log_path(), ec);
        std::fprintf(stderr,
                     "replica %u: raft.meta is v2 but raft.log (%llu bytes) is not; refusing to "
                     "start. Restore this replica from a healthy peer (delete its log dir).\n",
                     o_.replica, static_cast<unsigned long long>(ec ? 0 : bytes));
      }
      std::exit(3);
    }
    if (loaded.bad_header) {  // written whole and renamed into place: damage, not a crash
      std::fprintf(stderr,
                   "replica %u: raft.log has a v2 header that fails its checks; refusing to "
                   "start. Restore this replica from a healthy peer (delete its log dir).\n",
                   o_.replica);
      std::exit(3);
    }
    if (loaded.corrupt) {  // not a torn write: entries a quorum counted may be damaged
      std::fprintf(stderr,
                   "replica %u: raft.log fails its checksum after %zu good entries (byte %llu) "
                   "and more records follow; refusing to start. Restore this replica from a "
                   "healthy peer (delete its log dir) once the cause is understood.\n",
                   o_.replica, loaded.entries.size(),
                   static_cast<unsigned long long>(loaded.good_bytes));
      std::exit(3);
    }
    bool fresh_log = false;  // raft.log was written whole by this load
    if (loaded.version == 1) {
      if (loaded.torn)
        std::fprintf(stderr, "replica %u: torn raft.log tail (v1) after byte %llu, dropped\n",
                     o_.replica, static_cast<unsigned long long>(loaded.good_bytes));
      std::fprintf(
          stderr, "replica %u: converting raft.log from v1 to v2 (base %llu, %zu entries)\n",
          o_.replica, static_cast<unsigned long long>(loaded.base_index), loaded.entries.size());
      const std::string tmp = log_path() + ".tmp";
      const uint64_t end = log_data_end(loaded.entries);
      if (!write_log_file(tmp, loaded.base_index, loaded.base_term, loaded.entries, o_.fsync,
                          rewrite_size(end))) {
        std::perror("convert raft.log");
        std::abort();
      }
      kill_here("convert-log-before-rename");
      if (!replace_file(tmp, log_path(), o_.fsync)) {
        std::perror("convert raft.log");
        std::abort();
      }
      fresh_log = true;
    } else if (loaded.torn) {  // crash mid-append: the bytes are zeroed below
      std::fprintf(stderr, "replica %u: torn raft.log tail at byte %llu; zeroing to byte %llu\n",
                   o_.replica, static_cast<unsigned long long>(loaded.good_bytes),
                   static_cast<unsigned long long>(loaded.stale_end));
    }
    ps.current_term = meta.slot.term;
    if (meta.slot.voted) ps.voted_for = meta.slot.voted - 1;
    // The log starts at or below the snapshot (it is rewritten only after the
    // snapshot is in place). Entries the snapshot covers are dropped. If the entry
    // at its index carries another term, the snapshot was installed from a leader
    // over a log that had diverged, and the process stopped before the log was
    // rewritten: as Raft's InstallSnapshot rule says, the whole log goes, the
    // entries after that index too (they continue the other history).
    const Index si = snap.snapshot ? snap.snapshot->index : 0;
    const Term st = snap.snapshot ? snap.snapshot->term : 0;
    const bool consistent =
        loaded.base_index <= si && (loaded.base_index != si || loaded.base_term == st);
    bool diverged = false;
    for (auto& e : loaded.entries) {
      if (e.index == si && e.term != st) diverged = true;
      if (e.index > si) ps.log.push_back(std::move(e));
    }
    if (consistent && diverged) {
      std::fprintf(
          stderr,
          "replica %u: raft.log has another term at raft.snap's index %llu (an "
          "installed snapshot, then a stop before the log was rewritten); dropping the log\n",
          o_.replica, static_cast<unsigned long long>(si));
      ps.log.clear();
    }
    if (!consistent || (!ps.log.empty() && ps.log.front().index != si + 1)) {
      std::fprintf(stderr, "replica %u: raft.log (base %llu) does not continue raft.snap (index %llu); "
                   "refusing to start\n", o_.replica, static_cast<unsigned long long>(loaded.base_index),
                   static_cast<unsigned long long>(si));
      std::exit(3);
    }
    if (snap.snapshot) {
      ps.snapshot_index = si;
      ps.snapshot_term = st;
      ps.snapshot = std::move(snap.snapshot->data);
    }
    {
      std::lock_guard<std::mutex> g(snap_mu_);
      snap_index_ = si;
      snap_term_ = st;
    }
    // Crashed between writing raft.snap and rewriting raft.log, or a new replica.
    if (loaded.base_index != si || loaded.version == 0) {
      if (!write_log(log_path(), si, st, ps.log, o_.fsync, rewrite_size(log_data_end(ps.log)))) {
        std::perror("rewrite raft.log");
        std::abort();
      }
      fresh_log = true;
    }
    // raft.meta after raft.log, for a new replica as for a conversion: an older
    // build reads raft.meta first and would take the v2 magic for a term, so a
    // v2 raft.meta must never stand without the v2 raft.log that makes it exit.
    if (meta.kind == LoadedMeta::Kind::Missing) kill_here("create-between");
    if (meta.kind == LoadedMeta::Kind::V1) {
      kill_here("convert-between");
      std::fprintf(stderr, "replica %u: converting raft.meta from v1 to v2 (term %llu)\n",
                   o_.replica, static_cast<unsigned long long>(meta.slot.term));
    }
    if (meta.kind != LoadedMeta::Kind::V2) {  // a new replica, or a v1 file: slot 0 = seq 1
      const MetaSlot first{1, meta.slot.term, meta.slot.voted};
      const std::string tmp = meta_path() + ".v2tmp";
      bool ok = write_meta_file(tmp, first, o_.fsync);
      if (ok && meta.kind == LoadedMeta::Kind::V1) kill_here("convert-meta-before-rename");
      if (!ok || !replace_file(tmp, meta_path(), o_.fsync)) {
        std::perror("create raft.meta");
        std::abort();
      }
      meta_seq_ = 1;
      meta_slot_ = 0;
    } else {
      meta_seq_ = meta.slot.seq;
      meta_slot_ = meta.slot_at;  // the next save goes to the other slot
    }
    meta_fd_ = ::open(meta_path().c_str(), O_RDWR);
    if (meta_fd_ < 0) {
      std::perror("open raft.meta");
      std::abort();
    }
    open_log();
    data_end_ = fresh_log ? log_data_end(ps.log) : loaded.good_bytes;
    file_size_ = durable_end_ = size_of(log_fd_);
    // Stale bytes behind the data (a torn record, or a later page of an
    // unacknowledged batch): zeroed before anything is appended after them.
    if (!fresh_log && loaded.stale_end > data_end_) {
      if (!loaded.torn)  // no torn record: bytes past a zero record header (a later
        // page of a batch whose first page was lost, or damage behind the data)
        std::fprintf(stderr,
                     "replica %u: raft.log has non-zero bytes past its data (bytes %llu to %llu); "
                     "zeroing them\n",
                     o_.replica, static_cast<unsigned long long>(data_end_),
                     static_cast<unsigned long long>(loaded.stale_end));
      bool ok = pwrite_zeros(log_fd_, data_end_, loaded.stale_end - data_end_);
      if (ok && o_.fsync) ok = timed_data_sync(log_fd_);
      if (!ok) {
        std::perror("zero the stale raft.log tail");
        std::abort();  // appending in front of stale records could join them to the log
      }
    }
    // Room for the first appends now; the extender (from start()) preallocates
    // the rest off the loop.
    want_size_ = target_size(data_end_) > file_size_ ? target_size(data_end_) : file_size_;
    {
      std::lock_guard<std::mutex> g(spare_mu_);
      spare_goal_ = spare_goal(data_end_);
    }
    if (durable_end_ - data_end_ < rewrite_room()) extend_locked(rewrite_size(data_end_));
    live_at_start_ = extension_wanted();
    // What was just read may have been written and not synced when the process
    // was killed; the host counts every entry of it as durable (Node::restore),
    // and the first acknowledgement may cover it. The same for the term and vote.
    if (o_.fsync && (!full_sync(log_fd_) || !timed_data_sync(meta_fd_))) {
      std::perror("fsync raft.log and raft.meta on start");
      std::abort();
    }
    return ps;
  }

  void save_meta(Term term, const std::optional<NodeId>& voted_for) override {
    const MetaSlot m{meta_seq_ + 1, term, voted_for ? static_cast<uint32_t>(*voted_for + 1) : 0u};
    const int slot = 1 - meta_slot_;  // never the slot that holds the last seq
    const std::string s = encode_meta_slot(m);
    const uint64_t at = static_cast<uint64_t>(slot) * kMetaSlotBytes;
    kill_here("meta-before-write");
    if (kill_now("meta-half-slot")) {
      (void)pwrite_all(meta_fd_, s.data(), kMetaSlotBytes / 2, at);
      die("meta-half-slot");
    }
    bool ok = pwrite_all(meta_fd_, s.data(), s.size(), at);
    if (ok) kill_here("meta-before-sync");
    if (ok && o_.fsync) ok = timed_data_sync(meta_fd_);
    if (!ok) {
      std::perror("write raft.meta");
      std::abort();
    }
    meta_seq_ = m.seq;
    meta_slot_ = slot;
  }

  // Writes nothing when raft.snap already holds this snapshot (the image thread
  // published it) or a newer one: the file is then ahead of the log's base,
  // which load() accepts.
  void save_snapshot(Index index, Term term, const std::string& image) override {
    std::lock_guard<std::mutex> g(snap_mu_);
    if (index < snap_index_ || (index == snap_index_ && term == snap_term_)) return;
    const std::string tmp = snap_path() + ".tmp";
    if (!write_snapshot_file(tmp, {index, term, image}, o_.fsync) || !put_snapshot(tmp)) {
      std::perror("write raft.snap");
      std::abort();
    }
    snap_index_ = index;
    snap_term_ = term;
  }

  bool publish_snapshot(Index index, Term term, const std::string& image) override {
    const std::string staged = staged_path(index);
    if (!write_snapshot_file(staged, {index, term, image}, !swaps())) {
      std::perror("write a staged raft.snap");
      std::abort();
    }
    std::lock_guard<std::mutex> g(snap_mu_);
    if (index <= snap_index_) {  // a newer one was installed while this was written
      std::remove(staged.c_str());
      return true;
    }
    if (!put_snapshot(staged)) {
      std::perror("publish raft.snap");
      std::abort();
    }
    snap_index_ = index;
    snap_term_ = term;
    return true;
  }

  void replace_log(Index base, Term base_term, const std::vector<Entry>& log) override {
    const ThreadUsage u0 = ThreadUsage::now();
    if (syncer_) syncer_->replaced();  // nothing known about the old file counts any more
    // The extender works on the open file; it waits until the new one is open.
    // Waiting for an extension in flight is an extension stall, and part of the
    // rewrite's `close` (the hand-over of the old file), so the parts keep covering
    // the step on a disk where a chunk of zeros is slow to write.
    auto t = Clock::now();
    std::unique_lock<std::mutex> f(fd_mu_, std::try_to_lock);
    if (!f.owns_lock()) {
      f.lock();
      stats_.extension_stalls.add(Clock::now() - t);
    }
    // The old file stays open until the new one has its name, and the extender
    // closes it (close_later). Its last name goes in the rename (or the unlink of
    // a swap), and on ext4 the last reference frees its blocks: megabytes of
    // preallocated zeros, freed inside rename() on the loop if it were closed
    // here (0.5 ms of the rewrite's 0.7 ms with --raft-fsync, measured on PR 163).
    const int old_fd = log_fd_;
    log_fd_ = -1;
    t = lap(RewritePart::Close, t);
    const uint64_t end = log_data_end(log);
    const uint64_t size = rewrite_size(end);  // the extender writes the rest
    uint64_t spare = 0;  // a spare file ready: the loop writes the data into it, no zeros
    {
      std::lock_guard<std::mutex> g(spare_mu_);
      if (spare_state_ == SpareState::Ready) {
        spare = spare_size_;
        spare_state_ = SpareState::Taken;  // the loop's until this rewrite is done
      }
    }
    if (!put_log(base, base_term, log, size, t, spare)) {
      std::perror("rewrite raft.log");
      std::abort();
    }
    open_log();
    data_end_ = end;
    const uint64_t to = round_up(size, 4096);
    const uint64_t wrote = spare >= to ? end : to;  // the end of what the loop wrote
    file_size_ = durable_end_ = spare > to ? spare : to;
    step_ = step_for(interval_bytes_);  // the next interval's step, from this one
    want_size_ = target_size(end);      // with this interval's size, before it is reset
    {
      std::lock_guard<std::mutex> g(spare_mu_);
      spare_goal_ = spare_goal(end);  // the next spare, for the next rewrite
      if (spare_state_ == SpareState::Taken) spare_state_ = SpareState::None;  // it is raft.log now
    }
    interval_bytes_ = 0;
    trace(IoTrace::Kind::Rewrite, end, wrote);
    const bool low = extension_wanted();  // read with fd_mu_ held: the extender is out
    // The hand-off to the extender (the old file to close, a wake) is in `open`:
    // a futex wake is a syscall on the loop.
    close_later(old_fd);
    ask_extender(low);  // it takes fd_mu_ after this rewrite lets it go
    lap(RewritePart::Open, t);
    const ThreadUsage u1 = ThreadUsage::now();
    profile_.part(RewritePart::Cpu).add(u1.cpu - u0.cpu);
    RewriteProfile::bump(profile_.voluntary_switches, u1.voluntary - u0.voluntary);
    RewriteProfile::bump(profile_.involuntary_switches, u1.involuntary - u0.involuntary);
  }

  const RewriteProfile* rewrite_profile() const override { return &profile_; }
  const StoreSyncStats* sync_stats() const override { return &stats_; }

  // Unlinks the log files that replace_log() renamed aside. Any thread; cheap
  // when there are none.
  void drop_replaced() override {
    if (!old_logs_pending_.load(std::memory_order_acquire)) return;
    std::vector<std::string> olds;
    {
      std::lock_guard<std::mutex> g(old_logs_mu_);
      olds.swap(old_logs_);
      old_logs_pending_.store(false, std::memory_order_release);
    }
    for (const std::string& p : olds) std::remove(p.c_str());
  }

  void append(const std::vector<Entry>& log, std::size_t from, Index last) override {
    std::string buf;
    for (std::size_t i = from; i < log.size(); ++i) encode_entry(buf, log[i].term, log[i].payload);
    const uint64_t n = buf.size();
    const auto t_ask = Clock::now();
    trace(IoTrace::Kind::AppendAsk, data_end_, n);
    std::shared_lock<std::shared_mutex> lk(append_mu_, std::try_to_lock);
    bool stalled = false;
    if (!lk.owns_lock()) {  // an extension holds it
      stalled = true;
      lk.lock();
    }
    if (data_end_ + n > durable_end_) {  // more than the headroom: extend first, here
      lk.unlock();
      {
        std::unique_lock<std::shared_mutex> x(append_mu_);
        if (data_end_ + n > durable_end_)
          extend_locked(round_up(data_end_ + n, 4096) + extend_chunk());
      }
      lk.lock();
      stalled = true;
    }
    if (stalled) stats_.extension_stalls.add(Clock::now() - t_ask);
    trace(IoTrace::Kind::AppendBegin, data_end_, n);
    if (kill_now("log-header-only")) {
      (void)pwrite_all(log_fd_, buf.data(), 16, data_end_);
      die("log-header-only");
    }
    if (kill_now("log-half-payload")) {
      (void)pwrite_all(log_fd_, buf.data(), 16 + log[from].payload.size() / 2, data_end_);
      die("log-half-payload");
    }
    // A write that failed must not be acknowledged: the sync after it would
    // succeed over a file that lacks the entries.
    if (!pwrite_all(log_fd_, buf.data(), buf.size(), data_end_)) {
      std::perror("append raft.log");
      std::abort();
    }
    kill_here("log-before-sync");
    data_end_ += n;
    interval_bytes_ += n;
    if (syncer_) {  // written; the syncer makes it durable
      syncer_->wrote(last);
    } else if (o_.fsync && !sync_fd(log_fd_)) {
      std::perror("fsync raft.log");  // as in sync_failed(): nothing after this can be trusted
      std::abort();
    }
    trace(IoTrace::Kind::AppendEnd, data_end_ - n, n);
    const bool low = extension_wanted();
    lk.unlock();
    if (low) ask_extender(true);
  }

  bool trailing_durability() const override { return syncer_ != nullptr; }
  Index durable_index() const override { return syncer_ ? syncer_->done() : 0; }
  void start(std::function<void()> on_durable) override {
    on_durable_ = std::move(on_durable);
    if (syncer_) syncer_->start();
    std::lock_guard<std::mutex> g(ext_mu_);
    if (ext_running_) return;
    ext_running_ = true;
    ext_stop_ = false;
    ext_thread_ = std::thread([this] { extender(); });
    ext_want_ = live_at_start_;  // load() left the preallocation past the first room to it
    spare_want_ = true;
    ext_cv_.notify_one();
  }
  void stop() override {
    if (syncer_) syncer_->stop();  // waits for an fsync in flight
    {
      std::lock_guard<std::mutex> g(ext_mu_);
      ext_stop_ = true;
    }
    ext_cv_.notify_all();
    if (ext_thread_.joinable()) ext_thread_.join();  // waits for an extension in flight
    std::vector<int> closes;
    {
      std::lock_guard<std::mutex> g(ext_mu_);
      ext_running_ = false;
      closes.swap(close_fds_);
    }
    for (const int fd : closes) ::close(fd);
    if (sync_file_fd_ >= 0) ::close(sync_file_fd_);
    sync_file_fd_ = -1;
  }

 private:
  void point(const char* name) const {
    if (o_.test_point) o_.test_point(name);
  }

  // Kill points (Options::kill_point): true at the Nth arrival at `name`.
  bool kill_now(const char* name) {
    if (kill_name_.empty() || kill_name_ != name) return false;
    return kill_seen_.fetch_add(1) + 1 == kill_at_;
  }
  [[noreturn]] void die(const char* name) const {
    std::fprintf(stderr, "replica %u: test kill point %s\n", o_.replica, name);
    std::abort();
  }
  void kill_here(const char* name) {
    if (kill_now(name)) die(name);
  }

  // durable_end_ is read only where the caller holds what makes that safe: the
  // *Ask and Spare* events, made without the lock, carry 0.
  void trace(IoTrace::Kind k, uint64_t offset, uint64_t len) const {
    if (!o_.io_trace) return;
    const bool locked = k != IoTrace::Kind::AppendAsk && k != IoTrace::Kind::ExtendAsk &&
                        k != IoTrace::Kind::SpareBegin && k != IoTrace::Kind::SpareEnd &&
                        k != IoTrace::Kind::CloseOld && k != IoTrace::Kind::SyncBegin &&
                        k != IoTrace::Kind::SyncEnd;
    o_.io_trace(IoTrace{k, offset, len, locked ? durable_end_ : 0, Clock::now()});
  }

  // The size a rewritten file is written to: the data plus room for twice the
  // larger of a step and what was appended since the last rewrite, so that the
  // next interval stays above the extension threshold (one step of headroom).
  uint64_t target_size(uint64_t data_end) const {
    const uint64_t interval = interval_bytes_ > step_ ? interval_bytes_ : step_;
    return round_up(data_end + 2 * interval, 4096);
  }
  // The step after a rewrite: the interval just ended, rounded up to 4 KiB, at
  // least kMinStep (or the log step, if smaller) and at most the log step. Before
  // the first rewrite (no interval known yet) it is the log step.
  uint64_t step_for(uint64_t interval) const {
    const uint64_t lo = kMinStep < o_.log_step ? kMinStep : o_.log_step;
    const uint64_t x = round_up(interval, 4096);
    return x < lo ? lo : (x > o_.log_step ? o_.log_step : x);
  }
  // What a rewrite writes on the caller's thread: the data and at most a step of
  // zeros (kRewriteRoom), so the Raft loop never writes the whole preallocation.
  // The extender's rule: less than a step of synced zeros past the data, or a
  // file smaller than the last rewrite's preallocation goal.
  bool extension_wanted() const {
    return durable_end_ - data_end_ < step_ || file_size_ < want_size_;
  }
  // The zeros one hold of the append lock writes (and syncs) in the extender.
  uint64_t extend_chunk() const { return o_.log_step < kExtendChunk ? o_.log_step : kExtendChunk; }
  // The size of the next spare file: this rewrite's goal plus a chunk, so the
  // next rewrite's data may end that much later and still need no extension.
  uint64_t spare_goal(uint64_t data_end) const { return target_size(data_end) + rewrite_room(); }
  uint64_t rewrite_room() const { return o_.log_step < kRewriteRoom ? o_.log_step : kRewriteRoom; }
  uint64_t rewrite_size(uint64_t data_end) const {
    return round_up(data_end + rewrite_room(), 4096);
  }

  static uint64_t size_of(int fd) {
    struct stat st{};
    return ::fstat(fd, &st) == 0 && st.st_size > 0 ? static_cast<uint64_t>(st.st_size) : 0;
  }

  // Grows raft.log to `to` with written zeros, then fsyncs it, and moves
  // durable_end there. With the append lock held exclusively: by the extender
  // (which also holds fd_mu_, against a rewrite) or by the loop's own append
  // (which is the only thread that rewrites), or from load(), before any other
  // thread runs. Lock order: append_mu_, then fd_mu_.
  void extend_locked(uint64_t to) {
    if (to <= file_size_) return;
    const uint64_t from = file_size_, n = to - from;
    trace(IoTrace::Kind::ExtendBegin, from, n);
    const auto t0 = Clock::now();
    if (o_.extend_delay_ms > 0)
      std::this_thread::sleep_for(std::chrono::milliseconds(o_.extend_delay_ms));
    if (kill_now("extend-mid")) {
      (void)pwrite_zeros(log_fd_, from, n / 2);
      die("extend-mid");
    }
    bool ok = pwrite_zeros(log_fd_, from, n);
    if (ok && o_.fsync) ok = full_sync(log_fd_);
    if (!ok) {
      std::perror("extend raft.log");
      std::abort();
    }
    file_size_ = durable_end_ = to;
    stats_.extensions.add(Clock::now() - t0);
    trace(IoTrace::Kind::ExtendEnd, from, n);
  }

  // Wakes the extender: for room in the live file if `live` (the loop saw
  // extension_wanted()), else only to make a spare file if there is none. The
  // extender takes the append lock only when asked for live room, so a wake that
  // needs none never holds an append back.
  // Hands a replaced raft.log's descriptor to the extender to close (closes it
  // here if there is no extender, or it stops).
  void close_later(int fd) {
    if (o_.handoff_hook) o_.handoff_hook("close");  // tests: timed in the rewrite's open part
    if (fd < 0) return;
    {
      std::lock_guard<std::mutex> g(ext_mu_);
      if (ext_running_ && !ext_stop_) {
        close_fds_.push_back(fd);
        return;  // the ask_extender() that follows wakes it
      }
    }
    ::close(fd);
  }

  void ask_extender(bool live) {
    if (o_.handoff_hook) o_.handoff_hook("wake");  // tests: timed in the rewrite's open part
    {
      std::lock_guard<std::mutex> g(ext_mu_);
      if (!ext_running_ || ext_stop_) return;
      ext_want_ = ext_want_ || live;
      spare_want_ = true;
    }
    ext_cv_.notify_one();
    if (live) trace(IoTrace::Kind::ExtendAsk, data_end_, 0);
  }

  // The extender thread: one step at a time while the headroom is under a step.
  void extender() {
    std::unique_lock<std::mutex> lk(ext_mu_);
    for (;;) {
      ext_cv_.wait(lk,
                   [&] { return ext_stop_ || ext_want_ || spare_want_ || !close_fds_.empty(); });
      if (ext_stop_) return;
      const bool live = ext_want_;
      ext_want_ = spare_want_ = false;
      std::vector<int> closes;
      closes.swap(close_fds_);
      lk.unlock();
      for (const int fd : closes) ::close(fd);  // replaced logs: their blocks are freed here
      if (!closes.empty()) trace(IoTrace::Kind::CloseOld, 0, closes.size());
      bool more = false;
      if (live) {
        // Never queue for the append lock: a waiting writer would hold the
        // loop's appends back behind a syncer's fsync (it holds the lock shared).
        // Try it, and sleep between tries. Then fd_mu_ (a rewrite in flight).
        std::unique_lock<std::shared_mutex> x(append_mu_, std::defer_lock);
        while (!x.try_lock()) {
          {
            std::lock_guard<std::mutex> g(ext_mu_);
            if (ext_stop_) break;
          }
          std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
        if (x.owns_lock()) {
          std::lock_guard<std::mutex> f(fd_mu_);
          if (log_fd_ >= 0 && extension_wanted()) {
            // One chunk per hold of the lock: appends go between chunks, so a
            // loop that waits for one waits for a chunk, not a step.
            extend_locked(file_size_ + extend_chunk());
            more = extension_wanted();
          }
        }
      }
      // Nothing to extend: make the spare file for the next rewrite, with no
      // lock the loop takes.
      if (!more) more = make_spare();
      lk.lock();
      if (more) ext_want_ = true;
    }
  }

  // Writes raft.log.spare (zeros, synced with fsync) if the next rewrite has
  // none; extender thread only. True if it stopped early to extend the live
  // file first (it starts again from scratch after that).
  bool make_spare() {
    if (!spares()) return false;
    uint64_t goal = 0;
    point("spare-check");
    {
      // Only from None: Ready is whole already, and Taken is the loop's (it fills
      // the old spare and renames it to raft.log), so nothing may touch that file.
      std::lock_guard<std::mutex> g(spare_mu_);
      if (spare_state_ != SpareState::None || spare_goal_ == 0) return false;
      goal = spare_goal_;
      spare_state_ = SpareState::Building;
    }
    const auto unbuilt = [&] {
      std::lock_guard<std::mutex> g(spare_mu_);
      spare_state_ = SpareState::None;
    };
    trace(IoTrace::Kind::SpareBegin, 0, goal);
    const std::string tmp = spare_tmp_path();
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    bool ok = fd >= 0;
    for (uint64_t off = 0; ok && off < goal;) {
      bool yield = false;
      {
        std::lock_guard<std::mutex> g(ext_mu_);
        if (ext_stop_) ok = false;
        yield = ext_want_;  // the loop asked for room in the live file: that first
      }
      if (!ok) break;
      if (yield) {
        ::close(fd);
        unbuilt();
        return true;
      }
      const uint64_t k = goal - off < kExtendChunk ? goal - off : kExtendChunk;
      ok = pwrite_zeros(fd, off, k);
      off += k;
    }
    if (ok && o_.fsync) ok = full_sync(fd);
    if (fd >= 0) ok = ::close(fd) == 0 && ok;
    // Whole: it takes the spare's name. No dir fsync: a stop loses at most the
    // spare, which load() removes anyway.
    if (ok) ok = std::rename(tmp.c_str(), spare_path().c_str()) == 0;
    if (!ok) {  // no spare: the next rewrite writes its own zeros, as without one
      std::remove(tmp.c_str());
      unbuilt();
      return false;
    }
    {
      std::lock_guard<std::mutex> g(spare_mu_);
      spare_state_ = SpareState::Ready;
      spare_size_ = goal;
    }
    trace(IoTrace::Kind::SpareEnd, 0, goal);
    return false;
  }

  // A stop between the two renames of a swap left an old file and nothing at
  // the name: the old file is the current one. Old files beside a present one
  // were only waiting to be unlinked. Of several old logs the highest number
  // is the newest (a stop before drop_replaced() ran for the earlier ones).
  void mend_swaps() {
    std::error_code ec;
    if (std::filesystem::exists(old_snap_path(), ec)) {
      if (std::filesystem::exists(snap_path(), ec)) {
        std::filesystem::remove(old_snap_path(), ec);
      } else {
        std::fprintf(stderr, "replica %u: raft.snap was being replaced; keeping the old one\n",
                     o_.replica);
        std::filesystem::rename(old_snap_path(), snap_path(), ec);
        if (ec) {
          std::fprintf(stderr, "restore raft.snap: %s\n", ec.message().c_str());
          std::abort();
        }
      }
    }
    const std::string prefix = kOldLogPrefix;
    std::vector<std::pair<uint64_t, std::filesystem::path>> olds;
    for (const auto& f : std::filesystem::directory_iterator(o_.dir, ec)) {
      const std::string n = f.path().filename().string();
      if (n.rfind(prefix, 0) != 0) continue;
      char* end = nullptr;
      const uint64_t seq = std::strtoull(n.c_str() + prefix.size(), &end, 10);
      if (end == n.c_str() + prefix.size() || *end != '\0') continue;  // not a name of ours
      olds.emplace_back(seq, f.path());
    }
    if (olds.empty()) return;
    if (!std::filesystem::exists(log_path(), ec)) {
      auto newest = olds.begin();
      for (auto it = olds.begin(); it != olds.end(); ++it)
        if (it->first > newest->first) newest = it;
      std::fprintf(stderr, "replica %u: raft.log was being rewritten; keeping the old one\n",
                   o_.replica);
      std::filesystem::rename(newest->second, log_path(), ec);
      if (ec) {
        std::fprintf(stderr, "restore raft.log: %s\n", ec.message().c_str());
        std::abort();
      }
      olds.erase(newest);
    }
    for (const auto& o : olds) std::filesystem::remove(o.second, ec);
  }

  // With snap_mu_ held: `staged`, a whole snapshot file, becomes raft.snap.
  bool put_snapshot(const std::string& staged) {
    if (!swaps()) return replace_file(staged, snap_path(), o_.fsync);
    if (!move_aside(snap_path(), old_snap_path())) return false;
    point("image-aside");
    if (std::rename(staged.c_str(), snap_path().c_str()) != 0) return false;
    // Under the lock, so that no later swap has given the name to a newer file.
    std::remove(old_snap_path().c_str());
    return true;
  }

  // The log file becomes exactly `log` after (base, base_term), with written
  // zeros up to `size`. The caller has closed the old one.
  // `t` is when the rewrite's previous part ended; each part's time is added to
  // profile_ on the swap path (raft/rewrite_profile.h). The other paths' whole
  // write counts as `write`.
  bool put_log(Index base, Term base_term, const std::vector<Entry>& log, uint64_t size,
               Clock::time_point& t, uint64_t spare) {
    if (spare > 0) return put_log_in_spare(base, base_term, log, size, t, spare);
    if (!swaps()) {
      const bool ok = write_log(log_path(), base, base_term, log, o_.fsync, size);
      t = lap(RewritePart::Write, t);
      return ok;
    }
    const std::string tmp = log_path() + ".tmp";
    // write_log_file(tmp, base, base_term, log, false, size), part by part.
    FILE* f = std::fopen(tmp.c_str(), "wb");
    if (!f) return false;
    t = lap(RewritePart::Create, t);
    const std::string header = encode_log_header(base, base_term);
    std::fwrite(header.data(), 1, header.size(), f);
    for (const Entry& e : log) append_entry(f, e.term, e.payload);
    static const std::array<char, 65536> zeros{};
    for (uint64_t left = round_up(size, 4096) - log_data_end(log); left > 0;) {
      const std::size_t k = left < zeros.size() ? static_cast<std::size_t>(left) : zeros.size();
      std::fwrite(zeros.data(), 1, k, f);
      left -= k;
    }
    const long bytes = std::ftell(f);
    t = lap(RewritePart::Write, t);
    if (!sync_and_close(f, false)) return false;
    t = lap(RewritePart::Flush, t);
    RewriteProfile::bump(profile_.entries, log.size());
    if (bytes > 0) RewriteProfile::bump(profile_.bytes, static_cast<uint64_t>(bytes));
    return swap_in(tmp, t);
  }

  // The rewrite into raft.log.spare, a file of `spare` bytes of zeros the
  // extender wrote (and synced, with fsync) off the loop: the header and the
  // entries overwrite its first blocks, zeros follow only if the data needs more
  // room than it has, then it takes raft.log's name as a new file would.
  bool put_log_in_spare(Index base, Term base_term, const std::vector<Entry>& log, uint64_t size,
                        Clock::time_point& t, uint64_t spare) {
    const std::string sp = spare_path();
    const int fd = ::open(sp.c_str(), O_WRONLY | O_CLOEXEC);
    if (fd < 0) return false;
    if (swaps()) t = lap(RewritePart::Create, t);
    std::string buf = encode_log_header(base, base_term);
    for (const Entry& e : log) encode_entry(buf, e.term, e.payload);
    bool ok = pwrite_all(fd, buf.data(), buf.size(), 0);
    const uint64_t to = round_up(size, 4096);
    const uint64_t from = buf.size() > spare ? buf.size() : spare;
    const bool grew = to > spare;
    if (ok && to > from) ok = pwrite_zeros(fd, from, to - from);
    if (swaps()) t = lap(RewritePart::Write, t);
    // The spare's blocks and size were synced when it was made: an overwrite
    // needs the data only, unless it grew.
    if (ok && o_.fsync) ok = grew ? full_sync(fd) : data_sync(fd);
    ok = ::close(fd) == 0 && ok;
    if (!ok) return false;
    point("spare-filled");  // tests: the spare is taken and filled, not yet raft.log
    RewriteProfile::bump(profile_.entries, log.size());
    RewriteProfile::bump(profile_.bytes, buf.size());
    if (!swaps()) {
      ok = replace_file(sp, log_path(), o_.fsync);
      t = lap(RewritePart::Write, t);
      return ok;
    }
    t = lap(RewritePart::Flush, t);
    return swap_in(sp, t);
  }

  // raft.log aside under a name of its own, then `tmp` into its place.
  bool swap_in(const std::string& tmp, Clock::time_point& t) {
    // A name of its own: the unlink of an earlier old log (drop_replaced(), on
    // another thread) can then never take this one.
    const std::string old = o_.dir + "/" + kOldLogPrefix + std::to_string(next_old_log_++);
    if (!move_aside(log_path(), old)) return false;
    t = lap(RewritePart::Aside, t);
    point("log-aside");
    if (std::rename(tmp.c_str(), log_path().c_str()) != 0) return false;
    t = lap(RewritePart::Rename, t);
    std::lock_guard<std::mutex> g(old_logs_mu_);
    old_logs_.push_back(old);
    old_logs_pending_.store(true, std::memory_order_release);
    return true;
  }

  // Adds the time since t0 to a part of the rewrite; returns now.
  Clock::time_point lap(RewritePart p, Clock::time_point t0) {
    const auto now = Clock::now();
    profile_.part(p).add(now - t0);
    return now;
  }

  void open_log() {
    log_fd_ = ::open(log_path().c_str(), O_RDWR);
    if (log_fd_ < 0) {
      std::perror("open raft.log for append");
      std::abort();
    }
  }

  bool timed_data_sync(int fd) {
    const auto t0 = Clock::now();
    const bool ok = data_sync(fd);
    stats_.fdatasyncs.add_concurrent(Clock::now() - t0);
    return ok;
  }

  // One sync of appended entries (the test delay stands in for a slow disk).
  bool sync_fd(int fd) {
    if (o_.sync_appended) return o_.sync_appended(fd);
    if (!o_.fsync_delay_file.empty()) {
      int ms = 0;
      if (FILE* f = std::fopen(o_.fsync_delay_file.c_str(), "r")) {
        if (std::fscanf(f, "%d", &ms) != 1) ms = 0;
        std::fclose(f);
      }
      if (ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms));
    }
    return timed_data_sync(fd);
  }

  // The LogSyncer runs these on its own thread whenever the caller has written
  // past the last sync. The descriptor is the syncer's own, and a new
  // generation means the caller replaced the file (a rewrite, which it syncs
  // itself), so the path is opened again. The sync holds the append lock shared:
  // never during an extension.
  bool sync_log_file(uint64_t gen) {
    std::shared_lock<std::shared_mutex> lk(append_mu_);
    if (sync_file_fd_ < 0 || sync_file_gen_ != gen) {
      if (sync_file_fd_ >= 0) ::close(sync_file_fd_);
      sync_file_fd_ = ::open(log_path().c_str(), O_WRONLY);
      sync_file_gen_ = gen;
    }
    trace(IoTrace::Kind::SyncBegin, 0, 0);
    const bool ok = sync_file_fd_ >= 0 && sync_fd(sync_file_fd_);
    if (!ok) sync_errno_ = errno;
    trace(IoTrace::Kind::SyncEnd, 0, 0);
    return ok;
  }
  [[noreturn]] void sync_failed() {  // the kernel may have dropped the dirty pages
    errno = sync_errno_;
    std::perror("fsync raft.log");
    std::abort();
  }

  Options o_;
  int log_fd_ = -1;   // raft.log, read and write at offsets
  int meta_fd_ = -1;  // raft.meta
  // raft.log: the data end (where the next record goes), the file's size, and
  // the size up to which an extension's zeros are synced. Written by the loop
  // (data_end_ under the append lock shared; all of them in a rewrite with
  // fd_mu_; the sizes in its own extension with the lock exclusive) and by the
  // extender (with the lock exclusive and fd_mu_); the extender reads them only
  // so.
  uint64_t data_end_ = 0, file_size_ = 0, durable_end_ = 0;
  uint64_t interval_bytes_ = 0;  // appended since the last rewrite; loop only
  // The headroom step (step_for): written by the loop in a rewrite with fd_mu_
  // held, read by the loop and by the extender with fd_mu_.
  uint64_t step_ = 0;
  // The size the extender grows the file to (the rewrite's preallocation goal).
  // Written by the loop with fd_mu_ held, read by the extender with it.
  uint64_t want_size_ = 0;
  std::mutex fd_mu_;  // log_fd_ and the sizes: the loop's rewrite vs the extender
  std::shared_mutex
      append_mu_;  // shared: an append's write+sync, the syncer's sync; exclusive: an extension
  // raft.meta: the last seq written and its slot. Loop only.
  uint64_t meta_seq_ = 0;
  int meta_slot_ = 1;
  StoreSyncStats stats_;
  std::mutex ext_mu_;
  std::condition_variable ext_cv_;
  bool ext_running_ = false, ext_stop_ = false, ext_want_ = false;  // under ext_mu_
  bool spare_want_ = false;     // under ext_mu_: look for a spare file to make
  std::vector<int> close_fds_;  // under ext_mu_: replaced raft.log descriptors to close
  bool live_at_start_ = false;  // load() left the live file short of its goal
  // raft.log.spare: zeros the extender writes for the next rewrite to fill.
  std::mutex spare_mu_;
  // None: no spare. Building: the extender writes spare_tmp_path(). Ready: whole
  // (and synced with fsync) at spare_path(); replace_log may take it. Taken: the
  // loop fills it and renames it to raft.log, then sets None. The extender starts a
  // spare only from None, so it never opens a file the loop holds.
  enum class SpareState { None, Building, Ready, Taken };
  SpareState spare_state_ = SpareState::None;
  uint64_t spare_size_ = 0;  // its size when ready
  uint64_t spare_goal_ = 0;  // the size to make the next one (the last rewrite's goal)
  std::thread ext_thread_;
  std::string kill_name_;
  uint64_t kill_at_ = 1;
  std::atomic<uint64_t> kill_seen_{0};         // the loop's points, and extend-mid on the extender
  uint64_t next_old_log_ = 0;                  // numbers the logs put_log() renames aside
  RewriteProfile profile_;                     // replace_log's parts; read by Info
  std::mutex old_logs_mu_;                     // drop_replaced() runs on the image thread
  std::vector<std::string> old_logs_;          // under old_logs_mu_: renamed aside, to unlink
  std::atomic<bool> old_logs_pending_{false};  // old_logs_ is not empty
  std::mutex snap_mu_;    // publish_snapshot() runs on the image thread
  Index snap_index_ = 0;  // what raft.snap holds; under snap_mu_
  Term snap_term_ = 0;
  std::unique_ptr<LogSyncer> syncer_;  // set exactly with fsync and fsync_async
  std::function<void()> on_durable_;   // set before the syncer starts
  int sync_file_fd_ = -1;              // the syncer thread's descriptor of raft.log
  uint64_t sync_file_gen_ = 0;         // and the file generation it was opened for
  int sync_errno_ = 0;                 // of the last failed sync; syncer thread only
};

}  // namespace raft
