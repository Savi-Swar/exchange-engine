// --raft-files v1 (the default until 2026-12-24): the file store as on main before the v2 files
// (2026-12-23), frozen in its own namespace with its own copy of the v1 formats
// (raft/files_v1/raft_log.h). One addition: load() refuses a directory that
// holds v2 files (exit 3), since v1 does not convert back. The v2 store is
// raft::FileLogStore (raft/file_log_store.h), --raft-files v2, the default.
//
// raft::LogStore on three files in one directory: raft.log, raft.meta and
// raft.snap (formats in raft/raft_log.h). The default store of a replica
// until 2026-12-24.
//
// With `fsync` every change is synced before the call returns, on the caller's
// thread. With `fsync_async` on top (--raft-fsync-async) the fsync of appended
// entries moves to a raft::LogSyncer thread: append() returns once the entries
// are written, durable_index() says how far the syncer has got, and the term,
// the vote, a snapshot and a rewritten log are still synced by the caller. When
// the log is rewritten the syncer is told first (LogSyncer::replaced()), so an
// fsync of the old file that is in flight counts for nothing in the new one.
//
// A write, flush or fsync that fails ends the process. So does a log that
// cannot be opened for append: without the file nothing would be written, and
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
// (tests/log_store_test.cpp).
#pragma once

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft/files_v1/raft_log.h"
#include "raft/log_store.h"
#include "raft/log_syncer.h"
#include "raft/raft.h"
#include "raft/rewrite_profile.h"

namespace raft::files_v1 {

class FileLogStore : public LogStore {
 public:
  using Clock = std::chrono::steady_clock;

  struct Options {
    std::string dir;
    uint32_t replica = 0;  // named in the messages of load()
    bool fsync = false;
    bool fsync_async = false;  // with fsync: appended entries are synced by a second thread
    // Without fsync: sync each published image and rename new files over the
    // old ones, as before 2026-12-14. With fsync that is what happens anyway.
    bool rename_over = false;
    // Test only, a slow disk: each fsync of appended entries first sleeps the
    // milliseconds this file holds at that moment (missing or empty: none).
    std::string fsync_delay_file;
    // Test only: stands in for the fsync of appended entries (the delay file is
    // then not read). Runs on the syncer thread with fsync_async, else on the
    // caller's.
    std::function<bool(int fd)> sync_appended;
    // Test only: called between the two renames that put a new file in place,
    // with "image-aside" or "log-aside" (the old file is aside, the name free).
    std::function<void(const char* point)> test_point;
  };

  explicit FileLogStore(Options o) : o_(std::move(o)) {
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
    if (log_file_) std::fclose(log_file_);
  }
  FileLogStore(const FileLogStore&) = delete;
  FileLogStore& operator=(const FileLogStore&) = delete;

  std::string log_path() const { return o_.dir + "/raft.log"; }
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
  bool renames_over() const override { return !swaps(); }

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
    refuse_v2_files();
    PersistentState ps;
    if (FILE* f = std::fopen(meta_path().c_str(), "rb")) {
      uint64_t term = 0;
      uint32_t voted = 0;
      if (std::fread(&term, sizeof term, 1, f) == 1 &&
          std::fread(&voted, sizeof voted, 1, f) == 1) {
        ps.current_term = term;
        if (voted) ps.voted_for = voted - 1;
      }
      std::fclose(f);
    }
    remove_staged();
    mend_swaps();
    LoadedSnapshot snap = read_snapshot(snap_path());
    if (snap.corrupt) {  // written to a temp file and renamed: damage, not a crash
      std::fprintf(stderr,
                   "replica %u: raft.snap is damaged; refusing to start. Restore this replica "
                   "from a healthy peer (delete its log dir).\n",
                   o_.replica);
      std::exit(3);
    }
    LoadedLog loaded = read_log(log_path());
    if (loaded.corrupt) {  // not a torn write: entries a quorum counted may be damaged
      std::fprintf(stderr,
                   "replica %u: raft.log fails its checksum after %zu good entries (byte %llu) "
                   "and more records follow; refusing to start. Restore this replica from a "
                   "healthy peer (delete its log dir) once the cause is understood.\n",
                   o_.replica, loaded.entries.size(),
                   static_cast<unsigned long long>(loaded.good_bytes));
      std::exit(3);
    }
    if (loaded.torn) {  // crash mid-append: drop the partial record from the file too
      std::fprintf(stderr, "replica %u: torn raft.log tail, truncating to %llu bytes\n", o_.replica,
                   static_cast<unsigned long long>(loaded.good_bytes));
      if (!truncate_log(log_path(), loaded.good_bytes)) {
        std::perror("truncate raft.log");
        std::abort();  // appending behind garbage would lose entries on the next restart
      }
    }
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
      std::fprintf(stderr,
                   "replica %u: raft.log (base %llu) does not continue raft.snap (index %llu); "
                   "refusing to start\n",
                   o_.replica, static_cast<unsigned long long>(loaded.base_index),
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
    if (loaded.base_index != si &&  // crashed between writing raft.snap and rewriting raft.log
        !files_v1::write_log(log_path(), si, st, ps.log, o_.fsync)) {
      std::perror("rewrite raft.log");
      std::abort();
    }
    open_log_for_append();
    // What was just read may have been written and not synced when the process
    // was killed; the host counts every entry of it as durable (Node::restore),
    // and the first acknowledgement may cover it.
    // The file may also be new, so its directory entry is synced with it.
    if (o_.fsync && (::fsync(fileno(log_file_)) != 0 || !sync_dir_of(log_path()))) {
      std::perror("fsync raft.log on start");
      std::abort();
    }
    return ps;
  }

  void save_meta(Term term, const std::optional<NodeId>& voted_for) override {
    const std::string tmp = meta_path() + ".tmp";
    FILE* f = std::fopen(tmp.c_str(), "wb");
    const uint64_t t = term;
    const uint32_t voted = voted_for ? *voted_for + 1 : 0;
    bool ok =
        f && std::fwrite(&t, sizeof t, 1, f) == 1 && std::fwrite(&voted, sizeof voted, 1, f) == 1;
    if (f) ok = sync_and_close(f, o_.fsync) && ok;
    if (!ok || !replace_file(tmp, meta_path(), o_.fsync)) {
      std::perror("write raft.meta");
      std::abort();
    }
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
    auto t = Clock::now();
    if (log_file_) std::fclose(log_file_);
    log_file_ = nullptr;
    t = lap(RewritePart::Close, t);
    if (!put_log(base, base_term, log, t)) {
      std::perror("rewrite raft.log");
      std::abort();
    }
    open_log_for_append();
    lap(RewritePart::Open, t);
    const ThreadUsage u1 = ThreadUsage::now();
    profile_.part(RewritePart::Cpu).add(u1.cpu - u0.cpu);
    RewriteProfile::bump(profile_.voluntary_switches, u1.voluntary - u0.voluntary);
    RewriteProfile::bump(profile_.involuntary_switches, u1.involuntary - u0.involuntary);
  }

  const RewriteProfile* rewrite_profile() const override { return &profile_; }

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
    for (std::size_t i = from; i < log.size(); ++i)
      append_entry(log_file_, log[i].term, log[i].payload);
    // A write that failed must not be acknowledged: the fsync after it would
    // succeed over a file that lacks the entries.
    if (!flush_ok(log_file_)) {
      std::perror("append raft.log");
      std::abort();
    }
    if (syncer_) {  // written; the syncer makes it durable
      syncer_->wrote(last);
    } else if (o_.fsync && !sync_fd(fileno(log_file_))) {
      std::perror("fsync raft.log");  // as in sync_failed(): nothing after this can be trusted
      std::abort();
    }
  }

  bool trailing_durability() const override { return syncer_ != nullptr; }
  Index durable_index() const override { return syncer_ ? syncer_->done() : 0; }
  void start(std::function<void()> on_durable) override {
    on_durable_ = std::move(on_durable);
    if (syncer_) syncer_->start();
  }
  void stop() override {
    if (syncer_) syncer_->stop();  // waits for an fsync in flight
    if (sync_file_fd_ >= 0) ::close(sync_file_fd_);
    sync_file_fd_ = -1;
  }

 private:
  // A directory a --raft-files v2 server wrote (or converted): its raft.log
  // starts with the v2 header, its raft.meta is the two-slot file. v1 reads
  // neither, and nothing converts back: refuse, naming the file and the flag.
  void refuse_v2_files() const {
    const auto starts_with = [](const std::string& path, const char* magic) {
      char head[8] = {};
      FILE* f = std::fopen(path.c_str(), "rb");
      if (!f) return false;
      const bool got = std::fread(head, 1, sizeof head, f) == sizeof head;
      std::fclose(f);
      return got && std::memcmp(head, magic, sizeof head) == 0;
    };
    std::error_code ec;
    const bool meta_v2 = starts_with(meta_path(), "EXRMETA2") ||
                         std::filesystem::file_size(meta_path(), ec) == 8192;  // either slot
    const char* v2 = starts_with(log_path(), "EXRLOG02") ? "raft.log"
                     : meta_v2                           ? "raft.meta"
                                                         : nullptr;
    if (!v2) return;
    std::fprintf(stderr,
                 "replica %u: %s is a v2 file (written by --raft-files v2); this server runs "
                 "--raft-files v1, which does not convert back; refusing to start. Start it "
                 "with --raft-files v2, or restore this replica from a healthy peer (delete "
                 "its log dir).\n",
                 o_.replica, v2);
    std::exit(3);
  }

  void point(const char* name) const {
    if (o_.test_point) o_.test_point(name);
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

  // The log file becomes exactly `log` after (base, base_term). The caller has
  // closed log_file_.
  // `t` is when the rewrite's previous part ended; each part's time is added to
  // profile_ on the swap path (raft/rewrite_profile.h). The other paths' whole
  // write counts as `write`.
  bool put_log(Index base, Term base_term, const std::vector<Entry>& log, Clock::time_point& t) {
    if (!swaps()) {
      const bool ok = files_v1::write_log(log_path(), base, base_term, log, o_.fsync);
      t = lap(RewritePart::Write, t);
      return ok;
    }
    const std::string tmp = log_path() + ".tmp";
    // write_log_file(tmp, base, base_term, log, false), part by part.
    FILE* f = std::fopen(tmp.c_str(), "wb");
    if (!f) return false;
    t = lap(RewritePart::Create, t);
    if (base > 0) append_entry(f, 0, base_payload(base, base_term));
    for (const Entry& e : log) append_entry(f, e.term, e.payload);
    const long bytes = std::ftell(f);
    t = lap(RewritePart::Write, t);
    if (!sync_and_close(f, false)) return false;
    t = lap(RewritePart::Flush, t);
    RewriteProfile::bump(profile_.entries, log.size());
    if (bytes > 0) RewriteProfile::bump(profile_.bytes, static_cast<uint64_t>(bytes));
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

  void open_log_for_append() {
    log_file_ = std::fopen(log_path().c_str(), "ab");
    if (!log_file_) {
      std::perror("open raft.log for append");
      std::abort();
    }
  }

  // One fsync of appended entries (the test delay stands in for a slow disk).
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
    return ::fsync(fd) == 0;
  }

  // The LogSyncer runs these on its own thread whenever the caller has written
  // past the last sync. The descriptor is the syncer's own, and a new
  // generation means the caller replaced the file (a rewrite, which it syncs
  // itself), so the path is opened again.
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
  [[noreturn]] void sync_failed() {  // the kernel may have dropped the dirty pages
    errno = sync_errno_;
    std::perror("fsync raft.log");
    std::abort();
  }

  Options o_;
  FILE* log_file_ = nullptr;
  uint64_t next_old_log_ = 0;                  // numbers the logs put_log() renames aside
  RewriteProfile profile_;                     // replace_log's parts; read by Info
  std::mutex old_logs_mu_;                     // drop_replaced() runs on the image thread
  std::vector<std::string> old_logs_;          // under old_logs_mu_: renamed aside, to unlink
  std::atomic<bool> old_logs_pending_{false};  // old_logs_ is not empty
  std::mutex snap_mu_;                         // publish_snapshot() runs on the image thread
  Index snap_index_ = 0;                       // what raft.snap holds; under snap_mu_
  Term snap_term_ = 0;
  std::unique_ptr<LogSyncer> syncer_;  // set exactly with fsync and fsync_async
  std::function<void()> on_durable_;   // set before the syncer starts
  int sync_file_fd_ = -1;              // the syncer thread's descriptor of raft.log
  uint64_t sync_file_gen_ = 0;         // and the file generation it was opened for
  int sync_errno_ = 0;                 // of the last failed sync; syncer thread only
};

}  // namespace raft::files_v1
