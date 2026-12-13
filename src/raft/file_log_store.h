// raft::LogStore on three files in one directory: raft.log, raft.meta and
// raft.snap (formats in raft/raft_log.h). The default store of a replica.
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
// Not thread-safe: one caller (the Raft loop), except publish_snapshot(), which
// the image thread calls. It writes raft.snap.<index>.staged, syncs it whatever
// `fsync` says, and renames it over raft.snap unless a snapshot at or past that
// index is already there. The sync comes first because, on ext4, a rename over
// an existing file starts the new file's write-out inside the call; synced, the
// rename is short, and the log rewrite the loop does next finds the disk done
// with the image. No gRPC here, so the store is tested in the plain build
// (tests/log_store_test.cpp).
#pragma once

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft/log_store.h"
#include "raft/log_syncer.h"
#include "raft/raft.h"
#include "raft/raft_log.h"

namespace raft {

class FileLogStore : public LogStore {
 public:
  struct Options {
    std::string dir;
    uint32_t replica = 0;  // named in the messages of load()
    bool fsync = false;
    bool fsync_async = false;  // with fsync: appended entries are synced by a second thread
    // Test only, a slow disk: each fsync of appended entries first sleeps the
    // milliseconds this file holds at that moment (missing or empty: none).
    std::string fsync_delay_file;
    // Test only: stands in for the fsync of appended entries (the delay file is
    // then not read). Runs on the syncer thread with fsync_async, else on the
    // caller's.
    std::function<bool(int fd)> sync_appended;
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
    if (FILE* f = std::fopen(meta_path().c_str(), "rb")) {
      uint64_t term = 0;
      uint32_t voted = 0;
      if (std::fread(&term, sizeof term, 1, f) == 1 && std::fread(&voted, sizeof voted, 1, f) == 1) {
        ps.current_term = term;
        if (voted) ps.voted_for = voted - 1;
      }
      std::fclose(f);
    }
    remove_staged();
    LoadedSnapshot snap = read_snapshot(snap_path());
    if (snap.corrupt) {  // written to a temp file and renamed: damage, not a crash
      std::fprintf(stderr, "replica %u: raft.snap is damaged; refusing to start. Restore this replica "
                   "from a healthy peer (delete its log dir).\n", o_.replica);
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
    if (loaded.base_index != si &&  // crashed between writing raft.snap and rewriting raft.log
        !write_log(log_path(), si, st, ps.log, o_.fsync)) {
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
    bool ok = f && std::fwrite(&t, sizeof t, 1, f) == 1 && std::fwrite(&voted, sizeof voted, 1, f) == 1;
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
    if (!write_snapshot(snap_path(), {index, term, image}, o_.fsync)) {
      std::perror("write raft.snap");
      std::abort();
    }
    snap_index_ = index;
    snap_term_ = term;
  }

  bool publish_snapshot(Index index, Term term, const std::string& image) override {
    const std::string staged = staged_path(index);
    if (!write_snapshot_file(staged, {index, term, image}, true)) {
      std::perror("write a staged raft.snap");
      std::abort();
    }
    std::lock_guard<std::mutex> g(snap_mu_);
    if (index <= snap_index_) {  // a newer one was installed while this was written
      std::remove(staged.c_str());
      return true;
    }
    if (!replace_file(staged, snap_path(), o_.fsync)) {
      std::perror("publish raft.snap");
      std::abort();
    }
    snap_index_ = index;
    snap_term_ = term;
    return true;
  }

  void replace_log(Index base, Term base_term, const std::vector<Entry>& log) override {
    if (syncer_) syncer_->replaced();  // nothing known about the old file counts any more
    if (log_file_) std::fclose(log_file_);
    log_file_ = nullptr;
    if (!write_log(log_path(), base, base_term, log, o_.fsync)) {
      std::perror("rewrite raft.log");
      std::abort();
    }
    open_log_for_append();
  }

  void append(const std::vector<Entry>& log, std::size_t from, Index last) override {
    for (std::size_t i = from; i < log.size(); ++i) append_entry(log_file_, log[i].term, log[i].payload);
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
