// --raft-files v1 (the default until 2026-12-24): main's tests of the file store, as they were
// before the v2 files (2026-12-23), run against the frozen v1 store
// (raft/files_v1/file_log_store.h). Only the namespace and the suite names
// differ from that copy; the v2 store's tests are log_store_test.cpp and
// raft_files_v2_test.cpp. The last tests are new: a v1 store refuses v2 files.
// raft::files_v1::FileLogStore: what the Raft host hands to the store is what the next
// process loads, and with fsync off the caller's thread the store reports
// durable only what a sync of the current file covered.
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft/file_log_store.h"
#include "raft/files_v1/file_log_store.h"
#include "raft/files_v1/raft_log.h"
#include "raft/raft.h"
#include "raft/raft_meta.h"

namespace {

// Under its own prefix: ctest runs these beside log_store_test.cpp's tests, which
// use the same names (offload 51356887298 failed three death tests that way).
raft::files_v1::FileLogStore::Options in_fresh_dir(const char* name) {
  auto p = std::filesystem::temp_directory_path() / (std::string("v1_") + name);
  std::filesystem::remove_all(p);
  std::filesystem::create_directories(p);
  raft::files_v1::FileLogStore::Options o;
  o.dir = p.string();
  return o;
}

std::vector<raft::Entry> entries(raft::Term term, raft::Index first, raft::Index last) {
  std::vector<raft::Entry> v;
  for (raft::Index i = first; i <= last; ++i) v.push_back({term, i, "e" + std::to_string(i)});
  return v;
}

void add(std::vector<raft::Entry>& log, raft::Term term, raft::Index first, raft::Index last) {
  for (auto& e : entries(term, first, last)) log.push_back(std::move(e));
}

// The log holds first..last with these payloads, and `term_of` gives each term.
void expect_log(const std::vector<raft::Entry>& log, raft::Index first, raft::Index last,
                const std::function<raft::Term(raft::Index)>& term_of) {
  ASSERT_EQ(log.size(), last - first + 1);
  for (size_t i = 0; i < log.size(); ++i) {
    const raft::Index idx = first + i;
    EXPECT_EQ(log[i].index, idx);
    EXPECT_EQ(log[i].term, term_of(idx)) << "index " << idx;
    EXPECT_EQ(log[i].payload, "e" + std::to_string(idx));
  }
}

bool soon(const std::function<bool()>& ok) {
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!ok()) {
    if (std::chrono::steady_clock::now() > end) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

TEST(FileLogStoreV1, ANewDirectoryLoadsEmpty) {
  raft::files_v1::FileLogStore s(in_fresh_dir("logstore_new"));
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.current_term, 0u);
  EXPECT_FALSE(ps.voted_for.has_value());
  EXPECT_EQ(ps.snapshot_index, 0u);
  EXPECT_TRUE(ps.log.empty());
  EXPECT_FALSE(s.trailing_durability());
}

TEST(FileLogStoreV1, WhatWasSavedIsLoadedByTheNextStore) {
  const auto o = in_fresh_dir("logstore_roundtrip");
  std::vector<raft::Entry> log;
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.save_meta(1, raft::NodeId{0});  // node 0 is a vote, not "none"
    add(log, 1, 1, 5);
    s.append(log, 0, 5);
    s.save_meta(3, raft::NodeId{2});
    add(log, 3, 6, 8);
    s.append(log, 5, 8);  // only the new ones are written
  }
  {
    raft::files_v1::FileLogStore s(o);
    const raft::PersistentState ps = s.load();
    EXPECT_EQ(ps.current_term, 3u);
    ASSERT_TRUE(ps.voted_for.has_value());
    EXPECT_EQ(*ps.voted_for, 2u);
    expect_log(ps.log, 1, 8, [](raft::Index i) { return i <= 5 ? 1u : 3u; });
    s.save_meta(4, std::nullopt);  // a new term with no vote yet
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.current_term, 4u);
  EXPECT_FALSE(ps.voted_for.has_value());
  EXPECT_EQ(ps.log.size(), 8u);
}

TEST(FileLogStoreV1, AVoteForNodeZeroIsLoadedAsAVote) {
  const auto o = in_fresh_dir("logstore_vote0");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.save_meta(7, raft::NodeId{0});
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.current_term, 7u);
  ASSERT_TRUE(ps.voted_for.has_value());
  EXPECT_EQ(*ps.voted_for, 0u);
}

// A conflict: the log is cut back to 4 and continues in another term. The next
// store loads the new log, and what is appended afterwards follows it.
TEST(FileLogStoreV1, AReplacedLogIsWhatTheNextStoreLoads) {
  const auto o = in_fresh_dir("logstore_replace");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    std::vector<raft::Entry> log = entries(1, 1, 10);
    s.append(log, 0, 10);
    log.resize(4);
    add(log, 2, 5, 6);
    s.replace_log(0, 0, log);
    add(log, 2, 7, 7);
    s.append(log, 6, 7);
  }
  raft::files_v1::FileLogStore s(o);
  expect_log(s.load().log, 1, 7, [](raft::Index i) { return i <= 4 ? 1u : 2u; });
}

uint64_t part_count(const raft::RewriteProfile& p, raft::RewritePart part) {
  return p.part(part).count();
}

TEST(FileLogStoreV1, EachRewriteTimesEveryPartOfTheSwapOnce) {
  const auto o = in_fresh_dir("logstore_rewrite_parts");
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  const raft::RewriteProfile* p = s.rewrite_profile();
  ASSERT_NE(p, nullptr);
  std::vector<raft::Entry> log = entries(1, 1, 10);
  s.append(log, 0, 10);
  using P = raft::RewritePart;
  for (std::size_t i = 0; i < static_cast<std::size_t>(P::kCount); ++i)
    EXPECT_EQ(part_count(*p, static_cast<P>(i)), 0u) << raft::rewrite_part_name(static_cast<P>(i));
  // An image at 6: the log after it is 7..10, under the image's header.
  log.erase(log.begin(), log.begin() + 6);
  s.replace_log(6, 1, log);
  log.erase(log.begin(), log.begin() + 2);  // and one at 8: 9..10
  s.replace_log(8, 1, log);
  for (std::size_t i = 0; i < static_cast<std::size_t>(P::kCount); ++i)
    EXPECT_EQ(part_count(*p, static_cast<P>(i)), 2u) << raft::rewrite_part_name(static_cast<P>(i));
  EXPECT_EQ(p->entries.load(), 4u + 2u);
  // The bytes are those of the files as written: the file at the path now is
  // the second one.
  const auto now_bytes = std::filesystem::file_size(o.dir + "/raft.log");
  EXPECT_GT(p->bytes.load(), 2 * now_bytes - 1);
  EXPECT_GT(now_bytes, 0u);
  // Every part's time is in the total: no part is counted twice or left out.
  uint64_t parts_ns = 0;
  for (P part : {P::Close, P::Create, P::Write, P::Flush, P::Aside, P::Rename, P::Open})
    parts_ns += p->part(part).sum_ns();
  EXPECT_GT(parts_ns, 0u);
}

// Each part's time lands in its own lap. A log of a few MB makes the entries'
// write the largest part by far: stdio's buffer holds a few KiB, so `flush`
// (fclose of the new file) writes at most that much. CPU time is the rewrite
// thread's own: with a second thread spinning through the whole rewrite, a
// process-wide clock would count both threads and exceed the wall time.
// A metadata step can wait on the filesystem: renaming the old log aside took 62
// and 81 ms behind other processes' fsyncs (2 of 300 rewrites, EPYC 7763 in the CI
// image, 2026-12-16), against a 15 ms write. A wait only adds to a lap, so the
// order of the parts is checked on each part's shortest lap over kRewrites
// rewrites; what must hold for every rewrite is checked on every rewrite.
TEST(FileLogStoreV1, ARewritesTimesLandInTheirOwnParts) {
  const auto o = in_fresh_dir("logstore_rewrite_laps");
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  constexpr raft::Index kN = 8000;
  constexpr int kRewrites = 5;
  std::vector<raft::Entry> log;
  for (raft::Index i = 1; i <= kN; ++i) log.push_back({1, i, std::string(512, 'x')});
  s.append(log, 0, kN);
  using P = raft::RewritePart;
  constexpr P kParts[] = {P::Close, P::Create, P::Write, P::Flush, P::Aside, P::Rename, P::Open};
  const raft::RewriteProfile& p = *s.rewrite_profile();
  const auto ns = [&](P part) { return p.part(part).sum_ns(); };
  std::map<P, uint64_t> shortest;
  uint64_t best_wall = UINT64_MAX, best_parts = 0, best_cpu = 0;
  for (int r = 0; r < kRewrites; ++r) {
    std::map<P, uint64_t> before;
    for (P part : kParts) before[part] = ns(part);
    const uint64_t cpu_before = ns(P::Cpu);
    std::atomic<bool> stop{false}, spinning{false};
    std::thread spinner([&] {
      spinning = true;
      volatile uint64_t n = 0;
      while (!stop.load(std::memory_order_relaxed)) n = n + 1;
    });
    while (!spinning) std::this_thread::yield();
    const auto t0 = std::chrono::steady_clock::now();
    s.replace_log(0, 0, log);
    const auto wall = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0)
            .count());
    stop = true;
    spinner.join();
    uint64_t parts = 0;
    for (P part : kParts) {
      const uint64_t lap = ns(part) - before[part];
      parts += lap;
      shortest[part] = r == 0 ? lap : std::min(shortest[part], lap);
    }
    const uint64_t cpu = ns(P::Cpu) - cpu_before;
    // The laps lie inside the rewrite, and the CPU time is this thread's alone.
    EXPECT_LE(parts, wall) << "rewrite " << r;
    EXPECT_LE(cpu, wall + 1'000'000) << "rewrite " << r;
    if (wall < best_wall) {
      best_wall = wall;
      best_parts = parts;
      best_cpu = cpu;
    }
  }
  EXPECT_GT(shortest[P::Write], shortest[P::Flush]);
  EXPECT_GT(shortest[P::Write], shortest[P::Create]);
  EXPECT_GT(shortest[P::Write],
            shortest[P::Close] + shortest[P::Aside] + shortest[P::Rename] + shortest[P::Open]);
  // On the least disturbed rewrite the laps cover most of it, and the thread's
  // CPU time covers the write (mostly CPU work).
  EXPECT_GT(best_parts, best_wall / 2);
  EXPECT_GT(best_cpu, best_parts / 10);
}

TEST(FileLogStoreV1, OnTheRenameOverPathTheWholeWriteIsOnePart) {
  auto o = in_fresh_dir("logstore_rewrite_parts_over");
  o.rename_over = true;
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  std::vector<raft::Entry> log = entries(1, 1, 4);
  s.append(log, 0, 4);
  s.replace_log(0, 0, log);
  const raft::RewriteProfile& p = *s.rewrite_profile();
  using P = raft::RewritePart;
  for (P part : {P::Close, P::Write, P::Open, P::Cpu})
    EXPECT_EQ(part_count(p, part), 1u) << raft::rewrite_part_name(part);
  for (P part : {P::Create, P::Flush, P::Aside, P::Rename})
    EXPECT_EQ(part_count(p, part), 0u) << raft::rewrite_part_name(part);
  EXPECT_EQ(p.entries.load(), 0u);  // counted on the swap path only
}

TEST(FileLogStoreV1, ASnapshotAndTheLogAfterItAreLoadedTogether) {
  const auto o = in_fresh_dir("logstore_snapshot");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    std::vector<raft::Entry> log = entries(1, 1, 10);
    s.append(log, 0, 10);
    s.save_snapshot(6, 1, "image at 6");
    log.erase(log.begin(), log.begin() + 6);
    s.replace_log(6, 1, log);
    add(log, 1, 11, 11);
    s.append(log, 4, 11);
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 6u);
  EXPECT_EQ(ps.snapshot_term, 1u);
  EXPECT_EQ(ps.snapshot, "image at 6");
  expect_log(ps.log, 7, 11, [](raft::Index) { return 1u; });
}

// The image thread (replica.h) publishes an image itself: raft.snap holds it
// once publish_snapshot() returns, and no staged file is left. A stop before
// the loop compacts loses nothing: the next process loads the image and the
// entries after it from a log that still starts at zero.
TEST(FileLogStoreV1, APublishedImageIsTheSnapshotBeforeAnySave) {
  const auto o = in_fresh_dir("logstore_published");
  const std::filesystem::path dir(o.dir);
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.append(entries(1, 1, 10), 0, 10);
    EXPECT_TRUE(s.publish_snapshot(6, 1, "image at 6"));
    EXPECT_TRUE(std::filesystem::exists(dir / "raft.snap"));
    EXPECT_FALSE(std::filesystem::exists(dir / "raft.snap.6.staged"));
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 6u);
  EXPECT_EQ(ps.snapshot_term, 1u);
  EXPECT_EQ(ps.snapshot, "image at 6");
  expect_log(ps.log, 7, 10, [](raft::Index) { return 1u; });
}

// The loop's save_snapshot() of an image that is already published writes
// nothing: the file keeps the bytes publish_snapshot() wrote.
TEST(FileLogStoreV1, ASaveOfThePublishedImageWritesNothing) {
  const auto o = in_fresh_dir("logstore_published_save");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    std::vector<raft::Entry> log = entries(1, 1, 10);
    s.append(log, 0, 10);
    s.publish_snapshot(6, 1, "published image at 6");
    s.save_snapshot(6, 1, "not these bytes");
    log.erase(log.begin(), log.begin() + 6);
    s.replace_log(6, 1, log);
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 6u);
  EXPECT_EQ(ps.snapshot, "published image at 6");
  expect_log(ps.log, 7, 10, [](raft::Index) { return 1u; });
}

// An image installed from the leader (save_snapshot on the loop) may land
// while the image thread is still writing an older one of its own. The older
// one is dropped, in either order of arrival, and so is an older save.
TEST(FileLogStoreV1, AnOlderImageNeverReplacesANewerOne) {
  const auto o = in_fresh_dir("logstore_published_older");
  const std::filesystem::path dir(o.dir);
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    std::vector<raft::Entry> log = entries(1, 1, 6);
    add(log, 2, 7, 12);
    s.append(log, 0, 12);
    s.save_snapshot(9, 2, "installed at 9");
    EXPECT_TRUE(s.publish_snapshot(6, 1, "own image at 6"));  // supported, and dropped
    EXPECT_FALSE(std::filesystem::exists(dir / "raft.snap.6.staged"));
    EXPECT_EQ(raft::files_v1::read_snapshot(s.snap_path()).snapshot->data, "installed at 9");
    s.publish_snapshot(11, 2, "own image at 11");
    s.save_snapshot(9, 2, "installed at 9");  // a save older than the file
    EXPECT_EQ(raft::files_v1::read_snapshot(s.snap_path()).snapshot->data, "own image at 11");
    s.save_snapshot(12, 2, "installed at 12");  // and a newer one is written
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 12u);
  EXPECT_EQ(ps.snapshot_term, 2u);
  EXPECT_EQ(ps.snapshot, "installed at 12");
}

// What was loaded counts as published: an image at or below it is dropped.
TEST(FileLogStoreV1, AnImageAtOrBelowTheLoadedSnapshotIsDropped) {
  const auto o = in_fresh_dir("logstore_published_loaded");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.append(entries(1, 1, 10), 0, 10);
    s.publish_snapshot(8, 1, "image at 8");
  }
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  s.publish_snapshot(8, 1, "another image at 8");
  s.publish_snapshot(5, 1, "image at 5");
  EXPECT_EQ(raft::files_v1::read_snapshot(s.snap_path()).snapshot->data, "image at 8");
}

// load() removes a staged file that a crash left: it was never published.
TEST(FileLogStoreV1, AStagedFileLeftByACrashIsRemoved) {
  const auto o = in_fresh_dir("logstore_staged_stale");
  const std::filesystem::path dir(o.dir);
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.append(entries(1, 1, 10), 0, 10);
  }
  ASSERT_TRUE(raft::files_v1::write_snapshot_file((dir / "raft.snap.8.staged").string(),
                                                  {8, 1, "at 8"}, false));
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_FALSE(std::filesystem::exists(dir / "raft.snap.8.staged"));
  EXPECT_EQ(ps.snapshot_index, 0u);
  expect_log(ps.log, 1, 10, [](raft::Index) { return 1u; });
}

// The process died after the snapshot was stored and before the log was
// replaced. load() drops the entries the snapshot covers and rewrites the file
// to start after it, so the next append lands in a log with the right base.
TEST(FileLogStoreV1, ACrashBetweenTheSnapshotAndTheLogIsRepairedOnLoad) {
  const auto o = in_fresh_dir("logstore_crash_between");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.append(entries(1, 1, 10), 0, 10);
    s.save_snapshot(6, 1, "image at 6");
  }
  {
    raft::files_v1::FileLogStore s(o);
    raft::PersistentState ps = s.load();
    EXPECT_EQ(ps.snapshot_index, 6u);
    expect_log(ps.log, 7, 10, [](raft::Index) { return 1u; });
    EXPECT_EQ(raft::files_v1::read_log(s.log_path()).base_index, 6u);
    add(ps.log, 2, 11, 12);
    s.append(ps.log, 4, 12);
  }
  raft::files_v1::FileLogStore s(o);
  expect_log(s.load().log, 7, 12, [](raft::Index i) { return i <= 10 ? 1u : 2u; });
}

// fsync on the caller's thread: every append is synced before it returns, and
// nothing trails.
TEST(FileLogStoreV1, WithFsyncOnTheCallerEveryAppendIsSyncedBeforeItReturns) {
  auto o = in_fresh_dir("logstore_sync");
  o.fsync = true;
  std::atomic<int> syncs{0};
  o.sync_appended = [&](int fd) {
    ++syncs;
    return ::fsync(fd) == 0;
  };
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  EXPECT_FALSE(s.trailing_durability());
  std::vector<raft::Entry> log = entries(1, 1, 3);
  s.append(log, 0, 3);
  EXPECT_EQ(syncs.load(), 1);
  add(log, 1, 4, 4);
  s.append(log, 3, 4);
  EXPECT_EQ(syncs.load(), 2);
}

// fsync off the caller's thread: append() returns with the entries written,
// durable_index() moves when the sync returns, and the store says so.
TEST(FileLogStoreV1, WithFsyncOffTheCallerDurableTrailsTheAppend) {
  auto o = in_fresh_dir("logstore_async");
  o.fsync = o.fsync_async = true;
  std::promise<void> release;
  std::shared_future<void> released = release.get_future().share();
  std::atomic<int> syncs{0}, told{0};
  o.sync_appended = [&, released](int fd) {
    if (syncs++ == 0) released.wait();
    return ::fsync(fd) == 0;
  };
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  ASSERT_TRUE(s.trailing_durability());
  s.start([&] { ++told; });
  s.append(entries(1, 1, 5), 0, 5);
  ASSERT_TRUE(soon([&] { return syncs.load() == 1; }));
  EXPECT_EQ(s.durable_index(), 0u);  // written, and the sync has not returned
  EXPECT_EQ(told.load(), 0);
  release.set_value();
  ASSERT_TRUE(soon([&] { return s.durable_index() == 5; }));
  ASSERT_TRUE(soon([&] { return told.load() == 1; }));
  s.stop();
  EXPECT_EQ(raft::files_v1::read_log(s.log_path()).entries.size(), 5u);
}

// A conflict replaces the log while the syncer is inside an fsync of the old
// file, which covered 100 entries. The new log has 61. When that fsync returns
// it must count for nothing: 100 durable entries in a log of 61 would be
// acknowledged to the leader.
TEST(FileLogStoreV1, ASyncOfTheOldFileCountsForNothingInAReplacedLog) {
  auto o = in_fresh_dir("logstore_async_replace");
  o.fsync = o.fsync_async = true;
  std::promise<void> release;
  std::shared_future<void> released = release.get_future().share();
  std::atomic<int> syncs{0};
  o.sync_appended = [&, released](int fd) {
    if (syncs++ == 0) released.wait();
    return ::fsync(fd) == 0;
  };
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  s.start([] {});
  std::vector<raft::Entry> log = entries(1, 1, 100);
  s.append(log, 0, 100);
  ASSERT_TRUE(soon([&] { return syncs.load() == 1; }));
  log.resize(40);
  add(log, 2, 41, 60);
  s.replace_log(0, 0, log);
  EXPECT_EQ(s.durable_index(), 0u);  // the host counts the replaced log itself
  add(log, 2, 61, 61);
  s.append(log, 60, 61);
  release.set_value();
  ASSERT_TRUE(soon([&] { return s.durable_index() != 0; }));
  EXPECT_EQ(s.durable_index(), 61u);
  s.stop();
  EXPECT_EQ(s.durable_index(), 61u);
  EXPECT_EQ(syncs.load(), 2);
}

ino_t inode_of_fd(int fd) {
  struct stat st{};
  return ::fstat(fd, &st) == 0 ? st.st_ino : 0;
}

ino_t inode_of_path(const std::string& path) {
  struct stat st{};
  return ::stat(path.c_str(), &st) == 0 ? st.st_ino : 0;
}

// A rewrite puts another file at raft.log (a temp file renamed into place). The
// syncer must open that one: an fsync of the descriptor it had returns true and
// makes nothing in the new file durable, while the store would report the new
// file's entries as durable.
TEST(FileLogStoreV1, AfterAReplaceTheSyncerSyncsTheFileNowAtThePath) {
  auto o = in_fresh_dir("logstore_async_inode");
  o.fsync = o.fsync_async = true;
  std::mutex mu;
  std::vector<ino_t> synced;
  o.sync_appended = [&](int fd) {
    {
      std::lock_guard<std::mutex> g(mu);
      synced.push_back(inode_of_fd(fd));
    }
    return ::fsync(fd) == 0;
  };
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  s.start([] {});
  std::vector<raft::Entry> log = entries(1, 1, 3);
  s.append(log, 0, 3);
  ASSERT_TRUE(soon([&] { return s.durable_index() == 3; }));
  const ino_t before = inode_of_path(s.log_path());
  ASSERT_NE(before, 0u);
  log.resize(2);
  add(log, 2, 3, 4);
  s.replace_log(0, 0, log);
  const ino_t after = inode_of_path(s.log_path());
  ASSERT_NE(after, 0u);
  ASSERT_NE(before, after);
  add(log, 2, 5, 5);
  s.append(log, 4, 5);
  ASSERT_TRUE(soon([&] { return s.durable_index() == 5; }));
  s.stop();
  std::lock_guard<std::mutex> g(mu);
  ASSERT_GE(synced.size(), 2u);
  EXPECT_EQ(synced.front(), before);
  EXPECT_EQ(synced.back(), after);
}

// Asking for fsync off the caller's thread without fsync asks for nothing: no
// syncer, nothing trails, and the host keeps counting an entry as durable when
// append() returns.
TEST(FileLogStoreV1, WithoutFsyncNothingTrailsEvenWhenTheAsyncOptionIsSet) {
  auto o = in_fresh_dir("logstore_async_without_fsync");
  o.fsync = false;
  o.fsync_async = true;
  std::atomic<int> syncs{0}, told{0};
  o.sync_appended = [&](int fd) {
    ++syncs;
    return ::fsync(fd) == 0;
  };
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    EXPECT_FALSE(s.trailing_durability());
    s.start([&] { ++told; });
    s.append(entries(1, 1, 4), 0, 4);
    EXPECT_EQ(s.durable_index(), 0u);
    s.stop();
  }
  EXPECT_EQ(syncs.load(), 0);
  EXPECT_EQ(told.load(), 0);
  raft::files_v1::FileLogStore s(o);
  expect_log(s.load().log, 1, 4, [](raft::Index) { return 1u; });
}

// load() on files written by hand: what a crash explains it repairs, the rest it
// refuses by ending the process with code 3. The death tests re-run the binary
// ("threadsafe"), so they are safe under the sanitizers and beside the syncer
// threads of the tests above.
raft::files_v1::FileLogStore::Options with_files(const char* name, const raft::Snapshot* snap,
                                                 raft::Index base, raft::Term base_term,
                                                 const std::vector<raft::Entry>& log) {
  auto o = in_fresh_dir(name);
  if (snap && !raft::files_v1::write_snapshot(o.dir + "/raft.snap", *snap, false))
    ADD_FAILURE() << "raft.snap";
  if (!raft::files_v1::write_log(o.dir + "/raft.log", base, base_term, log, false))
    ADD_FAILURE() << "raft.log";
  return o;
}

// The entry at the snapshot's index was written in another term: the snapshot
// was installed from a leader over a log that had diverged, and the process
// stopped before the log was rewritten. Raft drops the whole log then, the
// entries after the snapshot too; refusing to start would keep the replica down.
TEST(FileLogStoreV1, ALogWithAnotherTermAtTheSnapshotIndexIsDroppedForTheSnapshot) {
  const raft::Snapshot snap{5, 2, "image at 5"};
  const auto o = with_files("logstore_drop_term", &snap, 0, 0, entries(1, 1, 8));
  {
    raft::files_v1::FileLogStore s(o);
    const raft::PersistentState ps = s.load();
    EXPECT_EQ(ps.snapshot_index, 5u);
    EXPECT_EQ(ps.snapshot_term, 2u);
    EXPECT_EQ(ps.snapshot, "image at 5");
    EXPECT_TRUE(ps.log.empty());
  }
  const raft::files_v1::LoadedLog rewritten = raft::files_v1::read_log(o.dir + "/raft.log");
  EXPECT_EQ(rewritten.base_index, 5u);
  EXPECT_EQ(rewritten.base_term, 2u);
  EXPECT_TRUE(rewritten.entries.empty());
}

// A node restored from what load() returned: its commit index and last applied
// start at the snapshot's index, never below it.
void expect_restores_at_the_snapshot(const raft::PersistentState& ps) {
  raft::Node n(1, {0, 2}, raft::Config{}, 7);
  n.restore(ps);
  EXPECT_EQ(n.commit_index(), ps.snapshot_index);
  EXPECT_EQ(n.last_applied(), ps.snapshot_index);
}

// The crash window of an installed snapshot, made by the store itself: a
// follower's log of term 1 to index 8, then a leader's snapshot at index 5
// saved, and the process stops before replace_log. Raft's InstallSnapshot rule
// decides what the next load keeps: the entries after the snapshot when the log
// has the snapshot's term at its index, nothing when that term differs.
TEST(FileLogStoreV1, AStopBetweenAnInstalledSnapshotAndTheLogRewriteDropsADivergedLog) {
  const auto o = in_fresh_dir("logstore_install_stop_diverged");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.append(entries(1, 1, 8), 0, 8);
    s.save_snapshot(5, 2, "leader image at 5");
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 5u);
  EXPECT_EQ(ps.snapshot_term, 2u);
  EXPECT_TRUE(ps.log.empty());
  expect_restores_at_the_snapshot(ps);
  s.append(entries(2, 6, 7), 0, 7);  // the store goes on from the snapshot
  raft::files_v1::FileLogStore again(o);
  expect_log(again.load().log, 6, 7, [](raft::Index) { return 2u; });
}

TEST(FileLogStoreV1, AStopBetweenAnInstalledSnapshotAndTheLogRewriteKeepsAMatchingSuffix) {
  const auto o = in_fresh_dir("logstore_install_stop_matching");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    s.append(entries(1, 1, 8), 0, 8);
    s.save_snapshot(5, 1, "leader image at 5");
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 5u);
  EXPECT_EQ(ps.snapshot_term, 1u);
  expect_log(ps.log, 6, 8, [](raft::Index) { return 1u; });
  expect_restores_at_the_snapshot(ps);
  const raft::files_v1::LoadedLog rewritten = raft::files_v1::read_log(o.dir + "/raft.log");
  EXPECT_EQ(rewritten.base_index, 5u);  // the covered entries are gone from the file too
  EXPECT_EQ(rewritten.entries.size(), 3u);
}

// The same files with the snapshot's own term at that index keep the entries
// after it: the drop above is about the term, not about a log that starts below
// its snapshot.
TEST(FileLogStoreV1, ALogWithTheSnapshotsTermAtItsIndexLoadsFromTheNextEntry) {
  const raft::Snapshot snap{5, 1, "image at 5"};
  const auto o = with_files("logstore_accept_term", &snap, 0, 0, entries(1, 1, 8));
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 5u);
  expect_log(ps.log, 6, 8, [](raft::Index) { return 1u; });
}

// A matching log whose entries after the snapshot carry a later term: the term
// at the snapshot's index decides, not the terms after it. The follower may
// have acknowledged those entries, so dropping them would lose what a leader
// counted.
TEST(FileLogStoreV1, AStopBetweenAnInstalledSnapshotAndTheLogRewriteKeepsALaterTermSuffix) {
  const auto o = in_fresh_dir("logstore_install_stop_later_term");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    std::vector<raft::Entry> log = entries(1, 1, 5);
    add(log, 2, 6, 8);
    s.append(log, 0, 8);
    s.save_snapshot(5, 1, "leader image at 5");
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot_index, 5u);
  expect_log(ps.log, 6, 8, [](raft::Index) { return 2u; });
  expect_restores_at_the_snapshot(ps);
}

// A log that ends below the snapshot's index (a follower far behind): nothing
// follows the snapshot, and the log is rewritten at its index.
TEST(FileLogStoreV1, ALogThatEndsBelowTheSnapshotLoadsTheSnapshotAlone) {
  const raft::Snapshot snap{5, 2, "image at 5"};
  const auto o = with_files("logstore_ends_below", &snap, 0, 0, entries(1, 1, 3));
  {
    raft::files_v1::FileLogStore s(o);
    const raft::PersistentState ps = s.load();
    EXPECT_EQ(ps.snapshot_index, 5u);
    EXPECT_TRUE(ps.log.empty());
  }
  const raft::files_v1::LoadedLog rewritten = raft::files_v1::read_log(o.dir + "/raft.log");
  EXPECT_EQ(rewritten.base_index, 5u);
  EXPECT_EQ(rewritten.base_term, 2u);
}

// ---- files without replace (the default without fsync) ---------------------

// The names in a store's directory, sorted.
std::vector<std::string> names_in(const std::string& dir) {
  std::vector<std::string> v;
  for (const auto& f : std::filesystem::directory_iterator(dir))
    v.push_back(f.path().filename().string());
  std::sort(v.begin(), v.end());
  return v;
}

// A copy of the directory as it is now: what a process killed here leaves.
raft::files_v1::FileLogStore::Options killed_here(const raft::files_v1::FileLogStore::Options& o,
                                                  const char* name) {
  raft::files_v1::FileLogStore::Options c = in_fresh_dir(name);
  std::filesystem::copy(o.dir, c.dir, std::filesystem::copy_options::recursive);
  c.fsync = o.fsync;
  c.rename_over = o.rename_over;
  return c;
}

// Without fsync an image is stored with no sync, and the old image is out of
// the way before the new one takes the name.
TEST(FileLogStoreV1, WithoutFsyncAnImageIsStoredWithNoSyncAndNoRenameOverTheOldOne) {
  auto o = in_fresh_dir("logstore_swap_image");
  std::vector<std::string> points;
  std::vector<std::vector<std::string>> seen;
  std::string old_image;
  o.test_point = [&](const char* point) {
    points.emplace_back(point);
    seen.push_back(names_in(o.dir));
    const auto old = raft::files_v1::read_snapshot(o.dir + "/raft.snap.old");
    old_image = old.snapshot ? old.snapshot->data : "";
  };
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  EXPECT_FALSE(s.renames_over());
  s.append(entries(1, 1, 12), 0, 12);
  const uint64_t syncs = raft::files_v1::fsyncs_asked();
  s.publish_snapshot(6, 1, "image at 6");
  ASSERT_EQ(points, (std::vector<std::string>{"image-aside"}));
  EXPECT_EQ(seen[0], (std::vector<std::string>{"raft.log", "raft.snap.6.staged"}));
  s.publish_snapshot(9, 1, "image at 9");
  ASSERT_EQ(points.size(), 2u);
  // Between the renames: the old image aside, the name free, the new one staged.
  EXPECT_EQ(seen[1], (std::vector<std::string>{"raft.log", "raft.snap.9.staged", "raft.snap.old"}));
  EXPECT_EQ(old_image, "image at 6");
  EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log", "raft.snap"}));
  EXPECT_EQ(raft::files_v1::read_snapshot(s.snap_path()).snapshot->data, "image at 9");
  // A snapshot the loop saves (an install) goes the same way.
  s.save_snapshot(11, 1, "installed at 11");
  ASSERT_EQ(points, (std::vector<std::string>(3, "image-aside")));
  EXPECT_EQ(seen[2], (std::vector<std::string>{"raft.log", "raft.snap.old", "raft.snap.tmp"}));
  EXPECT_EQ(old_image, "image at 9");
  EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log", "raft.snap"}));
  EXPECT_EQ(raft::files_v1::read_snapshot(s.snap_path()).snapshot->data, "installed at 11");
  EXPECT_EQ(raft::files_v1::fsyncs_asked(), syncs) << "nothing on this path is synced";
}

// --raft-rename-over, and fsync: each published image is synced, and new files
// are renamed over the old ones (nothing is ever renamed aside).
TEST(FileLogStoreV1, WithRenameOverOrFsyncImagesAreSyncedAndFilesRenamedOverTheOldOnes) {
  for (const bool fsync : {false, true}) {
    auto o = in_fresh_dir(fsync ? "logstore_over_fsync" : "logstore_over");
    o.fsync = fsync;
    o.rename_over = !fsync;
    int points = 0;
    o.test_point = [&](const char*) { ++points; };
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    EXPECT_TRUE(s.renames_over());
    std::vector<raft::Entry> log = entries(1, 1, 12);
    s.append(log, 0, 12);
    uint64_t syncs = raft::files_v1::fsyncs_asked();
    s.publish_snapshot(6, 1, "image at 6");
    s.publish_snapshot(9, 1, "image at 9");
    // The image file each time, and with fsync its directory too.
    EXPECT_EQ(raft::files_v1::fsyncs_asked() - syncs, fsync ? 4u : 2u);
    syncs = raft::files_v1::fsyncs_asked();
    s.save_snapshot(11, 1, "installed at 11");
    EXPECT_EQ(raft::files_v1::fsyncs_asked() - syncs, fsync ? 2u : 0u);
    syncs = raft::files_v1::fsyncs_asked();
    log.erase(log.begin(), log.begin() + 11);
    s.replace_log(11, 1, log);
    EXPECT_EQ(raft::files_v1::fsyncs_asked() - syncs, fsync ? 2u : 0u);
    EXPECT_EQ(points, 0);
    EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log", "raft.snap"}));
    s.drop_replaced();  // nothing to drop, and harmless
    raft::files_v1::FileLogStore again(o);
    const raft::PersistentState ps = again.load();
    EXPECT_EQ(ps.snapshot, "installed at 11");
    expect_log(ps.log, 12, 12, [](raft::Index) { return 1u; });
  }
}

// A process killed between the two renames of an image leaves the old image
// under its old name and nothing at raft.snap. The old image is the snapshot.
TEST(FileLogStoreV1, AStopBetweenTheTwoRenamesOfAnImageKeepsTheOldImage) {
  auto o = in_fresh_dir("logstore_swap_image_stop");
  std::optional<raft::files_v1::FileLogStore::Options> killed;
  int n = 0;
  o.test_point = [&](const char*) {
    if (++n == 2) killed = killed_here(o, "logstore_swap_image_stop_killed");
  };
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  s.append(entries(1, 1, 12), 0, 12);
  s.publish_snapshot(6, 1, "image at 6");
  s.publish_snapshot(9, 1, "image at 9");
  ASSERT_TRUE(killed);
  ASSERT_FALSE(std::filesystem::exists(killed->dir + "/raft.snap"));
  raft::files_v1::FileLogStore after(*killed);
  const raft::PersistentState ps = after.load();
  EXPECT_EQ(ps.snapshot_index, 6u);
  EXPECT_EQ(ps.snapshot, "image at 6");
  expect_log(ps.log, 7, 12, [](raft::Index) { return 1u; });
  EXPECT_EQ(names_in(killed->dir), (std::vector<std::string>{"raft.log", "raft.snap"}));
  // And the store goes on from there.
  after.publish_snapshot(9, 1, "image at 9 again");
  EXPECT_EQ(raft::files_v1::read_snapshot(after.snap_path()).snapshot->data, "image at 9 again");
}

// Without fsync a rewritten log takes its name the same way, and the old file
// waits under a name of its own until drop_replaced().
TEST(FileLogStoreV1, WithoutFsyncARewrittenLogIsNotRenamedOverTheOldOne) {
  auto o = in_fresh_dir("logstore_swap_log");
  std::vector<std::vector<std::string>> seen;
  o.test_point = [&](const char* point) {
    EXPECT_STREQ(point, "log-aside");
    seen.push_back(names_in(o.dir));
  };
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    std::vector<raft::Entry> log = entries(1, 1, 10);
    s.append(log, 0, 10);
    const uint64_t syncs = raft::files_v1::fsyncs_asked();
    log.erase(log.begin(), log.begin() + 6);
    s.replace_log(6, 1, log);
    ASSERT_EQ(seen.size(), 1u);
    EXPECT_EQ(seen[0], (std::vector<std::string>{"raft.log.old.0", "raft.log.tmp"}));
    EXPECT_EQ(raft::files_v1::read_log(o.dir + "/raft.log.old.0").entries.size(), 10u);
    EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log", "raft.log.old.0"}));
    EXPECT_EQ(raft::files_v1::read_log(s.log_path()).base_index, 6u);
    s.drop_replaced();
    EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log"}));
    // Entries appended after the rewrite land in the new file.
    add(log, 2, 11, 12);
    s.append(log, 4, 12);
    // The next old log gets a name no earlier one had.
    log.erase(log.begin(), log.begin() + 2);
    s.replace_log(8, 1, log);
    EXPECT_EQ(seen[1], (std::vector<std::string>{"raft.log.old.1", "raft.log.tmp"}));
    s.drop_replaced();
    s.drop_replaced();
    EXPECT_EQ(raft::files_v1::fsyncs_asked(), syncs) << "nothing on this path is synced";
  }
  EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log"}));
  // No snapshot file here, so read the log itself.
  const raft::files_v1::LoadedLog l = raft::files_v1::read_log(o.dir + "/raft.log");
  EXPECT_EQ(l.base_index, 8u);
  ASSERT_EQ(l.entries.size(), 4u);
  EXPECT_EQ(l.entries.back().payload, "e12");
  EXPECT_EQ(l.entries.back().term, 2u);
}

// A process killed between the two renames of a log rewrite leaves old logs
// and no raft.log. The newest old log is the log: here the eleventh, so that
// the numbers are compared as numbers. A file that only looks like one is left
// alone.
TEST(FileLogStoreV1, AStopBetweenTheTwoRenamesOfALogRewriteKeepsTheNewestOldLog) {
  auto o = in_fresh_dir("logstore_swap_log_stop");
  std::optional<raft::files_v1::FileLogStore::Options> killed;
  int n = 0;
  o.test_point = [&](const char*) {
    if (++n == 12) killed = killed_here(o, "logstore_swap_log_stop_killed");
  };
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  std::vector<raft::Entry> log = entries(1, 1, 10);
  s.append(log, 0, 10);
  s.publish_snapshot(6, 1, "image at 6");   // point 1
  for (raft::Index i = 11; i <= 20; ++i) {  // ten rewrites that nobody tidies up after
    add(log, 1, i, i);
    s.replace_log(0, 0, log);
  }
  {
    std::ofstream(o.dir + "/raft.log.old.99x") << "not a log";
  }
  log.erase(log.begin(), log.begin() + 6);
  s.replace_log(6, 1, log);  // point 12: killed with raft.log.old.0 to .10 and no raft.log
  ASSERT_TRUE(killed);
  ASSERT_FALSE(std::filesystem::exists(killed->dir + "/raft.log"));
  ASSERT_TRUE(std::filesystem::exists(killed->dir + "/raft.log.old.10"));
  ASSERT_TRUE(std::filesystem::exists(killed->dir + "/raft.log.old.9"));
  raft::files_v1::FileLogStore after(*killed);
  raft::PersistentState ps = after.load();
  EXPECT_EQ(ps.snapshot_index, 6u);
  expect_log(ps.log, 7, 20, [](raft::Index) { return 1u; });  // .old.9 ends at 19
  EXPECT_EQ(names_in(killed->dir),
            (std::vector<std::string>{"raft.log", "raft.log.old.99x", "raft.snap"}));
  EXPECT_EQ(raft::files_v1::read_log(after.log_path()).base_index, 6u);
  add(ps.log, 2, 21, 21);
  after.append(ps.log, 14, 21);
  raft::files_v1::FileLogStore again(*killed);
  expect_log(again.load().log, 7, 21, [](raft::Index i) { return i <= 20 ? 1u : 2u; });
}

// Old files beside a present file were only waiting to be unlinked.
TEST(FileLogStoreV1, OldFilesBesideAPresentFileAreRemovedOnLoad) {
  auto o = in_fresh_dir("logstore_swap_leftovers");
  {
    raft::files_v1::FileLogStore s(o);
    (void)s.load();
    std::vector<raft::Entry> log = entries(1, 1, 10);
    s.append(log, 0, 10);
    s.publish_snapshot(6, 1, "image at 6");
    log.erase(log.begin(), log.begin() + 6);
    s.replace_log(6, 1, log);  // and no drop_replaced(): the process stops first
  }
  ASSERT_TRUE(
      raft::files_v1::write_snapshot_file(o.dir + "/raft.snap.old", {3, 1, "image at 3"}, false));
  ASSERT_EQ(names_in(o.dir),
            (std::vector<std::string>{"raft.log", "raft.log.old.0", "raft.snap", "raft.snap.old"}));
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.snapshot, "image at 6");
  expect_log(ps.log, 7, 10, [](raft::Index) { return 1u; });
  EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log", "raft.snap"}));
}

// drop_replaced() runs on another thread than the rewrites (the image thread).
TEST(FileLogStoreV1, OldLogsAreDroppedFromAnotherThreadWhileTheLogIsRewritten) {
  auto o = in_fresh_dir("logstore_swap_threads");
  raft::files_v1::FileLogStore s(o);
  (void)s.load();
  std::vector<raft::Entry> log = entries(1, 1, 5);
  s.append(log, 0, 5);
  std::atomic<bool> stop{false};
  std::thread dropper([&] {
    while (!stop) s.drop_replaced();
  });
  for (raft::Index i = 6; i <= 300; ++i) {
    add(log, 1, i, i);
    s.replace_log(0, 0, log);
  }
  stop = true;
  dropper.join();
  s.drop_replaced();
  EXPECT_EQ(names_in(o.dir), (std::vector<std::string>{"raft.log"}));
  EXPECT_EQ(raft::files_v1::read_log(s.log_path()).entries.size(), 300u);
}

// A log based at the snapshot's index with another term: the index is committed,
// so it has one term, and no stop between two writes leaves this. Refused.
TEST(FileLogStoreV1DeathTest, ALogBasedAtTheSnapshotIndexWithAnotherTermIsRefused) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const raft::Snapshot snap{5, 2, "image at 5"};
  const auto o = with_files("logstore_refuse_base_term", &snap, 5, 1, entries(1, 6, 8));
  raft::files_v1::FileLogStore s(o);
  EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3),
              "raft.log \\(base 5\\) does not continue raft.snap \\(index 5\\)");
}

// The log starts above the snapshot, so the entries between them are in neither
// file. The logs here hold no entry after their base: with entries the gap also
// shows in the first index, and this is the case only the base tells.
TEST(FileLogStoreV1DeathTest, ALogThatStartsAboveItsSnapshotIsRefused) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const raft::Snapshot snap{5, 1, "image at 5"};
  const auto above = with_files("logstore_refuse_gap", &snap, 7, 1, {});
  raft::files_v1::FileLogStore s(above);
  EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3),
              "raft.log \\(base 7\\) does not continue raft.snap \\(index 5\\)");
  const auto no_snapshot = with_files("logstore_refuse_gap_no_snapshot", nullptr, 3, 1, {});
  raft::files_v1::FileLogStore t(no_snapshot);
  EXPECT_EXIT((void)t.load(), ::testing::ExitedWithCode(3),
              "raft.log \\(base 3\\) does not continue raft.snap \\(index 0\\)");
}

// ---- a v1 store meets v2 files ------------------------------------------------------

// v1 does not convert back: a directory a --raft-files v2 server wrote, or
// converted from v1, refuses to start under v1 with exit 3, naming the file and
// the flag. Checked by the raft.log header, else by raft.meta (its magic or its
// size, so a v2 meta with no log is refused too).
TEST(FileLogStoreV1DeathTest, AV2DirectoryRefusesToStartUnderV1) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const char* msg =
      "is a v2 file \\(written by --raft-files v2\\); this server runs --raft-files v1";
  {  // written by a v2 store from the start
    const auto o = in_fresh_dir("logstore_v1_meets_v2");
    {
      raft::FileLogStore::Options v2;
      v2.dir = o.dir;
      v2.log_step = 64 * 1024;
      raft::FileLogStore w(v2);
      (void)w.load();
      w.save_meta(3, raft::NodeId{1});
      const auto log = entries(3, 1, 4);
      w.append(log, 0, 4);
    }
    raft::files_v1::FileLogStore s(o);
    EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3), std::string("raft.log ") + msg);
  }
  {  // written by v1, then converted forward by a v2 store
    const auto o = in_fresh_dir("logstore_v1_meets_converted");
    {
      raft::files_v1::FileLogStore w(o);
      (void)w.load();
      w.save_meta(2, std::nullopt);
      const auto log = entries(2, 1, 3);
      w.append(log, 0, 3);
    }
    {
      raft::FileLogStore::Options v2;
      v2.dir = o.dir;
      v2.log_step = 64 * 1024;
      raft::FileLogStore c(v2);
      EXPECT_EQ(c.load().log.size(), 3u);
    }
    raft::files_v1::FileLogStore s(o);
    EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3), std::string("raft.log ") + msg);
  }
  {  // a v2 meta and no log
    const auto o = in_fresh_dir("logstore_v1_meets_v2_meta");
    ASSERT_TRUE(raft::write_meta_file(o.dir + "/raft.meta", raft::MetaSlot{1, 5, 0}, false));
    raft::files_v1::FileLogStore s(o);
    EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3), std::string("raft.meta ") + msg);
  }
  {  // a v2 meta whose first slot is torn (zeros): the size gives it away
    const auto o = in_fresh_dir("logstore_v1_meets_v2_meta_torn");
    const std::string path = o.dir + "/raft.meta";
    ASSERT_TRUE(raft::write_meta_file(path, raft::MetaSlot{1, 5, 0}, false));
    {
      std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
      const std::string zeros(4096, '\0');
      f.write(zeros.data(), static_cast<std::streamsize>(zeros.size()));
    }
    ASSERT_EQ(std::filesystem::file_size(path), 8192u);
    raft::files_v1::FileLogStore s(o);
    EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3), std::string("raft.meta ") + msg);
  }
}

// And a v1 directory still loads under v1 as it did: the check reads only the
// first bytes of each file.
TEST(FileLogStoreV1, AV1DirectoryIsNotMistakenForV2) {
  const auto o = in_fresh_dir("logstore_v1_stays_v1");
  {
    raft::files_v1::FileLogStore w(o);
    (void)w.load();
    w.save_meta(7, raft::NodeId{2});
    const auto log = entries(7, 1, 5);
    w.append(log, 0, 5);
  }
  raft::files_v1::FileLogStore s(o);
  const raft::PersistentState ps = s.load();
  EXPECT_EQ(ps.current_term, 7u);
  EXPECT_EQ(ps.log.size(), 5u);
}

}  // namespace
