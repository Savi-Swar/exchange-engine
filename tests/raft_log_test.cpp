// raft.log on disk: append-only (term u64, len u32, payload) records. A crash can
// leave a torn last record; recovery must drop it AND cut it off the file, or the
// next appends land behind garbage and are lost on the restart after that.
#include "raft/log_syncer.h"
#include "raft/raft_log.h"
#include "raft/sync_ledger.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <future>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

namespace {

std::string tmp_log(const char* name) {
  auto p = std::filesystem::temp_directory_path() / name;
  std::filesystem::remove(p);
  return p.string();
}

void append(const std::string& path, raft::Term term, const std::string& payload) {
  FILE* f = std::fopen(path.c_str(), "ab");
  ASSERT_NE(f, nullptr);
  raft::append_entry(f, term, payload);
  std::fclose(f);
}

TEST(RaftLog, ReadsWhatWasAppended) {
  auto path = tmp_log("raftlog_basic.bin");
  append(path, 1, "a");
  append(path, 1, "");  // leader no-op
  append(path, 2, "ccc");
  auto r = raft::read_log(path);
  ASSERT_EQ(r.entries.size(), 3u);
  EXPECT_EQ(r.entries[2].term, 2u);
  EXPECT_EQ(r.entries[2].index, 3u);
  EXPECT_EQ(r.entries[2].payload, "ccc");
  EXPECT_FALSE(r.torn);
  EXPECT_EQ(r.good_bytes, std::filesystem::file_size(path));
}

TEST(RaftLog, TornTailIsDroppedAndCutSoLaterAppendsSurviveTheNextRestart) {
  for (size_t keep : {3u, 8u, 12u, 14u, 20u}) {  // in term, at len, in crc, at payload, mid-payload
    auto path = tmp_log("raftlog_torn.bin");
    append(path, 1, "first");
    append(path, 1, "second");
    const auto good = std::filesystem::file_size(path);
    append(path, 2, "torn-record");  // header 16 bytes + 11 payload
    std::filesystem::resize_file(path, good + keep);  // crash mid-append

    auto r = raft::read_log(path);  // restart 1
    ASSERT_EQ(r.entries.size(), 2u) << keep;
    EXPECT_TRUE(r.torn) << keep;
    EXPECT_EQ(r.good_bytes, good) << keep;
    ASSERT_TRUE(raft::truncate_log(path, r.good_bytes));
    append(path, 3, "after-restart");

    auto r2 = raft::read_log(path);  // restart 2
    ASSERT_EQ(r2.entries.size(), 3u) << keep;
    EXPECT_EQ(r2.entries[2].payload, "after-restart") << keep;
    EXPECT_EQ(r2.entries[2].term, 3u) << keep;
    EXPECT_FALSE(r2.torn) << keep;
  }
}

TEST(RaftLog, MissingFileIsAnEmptyLog) {
  auto r = raft::read_log(tmp_log("raftlog_missing.bin"));
  EXPECT_TRUE(r.entries.empty());
  EXPECT_EQ(r.good_bytes, 0u);
  EXPECT_FALSE(r.torn);
}


void flip_byte(const std::string& path, uint64_t offset) {
  FILE* f = std::fopen(path.c_str(), "r+b");
  ASSERT_NE(f, nullptr);
  std::fseek(f, static_cast<long>(offset), SEEK_SET);
  int c = std::fgetc(f);
  std::fseek(f, static_cast<long>(offset), SEEK_SET);
  std::fputc(c ^ 0x01, f);
  std::fclose(f);
}

TEST(RaftLog, BitFlipInTheLastRecordIsATornWrite) {
  auto path = tmp_log("raftlog_flip_last.bin");
  append(path, 1, "first");
  const auto good = std::filesystem::file_size(path);
  append(path, 1, "second");
  flip_byte(path, good + 16 + 2);  // inside the last payload
  auto r = raft::read_log(path);
  EXPECT_EQ(r.entries.size(), 1u);
  EXPECT_TRUE(r.torn);
  EXPECT_FALSE(r.corrupt);
  EXPECT_EQ(r.good_bytes, good);
}

TEST(RaftLog, BitFlipBeforeTheLastRecordIsCorruption) {
  auto path = tmp_log("raftlog_flip_mid.bin");
  append(path, 1, "first");
  append(path, 1, "second");
  append(path, 2, "third");
  flip_byte(path, 16 + 1);  // inside the first payload
  auto r = raft::read_log(path);
  EXPECT_TRUE(r.corrupt) << "a damaged record followed by good ones is not a torn tail";
  EXPECT_EQ(r.entries.size(), 0u);
  EXPECT_EQ(r.good_bytes, 0u);
  // A flipped term is caught too: the checksum covers term and length.
  auto path2 = tmp_log("raftlog_flip_term.bin");
  append(path2, 1, "first");
  append(path2, 1, "second");
  flip_byte(path2, 0);
  EXPECT_TRUE(raft::read_log(path2).corrupt);
}

TEST(RaftLog, CompactedLogStartsAtItsBaseAndKeepsAppending) {
  auto path = tmp_log("raftlog_base.bin");
  std::vector<raft::Entry> tail = {{3, 101, "x"}, {4, 102, ""}};
  ASSERT_TRUE(raft::write_log(path, 100, 3, tail, false));
  append(path, 4, "after");
  auto r = raft::read_log(path);
  EXPECT_EQ(r.base_index, 100u);
  EXPECT_EQ(r.base_term, 3u);
  ASSERT_EQ(r.entries.size(), 3u);
  EXPECT_EQ(r.entries[0].index, 101u);
  EXPECT_EQ(r.entries[2].index, 103u);
  EXPECT_EQ(r.entries[2].payload, "after");
  EXPECT_EQ(r.good_bytes, std::filesystem::file_size(path));
  // Header only (everything compacted) and no header at all.
  ASSERT_TRUE(raft::write_log(path, 7, 2, {}, false));
  r = raft::read_log(path);
  EXPECT_EQ(r.base_index, 7u);
  EXPECT_TRUE(r.entries.empty());
  ASSERT_TRUE(raft::write_log(path, 0, 0, tail, false));
  r = raft::read_log(path);
  EXPECT_EQ(r.base_index, 0u);
  EXPECT_EQ(r.entries[0].index, 1u);
}

TEST(RaftLog, SnapshotFileRoundTripsAndRefusesDamage) {
  auto path = tmp_log("raftsnap.bin");
  EXPECT_FALSE(raft::read_snapshot(path).snapshot.has_value());
  EXPECT_FALSE(raft::read_snapshot(path).corrupt);  // no file is not damage
  raft::Snapshot s{42, 5, std::string("state\0image", 11)};
  ASSERT_TRUE(raft::write_snapshot(path, s, false));
  auto r = raft::read_snapshot(path);
  ASSERT_TRUE(r.snapshot.has_value());
  EXPECT_EQ(r.snapshot->index, 42u);
  EXPECT_EQ(r.snapshot->term, 5u);
  EXPECT_EQ(r.snapshot->data, s.data);
  const auto size = std::filesystem::file_size(path);
  flip_byte(path, size - 3);  // inside the data
  EXPECT_TRUE(raft::read_snapshot(path).corrupt);
  ASSERT_TRUE(raft::write_snapshot(path, s, false));
  std::filesystem::resize_file(path, size - 1);
  EXPECT_TRUE(raft::read_snapshot(path).corrupt);
}

// With fsync, a replaced file's directory is synced too, or a power loss could
// bring the old file back. No test here can cut the power: this pins that the
// synced path still lands the file and that each failure is reported.
TEST(RaftLog, ADurableReplaceSyncsTheDirectoryAndReportsFailure) {
  auto path = tmp_log("raftlog_durable.bin");
  std::vector<raft::Entry> tail = {{1, 1, "a"}, {1, 2, "b"}};
  ASSERT_TRUE(raft::write_log(path, 0, 0, tail, true));
  EXPECT_EQ(raft::read_log(path).entries.size(), 2u);
  EXPECT_FALSE(std::filesystem::exists(path + ".tmp"));
  ASSERT_TRUE(raft::write_snapshot(path + ".snap", {2, 1, "image"}, true));
  EXPECT_TRUE(raft::read_snapshot(path + ".snap").snapshot.has_value());
  EXPECT_TRUE(raft::sync_dir_of(path));
  EXPECT_TRUE(raft::sync_dir_of("a-name-in-the-working-directory"));
  EXPECT_FALSE(raft::sync_dir_of("/no/such/directory/raft.log"));
  EXPECT_FALSE(raft::replace_file(path + ".absent", path, true));
  EXPECT_FALSE(raft::write_log("/no/such/directory/raft.log", 0, 0, tail, true));
  EXPECT_EQ(raft::read_log(path).entries.size(), 2u);  // a failed replace leaves the file alone
}

// A failed fwrite leaves only the stream's error flag: the flush after it has
// nothing to write and succeeds. An append that was not checked this way was
// acknowledged once the fsync returned (the verifier's finding on PR 53).
TEST(RaftLog, AFailedWriteIsSeenByTheFlushCheck) {
  auto path = tmp_log("raftlog_flush.bin");
  append(path, 1, "a");
  FILE* good = std::fopen(path.c_str(), "ab");
  ASSERT_NE(good, nullptr);
  raft::append_entry(good, 1, "b");
  EXPECT_TRUE(raft::flush_ok(good));
  EXPECT_TRUE(raft::sync_and_close(good, false));

  FILE* bad = std::fopen(path.c_str(), "rb");  // every write to it fails
  ASSERT_NE(bad, nullptr);
  raft::append_entry(bad, 1, "c");
  EXPECT_FALSE(raft::flush_ok(bad));
  EXPECT_FALSE(raft::sync_and_close(bad, false));
  EXPECT_EQ(raft::read_log(path).entries.size(), 2u);
}

// -- raft::SyncLedger: the host's bookkeeping for fsync on another thread ------

TEST(SyncLedger, ASyncCountsForWhatWasWrittenWhenItBegan) {
  raft::SyncLedger l;
  EXPECT_FALSE(l.pending());
  l.wrote(10);
  EXPECT_TRUE(l.pending());
  const auto t = l.begin();
  l.wrote(15);  // appended while the fsync runs: not covered by it
  EXPECT_EQ(l.finish(t, true), raft::SyncLedger::Result::Counted);
  EXPECT_EQ(l.done(), 10u);
  EXPECT_TRUE(l.pending());
  EXPECT_EQ(l.finish(l.begin(), true), raft::SyncLedger::Result::Counted);
  EXPECT_EQ(l.done(), 15u);
  EXPECT_FALSE(l.pending());
}

TEST(SyncLedger, AnEarlierSyncThatReturnsLaterTakesNothingBack) {
  raft::SyncLedger l;
  l.wrote(10);
  const auto first = l.begin();
  l.wrote(20);
  const auto second = l.begin();
  EXPECT_EQ(l.finish(second, true), raft::SyncLedger::Result::Counted);
  EXPECT_EQ(l.finish(first, true), raft::SyncLedger::Result::Counted);
  EXPECT_EQ(l.done(), 20u);
}

// The log is truncated to 50 and rewritten, then grows to 60. A mark of 100
// from the old file would report 51..60 durable with no sync behind them.
TEST(SyncLedger, AReplacedFileForgetsWhatWasSyncedOfTheOldOne) {
  raft::SyncLedger l;
  l.wrote(100);
  ASSERT_EQ(l.finish(l.begin(), true), raft::SyncLedger::Result::Counted);
  ASSERT_EQ(l.done(), 100u);
  const auto old_gen = l.gen();
  l.replaced();
  EXPECT_NE(l.gen(), old_gen);
  EXPECT_EQ(l.done(), 0u);
  EXPECT_FALSE(l.pending());  // the loop synced the new file itself
  l.wrote(60);
  EXPECT_EQ(l.done(), 0u);
  EXPECT_TRUE(l.pending());
  EXPECT_EQ(l.finish(l.begin(), true), raft::SyncLedger::Result::Counted);
  EXPECT_EQ(l.done(), 60u);
}

// An fsync of the old file that returns after the replace says nothing about
// the new one, whether it succeeded or failed.
TEST(SyncLedger, ASyncOfAReplacedFileCountsForNothing) {
  raft::SyncLedger l;
  l.wrote(100);
  const auto old_file = l.begin();
  l.replaced();
  l.wrote(60);
  EXPECT_EQ(l.finish(old_file, true), raft::SyncLedger::Result::Stale);
  EXPECT_EQ(l.done(), 0u);
}

// A failed fsync stops the caller whichever file its ticket names. The syncer
// may have opened the new file under the old ticket, and the kernel reports a
// lost write once: dropped as stale, the next fsync would count it durable.
TEST(SyncLedger, AFailedSyncIsAFailureWhateverFileItWasAskedFor) {
  raft::SyncLedger l;
  l.wrote(100);
  const auto old_file = l.begin();
  l.replaced();
  l.wrote(60);
  EXPECT_EQ(l.finish(old_file, false), raft::SyncLedger::Result::Failed);
  const auto current = l.begin();
  EXPECT_EQ(l.finish(current, false), raft::SyncLedger::Result::Failed);
  EXPECT_EQ(l.done(), 0u);  // a failed sync covers nothing
}

// -- raft::LogSyncer: the loop and the syncer thread against each other ---------
//
// The host's fsync is replaced by a hook that waits, so these run in the plain
// build and under ThreadSanitizer (CI's debug-build job, build-tsan/).

bool eventually(const std::function<bool()>& ok) {
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!ok()) {
    if (std::chrono::steady_clock::now() > end) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

// What the hooks saw, from the syncer thread.
struct Seen {
  std::mutex mu;
  std::vector<uint64_t> gens;  // under mu
  std::atomic<int> calls{0}, counted{0}, failed{0};
  void sync_called(uint64_t gen) {
    std::lock_guard<std::mutex> g(mu);
    gens.push_back(gen);
  }
  raft::LogSyncer::Hooks hooks(std::function<bool(int call)> result) {
    return {[this, result = std::move(result)](uint64_t gen) {
              sync_called(gen);
              return result(calls.fetch_add(1));
            },
            [this] { ++counted; }, [this] { ++failed; }};
  }
};

// The fsync of the first file is in flight when the loop replaces the file. It
// returns afterwards, successfully: it must tell the host nothing, and the new
// file's entries become durable only by a sync of the new file.
TEST(LogSyncer, ASyncInFlightWhenTheFileIsReplacedCountsForNothing) {
  Seen seen;
  std::promise<void> release;
  std::shared_future<void> released = release.get_future().share();
  raft::LogSyncer s(seen.hooks([released](int call) {
    if (call == 0) released.wait();
    return true;
  }));
  s.start();
  s.wrote(100);
  ASSERT_TRUE(eventually([&] { return seen.calls.load() == 1; }));
  s.replaced();
  s.wrote(60);
  EXPECT_EQ(s.done(), 0u);
  release.set_value();
  ASSERT_TRUE(eventually([&] { return s.done() == 60; }));
  s.stop();
  EXPECT_EQ(seen.gens, (std::vector<uint64_t>{1, 2}));  // the second sync reopened the file
  EXPECT_EQ(seen.counted.load(), 1);
  EXPECT_EQ(seen.failed.load(), 0);
}

// The same sync in flight, but it fails. The syncer cannot tell which file the
// hook had open, so it stops the host as for any failed sync and syncs nothing
// more: the new file's entries are never reported durable.
TEST(LogSyncer, ASyncInFlightWhenTheFileIsReplacedStillStopsTheSyncerIfItFails) {
  Seen seen;
  std::promise<void> release;
  std::shared_future<void> released = release.get_future().share();
  raft::LogSyncer s(seen.hooks([released](int call) {
    if (call != 0) return true;
    released.wait();
    return false;
  }));
  s.start();
  s.wrote(100);
  ASSERT_TRUE(eventually([&] { return seen.calls.load() == 1; }));
  s.replaced();
  s.wrote(60);
  release.set_value();
  ASSERT_TRUE(eventually([&] { return seen.failed.load() == 1; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  s.stop();
  EXPECT_EQ(seen.calls.load(), 1);
  EXPECT_EQ(seen.counted.load(), 0);
  EXPECT_EQ(s.done(), 0u);
}

TEST(LogSyncer, AFailedSyncOfTheCurrentFileStopsTheSyncer) {
  Seen seen;
  raft::LogSyncer s(seen.hooks([](int) { return false; }));
  s.start();
  s.wrote(10);
  ASSERT_TRUE(eventually([&] { return seen.failed.load() == 1; }));
  s.wrote(20);  // nothing is synced after a failure
  s.start();    // and a second start() does not bring the thread back
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  s.stop();
  s.start();  // nor does a start() after a stop()
  s.wrote(30);
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  s.stop();
  EXPECT_EQ(seen.calls.load(), 1);
  EXPECT_EQ(seen.counted.load(), 0);
  EXPECT_EQ(s.done(), 0u);
}

// The loop appends, truncates and replaces at random while the syncer runs. At
// every step what the syncer reports durable is at most what the loop has
// written to the file that exists now: a mark from a replaced file would be
// above it. Under ThreadSanitizer this is also the race check for the pair.
TEST(LogSyncer, WhatIsReportedDurableWasWrittenToTheCurrentFile) {
  Seen seen;
  raft::LogSyncer s(seen.hooks([](int) {
    std::this_thread::yield();
    return true;
  }));
  s.start();
  std::mt19937_64 rng(7);
  uint64_t last = 0;     // the log's last index
  uint64_t written = 0;  // how far the current file was appended to (0 right after a replace)
  for (int i = 0; i < 20000; ++i) {
    if (rng() % 40 == 0) {  // a conflict: the log is cut back and the file rewritten
      last = last == 0 ? 0 : rng() % (last + 1);
      s.replaced();
      written = 0;
    } else {
      last += 1 + rng() % 3;
      s.wrote(last);
      written = last;
    }
    ASSERT_LE(s.done(), written) << "step " << i;
  }
  s.wrote(++last);
  ASSERT_TRUE(eventually([&] { return s.done() == last; }));
  s.stop();
  EXPECT_EQ(seen.failed.load(), 0);
  EXPECT_GT(seen.counted.load(), 0);
}

TEST(RaftLog, Crc32cKnownAnswer) {
  // RFC 3720 appendix B.4: CRC32C of "123456789".
  EXPECT_EQ(raft::crc32c("123456789", 9), 0xE3069283u);
}

}  // namespace
