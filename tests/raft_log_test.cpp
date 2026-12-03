// raft.log on disk: append-only (term u64, len u32, payload) records. A crash can
// leave a torn last record; recovery must drop it AND cut it off the file, or the
// next appends land behind garbage and are lost on the restart after that.
#include "raft/raft_log.h"

#include <gtest/gtest.h>

#include <cstdio>
#include <filesystem>
#include <string>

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
  for (size_t keep : {3u, 8u, 12u, 14u}) {  // inside the term, inside len, after len, mid-payload
    auto path = tmp_log("raftlog_torn.bin");
    append(path, 1, "first");
    append(path, 1, "second");
    const auto good = std::filesystem::file_size(path);
    append(path, 2, "torn-record");  // header 12 bytes + 11 payload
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

}  // namespace
