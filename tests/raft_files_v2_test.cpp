// raft.meta / raft.log v2 (raft/raft_meta.h, raft/raft_log.h, raft/file_log_store.h;
// DESIGN.md 9): the meta's two slots, the log's framing and torn/corrupt rule,
// zero padding, the syncs each call issues, extensions under the append lock,
// kill points at each write, the v1 conversion, and an old build's refusal of
// the v2 log (the frozen v1 reader in tests/legacy/).
#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/fiemap.h>
#include <linux/fs.h>
#include <sys/ioctl.h>
#include <sys/vfs.h>
#else
#include <sys/mount.h>
#include <sys/param.h>
#endif

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "legacy/raft_log_v1.h"
#include "raft/file_log_store.h"
#include "raft/files_v1/file_log_store.h"
#include "raft/raft.h"
#include "raft/raft_log.h"
#include "raft/raft_meta.h"

namespace {

using Store = raft::FileLogStore;
using Kind = Store::IoTrace::Kind;

// True once `ok` holds, polled every millisecond for up to 10 s.
bool soon(const std::function<bool()>& ok) {
  const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!ok()) {
    if (std::chrono::steady_clock::now() > end) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

Store::Options fresh(const char* name) {
  auto p = std::filesystem::temp_directory_path() / name;
  std::filesystem::remove_all(p);
  std::filesystem::create_directories(p);
  Store::Options o;
  o.dir = p.string();
  o.log_step = 64 * 1024;
  return o;
}

std::vector<raft::Entry> entries(raft::Term term, raft::Index first, raft::Index last,
                                 std::size_t payload = 0) {
  std::vector<raft::Entry> v;
  for (raft::Index i = first; i <= last; ++i) {
    std::string p = "e" + std::to_string(i);
    if (payload > p.size()) p.resize(payload, static_cast<char>('a' + i % 26));
    v.push_back({term, i, std::move(p)});
  }
  return v;
}

std::string read_file(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

void write_file(const std::string& path, const std::string& bytes) {
  std::ofstream(path, std::ios::binary | std::ios::trunc) << bytes;
}

uint64_t size_of(const std::string& path) {
  return std::filesystem::file_size(path);
}

// ---- raft.meta: two slots ----------------------------------------------------

struct Saved {
  raft::Term term;
  std::optional<raft::NodeId> vote;
};

// A store loaded on `o`, then `saves` saved in order.
void save_all(const Store::Options& o, const std::vector<Saved>& saves) {
  Store s(o);
  (void)s.load();
  for (const auto& x : saves) s.save_meta(x.term, x.vote);
}

// A meta written by hand, beside an empty v2 raft.log if the dir has none (a v2
// meta with no log is refused: AV2MetaWithNoLogRefusesToStart).
void write_meta(const std::string& dir, const std::string& bytes) {
  write_file(dir + "/raft.meta", bytes);
  if (!std::filesystem::exists(dir + "/raft.log")) {
    EXPECT_TRUE(raft::write_log_file(dir + "/raft.log", 0, 0, {}, false, 4096));
  }
}

// Loads the dir's meta (one written by write_meta has a log beside it).
Saved loaded_meta(const Store::Options& o) {
  Store s(o);
  const auto ps = s.load();
  return {ps.current_term, ps.voted_for};
}

// Each save goes to the slot that does not hold the last one, and recovery takes
// the highest seq: after every save both slots are valid (from the second save
// on), the other one holds the save before, and the next load returns the last.
TEST(RaftMetaV2, EachSaveGoesToTheOtherSlotAndTheHighestSeqIsLoaded) {
  const auto o = fresh("v2_meta_slots");
  Store s(o);
  (void)s.load();
  const std::string path = o.dir + "/raft.meta";
  ASSERT_EQ(size_of(path), raft::kMetaFileBytes);
  EXPECT_EQ(s.meta_seq(), 1u);
  EXPECT_EQ(s.meta_slot(), 0);
  raft::MetaSlot prev{1, 0, 0};
  for (uint64_t k = 1; k <= 6; ++k) {
    s.save_meta(k * 10, raft::NodeId{static_cast<raft::NodeId>(k % 3)});
    const std::string b = read_file(path);
    ASSERT_EQ(b.size(), raft::kMetaFileBytes) << "the file keeps its size";
    raft::MetaSlot now{}, other{};
    const auto at = static_cast<std::size_t>(s.meta_slot());
    ASSERT_TRUE(raft::decode_meta_slot(b.data() + at * raft::kMetaSlotBytes, now)) << k;
    ASSERT_TRUE(raft::decode_meta_slot(b.data() + (1 - at) * raft::kMetaSlotBytes, other)) << k;
    EXPECT_EQ(now.seq, k + 1);
    EXPECT_EQ(now.term, k * 10);
    EXPECT_EQ(now.voted, k % 3 + 1);
    EXPECT_EQ(other.seq, prev.seq) << "the slot not written holds the save before, save " << k;
    EXPECT_EQ(other.term, prev.term);
    prev = now;
    const Saved got = loaded_meta(o);
    EXPECT_EQ(got.term, k * 10) << "the newest save is loaded, save " << k;
    ASSERT_TRUE(got.vote.has_value());
    EXPECT_EQ(*got.vote, k % 3);
  }
}

// seq n is saved; the save of n + 1 is torn after `keep` bytes of its slot, for
// every keep from 1 to 4095. Torn inside the 36-byte head, the slot fails its
// checks and n is loaded; torn after it, the slot is valid and n + 1 is loaded:
// the save in flight, which nobody saw.
TEST(RaftMetaV2, ATornSlotLeavesTheLastSaveOrTheOneInFlight) {
  const auto o = fresh("v2_meta_torn");
  save_all(o, {{3, raft::NodeId{1}}, {4, std::nullopt}, {5, raft::NodeId{2}}});  // seq 2..4
  const std::string path = o.dir + "/raft.meta";
  const std::string saved = read_file(path);
  const auto before = raft::read_meta(path);
  ASSERT_EQ(before.kind, raft::LoadedMeta::Kind::V2);
  ASSERT_EQ(before.slot.seq, 4u);
  const auto next = static_cast<std::size_t>(1 - before.slot_at);
  const std::string slot = raft::encode_meta_slot({5, 9, 1});  // n + 1: term 9, vote 0
  int loaded = 0;
  for (std::size_t keep = 1; keep < raft::kMetaSlotBytes; ++keep) {
    std::string torn = saved;
    torn.replace(next * raft::kMetaSlotBytes, keep, slot, 0, keep);
    write_file(path, torn);
    const bool in_flight = keep >= raft::kMetaCrcAt + 4;
    // What load() reads, at every byte count.
    const auto m = raft::read_meta(path);
    ASSERT_EQ(m.kind, raft::LoadedMeta::Kind::V2) << keep;
    EXPECT_EQ(m.slot.seq, in_flight ? 5u : 4u) << keep;
    EXPECT_EQ(m.slot.term, in_flight ? 9u : 5u) << keep;
    EXPECT_EQ(m.slot.voted, in_flight ? 1u : 3u) << keep;
    // And a whole store load at each field boundary and a few more.
    if (keep % 4 == 0 && (keep <= 40 || keep == 2048 || keep == 4092)) {
      ++loaded;
      const Saved got = loaded_meta(o);
      EXPECT_EQ(got.term, in_flight ? 9u : 5u) << keep;
      ASSERT_TRUE(got.vote.has_value()) << keep;
      EXPECT_EQ(*got.vote, in_flight ? 0u : 2u) << keep;
      write_file(path, torn);  // the load may have changed nothing, but start from the same bytes
    }
  }
  EXPECT_EQ(loaded, 12);
}

std::string meta_file(const std::optional<raft::MetaSlot>& a,
                      const std::optional<raft::MetaSlot>& b) {
  std::string f(raft::kMetaFileBytes, '\0');
  if (a) f.replace(0, raft::kMetaSlotBytes, raft::encode_meta_slot(*a));
  if (b) f.replace(raft::kMetaSlotBytes, raft::kMetaSlotBytes, raft::encode_meta_slot(*b));
  return f;
}

TEST(RaftMetaV2, OfTwoValidSlotsTheHigherSeqWinsInEitherSlot) {
  const auto o = fresh("v2_meta_both");
  write_meta(o.dir, meta_file(raft::MetaSlot{7, 70, 3}, raft::MetaSlot{5, 50, 1}));
  EXPECT_EQ(loaded_meta(o).term, 70u);
  write_meta(o.dir, meta_file(raft::MetaSlot{5, 50, 1}, raft::MetaSlot{7, 70, 3}));
  const Saved got = loaded_meta(o);
  EXPECT_EQ(got.term, 70u);
  EXPECT_EQ(*got.vote, 2u);
}

// A flipped byte in the newest slot's fields fails its crc: the older one is loaded.
TEST(RaftMetaV2, ACrcMismatchInTheNewestSlotLoadsTheOlder) {
  for (const uint64_t at : {8u, 12u, 20u, 28u, 32u}) {  // version, seq, term, voted, crc
    const auto o = fresh("v2_meta_crc");
    std::string f = meta_file(raft::MetaSlot{5, 50, 1}, raft::MetaSlot{6, 60, 2});
    f[raft::kMetaSlotBytes + at] = static_cast<char>(f[raft::kMetaSlotBytes + at] ^ 0x01);
    write_meta(o.dir, f);
    EXPECT_EQ(loaded_meta(o).term, 50u) << "byte " << at;
  }
}

TEST(RaftMetaV2DeathTest, NeitherSlotValidOrEqualSeqsRefuseToStart) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const auto o = fresh("v2_meta_neither");
  std::string f = meta_file(raft::MetaSlot{5, 50, 1}, std::nullopt);
  f[20] = static_cast<char>(f[20] ^ 0x01);
  write_meta(o.dir, f);
  EXPECT_EXIT(
      {
        Store s(o);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.meta is damaged \\(neither slot is valid\\)");
  const auto e = fresh("v2_meta_equal");
  write_meta(e.dir, meta_file(raft::MetaSlot{5, 50, 1}, raft::MetaSlot{5, 51, 1}));
  EXPECT_EXIT(
      {
        Store s(e);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.meta is damaged \\(both slots hold seq 5\\)");
  const auto c = fresh("v2_meta_cut");  // the magic, at another size: damage, not v1
  write_meta(c.dir, meta_file(raft::MetaSlot{5, 50, 1}, std::nullopt).substr(0, 4096));
  EXPECT_EXIT(
      {
        Store s(c);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3),
      "raft.meta is damaged \\(it is 4096 bytes, not 12 \\(v1\\) or 8192 \\(v2\\)\\)");
}

// ---- raft.log: framing, the torn/corrupt rule, zero padding -------------------

// A v2 file with these entries and `room` bytes of written zeros after them.
std::string v2_log(const std::vector<raft::Entry>& es, uint64_t room, raft::Index base = 0,
                   raft::Term base_term = 0) {
  std::string b = raft::encode_log_header(base, base_term);
  for (const auto& e : es) raft::encode_entry(b, e.term, e.payload);
  b.append(room, '\0');
  return b;
}

TEST(RaftLogV2, ZeroPaddingIsNeverAnEntry) {
  const auto o = fresh("v2_log_zeros");
  const std::string path = o.dir + "/raft.log";
  const auto es = entries(1, 1, 7, 40);
  write_file(path, v2_log(es, 4u << 20));
  const raft::LoadedLog r = raft::read_log(path);
  EXPECT_EQ(r.version, 2);
  ASSERT_EQ(r.entries.size(), 7u);
  EXPECT_EQ(r.entries.back().payload, es.back().payload);
  EXPECT_FALSE(r.torn);
  EXPECT_FALSE(r.corrupt);
  EXPECT_EQ(r.good_bytes, raft::log_data_end(es));
  EXPECT_EQ(r.stale_end, r.good_bytes) << "nothing but zeros after the data";
  // The store loads exactly those, and an append goes right after them.
  Store s(o);
  const auto ps = s.load();
  ASSERT_EQ(ps.log.size(), 7u);
  EXPECT_EQ(s.data_end(), raft::log_data_end(es));
  auto log = ps.log;
  for (auto& e : entries(1, 8, 8)) log.push_back(e);
  s.append(log, 7, 8);
  EXPECT_EQ(raft::read_log(path).entries.size(), 8u);
}

TEST(RaftLogV2, AHeaderOnlyLogIsEmptyAtItsBase) {
  const auto o = fresh("v2_log_header_only");
  const std::string path = o.dir + "/raft.log";
  write_file(path, v2_log({}, 0, 41, 3));
  raft::LoadedLog r = raft::read_log(path);
  EXPECT_EQ(r.base_index, 41u);
  EXPECT_EQ(r.base_term, 3u);
  EXPECT_TRUE(r.entries.empty());
  EXPECT_EQ(r.good_bytes, raft::kLogHeaderBytes);
  write_file(path, v2_log(entries(3, 42, 43), 100, 41, 3));
  r = raft::read_log(path);
  ASSERT_EQ(r.entries.size(), 2u);
  EXPECT_EQ(r.entries[0].index, 42u);
}

// Every truncation point inside the last record, made two ways: the file cut
// there, and the record's tail zeroed in a padded file (what a torn write into
// written zeros leaves). Torn either way, recovered to the record before; the
// store zeroes the stale bytes before the next append, so the file after the
// data is all zeros, and what is appended next survives the restart after.
TEST(RaftLogV2, EveryTruncationPointInsideTheLastRecordIsTorn) {
  const auto es = entries(2, 1, 4, 30);
  const uint64_t good = raft::log_data_end({es.begin(), es.end() - 1});
  const uint64_t rec = 16 + es.back().payload.size();
  for (const bool padded : {false, true}) {
    for (uint64_t keep = 1; keep < rec; ++keep) {
      const auto o = fresh("v2_log_torn");
      const std::string path = o.dir + "/raft.log";
      std::string b = v2_log(es, 0);
      b.resize(good + keep);
      if (padded) b.append(rec - keep + 8192, '\0');
      write_file(path, b);
      const raft::LoadedLog r = raft::read_log(path);
      ASSERT_FALSE(r.corrupt) << padded << " " << keep;
      ASSERT_EQ(r.entries.size(), 3u) << padded << " " << keep;
      EXPECT_EQ(r.good_bytes, good) << padded << " " << keep;
      // A cut that leaves only zeros of the record (none here: its term is 2) would
      // simply be the end of the data; every cut here leaves a nonzero byte.
      EXPECT_TRUE(r.torn) << padded << " " << keep;
      EXPECT_GT(r.stale_end, good);
      {
        Store s(o);
        auto ps = s.load();
        ASSERT_EQ(ps.log.size(), 3u);
        const std::string after = read_file(path);
        EXPECT_TRUE(raft::all_zero(after.data() + good, after.size() - good))
            << "stale bytes were not zeroed before the next append: " << padded << " " << keep;
        auto log = ps.log;
        for (auto& e : entries(3, 4, 4, 2)) log.push_back(e);  // shorter than the torn one
        s.append(log, 3, 4);
      }
      Store again(o);
      const auto ps = again.load();
      ASSERT_EQ(ps.log.size(), 4u) << padded << " " << keep;
      EXPECT_EQ(ps.log.back().term, 3u);
      const raft::LoadedLog r2 = raft::read_log(path);
      EXPECT_FALSE(r2.torn) << padded << " " << keep;
      EXPECT_EQ(r2.stale_end, r2.good_bytes) << padded << " " << keep;
    }
  }
}

// A flipped byte in the last record: torn. In a record with a good one after it:
// corruption, and the store refuses to start.
TEST(RaftLogV2, ABadRecordFollowedByAValidOneIsCorruption) {
  const auto o = fresh("v2_log_corrupt");
  const std::string path = o.dir + "/raft.log";
  const auto es = entries(1, 1, 3, 20);
  const uint64_t second = raft::kLogHeaderBytes + 16 + es[0].payload.size();
  const uint64_t third = second + 16 + es[1].payload.size();
  for (const uint64_t at :
       {second + 0, second + 8, second + 12, second + 20}) {  // term, len, crc, payload
    std::string b = v2_log(es, 65536);
    b[at] = static_cast<char>(b[at] ^ 0x01);
    write_file(path, b);
    const raft::LoadedLog r = raft::read_log(path);
    EXPECT_TRUE(r.corrupt) << at;
    EXPECT_FALSE(r.torn) << at;
    EXPECT_EQ(r.entries.size(), 1u) << at;
  }
  std::string b = v2_log(es, 65536);
  b[third + 20] = static_cast<char>(b[third + 20] ^ 0x01);  // the last record's payload
  write_file(path, b);
  raft::LoadedLog r = raft::read_log(path);
  EXPECT_TRUE(r.torn);
  EXPECT_FALSE(r.corrupt);
  EXPECT_EQ(r.entries.size(), 2u);
  // A record of term 0 with a valid checksum is no entry: real entries have term >= 1.
  std::string z = raft::encode_log_header(0, 0);
  raft::encode_entry(z, 0, "zz");
  raft::encode_entry(z, 1, "one");
  write_file(path, z);
  r = raft::read_log(path);
  EXPECT_TRUE(r.corrupt);
  EXPECT_TRUE(r.entries.empty());
}

// The frame search behind a bad record reaches a valid record that ends exactly
// at the end of the file (no zeros after it). The bad record's huge len leaves no
// bytes past its region, so only the search tells corruption from a torn write.
TEST(RaftLogV2, AValidRecordEndingAtTheEndOfTheFileBehindABadOneIsCorruption) {
  const auto o = fresh("v2_log_eof_record");
  const std::string path = o.dir + "/raft.log";
  const auto es = entries(1, 1, 3, 20);
  const uint64_t second = raft::kLogHeaderBytes + 16 + es[0].payload.size();
  std::string b = v2_log(es, 0);  // no zero padding: the last record ends the file
  ASSERT_EQ(b.size(), raft::log_data_end(es));
  const uint32_t huge = 0xFFFFFFFFu;
  std::memcpy(b.data() + second + 8, &huge, 4);
  write_file(path, b);
  const raft::LoadedLog r = raft::read_log(path);
  EXPECT_TRUE(r.corrupt);
  EXPECT_FALSE(r.torn);
  EXPECT_EQ(r.entries.size(), 1u);
}

TEST(RaftLogV2DeathTest, ACorruptLogOrABadHeaderRefusesToStart) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const auto o = fresh("v2_log_corrupt_start");
  const auto es = entries(1, 1, 3, 20);
  std::string b = v2_log(es, 65536);
  const uint64_t at = raft::kLogHeaderBytes + 16 + 3;
  b[at] = static_cast<char>(b[at] ^ 0x01);
  write_file(o.dir + "/raft.log", b);
  EXPECT_EXIT(
      {
        Store s(o);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.log fails its checksum after 0 good entries");
  // Each header field is covered by the header checksum (and the magic, length and
  // version are checked themselves).
  for (const uint64_t field : {7u, 8u, 12u, 16u, 20u, 28u, 36u}) {
    const auto h = fresh("v2_log_bad_header");
    std::string hb = v2_log(es, 65536, 0, 0);
    hb[field] = static_cast<char>(hb[field] ^ 0x01);
    write_file(h.dir + "/raft.log", hb);
    if (field == 7u) {  // the magic: not a v2 file at all; read as v1, its first record is garbage
      EXPECT_EXIT(
          {
            Store s(h);
            (void)s.load();
          },
          ::testing::ExitedWithCode(3), "raft.log fails its checksum");
      continue;
    }
    EXPECT_EXIT(
        {
          Store s(h);
          (void)s.load();
        },
        ::testing::ExitedWithCode(3), "raft.log has a v2 header that fails its checks")
        << "byte " << field;
  }
}

// Zeros end the data. Nonzero bytes behind them (a power loss wrote a later page
// of an unacknowledged batch and not an earlier one) are stale: not entries, and
// zeroed before the next append.
TEST(RaftLogV2, DataBehindZerosIsStaleAndZeroedBeforeTheNextAppend) {
  const auto o = fresh("v2_log_stale");
  const std::string path = o.dir + "/raft.log";
  const auto es = entries(1, 1, 3, 20);
  std::string b = v2_log(es, 65536);
  const uint64_t end = raft::log_data_end(es);
  std::string later;
  raft::encode_entry(later, 1, "a later page of the batch");
  b.replace(end + 4096, later.size(), later);
  write_file(path, b);
  const raft::LoadedLog r = raft::read_log(path);
  EXPECT_EQ(r.entries.size(), 3u);
  EXPECT_FALSE(r.corrupt);
  EXPECT_FALSE(r.torn);
  EXPECT_EQ(r.stale_end, end + 4096 + later.size());
  ::testing::internal::CaptureStderr();
  {
    Store s(o);
    (void)s.load();
  }
  const std::string err = ::testing::internal::GetCapturedStderr();
  EXPECT_NE(err.find("raft.log has non-zero bytes past its data (bytes " + std::to_string(end) +
                     " to " + std::to_string(r.stale_end) + "); zeroing them"),
            std::string::npos)
      << err;
  EXPECT_EQ(err.find("torn"), std::string::npos) << "no torn record here: " << err;
  const std::string after = read_file(path);
  EXPECT_TRUE(raft::all_zero(after.data() + end, after.size() - end));
}

// ---- syncs ---------------------------------------------------------------------

struct Syncs {
  uint64_t all, data, dir;
  static Syncs now() {
    return {raft::fsyncs_asked().load(), raft::fdatasyncs_asked().load(),
            raft::dir_fsyncs_asked().load()};
  }
  Syncs operator-(const Syncs& b) const { return {all - b.all, data - b.data, dir - b.dir}; }
};

// With fsync: an append and a save_meta are one fdatasync each, never a
// directory fsync, and neither changes a file's size (no metadata to commit).
// Without fsync nothing at all is synced, on any call.
TEST(RaftFilesV2, AppendAndSaveMetaAreOneFdatasyncAndNoDirectoryFsync) {
  {
    auto o = fresh("v2_syncs");
    o.fsync = true;
    Store s(o);
    (void)s.load();
    const std::string log_path = o.dir + "/raft.log", meta_path = o.dir + "/raft.meta";
    const uint64_t log_size = size_of(log_path);
    std::vector<raft::Entry> log = entries(1, 1, 3);
    Syncs t0 = Syncs::now();
    s.append(log, 0, 3);
    Syncs d = Syncs::now() - t0;
    EXPECT_EQ(d.data, 1u);
    EXPECT_EQ(d.all, 1u);
    EXPECT_EQ(d.dir, 0u);
    EXPECT_EQ(size_of(log_path), log_size) << "an append changes no size";
    t0 = Syncs::now();
    s.save_meta(2, raft::NodeId{1});
    d = Syncs::now() - t0;
    EXPECT_EQ(d.data, 1u);
    EXPECT_EQ(d.all, 1u);
    EXPECT_EQ(d.dir, 0u);
    EXPECT_EQ(size_of(meta_path), raft::kMetaFileBytes);
    EXPECT_EQ(s.sync_stats()->fdatasyncs.count(), 2u + 1u);  // + the meta's at load
    // A rewrite still syncs its new file and its directory (rename into place).
    t0 = Syncs::now();
    s.replace_log(0, 0, log);
    d = Syncs::now() - t0;
    EXPECT_EQ(d.dir, 1u);
  }
  {
    auto o = fresh("v2_syncs_off");
    const Syncs t0 = Syncs::now();
    {
      Store s(o);
      (void)s.load();
      s.start([] {});
      std::vector<raft::Entry> log;
      for (raft::Index i = 1; i <= 400; ++i) {  // past several extensions
        log.push_back({1, i, std::string(1000, 'x')});
        s.append(log, log.size() - 1, i);
      }
      s.save_meta(3, std::nullopt);
      s.replace_log(0, 0, log);
      s.stop();
      EXPECT_GT(s.sync_stats()->extensions.count(), 0u);
    }
    const Syncs d = Syncs::now() - t0;
    EXPECT_EQ(d.all, 0u) << "without fsync nothing is synced";
    EXPECT_EQ(d.data, 0u);
    EXPECT_EQ(d.dir, 0u);
  }
}

// ---- extensions ------------------------------------------------------------------

struct Recorder {
  std::mutex mu;
  std::condition_variable cv;
  std::vector<Store::IoTrace> ev;
  void add(const Store::IoTrace& e) {
    {
      std::lock_guard<std::mutex> g(mu);
      ev.push_back(e);
    }
    cv.notify_all();
  }
  std::size_t count(Kind k) {
    std::lock_guard<std::mutex> g(mu);
    return static_cast<std::size_t>(
        std::count_if(ev.begin(), ev.end(), [&](const auto& e) { return e.kind == k; }));
  }
  bool wait_count(Kind k, std::size_t n) {
    std::unique_lock<std::mutex> lk(mu);
    return cv.wait_for(lk, std::chrono::seconds(10), [&] {
      return static_cast<std::size_t>(std::count_if(
                 ev.begin(), ev.end(), [&](const auto& e) { return e.kind == k; })) >= n;
    });
  }
  std::vector<Store::IoTrace> all() {
    std::lock_guard<std::mutex> g(mu);
    return ev;
  }
};

// [begin, end] of each append's write+sync and each extension, from the trace.
struct Span {
  Store::Clock::time_point b, e;
  uint64_t off, len, durable_end;
};
std::vector<Span> spans(const std::vector<Store::IoTrace>& ev, Kind begin, Kind end) {
  std::vector<Span> out;
  std::optional<Store::IoTrace> open;
  for (const auto& e : ev) {
    if (e.kind == begin) open = e;
    if (e.kind == end && open) {
      out.push_back({open->t, e.t, open->offset, open->len, open->durable_end});
      open.reset();
    }
  }
  return out;
}

// A 64 KiB step and a slow extension (it sleeps 40 ms holding the lock). The
// loop appends past several steps; each time the extender has started an
// extension, the next append is issued inside it and must wait: an extension
// stall. One entry larger than the headroom extends the file on the loop: a
// stall too. The trace shows every append's write below durable_end as it was
// when the write began, and no append's write+sync overlapping an extension;
// extension_stalls counts exactly the appends that waited.
TEST(RaftFilesV2, AppendsNeverOverlapAnExtensionAndEveryWaitIsAStall) {
  auto o = fresh("v2_extend");
  o.fsync = true;
  o.extend_delay_ms = 40;
  Recorder rec;
  o.io_trace = [&](const Store::IoTrace& e) { rec.add(e); };
  Store s(o);
  (void)s.load();
  s.start([] {});
  // load() left the file one step past the data; the extender grows it to the
  // goal off the loop. Wait for that, so that every later wait is one we made.
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  const std::size_t ends0 = rec.count(Kind::ExtendEnd);
  std::vector<raft::Entry> log;
  uint64_t expected_stalls = 0, inside = 0;
  raft::Index i = 0;
  auto append_one = [&](std::size_t payload) {
    ++i;
    log.push_back({1, i, std::string(payload, static_cast<char>('a' + i % 26))});
    s.append(log, log.size() - 1, i);
  };
  while (rec.count(Kind::ExtendEnd) - ends0 < 4 && i < 2000) {
    const std::size_t asked = rec.count(Kind::ExtendAsk);
    const std::size_t begun = rec.count(Kind::ExtendBegin);
    append_one(2000);
    if (rec.count(Kind::ExtendAsk) > asked) {  // the extender was asked: issue one inside it
      ASSERT_TRUE(rec.wait_count(Kind::ExtendBegin, begun + 1));
      append_one(2000);
      ++expected_stalls;
      ++inside;
      ASSERT_TRUE(rec.wait_count(Kind::ExtendEnd, begun + 1));
    }
  }
  ASSERT_GE(inside, 3u);
  // An entry larger than the headroom: the loop extends first (same lock, same counter).
  const uint64_t headroom = s.durable_end() - s.data_end();
  append_one(static_cast<std::size_t>(headroom) + 4096);
  ++expected_stalls;
  s.stop();
  const auto ev = rec.all();
  const auto apps = spans(ev, Kind::AppendBegin, Kind::AppendEnd);
  const auto exts = spans(ev, Kind::ExtendBegin, Kind::ExtendEnd);
  ASSERT_EQ(apps.size(), i);
  for (const auto& a : apps) {
    EXPECT_LE(a.off + a.len, a.durable_end)
        << "an append wrote past durable_end at offset " << a.off;
    for (const auto& x : exts)
      EXPECT_TRUE(a.e < x.b || x.e < a.b)
          << "an append (offset " << a.off << ") overlapped an extension (from " << x.off << ")";
  }
  EXPECT_GE(exts.size(), 5u);  // the 4 the loop waited for, and the big entry's
  EXPECT_EQ(s.sync_stats()->extension_stalls.count(), expected_stalls);
  EXPECT_EQ(s.sync_stats()->extensions.count(), exts.size());
  // The waits were real: the stalls inside a 40 ms extension took time.
  EXPECT_GT(s.sync_stats()->extension_stalls.sum_ns(), inside * 1'000'000);
  // What was appended is what the next store loads.
  auto quiet = o;
  quiet.io_trace = nullptr;
  quiet.extend_delay_ms = 0;
  Store again(quiet);
  const auto ps = again.load();
  ASSERT_EQ(ps.log.size(), log.size());
  EXPECT_EQ(ps.log.back().payload, log.back().payload);
}

// What a rewrite costs the loop, and what the preallocation buys afterwards.
// With a spare file ready (raft.log.spare, zeros the extender wrote), replace_log
// writes only the data into it (the Rewrite trace event: the end of what the
// loop wrote); the extender then grows the file to twice the larger of a step
// and the last interval's bytes, off the loop, if the spare was smaller. The test
// pins: (1) the loop wrote no zeros; (2) the extender catches up with no append
// in flight (more extensions, no stall); (3) once it has, an interval of the
// same size needs no extension and no append waits (the extender makes the next
// spare meanwhile, under no lock the loop takes); (4) a store that starts on that
// file reports 0 extensions and 0 stalls for the interval. It does not pin how
// soon the extender catches up while appends keep coming (each of its chunks can
// then be a stall), which the loop-time test measures.
TEST(RaftFilesV2, ARewritesPreallocationCoversTheNextIntervalWithNoStall) {
  auto o = fresh("v2_prealloc");
  o.fsync = true;
  Recorder rec;
  o.io_trace = [&](const Store::IoTrace& e) { rec.add(e); };
  Store s(o);
  (void)s.load();
  s.start([] {});
  std::vector<raft::Entry> log;
  raft::Index i = 0;
  Store* to = &s;
  auto interval = [&] {
    for (int k = 0; k < 150; ++k) {  // 150 x 2 KiB, past the first 128 KiB of room
      ++i;
      log.push_back({1, i, std::string(2032, 'p')});
      to->append(log, log.size() - 1, i);
    }
  };
  interval();
  EXPECT_GT(s.sync_stats()->extensions.count(), 0u) << "the first interval outgrew the new file";
  ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
  log.erase(log.begin(), log.end() - 2);  // a compaction keeps the last two
  s.save_snapshot(i - 2, 1, "image");
  const uint64_t ext_before = s.sync_stats()->extensions.count();
  const uint64_t stall_before = s.sync_stats()->extension_stalls.count();
  s.replace_log(i - 2, 1, log);
  // (1) The loop wrote the data into the spare file the extender made, no zeros.
  const auto rw = rec.all();
  const auto last_rewrite = std::find_if(
      rw.rbegin(), rw.rend(), [](const Store::IoTrace& e) { return e.kind == Kind::Rewrite; });
  ASSERT_NE(last_rewrite, rw.rend());
  EXPECT_EQ(last_rewrite->len, last_rewrite->offset) << "replace_log wrote zeros";
  // (2) The extender catches up to twice the interval (150 x 2 KiB) past the data.
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  EXPECT_GT(s.sync_stats()->extensions.count(), ext_before) << "the extender wrote the rest";
  EXPECT_EQ(s.sync_stats()->extension_stalls.count(), stall_before);
  EXPECT_GE(s.file_size() - s.data_end(), 2u * 150u * 2048u);
  // (3) The next interval of the same size: no extension, no stall.
  const uint64_t ext0 = s.sync_stats()->extensions.count();
  const uint64_t stall0 = s.sync_stats()->extension_stalls.count();
  interval();
  EXPECT_EQ(s.sync_stats()->extensions.count(), ext0);
  EXPECT_EQ(s.sync_stats()->extension_stalls.count(), stall0);
  // (4) The same from a store that starts on the rewritten file: it reports 0 of each.
  log.erase(log.begin(), log.end() - 2);
  s.save_snapshot(i - 2, 1, "image");
  s.replace_log(i - 2, 1, log);
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  s.stop();
  auto quiet = o;
  quiet.io_trace = nullptr;
  Store b(quiet);
  auto ps = b.load();
  b.start([] {});
  log = ps.log;
  to = &b;
  interval();
  b.stop();
  EXPECT_EQ(b.sync_stats()->extensions.count(), 0u);
  EXPECT_EQ(b.sync_stats()->extension_stalls.count(), 0u);
}

// replace_log waits for an extension in flight (the extender holds the file):
// that wait is an extension stall too, counted once with its time, and the host
// puts it in the slow pass's extend part, not rewrite. In the rewrite's parts it is
// `close` (the hand-over of the old file), so the parts still cover the step: left
// untimed, a slow chunk broke the parts test's 7/10 share on an EPYC 9V74 (offload
// 51412144025).
TEST(RaftFilesV2, ARewriteThatWaitsForAnExtensionInFlightIsAStall) {
  auto o = fresh("v2_rewrite_stall");
  o.fsync = true;
  o.extend_delay_ms = 150;
  Recorder rec;
  o.io_trace = [&](const Store::IoTrace& e) { rec.add(e); };
  Store s(o);
  (void)s.load();
  s.start([] {});  // the extender grows the file from load()'s one step to the goal
  ASSERT_TRUE(soon([&] { return rec.count(Kind::ExtendBegin) > 0; }));
  const uint64_t n0 = s.sync_stats()->extension_stalls.count();
  const uint64_t ns0 = s.sync_stats()->extension_stalls.sum_ns();
  const auto& close = s.rewrite_profile()->part(raft::RewritePart::Close);
  const uint64_t close0 = close.sum_ns();
  EXPECT_FALSE(s.spare_ready()) << "the extender extends the live file before it makes a spare";
  s.replace_log(0, 0, entries(1, 1, 3));
  EXPECT_EQ(s.sync_stats()->extension_stalls.count(), n0 + 1);
  const uint64_t stalled = s.sync_stats()->extension_stalls.sum_ns() - ns0;
  EXPECT_GE(stalled, 20'000'000u) << "the wait lasts the rest of the extension's delay";
  EXPECT_GE(close.sum_ns() - close0, stalled) << "the wait is in the rewrite's close part";
  // With no spare, the loop wrote the data and one step (64 KiB here) of zeros.
  // The extender can finish a spare between the end of the extension and the
  // rewrite's look for one (an ASan runner did, offload 51299783386): then the
  // loop wrote the data alone. Never more than one step.
  const auto rw = rec.all();
  const auto last = std::find_if(rw.rbegin(), rw.rend(),
                                 [](const Store::IoTrace& e) { return e.kind == Kind::Rewrite; });
  ASSERT_NE(last, rw.rend());
  EXPECT_TRUE(last->len == raft::round_up(last->offset + o.log_step, 4096) ||
              last->len == last->offset)
      << "replace_log writes the data and one step, or the data alone into a spare: "
      << last->offset << " " << last->len;
  s.stop();
}

// The headroom step follows the snapshot interval: before any rewrite it is the
// log step; a rewrite after a short interval brings it down to that interval
// (at least kMinStep), so the next preallocation is twice that, not twice the log
// step; a longer interval raises it again, never past the log step. With a rewrite
// every 40 entries the 4 MiB step had each rewrite ask for 8 MiB of written,
// synced zeros (offload 51438831487: rewrite-phase orders 0.36 to 0.40 of v1's;
// 1.25 to 1.30 with a 256 KiB step).
TEST(RaftFilesV2, TheStepFollowsTheIntervalBetweenRewrites) {
  auto o = fresh("v2_step_interval");
  o.fsync = true;
  o.log_step = 1u << 20;  // 1 MiB, above kMinStep
  Store s(o);
  (void)s.load();
  s.start([] {});
  EXPECT_EQ(s.step(), 1u << 20) << "no interval yet: the log step";
  // The first spare is made to the start-up goal; the first rewrite takes it.
  ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
  EXPECT_GE(s.file_size() - s.data_end(), 2u << 20) << "the start-up goal: twice the log step";
  std::vector<raft::Entry> log;
  raft::Index i = 0;
  // n records of 1,024 bytes each (16-byte header, 1,008-byte payload), then a
  // compaction that keeps the last two and the rewrite.
  auto interval_then_rewrite = [&](int n) {
    for (int k = 0; k < n; ++k) {
      ++i;
      log.push_back({1, i, std::string(1008, 'q')});
      s.append(log, log.size() - 1, i);
    }
    log.erase(log.begin(), log.end() - 2);
    s.save_snapshot(i - 2, 1, "image");
    s.replace_log(i - 2, 1, log);
  };
  interval_then_rewrite(8);  // 8 KiB
  EXPECT_EQ(s.step(), Store::kMinStep) << "8 KiB: the floor";
  ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
  interval_then_rewrite(8);  // this rewrite takes the spare made at the small step
  EXPECT_EQ(s.step(), Store::kMinStep);
  ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
  EXPECT_GE(s.file_size() - s.data_end(), Store::kMinStep);
  EXPECT_LE(s.file_size(),
            raft::round_up(s.data_end() + 2 * Store::kMinStep, 4096) + Store::kRewriteRoom)
      << "twice the small step and a room, not twice the log step";
  interval_then_rewrite(601);  // 615,424 bytes, between the floor and the log step
  EXPECT_EQ(s.step(), 618'496u) << "rounded up to 4 KiB (151 pages)";
  interval_then_rewrite(1536);  // 1.5 MiB, past the log step
  EXPECT_EQ(s.step(), 1u << 20) << "never past the log step";
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  EXPECT_GE(s.file_size() - s.data_end(), 2u * 1536u * 1024u) << "twice the interval";
  s.stop();
}

// The same with no spare file (no fsync, renames over: the extender grows the new
// raft.log itself): after a long interval then a short one, the rewrite's goal uses
// the short interval's step, set before the goal, so the extender stops at twice
// the floor past the data, not twice the long interval's step.
TEST(RaftFilesV2, WithNoSpareTheGoalUsesTheStepOfTheIntervalJustEnded) {
  auto o = fresh("v2_step_nospare");
  o.fsync = false;
  o.rename_over = true;
  o.log_step = 1u << 20;
  Store s(o);
  (void)s.load();
  s.start([] {});
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  std::vector<raft::Entry> log;
  raft::Index i = 0;
  auto interval_then_rewrite = [&](int n) {
    for (int k = 0; k < n; ++k) {
      ++i;
      log.push_back({1, i, std::string(1008, 'q')});
      s.append(log, log.size() - 1, i);
    }
    log.erase(log.begin(), log.end() - 2);
    s.save_snapshot(i - 2, 1, "image");
    s.replace_log(i - 2, 1, log);
  };
  interval_then_rewrite(600);  // 600 KiB
  EXPECT_EQ(s.step(), 600u * 1024u);
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  EXPECT_FALSE(s.spare_ready()) << "no spare file in this mode";
  interval_then_rewrite(8);  // 8 KiB
  EXPECT_EQ(s.step(), Store::kMinStep);
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  EXPECT_LE(s.file_size(),
            raft::round_up(s.data_end() + 2 * Store::kMinStep, 4096) + Store::kRewriteRoom)
      << "the goal is twice the new step past the data, not twice 600 KiB";
  s.stop();
}

// The rewrite's hand-off to the extender (the old raft.log to close, then a wake)
// is timed in its open part, after the new file is open (490435f). Each half
// sleeps 100 ms in the hook during the rewrite, so the open part grows by at
// least 200 ms; moving either half (or both) after the open lap takes 100 ms or
// more out of it, which the open part's own work does not make up.
TEST(RaftFilesV2, TheRewritesHandOffToTheExtenderIsInItsOpenPart) {
  auto o = fresh("v2_rewrite_handoff");
  o.fsync = true;
  std::atomic<int> closes{0}, wakes{0};
  std::atomic<bool> slow{false};
  o.handoff_hook = [&](const char* half) {
    if (!slow.load()) return;
    (std::string(half) == "close" ? closes : wakes).fetch_add(1);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  };
  Store s(o);
  (void)s.load();
  s.start([] {});
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  const auto& open = s.rewrite_profile()->part(raft::RewritePart::Open);
  const uint64_t open0 = open.sum_ns();
  slow.store(true);
  s.replace_log(0, 0, entries(1, 1, 3));
  slow.store(false);
  EXPECT_EQ(closes.load(), 1) << "one old raft.log handed over per rewrite";
  EXPECT_GE(wakes.load(), 1) << "and a wake";
  EXPECT_GE(open.sum_ns() - open0, 200'000'000u) << "both halves are in the open part";
  s.stop();
}

// The spare file: once the live file has its room, the extender writes
// raft.log.spare (zeros, synced with fsync) under no lock the loop takes. A
// rewrite fills it with the data (one fdatasync, as its blocks and size were
// synced when it was made, and the directory fsync of the rename) and renames
// it into place; the extender then makes the next one. A spare left by a stop
// is removed at load and nothing reads it.
TEST(RaftFilesV2, ARewriteFillsTheSpareFileAndTheExtenderMakesTheNext) {
  auto o = fresh("v2_spare");
  o.fsync = true;
  Recorder rec;
  o.io_trace = [&](const Store::IoTrace& e) { rec.add(e); };
  const std::string spare = o.dir + "/raft.log.spare";
  write_file(spare, "left by a stop");
  write_file(spare + ".tmp", "a spare being made at a stop");
  {
    Store s(o);
    (void)s.load();
    EXPECT_FALSE(std::filesystem::exists(spare)) << "load removes a spare it did not make";
    EXPECT_FALSE(std::filesystem::exists(spare + ".tmp")) << "and one half made";
    s.start([] {});
    ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
    const uint64_t spare_size = size_of(spare);
    EXPECT_GE(spare_size, s.file_size()) << "the spare is made to the rewrite's goal";
    EXPECT_TRUE(raft::all_zero(read_file(spare).data(), spare_size));
    const uint64_t ext0 = s.sync_stats()->extensions.count();
    const Syncs t0 = Syncs::now();
    const auto log = entries(1, 1, 3);
    s.replace_log(0, 0, log);
    // The extender makes the next spare (one fsync, its blocks and size) as soon
    // as the rewrite returns, so the count is read once it is ready (an ASan
    // runner read 3 right after the call, offload 51315999685).
    ASSERT_TRUE(soon([&] { return s.spare_ready(); })) << "the next spare";
    const Syncs d = Syncs::now() - t0;
    EXPECT_EQ(d.data, 1u) << "the rewrite's data only";
    EXPECT_EQ(d.dir, 1u) << "the rename";
    EXPECT_EQ(d.all, 3u) << "those two and the next spare's fsync";
    EXPECT_EQ(size_of(o.dir + "/raft.log"), spare_size);
    EXPECT_EQ(s.file_size(), spare_size);
    const auto rw = rec.all();
    const auto last = std::find_if(rw.rbegin(), rw.rend(),
                                   [](const Store::IoTrace& e) { return e.kind == Kind::Rewrite; });
    ASSERT_NE(last, rw.rend());
    EXPECT_EQ(last->len, last->offset) << "no zeros on the loop";
    EXPECT_EQ(s.sync_stats()->extensions.count(), ext0) << "the spare covered the goal";
    s.stop();
  }
  Store b(o);
  const auto ps = b.load();
  ASSERT_EQ(ps.log.size(), 3u);
  EXPECT_EQ(ps.log.back().payload, entries(1, 1, 3).back().payload);
  EXPECT_FALSE(std::filesystem::exists(spare));
}

// Open descriptors of this process (the listing's own included, the same each time).
std::size_t open_fds() {
  std::size_t n = 0;
  for ([[maybe_unused]] const auto& e : std::filesystem::directory_iterator("/dev/fd")) ++n;
  return n;
}

// A rewrite leaves the replaced raft.log open and the extender closes it, after
// the new file took the name: the last reference to the old file is what frees
// its preallocated blocks on ext4, and inside rename() on the loop that cost
// 0.5 ms a rewrite with --raft-fsync (PR 163's split diagnostic). Nothing leaks:
// descriptors a stop finds still queued are closed by stop().
TEST(RaftFilesV2, TheExtenderClosesTheReplacedLogAfterTheRename) {
  auto o = fresh("v2_close_old_off_loop");
  o.fsync = true;
  std::mutex mu;
  std::vector<std::pair<Kind, std::thread::id>> ev;
  o.io_trace = [&](const Store::IoTrace& e) {
    std::lock_guard<std::mutex> g(mu);
    ev.emplace_back(e.kind, std::this_thread::get_id());
  };
  const auto closed = [&] {
    std::lock_guard<std::mutex> g(mu);
    return std::count_if(ev.begin(), ev.end(),
                         [](const auto& e) { return e.first == Kind::CloseOld; });
  };
  const std::size_t fds0 = open_fds();
  {
    Store s(o);
    (void)s.load();
    s.start([] {});
    ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
    const std::size_t fds1 = open_fds();
    for (int i = 1; i <= 4; ++i) {
      s.replace_log(0, 0, entries(1, 1, static_cast<raft::Index>(2 + i)));
      ASSERT_TRUE(soon([&] { return closed() == i; })) << i;
      ASSERT_TRUE(soon([&] { return s.spare_ready(); })) << i;
    }
    EXPECT_EQ(open_fds(), fds1) << "every replaced raft.log closed";
    {
      std::lock_guard<std::mutex> g(mu);
      Kind before = Kind::AppendAsk;
      for (const auto& [k, tid] : ev) {
        if (k != Kind::CloseOld) {
          before = k;
          continue;
        }
        EXPECT_NE(tid, std::this_thread::get_id()) << "closed on the loop";
        EXPECT_NE(before, Kind::AppendAsk) << "a close before any rewrite";
      }
    }
    s.replace_log(0, 0, entries(1, 1, 8));  // and one that stop() may find queued
    s.stop();
  }
  EXPECT_EQ(open_fds(), fds0) << "the store closed everything it opened";
  Store b(o);
  EXPECT_EQ(b.load().log.size(), 8u);
}

// --raft-rename-over without --raft-fsync makes no spare: its rewrite renames the
// new file over raft.log, and on ext4 such a rename starts writeback of the new
// file inside rename(), so a spare's unsynced megabytes would be flushed on the
// loop (documented ext4 behaviour; not measured here). The rewrite writes the
// data and one step, and the extender grows the live file to the goal instead.
TEST(RaftFilesV2, RenameOverWithoutFsyncMakesNoSpare) {
  auto o = fresh("v2_rename_over_no_spare");
  o.rename_over = true;
  Recorder rec;
  o.io_trace = [&](const Store::IoTrace& e) { rec.add(e); };
  const std::string spare = o.dir + "/raft.log.spare";
  Store s(o);
  (void)s.load();
  s.start([] {});
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  s.replace_log(0, 0, entries(1, 1, 3));
  ASSERT_TRUE(soon([&] { return s.preallocated(); })) << "the extender grows the live file";
  EXPECT_FALSE(s.spare_ready());
  EXPECT_FALSE(std::filesystem::exists(spare));
  EXPECT_EQ(rec.count(Kind::SpareBegin), 0u);
  const auto rw = rec.all();
  const auto last = std::find_if(rw.rbegin(), rw.rend(),
                                 [](const Store::IoTrace& e) { return e.kind == Kind::Rewrite; });
  ASSERT_NE(last, rw.rend());
  EXPECT_EQ(last->len, raft::round_up(last->offset + o.log_step, 4096))
      << "the data and one step, as with no spare ready";
  s.stop();
  Store b(o);
  EXPECT_EQ(b.load().log.size(), 3u);
}

// ---- kill points -------------------------------------------------------------------

// A store with the kill point set runs `run` in a forked child, which must
// abort() at that point (a gtest death test re-runs the test body in its child
// and skips the earlier death statements, so checks of what they left would
// fail there). Returns the child's stderr; fails unless the child died of
// SIGABRT. Nothing else runs in this process meanwhile: no store is open.
std::string killed_at(Store::Options o, const char* point, const std::function<void(Store&)>& run) {
  o.kill_point = point;
  const std::string err = o.dir + ".stderr";
  std::fflush(nullptr);
  const pid_t pid = ::fork();
  if (pid == 0) {
    const int fd = ::open(err.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd >= 0) ::dup2(fd, 2);
    {
      Store s(o);
      (void)s.load();
      run(s);
    }
    ::_exit(0);  // not killed: the parent fails the test
  }
  int status = 0;
  EXPECT_EQ(::waitpid(pid, &status, 0), pid);
  EXPECT_TRUE(WIFSIGNALED(status) && WTERMSIG(status) == SIGABRT)
      << point << ": the child was not killed at its point (status " << status << ")";
  return read_file(err);
}

TEST(RaftFilesV2Kill, AKillAtEachMetaWritePointLoadsTheLastSaveOrTheOneInFlight) {
  for (const char* point : {"meta-before-write:3", "meta-half-slot:3", "meta-before-sync:3"}) {
    for (const bool sync_on : {false, true}) {
      auto o = fresh("v2_kill_meta");
      o.fsync = sync_on;
      const std::string err = killed_at(o, point, [](Store& s) {
        s.save_meta(1, raft::NodeId{0});
        s.save_meta(2, raft::NodeId{1});
        s.save_meta(3, raft::NodeId{2});  // killed here
      });
      EXPECT_NE(err.find("test kill point meta-"), std::string::npos) << err;
      const Saved got = loaded_meta(o);
      EXPECT_TRUE(got.term == 2u || got.term == 3u) << point << " term " << got.term;
      if (std::string(point).rfind("meta-before-write", 0) == 0) {
        EXPECT_EQ(got.term, 2u);
      }
      ASSERT_TRUE(got.vote.has_value());
      EXPECT_EQ(*got.vote, got.term - 1);
      // And it goes on: the next save and load work.
      save_all(o, {{7, std::nullopt}});
      EXPECT_EQ(loaded_meta(o).term, 7u);
    }
  }
}

TEST(RaftFilesV2Kill, AKillAtEachLogWritePointLoadsTheAcknowledgedPrefix) {
  for (const char* point : {"log-header-only:3", "log-half-payload:3", "log-before-sync:3"}) {
    for (const bool sync_on : {false, true}) {
      auto o = fresh("v2_kill_log");
      o.fsync = sync_on;
      const auto all = entries(1, 1, 15, 50);
      const std::string err = killed_at(o, point, [&](Store& s) {
        std::vector<raft::Entry> log(all.begin(), all.begin() + 5);
        s.append(log, 0, 5);
        log.insert(log.end(), all.begin() + 5, all.begin() + 10);
        s.append(log, 5, 10);
        log.insert(log.end(), all.begin() + 10, all.end());
        s.append(log, 10, 15);  // killed here
      });
      EXPECT_NE(err.find("test kill point log-"), std::string::npos) << err;
      {
        Store s(o);
        const auto ps = s.load();
        const bool written = std::string(point).rfind("log-before-sync", 0) == 0;
        ASSERT_EQ(ps.log.size(), written ? 15u : 10u)
            << point;  // a process kill keeps the page cache
        for (std::size_t k = 0; k < ps.log.size(); ++k)
          EXPECT_EQ(ps.log[k].payload, all[k].payload);
        auto log = ps.log;
        log.push_back({2, log.size() + 1, "after"});
        s.append(log, log.size() - 1, log.size());
      }
      Store again(o);
      const auto ps = again.load();
      EXPECT_EQ(ps.log.back().payload, "after") << point;
      EXPECT_FALSE(raft::read_log(o.dir + "/raft.log").torn);
    }
  }
}

TEST(RaftFilesV2Kill, AKillMidExtensionLosesNothingWritten) {
  auto o = fresh("v2_kill_extend");
  o.fsync = true;
  o.log_step = 16 * 1024;
  const auto all = entries(1, 1, 3, 20000);  // each one larger than the headroom left
  const std::string err = killed_at(o, "extend-mid:2", [&](Store& s) {
    std::vector<raft::Entry> log;
    for (std::size_t k = 0; k < all.size(); ++k) {
      log.push_back(all[k]);
      s.append(log, k, k + 1);
    }
  });
  EXPECT_NE(err.find("test kill point extend-mid"), std::string::npos) << err;
  Store s(o);
  const auto ps = s.load();
  ASSERT_GE(ps.log.size(), 1u);
  EXPECT_EQ(ps.log[0].payload, all[0].payload);
  auto log = ps.log;
  log.push_back({1, log.size() + 1, "after"});
  s.append(log, log.size() - 1, log.size());
  Store again(o);
  EXPECT_EQ(again.load().log.back().payload, "after");
}

// ---- v1 conversion, and the old build's refusal ---------------------------------

void write_v1_meta(const std::string& dir, uint64_t term, uint32_t voted) {
  std::string b(12, '\0');
  std::memcpy(b.data(), &term, 8);
  std::memcpy(b.data() + 8, &voted, 4);
  write_file(dir + "/raft.meta", b);
}

// v1 files as an old build left them: meta and log, with or without a base
// header, with or without a torn tail. The new build loads the same state,
// leaves v2 files, converts once, and goes on from there.
TEST(RaftFilesV2, V1FilesConvertAndLoadTheSameState) {
  struct Case {
    raft::Index base;
    bool torn;
  };
  for (const Case c : {Case{0, false}, Case{0, true}, Case{20, false}, Case{20, true}}) {
    for (const bool sync_on : {false, true}) {
      auto o = fresh("v2_convert");
      o.fsync = sync_on;
      const auto es = entries(2, c.base + 1, c.base + 6, 33);
      const std::string log_path = o.dir + "/raft.log";
      ASSERT_TRUE(raft::legacy_v1::write_log_file(log_path, c.base, c.base ? 1 : 0, es, false));
      if (c.torn) {
        FILE* f = std::fopen(log_path.c_str(), "ab");
        raft::legacy_v1::append_entry(f, 3, "torn record");
        std::fclose(f);
        std::filesystem::resize_file(log_path, size_of(log_path) - 4);
      }
      write_v1_meta(o.dir, 5, 2);  // term 5, voted for node 1
      if (c.base) {                // a snapshot at the base, as compaction leaves it
        ASSERT_TRUE(raft::write_snapshot(o.dir + "/raft.snap", {c.base, 1, "image"}, false));
      }
      {
        Store s(o);
        const auto ps = s.load();
        EXPECT_EQ(ps.current_term, 5u);
        ASSERT_TRUE(ps.voted_for.has_value());
        EXPECT_EQ(*ps.voted_for, 1u);
        EXPECT_EQ(ps.snapshot_index, c.base);
        ASSERT_EQ(ps.log.size(), es.size());
        for (std::size_t k = 0; k < es.size(); ++k) {
          EXPECT_EQ(ps.log[k].index, es[k].index);
          EXPECT_EQ(ps.log[k].payload, es[k].payload);
        }
        EXPECT_TRUE(raft::is_log_v2(log_path));
        EXPECT_EQ(size_of(o.dir + "/raft.meta"), raft::kMetaFileBytes);
        EXPECT_EQ(raft::read_meta(o.dir + "/raft.meta").kind, raft::LoadedMeta::Kind::V2);
        EXPECT_FALSE(std::filesystem::exists(log_path + ".tmp"));
        EXPECT_FALSE(std::filesystem::exists(o.dir + "/raft.meta.v2tmp"));
        auto log = ps.log;
        log.push_back({6, c.base + 7, "after"});
        s.append(log, log.size() - 1, c.base + 7);
        s.save_meta(6, std::nullopt);
      }
      const std::string v2_bytes = read_file(log_path);
      Store again(o);
      const auto ps = again.load();
      EXPECT_EQ(ps.current_term, 6u);
      EXPECT_FALSE(ps.voted_for.has_value());
      EXPECT_EQ(ps.log.size(), es.size() + 1);
      EXPECT_EQ(ps.log.back().payload, "after");
      EXPECT_EQ(read_file(log_path), v2_bytes) << "converted once: a v2 file is not rewritten";
    }
  }
}

// A stop between the log's conversion and the meta's leaves a v2 log and a v1
// meta; the next start converts the meta. The kill points at each conversion
// step leave something that loads the same state.
TEST(RaftFilesV2Kill, AKillMidConversionLoadsTheSameStateNextTime) {
  for (const char* point :
       {"convert-log-before-rename", "convert-between", "convert-meta-before-rename"}) {
    auto o = fresh("v2_kill_convert");
    o.fsync = true;
    const auto es = entries(4, 1, 9, 12);
    ASSERT_TRUE(raft::legacy_v1::write_log_file(o.dir + "/raft.log", 0, 0, es, false));
    write_v1_meta(o.dir, 4, 3);
    const std::string err = killed_at(o, point, [](Store&) {});
    EXPECT_NE(err.find(std::string("test kill point ") + point), std::string::npos) << err;
    Store s(o);
    const auto ps = s.load();
    EXPECT_EQ(ps.current_term, 4u) << point;
    ASSERT_TRUE(ps.voted_for.has_value());
    EXPECT_EQ(*ps.voted_for, 2u);
    ASSERT_EQ(ps.log.size(), es.size()) << point;
    EXPECT_EQ(ps.log.back().payload, es.back().payload);
    EXPECT_TRUE(raft::is_log_v2(o.dir + "/raft.log"));
    EXPECT_EQ(raft::read_meta(o.dir + "/raft.meta").kind, raft::LoadedMeta::Kind::V2);
  }
}

// An old build reads raft.log with the v1 reader (frozen here). The v2 header is
// a record with a huge term, length 16 and a checksum that cannot match, with more
// bytes after it: corruption, which makes the old build exit 3 ("raft.log fails
// its checksum ... refusing to start"). With or without entries, padded or not.
TEST(RaftFilesV2, TheV1ReaderOfAnOldBuildRefusesAV2Log) {
  const auto o = fresh("v2_legacy_refuses");
  {
    Store s(o);
    (void)s.load();
    s.append(entries(1, 1, 5), 0, 5);
  }
  for (const std::string& f :
       {o.dir + "/raft.log", std::string(o.dir + "/bare.log"), std::string(o.dir + "/based.log")}) {
    if (f.find("bare") != std::string::npos) write_file(f, raft::encode_log_header(0, 0));
    if (f.find("based") != std::string::npos)
      write_file(f, v2_log(entries(3, 101, 102), 0, 100, 3));
    const raft::legacy_v1::LoadedLog r = raft::legacy_v1::read_log(f);
    EXPECT_TRUE(r.corrupt) << f;
    EXPECT_TRUE(r.entries.empty()) << f;
    EXPECT_EQ(r.good_bytes, 0u) << f;
  }
}

// ---- added with the off-loop preallocation (2026-12-23 addendum) ---------------

std::string from_hex(const std::string& h) {
  std::string b;
  for (std::size_t k = 0; k + 1 < h.size(); k += 2)
    b.push_back(static_cast<char>(std::stoi(h.substr(k, 2), nullptr, 16)));
  return b;
}

// The bytes each encoder writes, fixed here from the layout in DESIGN.md and
// computed by an independent CRC32C (Python, 2026-12-23): one meta slot (seq 5,
// term 9, voted 3), one log header (base 100, base term 7) and one record (term
// 7, "hello"). A change to any field's place, width or checksum changes them.
TEST(RaftFilesV2, GoldenBytes) {
  const std::string slot =
      from_hex("4558524d45544132020000000500000000000000090000000000000003000000fe42d591");
  const std::string header =
      from_hex("4558524c4f47303210000000544250fd0200000064000000000000000700000000000000b0abbc16");
  const std::string record = from_hex("07000000000000000500000087194db568656c6c6f");
  const std::string s = raft::encode_meta_slot({5, 9, 3});
  ASSERT_EQ(s.size(), raft::kMetaSlotBytes);
  EXPECT_EQ(s.substr(0, slot.size()), slot);
  EXPECT_TRUE(raft::all_zero(s.data() + slot.size(), s.size() - slot.size()));
  const std::string h = raft::encode_log_header(100, 7);
  ASSERT_EQ(h.size(), raft::kLogHeaderBytes);
  EXPECT_EQ(h.substr(0, header.size()), header);
  EXPECT_TRUE(raft::all_zero(h.data() + header.size(), h.size() - header.size()));
  std::string r;
  raft::encode_entry(r, 7, "hello");
  EXPECT_EQ(r, record);
  // And the readers take the fixed bytes back.
  const auto o = fresh("v2_golden");
  std::string meta(raft::kMetaFileBytes, '\0');
  meta.replace(raft::kMetaSlotBytes, slot.size(), slot);
  write_meta(o.dir, meta);
  const auto m = raft::read_meta(o.dir + "/raft.meta");
  ASSERT_EQ(m.kind, raft::LoadedMeta::Kind::V2);
  EXPECT_EQ(m.slot_at, 1);
  EXPECT_EQ(m.slot.seq, 5u);
  EXPECT_EQ(m.slot.term, 9u);
  EXPECT_EQ(m.slot.voted, 3u);
  std::string log(raft::kLogHeaderBytes, '\0');
  log.replace(0, header.size(), header);
  log += record;
  log.append(8192, '\0');
  write_file(o.dir + "/raft.log", log);
  const auto l = raft::read_log(o.dir + "/raft.log");
  EXPECT_EQ(l.version, 2);
  EXPECT_EQ(l.base_index, 100u);
  EXPECT_EQ(l.base_term, 7u);
  ASSERT_EQ(l.entries.size(), 1u);
  EXPECT_EQ(l.entries[0].index, 101u);
  EXPECT_EQ(l.entries[0].term, 7u);
  EXPECT_EQ(l.entries[0].payload, "hello");
}

// load() takes the slot of the newest seq as the current one, so the first save
// after a restart goes to the other slot and leaves the newest intact: with the
// newest in slot 0 and with it in slot 1. A kill halfway through that save
// leaves the newest slot's bytes as they were.
TEST(RaftMetaV2, TheFirstSaveAfterARestartLeavesTheNewestSlotIntact) {
  for (const std::size_t newest : {std::size_t{0}, std::size_t{1}}) {
    const auto o = fresh("v2_meta_restart");
    const std::string path = o.dir + "/raft.meta";
    const raft::MetaSlot hi{7, 70, 3}, lo{6, 60, 2};
    write_meta(o.dir, newest == 0 ? meta_file(hi, lo) : meta_file(lo, hi));
    const std::string before = read_file(path);
    {
      Store s(o);
      (void)s.load();
      EXPECT_EQ(s.meta_slot(), static_cast<int>(newest));
      s.save_meta(80, raft::NodeId{0});
      EXPECT_EQ(s.meta_slot(), static_cast<int>(1 - newest));
    }
    const std::string after = read_file(path);
    EXPECT_EQ(after.substr(newest * raft::kMetaSlotBytes, raft::kMetaSlotBytes),
              before.substr(newest * raft::kMetaSlotBytes, raft::kMetaSlotBytes))
        << "newest in slot " << newest;
    raft::MetaSlot w{};
    ASSERT_TRUE(raft::decode_meta_slot(after.data() + (1 - newest) * raft::kMetaSlotBytes, w));
    EXPECT_EQ(w.seq, 8u);
    EXPECT_EQ(w.term, 80u);
    EXPECT_EQ(loaded_meta(o).term, 80u);

    const auto k = fresh("v2_meta_restart_kill");
    write_meta(k.dir, newest == 0 ? meta_file(hi, lo) : meta_file(lo, hi));
    const std::string err =
        killed_at(k, "meta-half-slot", [](Store& s) { s.save_meta(80, raft::NodeId{0}); });
    EXPECT_NE(err.find("test kill point meta-half-slot"), std::string::npos) << err;
    // Half the slot holds its whole 36-byte head: the save in flight loads; and
    // the slot that held the newest before it is untouched.
    const std::string killed = read_file(k.dir + "/raft.meta");
    EXPECT_EQ(killed.substr(newest * raft::kMetaSlotBytes, raft::kMetaSlotBytes),
              before.substr(newest * raft::kMetaSlotBytes, raft::kMetaSlotBytes))
        << "newest in slot " << newest;
    const Saved got = loaded_meta(k);
    EXPECT_EQ(got.term, 80u) << "newest in slot " << newest;
  }
}

// A slot or a log header with a valid checksum over another version was written
// by a newer build: refused, never read as v2 nor skipped as torn.
TEST(RaftMetaV2DeathTest, AnotherVersionWithAValidChecksumRefusesToStart) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const auto other = [](const raft::MetaSlot& m, uint32_t version) {
    std::string b = raft::encode_meta_slot(m);
    std::memcpy(b.data() + 8, &version, 4);
    const uint32_t c = raft::crc32c(b.data(), raft::kMetaCrcAt);
    std::memcpy(b.data() + raft::kMetaCrcAt, &c, 4);
    return b;
  };
  const auto a = fresh("v2_meta_v3_alone");
  std::string f(raft::kMetaFileBytes, '\0');
  f.replace(0, raft::kMetaSlotBytes, other({7, 70, 1}, 3));
  write_meta(a.dir, f);
  EXPECT_EXIT(
      {
        Store s(a);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.meta is damaged \\(slot 0 was written as version 3");
  const auto b = fresh("v2_meta_v3_beside");
  f = meta_file(raft::MetaSlot{5, 50, 1}, std::nullopt);
  f.replace(raft::kMetaSlotBytes, raft::kMetaSlotBytes, other({6, 60, 1}, 3));
  write_meta(b.dir, f);
  EXPECT_EXIT(
      {
        Store s(b);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.meta is damaged \\(slot 1 was written as version 3");
  const auto c = fresh("v2_log_v3");
  std::string h = v2_log(entries(1, 1, 3), 65536);
  const uint32_t three = 3;
  std::memcpy(h.data() + 16, &three, 4);
  const uint32_t hc = raft::crc32c(h.data(), raft::kLogHeaderCrcAt);
  std::memcpy(h.data() + raft::kLogHeaderCrcAt, &hc, 4);
  write_file(c.dir + "/raft.log", h);
  EXPECT_TRUE(raft::read_log(c.dir + "/raft.log").bad_header);
  EXPECT_EXIT(
      {
        Store s(c);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.log has a v2 header that fails its checks");
}

// v1 wrote raft.meta as exactly 12 bytes and v2 as 8192: any other size is
// damage, refused (exit 3), never read as a term.
TEST(RaftMetaV2DeathTest, AMetaOfAnyOtherSizeRefusesToStart) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  for (const std::size_t size : {std::size_t{0}, std::size_t{4}, std::size_t{11}, std::size_t{13},
                                 std::size_t{100}, std::size_t{8191}, std::size_t{8193}}) {
    const auto o = fresh("v2_meta_size");
    std::string f = meta_file(raft::MetaSlot{5, 50, 1}, std::nullopt);
    f.resize(size, '\0');
    write_meta(o.dir, f);
    EXPECT_EXIT(
        {
          Store s(o);
          (void)s.load();
        },
        ::testing::ExitedWithCode(3),
        "raft.meta is damaged \\(it is " + std::to_string(size) + " bytes, not 12")
        << size;
  }
}

// A bad record in the middle with a valid record after it is corruption whatever
// its len says: a len past the end of the file, a high bit flipped, a len that
// fits and swallows the later records into zeros, or a header of term 0, len 0
// and a nonzero crc (not the all-zero end of the data). The same damage in the
// last record, with nothing valid after it, is a torn write.
TEST(RaftLogV2DeathTest, ADamagedLenInAMiddleRecordIsCorruption) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const auto es = entries(1, 1, 5, 20);
  const uint64_t second = raft::kLogHeaderBytes + 16 + es[0].payload.size();
  const uint64_t last = raft::log_data_end(es) - 16 - es[4].payload.size();
  struct Damage {
    const char* name;
    std::function<void(std::string&, uint64_t)> apply;
  };
  const auto set_len = [](std::string& b, uint64_t at, uint32_t n) {
    std::memcpy(b.data() + at + 8, &n, 4);
  };
  const std::vector<Damage> damages = {
      {"huge len", [&](std::string& b, uint64_t at) { set_len(b, at, 0xFFFFFFFFu); }},
      {"high bit",
       [&](std::string& b, uint64_t at) {
         uint32_t n = 0;
         std::memcpy(&n, b.data() + at + 8, 4);
         set_len(b, at, n ^ 0x80000000u);
       }},
      {"swallowing len", [&](std::string& b, uint64_t at) { set_len(b, at, 40000); }},
      {"term 0 len 0 crc 1",
       [&](std::string& b, uint64_t at) {
         const std::string h = from_hex("0000000000000000000000000100000000");
         b.replace(at, 16, h.substr(0, 16));
       }},
  };
  for (const auto& d : damages) {
    const auto o = fresh("v2_log_mid_len");
    std::string b = v2_log(es, 65536);
    d.apply(b, second);
    write_file(o.dir + "/raft.log", b);
    const raft::LoadedLog r = raft::read_log(o.dir + "/raft.log");
    EXPECT_TRUE(r.corrupt) << d.name;
    EXPECT_FALSE(r.torn) << d.name;
    EXPECT_EQ(r.entries.size(), 1u) << d.name;
    EXPECT_EXIT(
        {
          Store s(o);
          (void)s.load();
        },
        ::testing::ExitedWithCode(3), "raft.log fails its checksum after 1 good entries")
        << d.name;
    // Its payload stays outside a len-0 region: not a tear's shape, so no torn case.
    if (std::string(d.name) == "term 0 len 0 crc 1") continue;
    std::string t = v2_log(es, 65536);
    d.apply(t, last);
    write_file(o.dir + "/raft.log", t);
    const raft::LoadedLog lr = raft::read_log(o.dir + "/raft.log");
    EXPECT_TRUE(lr.torn) << d.name << " in the last record";
    EXPECT_FALSE(lr.corrupt) << d.name << " in the last record";
    EXPECT_EQ(lr.entries.size(), 4u) << d.name << " in the last record";
  }
}

// Departure 4 (min(len, bytes left)): a record cut short by the end of the file,
// mid-header or mid-payload, after a real kill at that write point. It loads as
// torn, the bytes are zeroed, and appends go on.
TEST(RaftFilesV2Kill, ARecordCutShortAtTheEndOfTheFileIsTornAndZeroed) {
  struct Cut {
    const char* point;
    uint64_t keep;  // bytes of the record left before the end of the file
  };
  const auto all = entries(1, 1, 15, 50);
  const std::vector<raft::Entry> ten(all.begin(), all.begin() + 10);
  const uint64_t start = raft::log_data_end(ten);
  for (const Cut c : {Cut{"log-header-only:3", 8}, Cut{"log-half-payload:3", 16 + 10}}) {
    auto o = fresh("v2_kill_cut");
    o.fsync = true;
    const std::string err = killed_at(o, c.point, [&](Store& s) {
      std::vector<raft::Entry> log(all.begin(), all.begin() + 5);
      s.append(log, 0, 5);
      log.insert(log.end(), all.begin() + 5, all.begin() + 10);
      s.append(log, 5, 10);
      log.insert(log.end(), all.begin() + 10, all.end());
      s.append(log, 10, 15);  // killed here
    });
    EXPECT_NE(err.find("test kill point log-"), std::string::npos) << err;
    const std::string path = o.dir + "/raft.log";
    const std::string killed = read_file(path);
    ASSERT_GT(killed.size(), start + c.keep);
    EXPECT_FALSE(raft::all_zero(killed.data() + start, c.keep)) << c.point << ": the kill wrote it";
    std::filesystem::resize_file(path, start + c.keep);  // the file ends inside the record
    const raft::LoadedLog r = raft::read_log(path);
    EXPECT_TRUE(r.torn) << c.point;
    EXPECT_FALSE(r.corrupt) << c.point;
    ASSERT_EQ(r.entries.size(), 10u) << c.point;
    {
      Store s(o);
      const auto ps = s.load();
      ASSERT_EQ(ps.log.size(), 10u) << c.point;
      const std::string zeroed = read_file(path);
      EXPECT_GT(zeroed.size(), start + c.keep) << "extended past the cut";
      EXPECT_TRUE(raft::all_zero(zeroed.data() + start, zeroed.size() - start)) << c.point;
      auto log = ps.log;
      log.push_back({2, 11, "after"});
      s.append(log, 10, 11);
    }
    Store again(o);
    const auto ps = again.load();
    ASSERT_EQ(ps.log.size(), 11u) << c.point;
    EXPECT_EQ(ps.log.back().payload, "after");
    EXPECT_FALSE(raft::read_log(path).torn);
  }
}

// A new replica writes raft.log before raft.meta: a stop between the two leaves
// a v2 log and no meta, which an old build refuses (its v1 reader finds the v2
// header corrupt) before it writes any Raft state, and the new build loads.
// Never a v2 raft.meta alone, which an old build would read as a term.
TEST(RaftFilesV2Kill, ANewReplicaCreatesTheLogBeforeTheMeta) {
  auto o = fresh("v2_create_order");
  o.fsync = true;
  const std::string err = killed_at(o, "create-between", [](Store&) {});
  EXPECT_NE(err.find("test kill point create-between"), std::string::npos) << err;
  EXPECT_TRUE(raft::is_log_v2(o.dir + "/raft.log"));
  EXPECT_FALSE(std::filesystem::exists(o.dir + "/raft.meta"));
  const raft::legacy_v1::LoadedLog old = raft::legacy_v1::read_log(o.dir + "/raft.log");
  EXPECT_TRUE(old.corrupt) << "an old build exits 3 on this dir";
  Store s(o);
  const auto ps = s.load();
  EXPECT_EQ(ps.current_term, 0u);
  EXPECT_TRUE(ps.log.empty());
  EXPECT_EQ(raft::read_meta(o.dir + "/raft.meta").kind, raft::LoadedMeta::Kind::V2);
}

// A conversion load with fsync syncs each new file once and its directory once
// (the log, then the meta), then the start-up syncs (a full fsync of the log, an
// fdatasync of the meta). Without fsync it syncs nothing.
TEST(RaftFilesV2, AConversionLoadSyncsEachNewFileAndItsDirectoryOnce) {
  for (const bool sync_on : {true, false}) {
    auto o = fresh("v2_convert_syncs");
    o.fsync = sync_on;
    const auto es = entries(2, 1, 6, 33);
    ASSERT_TRUE(raft::legacy_v1::write_log_file(o.dir + "/raft.log", 0, 0, es, false));
    write_v1_meta(o.dir, 5, 2);
    const Syncs t0 = Syncs::now();
    {
      Store s(o);
      (void)s.load();
    }
    const Syncs d = Syncs::now() - t0;
    EXPECT_EQ(d.all, sync_on ? 6u : 0u);   // 2 files + 2 dirs + the 2 start-up syncs
    EXPECT_EQ(d.data, sync_on ? 1u : 0u);  // the meta's start-up fdatasync
    EXPECT_EQ(d.dir, sync_on ? 2u : 0u);
  }
}

// Every byte of the preallocated file is written (an extension writes zeros,
// never ftruncate or fallocate): the blocks allocated cover the file, and on
// Linux there is no hole (SEEK_HOLE) and no unwritten extent (FIEMAP). Checked on
// filesystems that store written zeros as written (ext4, xfs, tmpfs, overlay,
// APFS, HFS+); skipped on any other (btrfs and ZFS can compress them away).
#ifdef __linux__
std::string fs_kind(const std::string& path, bool& extents) {
  struct statfs fs{};
  extents = false;
  if (::statfs(path.c_str(), &fs) != 0) return "";
  switch (static_cast<unsigned long>(fs.f_type)) {
    case 0xEF53:
      extents = true;
      return "ext4";
    case 0x58465342:
      extents = true;
      return "xfs";
    case 0x01021994:
      return "tmpfs";
    case 0x794C7630:
      return "overlay";
    default:
      return "";
  }
}
// The first unwritten or hole-backed byte below `size`, by FIEMAP; size if none.
uint64_t first_unwritten(int fd, uint64_t size) {
  constexpr unsigned kExtents = 256;
  std::vector<char> buf(sizeof(struct fiemap) + kExtents * sizeof(struct fiemap_extent));
  uint64_t covered = 0;
  for (;;) {
    auto* fm = reinterpret_cast<struct fiemap*>(buf.data());
    std::memset(buf.data(), 0, buf.size());
    fm->fm_start = covered;
    fm->fm_length = size - covered;
    fm->fm_flags = FIEMAP_FLAG_SYNC;
    fm->fm_extent_count = kExtents;
    if (::ioctl(fd, FS_IOC_FIEMAP, fm) != 0 || fm->fm_mapped_extents == 0) return covered;
    for (unsigned k = 0; k < fm->fm_mapped_extents; ++k) {
      const auto& e = fm->fm_extents[k];
      if (e.fe_logical > covered) return covered;  // a hole
      if (e.fe_flags & FIEMAP_EXTENT_UNWRITTEN) return e.fe_logical;
      covered = e.fe_logical + e.fe_length;
      if (covered >= size || (e.fe_flags & FIEMAP_EXTENT_LAST))
        return covered < size ? covered : size;
    }
  }
}
#else
std::string fs_kind(const std::string& path, bool& extents) {
  struct statfs fs{};
  extents = false;
  if (::statfs(path.c_str(), &fs) != 0) return "";
  const std::string name = fs.f_fstypename;
  return name == "apfs" || name == "hfs" ? name : "";
}
#endif

TEST(RaftFilesV2, ExtensionsWriteEveryByteOfThePreallocation) {
  auto o = fresh("v2_written");
  o.fsync = true;
  bool extents = false;
  const std::string kind = fs_kind(o.dir, extents);
  if (kind.empty()) GTEST_SKIP() << "not a filesystem that keeps written zeros (" << o.dir << ")";
  const std::string path = o.dir + "/raft.log";
  uint64_t end = 0, exts = 0;
  {
    Store s(o);
    (void)s.load();
    s.start([] {});
    std::vector<raft::Entry> log;
    for (raft::Index i = 1; i <= 300; ++i) {  // 300 x 1 KiB: past several 64 KiB steps
      log.push_back({1, i, std::string(1008, 'w')});
      s.append(log, log.size() - 1, i);
    }
    ASSERT_TRUE(soon([&] { return s.preallocated(); }));
    end = s.durable_end();
    exts = s.sync_stats()->extensions.count();
    s.stop();
  }
  EXPECT_GE(exts, 3u);
  struct stat st{};
  ASSERT_EQ(::stat(path.c_str(), &st), 0);
  EXPECT_EQ(static_cast<uint64_t>(st.st_size), end);
  EXPECT_GE(static_cast<uint64_t>(st.st_blocks) * 512, end) << kind << ": blocks missing (sparse?)";
#ifdef __linux__
  const int fd = ::open(path.c_str(), O_RDONLY);
  ASSERT_GE(fd, 0);
  EXPECT_EQ(static_cast<uint64_t>(::lseek(fd, 0, SEEK_HOLE)), end) << kind << ": a hole";
  if (extents) {
    EXPECT_EQ(first_unwritten(fd, end), end) << kind << ": an unwritten extent or a hole";
  }
  ::close(fd);
#endif
}

// The LogSyncer (--raft-fsync-async) syncs under the append lock shared while
// the extender takes it exclusively: appends from this thread (the loop), syncs
// on the syncer's, extensions on the extender's, all at once. Every entry ends
// durable. Run under TSan in CI (the RaftFilesV2* filter).
TEST(RaftFilesV2, TheSyncerRunsBesideExtensions) {
  auto o = fresh("v2_syncer_extend");
  o.fsync = o.fsync_async = true;
  o.log_step = 16 * 1024;
  o.extend_delay_ms = 2;  // a long extension, which a sync without the lock would overlap
  Recorder rec;
  o.io_trace = [&](const Store::IoTrace& e) { rec.add(e); };
  Store s(o);
  (void)s.load();
  s.start([] {});
  std::vector<raft::Entry> log;
  for (raft::Index i = 1; i <= 400; ++i) {  // 400 x 512 B: a dozen 16 KiB steps
    log.push_back({1, i, std::string(496, static_cast<char>('a' + i % 26))});
    s.append(log, log.size() - 1, i);
  }
  ASSERT_TRUE(soon([&] { return s.durable_index() == 400; }));
  EXPECT_GE(s.sync_stats()->extensions.count(), 5u);
  s.stop();
  // Both traced inside their lock (exclusive, shared): no sync span may hold an
  // extension's begin, nor an extension span a sync's.
  int syncing = 0, syncs = 0;
  bool extending = false;
  for (const auto& e : rec.all()) {
    if (e.kind == Kind::SyncBegin) {
      EXPECT_FALSE(extending) << "a sync began inside an extension";
      ++syncing;
      ++syncs;
    } else if (e.kind == Kind::SyncEnd) {
      --syncing;
    } else if (e.kind == Kind::ExtendBegin) {
      EXPECT_EQ(syncing, 0) << "an extension began inside a sync";
      extending = true;
    } else if (e.kind == Kind::ExtendEnd) {
      extending = false;
    }
  }
  EXPECT_GE(syncs, 5);
  Store again(o);
  const auto ps = again.load();
  ASSERT_EQ(ps.log.size(), 400u);
  EXPECT_EQ(ps.log.back().payload, log.back().payload);
}

// ---- Verifier 2's findings on 468b903 ------------------------------------------

// The race Verifier 2 found (offload 51343619765, 1 in 300 under load): the loop
// took the spare (then a bare flag set false) and filled it, while the extender,
// seeing "no spare", opened raft.log.spare with O_TRUNC and zero-filled it, the
// file the loop then renamed to raft.log: a 0-byte or all-zero log. Here the
// extender is held just before its check until the loop has taken and filled the
// spare, then let go while the loop waits before the rename: it must leave that
// file alone (the spare is Taken; a new one is built under raft.log.spare.tmp
// only from None).
TEST(RaftFilesV2, TheExtenderNeverTouchesASpareARewriteHasTaken) {
  auto o = fresh("v2_spare_taken");
  o.fsync = true;
  std::mutex mu;
  std::condition_variable cv;
  bool hold = false, held = false, go = false, at_fill = false;
  int spare_ends = 0;
  o.io_trace = [&](const Store::IoTrace& e) {
    if (e.kind != Kind::SpareEnd) return;
    std::lock_guard<std::mutex> g(mu);
    ++spare_ends;
    cv.notify_all();
  };
  o.test_point = [&](const char* name) {
    std::unique_lock<std::mutex> lk(mu);
    if (std::strcmp(name, "spare-check") == 0 && hold) {
      hold = false;
      held = true;
      cv.notify_all();
      cv.wait(lk, [&] { return go; });
    } else if (std::strcmp(name, "spare-filled") == 0 && at_fill) {
      at_fill = false;
      const int ends = spare_ends;
      go = true;  // the extender runs its check now, with the spare taken and filled
      cv.notify_all();
      // What an extender that took this for "no spare" did next: a whole spare
      // (zeros written over this file, or a new one renamed over its name).
      cv.wait_for(lk, std::chrono::milliseconds(300), [&] { return spare_ends > ends; });
    }
  };
  const auto log = entries(4, 1, 6, 100);
  {
    Store s(o);
    (void)s.load();
    s.start([] {});
    ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
    {
      std::lock_guard<std::mutex> g(mu);
      hold = at_fill = true;
    }
    s.nudge_extender();
    {
      std::unique_lock<std::mutex> lk(mu);
      ASSERT_TRUE(cv.wait_for(lk, std::chrono::seconds(10), [&] { return held; }));
    }
    s.replace_log(0, 0, log);
    {
      std::lock_guard<std::mutex> g(mu);
      EXPECT_TRUE(go) << "the rewrite took the spare";
    }
    ASSERT_TRUE(soon([&] { return s.spare_ready(); })) << "the next spare, made from None";
    s.stop();
  }
  const raft::LoadedLog r = raft::read_log(o.dir + "/raft.log");
  EXPECT_EQ(r.version, 2);
  EXPECT_FALSE(r.bad_header);
  EXPECT_FALSE(r.corrupt);
  ASSERT_EQ(r.entries.size(), log.size()) << "raft.log destroyed under the rewrite";
  EXPECT_EQ(r.entries.back().payload, log.back().payload);
  EXPECT_FALSE(std::filesystem::exists(o.dir + "/raft.log.spare.tmp"));
}

// Defence in depth: this build never leaves a v2 raft.meta beside a raft.log that
// is not v2 (the log is created and converted first), so a 0-byte or all-zero
// log there (what the race left) is refused, not converted as an empty v1 log.
TEST(RaftFilesV2DeathTest, AV2MetaBesideAnEmptyOrZeroLogRefusesToStart) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  for (const std::size_t zeros : {std::size_t{0}, std::size_t{12}, std::size_t{1} << 20}) {
    auto o = fresh("v2_meta_zero_log");
    save_all(o, {{3, 1}});
    write_file(o.dir + "/raft.log", std::string(zeros, '\0'));
    Store s(o);
    EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3),
                "raft.meta is v2 but raft.log \\(" + std::to_string(zeros) + " bytes\\) is not")
        << zeros;
  }
}

// No raft.log at all beside a v2 meta (the log deleted by hand; no build leaves it):
// refused too, exit 3. Loading it would start an empty log under the saved term and
// silently drop entries a quorum may have counted (a missing file reads as version
// 0). Until de408c2 this case loaded the meta and created an empty log.
TEST(RaftFilesV2DeathTest, AV2MetaWithNoLogRefusesToStart) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  auto o = fresh("v2_meta_no_log");
  save_all(o, {{3, 1}});
  ASSERT_TRUE(std::filesystem::remove(o.dir + "/raft.log"));
  Store s(o);
  EXPECT_EXIT((void)s.load(), ::testing::ExitedWithCode(3),
              "raft.meta is v2 but raft.log is missing; refusing to start");
}

// A rewrite while the extender is still building the spare (state Building) writes
// its own zeros and leaves the spare alone: only a Ready spare is taken. The first
// rewrite takes a Ready spare; the extender is then held inside the SpareBegin trace
// of the next build (after its state check, with the last spare's size still set)
// while the loop rewrites again.
TEST(RaftFilesV2, ARewriteDuringASpareBuildDoesNotTakeIt) {
  auto o = fresh("v2_spare_building");
  o.fsync = true;
  std::mutex mu;
  std::condition_variable cv;
  bool hold = false, held = false, go = false;
  std::vector<Store::IoTrace> rewrites;
  o.io_trace = [&](const Store::IoTrace& e) {
    std::unique_lock<std::mutex> lk(mu);
    if (e.kind == Kind::Rewrite) rewrites.push_back(e);
    if (e.kind != Kind::SpareBegin || !hold) return;
    hold = false;
    held = true;
    cv.notify_all();
    cv.wait(lk, [&] { return go; });
  };
  const auto log = entries(4, 1, 6, 100);
  {
    Store s(o);
    (void)s.load();
    s.start([] {});
    ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
    {
      std::lock_guard<std::mutex> g(mu);
      hold = true;  // the next build, which this rewrite's taking of the spare starts
    }
    s.replace_log(0, 0, entries(4, 1, 3, 100));
    {
      std::unique_lock<std::mutex> lk(mu);
      ASSERT_TRUE(cv.wait_for(lk, std::chrono::seconds(10), [&] { return held; }));
    }
    EXPECT_FALSE(s.spare_ready());
    s.replace_log(0, 0, log);
    {
      std::lock_guard<std::mutex> g(mu);
      go = true;
      cv.notify_all();
      ASSERT_EQ(rewrites.size(), 2u);
      // Rewrite's offset is the data end and its len what the loop wrote: past the
      // data end means it wrote its own zeros, so it took no spare. (A rewrite that
      // took the spare in Building would open a raft.log.spare not there yet.)
      EXPECT_GT(rewrites[1].len, rewrites[1].offset) << "the rewrite took a spare in Building";
    }
    ASSERT_TRUE(soon([&] { return s.spare_ready(); })) << "the build finishes as a spare";
    s.stop();
  }
  const raft::LoadedLog r = raft::read_log(o.dir + "/raft.log");
  EXPECT_EQ(r.version, 2);
  EXPECT_FALSE(r.corrupt);
  ASSERT_EQ(r.entries.size(), log.size());
  EXPECT_EQ(r.entries.back().payload, log.back().payload);
}

// The conversion's meta keeps the vote: loaded again with no save in between
// (a save would write a new slot and hide a dropped vote). Node 0 too, whose
// votedFor + 1 is 1.
TEST(RaftFilesV2, AConvertedVoteLoadsAgainWithNoSaveInBetween) {
  for (const uint32_t voted : {0u, 1u, 3u}) {  // votedFor + 1: none, node 0, node 2
    auto o = fresh("v2_convert_vote");
    ASSERT_TRUE(
        raft::legacy_v1::write_log_file(o.dir + "/raft.log", 0, 0, entries(7, 1, 2), false));
    write_v1_meta(o.dir, 7, voted);
    for (int load = 0; load < 2; ++load) {  // the converting load, then a plain one
      Store s(o);
      const auto ps = s.load();
      EXPECT_EQ(ps.current_term, 7u) << voted << " " << load;
      if (voted == 0) {
        EXPECT_FALSE(ps.voted_for.has_value()) << load;
      } else {
        ASSERT_TRUE(ps.voted_for.has_value()) << voted << " " << load;
        EXPECT_EQ(*ps.voted_for, voted - 1) << load;
      }
    }
    const raft::LoadedMeta m = raft::read_meta(o.dir + "/raft.meta");
    EXPECT_EQ(m.kind, raft::LoadedMeta::Kind::V2);
    EXPECT_EQ(m.slot.voted, voted);
  }
}

// The frame search behind a bad last record (raft_log.h, kFrameSearchBytes):
// candidate frames are checksummed until 64 MiB of them have been tried, and a
// search that long counts as a find (corrupt, exit 3), not as a tear. Under the
// limit with no valid frame it is a tear. A valid frame with a lower term
// than the last good record is no find either (a stale record in old bytes).
TEST(RaftLogV2, TheFrameSearchBehindABadRecordStopsAt64MiB) {
  const auto o = fresh("v2_frame_search");
  const std::string path = o.dir + "/raft.log";
  const auto es = entries(2, 1, 3, 20);
  const auto with_candidate = [&](uint32_t n, bool lower_term_frame) {
    std::string b = raft::encode_log_header(0, 0);
    for (const auto& e : es) raft::encode_entry(b, e.term, e.payload);
    const uint64_t bad = b.size();
    // A bad last record whose len runs past the end of the file: torn by the
    // region rule, unless the search finds a frame inside it.
    const uint64_t term = 2;
    const uint32_t len = 0xFFFFFF00u, crc = 1;
    b.append(reinterpret_cast<const char*>(&term), 8);
    b.append(reinterpret_cast<const char*>(&len), 4);
    b.append(reinterpret_cast<const char*>(&crc), 4);
    b.append(64, '\0');
    if (lower_term_frame) raft::encode_entry(b, 1, "an older record, valid but of term 1");
    b.append(64, '\0');
    const uint32_t wrong = 0xDEADBEEF;  // a candidate of term 2 whose checksum fails
    b.append(reinterpret_cast<const char*>(&term), 8);
    b.append(reinterpret_cast<const char*>(&n), 4);
    b.append(reinterpret_cast<const char*>(&wrong), 4);
    b.append(n, '\0');  // its payload: zeros, within the file
    b.append(4096, '\0');
    write_file(path, b);
    return bad;
  };
  {
    // 48 MiB in this candidate, about 6 MiB more in the shifted bytes before it
    // (offsets inside the headers and the term-1 record that read as frames).
    const uint64_t bad = with_candidate((48u << 20), true);
    const raft::LoadedLog r = raft::read_log(path);
    EXPECT_TRUE(r.torn) << "under 64 MiB tried, nothing valid of term 2 or more: a tear";
    EXPECT_FALSE(r.corrupt);
    EXPECT_EQ(r.entries.size(), es.size());
    EXPECT_EQ(r.good_bytes, bad);
  }
  {
    (void)with_candidate((64u << 20) + 4096, false);
    const raft::LoadedLog r = raft::read_log(path);
    EXPECT_TRUE(r.corrupt) << "past 64 MiB tried: taken as a find";
    EXPECT_EQ(r.entries.size(), es.size());
  }
}

// Every byte of a raft.log that came from a spare is written (st_blocks), on the
// fsync path and on the default path (no fsync, no rename-over), which makes and
// takes spares too.
TEST(RaftFilesV2, ARewriteFromASpareLeavesEveryByteWrittenOnBothSparePaths) {
  for (const bool sync_on : {true, false}) {
    auto o = fresh("v2_spare_blocks");
    o.fsync = sync_on;
    bool extents = false;
    const std::string kind = fs_kind(o.dir, extents);
    const std::string path = o.dir + "/raft.log";
    Recorder rec;
    o.io_trace = [&](const Store::IoTrace& e) { rec.add(e); };
    uint64_t size = 0;
    {
      Store s(o);
      (void)s.load();
      s.start([] {});
      ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); })) << sync_on;
      const uint64_t spare = size_of(o.dir + "/raft.log.spare");
      // The extender stopped first: nothing grows the file after the rewrite, and
      // its sizes are read with no other thread writing them (TSan).
      s.stop();
      s.replace_log(0, 0, entries(1, 1, 4));
      const auto rw = rec.all();
      const auto last = std::find_if(
          rw.rbegin(), rw.rend(), [](const Store::IoTrace& e) { return e.kind == Kind::Rewrite; });
      ASSERT_NE(last, rw.rend());
      EXPECT_EQ(last->len, last->offset) << sync_on << ": the spare was taken (no zeros written)";
      EXPECT_EQ(size_of(path), spare) << sync_on;
      size = s.durable_end();
    }
    EXPECT_EQ(size_of(path), size);
    if (kind.empty()) continue;  // a filesystem that may compress zeros
    struct stat st{};
    ASSERT_EQ(::stat(path.c_str(), &st), 0);
    EXPECT_GE(static_cast<uint64_t>(st.st_blocks) * 512, size) << kind << ": the spare was sparse";
  }
}

// A rewrite whose data outgrows the spare writes zeros from the spare's end to its
// own size, and durable_end is the file's real size (no zeros claimed past EOF).
TEST(RaftFilesV2, ARewriteThatOutgrowsTheSpareWritesTheRestOfItsZeros) {
  auto o = fresh("v2_spare_outgrown");
  o.fsync = true;
  const std::string path = o.dir + "/raft.log";
  Store s(o);
  (void)s.load();
  s.start([] {});
  ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
  const uint64_t spare = size_of(o.dir + "/raft.log.spare");
  // The extender stopped first: no extension may cover a short file afterwards,
  // and durable_end is read with no other thread writing it (TSan, offload
  // 51359360673).
  s.stop();
  const auto big = entries(1, 1, 40, 32 * 1024);  // 1.3 MiB of data
  ASSERT_GT(raft::log_data_end(big), spare);
  s.replace_log(0, 0, big);
  EXPECT_EQ(size_of(path), s.durable_end()) << "durable_end past the file's end";
  EXPECT_GT(s.durable_end(), raft::log_data_end(big));
  const std::string b = read_file(path);
  const uint64_t end = raft::log_data_end(big);
  EXPECT_TRUE(raft::all_zero(b.data() + end, b.size() - end));
  Store again(o);
  EXPECT_EQ(again.load().log.size(), big.size());
}

// An append that fits the headroom exactly needs no extension; one byte more
// extends first, on the caller (no extender here), and counts a stall.
TEST(RaftFilesV2, AnAppendOneBytePastTheHeadroomExtendsFirst) {
  for (const uint64_t over : {uint64_t{0}, uint64_t{1}}) {
    auto o = fresh("v2_headroom_edge");
    o.fsync = true;
    Store s(o);
    (void)s.load();
    const uint64_t room = s.durable_end() - s.data_end();
    ASSERT_GT(room, 16u);
    std::vector<raft::Entry> log{{1, 1, std::string(room - 16 + over, 'h')}};
    const uint64_t ext0 = s.sync_stats()->extensions.count();
    const uint64_t stall0 = s.sync_stats()->extension_stalls.count();
    const uint64_t d0 = s.durable_end();
    s.append(log, 0, 1);
    EXPECT_EQ(s.sync_stats()->extensions.count() - ext0, over) << over;
    EXPECT_EQ(s.sync_stats()->extension_stalls.count() - stall0, over) << over;
    EXPECT_EQ(s.durable_end() > d0, over == 1) << over;
    EXPECT_EQ(size_of(o.dir + "/raft.log"), s.durable_end()) << over;
    EXPECT_GE(s.durable_end(), s.data_end()) << over;
    Store again(o);
    const auto ps = again.load();
    ASSERT_EQ(ps.log.size(), 1u) << over;
    EXPECT_EQ(ps.log[0].payload.size(), room - 16 + over);
  }
}

// With fsync each extension is one full fsync (its blocks and the size), and the
// appends between are one fdatasync each.
TEST(RaftFilesV2, EachExtensionIsOneFsync) {
  auto o = fresh("v2_sync_per_extension");
  o.fsync = true;
  Store s(o);
  (void)s.load();
  s.start([] {});
  ASSERT_TRUE(soon([&] { return s.preallocated() && s.spare_ready(); }));
  const uint64_t ext0 = s.sync_stats()->extensions.count();
  const Syncs t0 = Syncs::now();
  std::vector<raft::Entry> log;
  for (raft::Index i = 1; i <= 200; ++i) {  // 200 x 1 KiB: past a few 64 KiB steps
    log.push_back({1, i, std::string(1008, 'x')});
    s.append(log, log.size() - 1, i);
  }
  ASSERT_TRUE(soon([&] { return s.preallocated(); }));
  s.stop();  // no extension or spare after this read
  const uint64_t exts = s.sync_stats()->extensions.count() - ext0;
  const Syncs d = Syncs::now() - t0;
  EXPECT_GE(exts, 2u);
  EXPECT_EQ(d.data, 200u) << "one fdatasync per append";
  EXPECT_EQ(d.dir, 0u);
  EXPECT_EQ(d.all - d.data - d.dir, exts) << "one fsync per extension (the spare was ready)";
}

}  // namespace

// ---- the v1 -> v2 conversion's crash states (written by Verifier 2 on #173) ------

namespace {

constexpr uint64_t kConvTerm = 7;
constexpr uint32_t kConvVotedPlus1 = 3;  // voted for node 2

struct ConvCase {
  raft::Index base;
  raft::Term base_term;
  bool snap;
};

void conv_write_v1_dir(const std::string& dir, const ConvCase& c,
                       const std::vector<raft::Entry>& es) {
  ASSERT_TRUE(raft::legacy_v1::write_log_file(dir + "/raft.log", c.base, c.base_term, es, false));
  write_v1_meta(dir, kConvTerm, kConvVotedPlus1);
  if (c.snap) {
    ASSERT_TRUE(
        raft::write_snapshot(dir + "/raft.snap", {c.base, c.base_term, "image-conv"}, false));
  }
}

// One load of the v2 store: the v1 state, whole, and v2 files with no temp file left.
void conv_expect_loaded(const Store::Options& o, const ConvCase& c,
                        const std::vector<raft::Entry>& es, const std::string& what) {
  {
    Store s(o);
    const auto ps = s.load();
    EXPECT_EQ(ps.current_term, kConvTerm) << what;
    ASSERT_TRUE(ps.voted_for.has_value()) << what;
    EXPECT_EQ(*ps.voted_for, kConvVotedPlus1 - 1) << what;
    EXPECT_EQ(ps.snapshot_index, c.snap ? c.base : 0u) << what;
    EXPECT_EQ(ps.snapshot_term, c.snap ? c.base_term : 0u) << what;
    if (c.snap) {
      EXPECT_EQ(ps.snapshot, "image-conv") << what;
    }
    ASSERT_EQ(ps.log.size(), es.size()) << what;
    for (std::size_t k = 0; k < es.size(); ++k) {
      EXPECT_EQ(ps.log[k].index, es[k].index) << what << " entry " << k;
      EXPECT_EQ(ps.log[k].term, es[k].term) << what << " entry " << k;
      EXPECT_EQ(ps.log[k].payload, es[k].payload) << what << " entry " << k;
    }
  }
  const std::string logp = o.dir + "/raft.log";
  EXPECT_TRUE(raft::is_log_v2(logp)) << what;
  const raft::LoadedLog l = raft::read_log(logp);
  EXPECT_EQ(l.version, 2) << what;
  EXPECT_EQ(l.base_index, c.base) << what;
  EXPECT_EQ(l.base_term, c.base_term) << what;
  EXPECT_EQ(l.entries.size(), es.size()) << what;
  EXPECT_EQ(raft::read_meta(o.dir + "/raft.meta").kind, raft::LoadedMeta::Kind::V2) << what;
  EXPECT_FALSE(std::filesystem::exists(logp + ".tmp")) << what;
  EXPECT_FALSE(std::filesystem::exists(o.dir + "/raft.meta.v2tmp")) << what;
  if (c.snap) {
    const raft::LoadedSnapshot sn = raft::read_snapshot(o.dir + "/raft.snap");
    ASSERT_TRUE(sn.snapshot.has_value()) << what;
    EXPECT_EQ(sn.snapshot->index, c.base) << what;
    EXPECT_EQ(sn.snapshot->data, "image-conv") << what;
  }
}

// The frozen v1 store (--raft-files v1) on `dir`, in a child: its exit status, or
// 0 when it loaded `want` entries (5 when it loaded another count).
int conv_v1_store_status(const std::string& dir, std::size_t want) {
  std::fflush(nullptr);
  const pid_t pid = ::fork();
  if (pid == 0) {
    const int fd = ::open("/dev/null", O_WRONLY);
    if (fd >= 0) ::dup2(fd, 2);
    raft::files_v1::FileLogStore::Options vo;
    vo.dir = dir;
    int rc = 0;
    {
      raft::files_v1::FileLogStore s(vo);
      rc = s.load().log.size() == want ? 0 : 5;
    }
    ::_exit(rc);
  }
  int st = 0;
  ::waitpid(pid, &st, 0);
  return WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st);
}

void conv_copy_dir(const std::string& from, const std::string& to) {
  std::filesystem::remove_all(to);
  std::filesystem::copy(from, to, std::filesystem::copy_options::recursive);
}

}  // namespace

// A kill at each conversion step, with and without fsync, with a base and a
// snapshot or without: the files on disk are always a state one store reads whole
// (never a v2 meta beside a v1 log), the temp file is the one the step names, an
// old build's reader still reads the v1 log whole or refuses the v2 one, the v1
// store refuses once the log is v2, and the next v2 load has every entry, the term,
// the vote, the snapshot and the base, twice.
TEST(RaftFilesV2Convert, AKillAtEachStepLeavesOneReadableStateAndLosesNothing) {
  for (const bool sync_on : {true, false}) {
    for (const ConvCase c : {ConvCase{0, 0, false}, ConvCase{20, 2, true}}) {
      for (const char* point :
           {"convert-log-before-rename", "convert-between", "convert-meta-before-rename"}) {
        const std::string what = std::string(point) + (sync_on ? " fsync" : " no-fsync") +
                                 " base " + std::to_string(c.base);
        auto o = fresh("v2_conv_kill");
        o.fsync = sync_on;
        const auto es = entries(3, c.base + 1, c.base + 9, 40);
        conv_write_v1_dir(o.dir, c, es);
        const std::string err = killed_at(o, point, [](Store&) {});
        EXPECT_NE(err.find(std::string("test kill point ") + point), std::string::npos) << what;
        const std::string logp = o.dir + "/raft.log";
        const bool log2 = raft::is_log_v2(logp);
        const auto mk = raft::read_meta(o.dir + "/raft.meta").kind;
        EXPECT_FALSE(mk == raft::LoadedMeta::Kind::V2 && !log2) << what;
        EXPECT_EQ(mk, raft::LoadedMeta::Kind::V1) << what;
        const bool first = std::string(point) == "convert-log-before-rename";
        EXPECT_EQ(log2, !first) << what;
        EXPECT_EQ(std::filesystem::exists(logp + ".tmp"), first) << what;
        EXPECT_EQ(std::filesystem::exists(o.dir + "/raft.meta.v2tmp"),
                  std::string(point) == "convert-meta-before-rename")
            << what;
        const raft::legacy_v1::LoadedLog old = raft::legacy_v1::read_log(logp);
        if (first) {
          EXPECT_FALSE(old.corrupt) << what;
          EXPECT_EQ(old.entries.size(), es.size()) << what;
        } else {
          EXPECT_TRUE(old.corrupt) << what;
        }
        const std::string probe = o.dir + "-v1probe";
        conv_copy_dir(o.dir, probe);
        EXPECT_EQ(conv_v1_store_status(probe, es.size()), first ? 0 : 3) << what;
        std::filesystem::remove_all(probe);
        conv_expect_loaded(o, c, es, what + " load 1");
        conv_expect_loaded(o, c, es, what + " load 2");
      }
    }
  }
}

// Temp files an earlier crash left (a whole or torn raft.log.tmp holding fewer
// entries, a raft.meta.v2tmp holding another term) are never taken for the
// conversion: the v1 files are the state.
TEST(RaftFilesV2Convert, StaleTempFilesFromAnEarlierCrashAreNotTrusted) {
  for (const bool sync_on : {true, false}) {
    for (const bool torn : {false, true}) {
      const std::string what =
          std::string(sync_on ? "fsync" : "no-fsync") + (torn ? " torn tmp" : " whole tmp");
      auto o = fresh("v2_conv_stale");
      o.fsync = sync_on;
      const ConvCase c{20, 2, true};
      const auto es = entries(3, 21, 29, 40);
      conv_write_v1_dir(o.dir, c, es);
      const std::vector<raft::Entry> few(es.begin(), es.begin() + 3);
      const std::string tmp = o.dir + "/raft.log.tmp";
      ASSERT_TRUE(raft::write_log_file(tmp, c.base, c.base_term, few, false));
      if (torn) std::filesystem::resize_file(tmp, raft::kLogHeaderBytes + 30);
      ASSERT_TRUE(raft::write_meta_file(o.dir + "/raft.meta.v2tmp", {1, 99, 1}, false));
      conv_expect_loaded(o, c, es, what);
    }
  }
}

// The conversion of a v1 log whose snapshot was written and whose log was not yet
// rewritten (base below the snapshot, as v1 leaves a crash between the two): the
// entries the snapshot covers go, the rest stay, and the log's base becomes the
// snapshot's.
TEST(RaftFilesV2Convert, AV1LogBehindItsSnapshotConvertsToTheSnapshotBase) {
  for (const bool sync_on : {true, false}) {
    auto o = fresh("v2_conv_behind");
    o.fsync = sync_on;
    const auto all = entries(2, 11, 40, 20);
    ASSERT_TRUE(raft::legacy_v1::write_log_file(o.dir + "/raft.log", 10, 2, all, false));
    write_v1_meta(o.dir, kConvTerm, kConvVotedPlus1);
    ASSERT_TRUE(raft::write_snapshot(o.dir + "/raft.snap", {30, 2, "image-conv"}, false));
    const std::vector<raft::Entry> rest(all.begin() + 20, all.end());  // 31..40
    conv_expect_loaded(o, ConvCase{30, 2, true}, rest, sync_on ? "fsync" : "no-fsync");
  }
}
