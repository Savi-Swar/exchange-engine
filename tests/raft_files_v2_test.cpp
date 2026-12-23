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

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdio>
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
#include "raft/raft.h"
#include "raft/raft_log.h"
#include "raft/raft_meta.h"

namespace {

using Store = raft::FileLogStore;
using Kind = Store::IoTrace::Kind;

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

// Overwrites bytes of a file in place (size unchanged unless past the end).
void poke(const std::string& path, uint64_t off, const std::string& bytes) {
  std::string b = read_file(path);
  if (b.size() < off + bytes.size()) b.resize(off + bytes.size(), '\0');
  b.replace(off, bytes.size(), bytes);
  write_file(path, b);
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

// seq n is saved; the save of n + 1 is torn after a few bytes of its slot. The
// slot fails its checks and n is loaded. Torn after the whole 36-byte head, the
// slot is valid and n + 1 is loaded: the save in flight, which nobody saw.
TEST(RaftMetaV2, ATornSlotLeavesTheLastSaveOrTheOneInFlight) {
  for (const std::size_t keep :
       {1u, 7u, 8u, 12u, 19u, 20u, 27u, 28u, 31u, 32u, 35u, 36u, 100u, 2048u, 4095u}) {
    const auto o = fresh("v2_meta_torn");
    save_all(o, {{3, raft::NodeId{1}}, {4, std::nullopt}, {5, raft::NodeId{2}}});  // seq 2..4
    const std::string path = o.dir + "/raft.meta";
    const auto before = raft::read_meta(path);
    ASSERT_EQ(before.kind, raft::LoadedMeta::Kind::V2);
    ASSERT_EQ(before.slot.seq, 4u);
    const int next = 1 - before.slot_at;
    const std::string slot = raft::encode_meta_slot({5, 9, 1});  // n + 1: term 9, vote 0
    poke(path, static_cast<uint64_t>(next) * raft::kMetaSlotBytes, slot.substr(0, keep));
    const Saved got = loaded_meta(o);
    if (keep < raft::kMetaCrcAt + 4) {
      EXPECT_EQ(got.term, 5u) << keep;
      ASSERT_TRUE(got.vote.has_value()) << keep;
      EXPECT_EQ(*got.vote, 2u) << keep;
    } else {
      EXPECT_EQ(got.term, 9u) << keep;
      ASSERT_TRUE(got.vote.has_value()) << keep;
      EXPECT_EQ(*got.vote, 0u) << keep;
    }
  }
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
  write_file(o.dir + "/raft.meta", meta_file(raft::MetaSlot{7, 70, 3}, raft::MetaSlot{5, 50, 1}));
  EXPECT_EQ(loaded_meta(o).term, 70u);
  write_file(o.dir + "/raft.meta", meta_file(raft::MetaSlot{5, 50, 1}, raft::MetaSlot{7, 70, 3}));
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
    write_file(o.dir + "/raft.meta", f);
    EXPECT_EQ(loaded_meta(o).term, 50u) << "byte " << at;
  }
}

TEST(RaftMetaV2DeathTest, NeitherSlotValidOrEqualSeqsRefuseToStart) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  const auto o = fresh("v2_meta_neither");
  std::string f = meta_file(raft::MetaSlot{5, 50, 1}, std::nullopt);
  f[20] = static_cast<char>(f[20] ^ 0x01);
  write_file(o.dir + "/raft.meta", f);
  EXPECT_EXIT(
      {
        Store s(o);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.meta is damaged \\(neither slot is valid\\)");
  const auto e = fresh("v2_meta_equal");
  write_file(e.dir + "/raft.meta", meta_file(raft::MetaSlot{5, 50, 1}, raft::MetaSlot{5, 51, 1}));
  EXPECT_EXIT(
      {
        Store s(e);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.meta is damaged \\(both slots hold seq 5\\)");
  const auto c = fresh("v2_meta_cut");  // the magic, at another size: damage, not v1
  write_file(c.dir + "/raft.meta",
             meta_file(raft::MetaSlot{5, 50, 1}, std::nullopt).substr(0, 4096));
  EXPECT_EXIT(
      {
        Store s(c);
        (void)s.load();
      },
      ::testing::ExitedWithCode(3), "raft.meta is damaged \\(it is 4096 bytes, not 8192\\)");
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
  Store s(o);
  (void)s.load();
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
  std::vector<raft::Entry> log;
  uint64_t expected_stalls = 0, inside = 0;
  raft::Index i = 0;
  auto append_one = [&](std::size_t payload) {
    ++i;
    log.push_back({1, i, std::string(payload, static_cast<char>('a' + i % 26))});
    s.append(log, log.size() - 1, i);
  };
  while (rec.count(Kind::ExtendEnd) < 4 && i < 2000) {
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

// A rewrite leaves room for twice what the interval before it appended: the
// next interval of the same size needs no extension at all, so no stall.
TEST(RaftFilesV2, ARewritesPreallocationCoversTheNextIntervalWithNoStall) {
  auto o = fresh("v2_prealloc");
  o.fsync = true;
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
  log.erase(log.begin(), log.end() - 2);  // a compaction keeps the last two
  s.save_snapshot(i - 2, 1, "image");
  s.replace_log(i - 2, 1, log);
  const uint64_t room = s.durable_end() - s.data_end();
  EXPECT_GE(room, 2u * 150u * 2048u);
  const uint64_t ext0 = s.sync_stats()->extensions.count();
  const uint64_t stall0 = s.sync_stats()->extension_stalls.count();
  interval();
  EXPECT_EQ(s.sync_stats()->extensions.count(), ext0);
  EXPECT_EQ(s.sync_stats()->extension_stalls.count(), stall0);
  // The same from a store that starts on the rewritten file: it reports 0 of each.
  log.erase(log.begin(), log.end() - 2);
  s.save_snapshot(i - 2, 1, "image");
  s.replace_log(i - 2, 1, log);
  s.stop();
  Store b(o);
  auto ps = b.load();
  b.start([] {});
  log = ps.log;
  to = &b;
  interval();
  b.stop();
  EXPECT_EQ(b.sync_stats()->extensions.count(), 0u);
  EXPECT_EQ(b.sync_stats()->extension_stalls.count(), 0u);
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

}  // namespace
