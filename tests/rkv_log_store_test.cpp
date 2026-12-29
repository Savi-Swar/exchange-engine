// rkv::RkvLogStore against an in-process rkv stand-in (tests/rkv_kv_server.h):
// round trips, the request orders the header promises, and for append, conflict
// replace, compaction and an installed snapshot, a crash after EVERY prefix of
// the requests sent leaves a state that load() accepts and that the node had.
#include "rkv/rkv_log_store.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raft/raft.h"
#include "rkv_kv_server.h"

namespace {

using rkv_test::KvServer;
using rkv_test::Mutation;
using rkv_test::str;

rkv::RkvLogStore::Options options(const KvServer& s, std::size_t chunk = 16) {
  rkv::RkvLogStore::Options o;
  o.client.addrs = {s.addr()};
  o.ns = "t";
  o.shard = 0;
  o.replica = 1;
  o.chunk_bytes = chunk;
  o.scan_page = 4;  // several pages even for short logs
  return o;
}

std::vector<raft::Entry> entries(raft::Term term, raft::Index first, raft::Index last) {
  std::vector<raft::Entry> v;
  for (raft::Index i = first; i <= last; ++i) {
    std::string p = "e" + std::to_string(i);
    p.push_back('\0');  // payloads are binary
    v.push_back({term, i, p});
  }
  return v;
}

void add(std::vector<raft::Entry>& log, raft::Term term, raft::Index first, raft::Index last) {
  for (auto& e : entries(term, first, last)) log.push_back(std::move(e));
}

raft::PersistentState load_fresh(const KvServer& s) {
  rkv::RkvLogStore st(options(s));
  return st.load();
}

std::string image(std::size_t n) {
  std::string img;
  for (std::size_t i = 0; i < n; ++i) img.push_back(static_cast<char>(i * 7));
  return img;
}

bool any_reserved_key(const rkv_test::Kv& kv) {
  for (const auto& [k, v] : kv) {
    for (std::size_t i = 0; i + 1 < k.size(); ++i) {
      if (k[i] == 0 && k[i + 1] == 0) return true;
    }
  }
  return false;
}

TEST(RkvLogStore, UrlParsing) {
  auto u = rkv::parse_store_url(
      "rkv://127.0.0.1:24100,127.0.0.1:24200/ns-1.a_b?cluster=18369602397475290863");
  ASSERT_TRUE(u) << u.error;
  EXPECT_EQ(u.value->addrs.size(), 2u);
  EXPECT_EQ(u.value->addrs[1], "127.0.0.1:24200");
  EXPECT_EQ(u.value->ns, "ns-1.a_b");
  EXPECT_EQ(u.value->cluster, 18369602397475290863ULL);
  auto plain = rkv::parse_store_url("rkv://h:1/x");
  ASSERT_TRUE(plain);
  EXPECT_EQ(plain.value->cluster, 0u);
  for (const char* bad : {"http://h:1/x", "rkv://h:1", "rkv://h:1/", "rkv://h/x", "rkv://h:1/a/b",
                          "rkv://h:1/x?c=1", "rkv://h:1/x?cluster=", "rkv://h:1/x?cluster=1a",
                          "rkv://h:1,/x", "rkv://h:1/x?cluster=99999999999999999999"}) {
    EXPECT_FALSE(rkv::parse_store_url(bad)) << bad;
  }
}

TEST(RkvLogStore, EmptyStoreLoadsEmpty) {
  KvServer s;
  auto ps = load_fresh(s);
  EXPECT_EQ(ps.current_term, 0u);
  EXPECT_FALSE(ps.voted_for);
  EXPECT_EQ(ps.snapshot_index, 0u);
  EXPECT_TRUE(ps.log.empty());
}

TEST(RkvLogStore, MetaRoundTripIncludingAVoteForNodeZero) {
  KvServer s;
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    st.save_meta(5, raft::NodeId{0});
  }
  auto ps = load_fresh(s);
  EXPECT_EQ(ps.current_term, 5u);
  ASSERT_TRUE(ps.voted_for);
  EXPECT_EQ(*ps.voted_for, 0u);
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    st.save_meta(6, std::nullopt);
  }
  ps = load_fresh(s);
  EXPECT_EQ(ps.current_term, 6u);
  EXPECT_FALSE(ps.voted_for);
}

TEST(RkvLogStore, LogAndSnapshotRoundTrip) {
  KvServer s;
  std::vector<raft::Entry> log = entries(1, 1, 9);
  log.push_back({2, 10, ""});  // a leader no-op
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    // As the host calls it: log[from..] is new and log.back() has index `last`.
    const std::vector<raft::Entry> head(log.begin(), log.begin() + 5);
    st.append(head, 0, 5);
    st.append(log, 5, 10);
  }
  auto ps = load_fresh(s);
  ASSERT_EQ(ps.log.size(), 10u);
  for (std::size_t i = 0; i < 10; ++i) {
    EXPECT_EQ(ps.log[i].index, log[i].index);
    EXPECT_EQ(ps.log[i].term, log[i].term);
    EXPECT_EQ(ps.log[i].payload, log[i].payload);
  }
  // A snapshot in chunks of 16 bytes (100 bytes: 7 chunks), then the log after it.
  const std::string img = image(100);
  {
    rkv::RkvLogStore st(options(s));
    auto before = st.load();
    st.save_snapshot(6, 1, img);
    std::vector<raft::Entry> rest(before.log.begin() + 6, before.log.end());
    st.replace_log(6, 1, rest);
  }
  ps = load_fresh(s);
  EXPECT_EQ(ps.snapshot_index, 6u);
  EXPECT_EQ(ps.snapshot_term, 1u);
  EXPECT_EQ(ps.snapshot, img);
  ASSERT_EQ(ps.log.size(), 4u);
  EXPECT_EQ(ps.log.front().index, 7u);
  // A second snapshot replaces the first, whose chunks are gone.
  const std::string img2 = image(33);
  {
    rkv::RkvLogStore st(options(s));
    auto before = st.load();
    st.save_snapshot(9, 1, img2);
    st.replace_log(9, 1, {before.log.end() - 1, before.log.end()});
    // save_snapshot itself deleted the old chunks (load() would also clean them).
    const std::string old = st.prefix() + "snapc/0000000000000006/";
    for (const auto& [k, v] : s.kv()) EXPECT_NE(str(k).rfind(old, 0), 0u) << str(k);
  }
  ps = load_fresh(s);
  EXPECT_EQ(ps.snapshot, img2);
  EXPECT_EQ(ps.log.size(), 1u);
  rkv::RkvLogStore probe(options(s));
  const std::string old_chunks = probe.prefix() + "snapc/0000000000000006/";
  std::size_t chunks = 0, logs = 0;
  for (const auto& [k, v] : s.kv()) {
    const std::string key = str(k);
    EXPECT_NE(key.rfind(old_chunks, 0), 0u) << "old chunk left: " << key;
    if (key.rfind(probe.prefix() + "snapc/", 0) == 0) ++chunks;
    if (key.rfind(probe.prefix() + "log/", 0) == 0) ++logs;
  }
  EXPECT_EQ(chunks, 3u);  // 33 bytes in 16-byte chunks
  EXPECT_EQ(logs, 1u) << "entries the snapshot covers are deleted";
  EXPECT_FALSE(any_reserved_key(s.kv()));
}

TEST(RkvLogStore, EmptySnapshotImage) {
  KvServer s;
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    st.save_snapshot(3, 2, "");
    st.replace_log(3, 2, {});
  }
  auto ps = load_fresh(s);
  EXPECT_EQ(ps.snapshot_index, 3u);
  EXPECT_EQ(ps.snapshot_term, 2u);
  EXPECT_TRUE(ps.snapshot.empty());
}

// Index of a log key in this store's namespace, or 0 for other keys.
raft::Index log_index(const rkv::RkvLogStore& st, const std::string& k) {
  const std::string p = st.prefix() + "log/";
  if (k.rfind(p, 0) != 0) return 0;
  return std::stoull(k.substr(p.size()), nullptr, 16);
}

TEST(RkvLogStore, ConflictDeletesTheStaleTailTopDownBeforeAnyPut) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  auto old = entries(1, 1, 10);
  st.append(old, 0, 10);
  const std::size_t mark = s.applied_count();
  std::vector<raft::Entry> next = entries(1, 1, 6);
  add(next, 3, 7, 9);
  st.replace_log(0, 0, next);
  const auto ms = s.applied();
  std::deque<raft::Index> dels, puts;
  bool put_seen = false;
  for (std::size_t i = mark; i < ms.size(); ++i) {
    const raft::Index idx = log_index(st, str(ms[i].key));
    ASSERT_NE(idx, 0u);
    if (ms[i].put) {
      puts.push_back(idx);
      put_seen = true;
    } else {
      EXPECT_FALSE(put_seen) << "a delete after a put";
      dels.push_back(idx);
    }
  }
  EXPECT_EQ(dels, (std::deque<raft::Index>{10, 9, 8, 7}));
  EXPECT_EQ(puts, (std::deque<raft::Index>{7, 8, 9}));
}

TEST(RkvLogStore, CompactionDeletesCoveredEntriesAscendingAndPutsNothing) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  auto old = entries(1, 1, 10);
  st.append(old, 0, 10);
  st.save_snapshot(5, 1, image(20));
  const std::size_t mark = s.applied_count();
  st.replace_log(5, 1, {old.begin() + 5, old.end()});
  const auto ms = s.applied();
  std::deque<raft::Index> dels;
  for (std::size_t i = mark; i < ms.size(); ++i) {
    EXPECT_FALSE(ms[i].put);
    dels.push_back(log_index(st, str(ms[i].key)));
  }
  EXPECT_EQ(dels, (std::deque<raft::Index>{1, 2, 3, 4, 5}));
}

// ---- crash points -----------------------------------------------------------

struct Shape {
  raft::Index si = 0;
  raft::Term st = 0;
  std::map<raft::Index, raft::Term> terms;
};

Shape shape_of(const raft::PersistentState& ps) {
  Shape s{ps.snapshot_index, ps.snapshot_term, {}};
  for (const auto& e : ps.log) s.terms[e.index] = e.term;
  return s;
}

// What load() returns after a crash must be a state built from the old and the
// new one: a snapshot that is one of the two, a log that continues it with
// consecutive indexes and terms that never decrease, each entry carrying the
// term the old or the new log had at that index.
// `also`: snapshots an op stores on its way from the old state to the new one.
using Snaps = std::vector<std::pair<raft::Index, raft::Term>>;
void check_state(const raft::PersistentState& ps, const Shape& before, const Shape& after,
                 const std::string& where, const Snaps& also = {}) {
  SCOPED_TRACE(where);
  bool known = (ps.snapshot_index == before.si && ps.snapshot_term == before.st) ||
               (ps.snapshot_index == after.si && ps.snapshot_term == after.st);
  for (const auto& [i, t] : also)
    known = known || (ps.snapshot_index == i && ps.snapshot_term == t);
  ASSERT_TRUE(known) << "snapshot " << ps.snapshot_index;
  raft::Term prev = ps.snapshot_term;
  for (std::size_t i = 0; i < ps.log.size(); ++i) {
    const auto& e = ps.log[i];
    EXPECT_EQ(e.index, ps.snapshot_index + 1 + i) << "consecutive, continuing the snapshot";
    EXPECT_GE(e.term, prev) << "terms never decrease (index " << e.index << ")";
    prev = e.term;
    const auto b = before.terms.find(e.index), a = after.terms.find(e.index);
    EXPECT_TRUE((b != before.terms.end() && b->second == e.term) ||
                (a != after.terms.end() && a->second == e.term))
        << "entry " << e.index << " term " << e.term << " is in neither log";
    EXPECT_EQ(e.payload.substr(0, 1), "e");
  }
}

// Sets up `setup` on a fresh server, runs `op` on the store that did the setup,
// and then, for every prefix of the Puts and Deletes `op` sent, loads a fresh
// store from the map as it stood after that prefix.
void every_crash_point(const std::function<void(rkv::RkvLogStore&)>& setup,
                       const std::function<void(rkv::RkvLogStore&)>& op,
                       std::size_t want_requests_at_least, const Snaps& also = {}) {
  KvServer s;
  Shape before, after;
  rkv_test::Kv kv0;
  std::deque<Mutation> ms;
  std::size_t mark = 0;
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    setup(st);
    kv0 = s.kv();
    mark = s.applied_count();
    {
      KvServer b;  // a copy, so this load's own requests stay out of s's log
      b.set_kv(kv0);
      before = shape_of(load_fresh(b));
    }
    op(st);
    ms = s.applied();
  }
  after = shape_of(load_fresh(s));
  ASSERT_GE(ms.size() - mark, want_requests_at_least);
  for (std::size_t n = 0; n <= ms.size() - mark; ++n) {
    rkv_test::Kv kv = kv0;
    for (std::size_t i = 0; i < n; ++i) rkv_test::apply_mutation(kv, ms[mark + i]);
    KvServer t;
    t.set_kv(kv);
    rkv::RkvLogStore st(options(t));
    const auto ps = st.load();
    check_state(ps, before, after,
                "crash after " + std::to_string(n) + " of " + std::to_string(ms.size() - mark),
                also);
    // And what load() repaired loads again to the same state.
    const auto again = load_fresh(t);
    EXPECT_EQ(again.log.size(), ps.log.size());
    EXPECT_EQ(again.snapshot_index, ps.snapshot_index);
  }
}

TEST(RkvLogStore, CrashAtEveryPointOfAnAppend) {
  every_crash_point([](rkv::RkvLogStore& st) { st.append(entries(1, 1, 4), 0, 4); },
                    [](rkv::RkvLogStore& st) {
                      auto log = entries(1, 1, 4);
                      add(log, 2, 5, 9);
                      st.append(log, 4, 9);
                    },
                    5);
}

TEST(RkvLogStore, CrashAtEveryPointOfAConflictReplace) {
  every_crash_point(
      [](rkv::RkvLogStore& st) {
        auto log = entries(1, 1, 5);
        add(log, 2, 6, 10);
        st.append(log, 0, 10);
      },
      [](rkv::RkvLogStore& st) {
        auto log = entries(1, 1, 5);
        add(log, 2, 6, 7);
        add(log, 4, 8, 12);
        st.replace_log(0, 0, log);
      },
      8);
}

TEST(RkvLogStore, CrashAtEveryPointOfACompaction) {
  every_crash_point([](rkv::RkvLogStore& st) { st.append(entries(1, 1, 10), 0, 10); },
                    [](rkv::RkvLogStore& st) {
                      auto log = entries(1, 1, 10);
                      st.save_snapshot(6, 1, image(70));  // 5 chunks
                      st.replace_log(6, 1, {log.begin() + 6, log.end()});
                    },
                    10);
}

// A snapshot installed from a leader whose log conflicts with ours at its index:
// everything we stored is replaced.
TEST(RkvLogStore, CrashAtEveryPointOfAConflictingInstalledSnapshot) {
  every_crash_point(
      [](rkv::RkvLogStore& st) {
        st.save_snapshot(2, 1, image(20));
        st.replace_log(2, 1, {});
        st.append(entries(1, 3, 10), 0, 10);
      },
      [](rkv::RkvLogStore& st) {
        st.save_snapshot(8, 2, image(40));
        st.replace_log(8, 2, entries(2, 9, 12));
      },
      12);
}

TEST(RkvLogStore, ASnapshotThatCoversALogWithAnotherTermDropsThatLog) {
  KvServer s;
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    st.append(entries(1, 1, 6), 0, 6);
    st.save_snapshot(4, 3, image(10));  // installed; replace_log never ran
  }
  auto ps = load_fresh(s);
  EXPECT_EQ(ps.snapshot_index, 4u);
  EXPECT_TRUE(ps.log.empty());
  rkv::RkvLogStore probe(options(s));
  for (const auto& [k, v] : s.kv())
    EXPECT_EQ(log_index(probe, k), 0u) << "the dropped log is deleted";
}

TEST(RkvLogStoreDeathTest, DamageExitsWithCode3) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");  // the stand-in runs threads
  auto damaged = [](const std::function<void(KvServer&, rkv::RkvLogStore&)>& hurt) {
    KvServer s;
    rkv::RkvLogStore st(options(s));
    st.load();
    st.append(entries(1, 1, 6), 0, 6);
    hurt(s, st);
    EXPECT_EXIT(load_fresh(s), testing::ExitedWithCode(3), "refusing to start");
  };
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a gap
    auto kv = s.kv();
    kv.erase(st.log_key(3));
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a missing chunk
    st.save_snapshot(2, 1, image(40));
    auto kv = s.kv();
    const std::string c = st.chunk_key(2, 1);
    kv.erase(c);
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a changed chunk byte
    st.save_snapshot(2, 1, image(40));
    auto kv = s.kv();
    const std::string c = st.chunk_key(2, 0);
    kv[c][3] ^= 1;
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a log that starts after the snapshot
    st.save_snapshot(2, 1, image(10));
    auto kv = s.kv();
    for (raft::Index i = 1; i <= 3; ++i) kv.erase(st.log_key(i));
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a malformed meta
    auto kv = s.kv();
    const std::string k = st.meta_key();
    kv[k] = rkv::Bytes{1, 2, 3};
    s.set_kv(kv);
  });
}

TEST(RkvLogStoreDeathTest, AnEntryOverTheFrameLimitAborts) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  KvServer s;
  auto o = options(s);
  o.client.max_frame = 200;
  rkv::RkvLogStore st(std::move(o));
  st.load();
  std::vector<raft::Entry> log{{1, 1, std::string(300, 'x')}};
  EXPECT_DEATH(st.append(log, 0, 1), "too_large");
}

TEST(RkvLogStoreDeathTest, ARejectedWriteAborts) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  s.reject_writes = true;  // the server answers Error to every Put and Delete
  EXPECT_DEATH(st.save_meta(1, std::nullopt), "rejected");
}

// ---- the writer thread (start(): trailing durability) -----------------------

// Polls `done` every millisecond for up to `ms`.
bool eventually(const std::function<bool()>& done, int ms = 5000) {
  for (int i = 0; i < ms; ++i) {
    if (done()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return done();
}

TEST(RkvLogStoreWriter, AnAppendReturnsAtOnceAndCountsDurableOnlyOnceRkvAcknowledged) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  std::atomic<int> woken{0};
  st.start([&] { ++woken; });
  EXPECT_TRUE(st.trailing_durability());
  s.hold_writes();                    // rkv answers no Put until released
  st.append(entries(1, 1, 3), 0, 3);  // returns with the first Put unanswered
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_EQ(st.durable_index(), 0u);
  EXPECT_EQ(s.applied_count(), 0u);
  EXPECT_EQ(woken.load(), 0);
  s.release_writes();
  ASSERT_TRUE(eventually([&] { return st.durable_index() == 3; }));
  EXPECT_GE(woken.load(), 1);
  EXPECT_EQ(s.applied_count(), 3u);
  st.stop();
  EXPECT_FALSE(st.abandoned());
  EXPECT_EQ(load_fresh(s).log.size(), 3u);
}

// The order the host called the methods in is the order rkv sees the requests:
// a conflict that truncates the log right after an append waits for that
// append's Puts, then deletes the stale tail top down, then puts the new entries.
// A replace run beside the queue (not through it) would delete entries the
// writer has yet to put, and the writer would then put them back over the new log.
TEST(RkvLogStoreWriter, ATruncationAfterAnAppendLandsAfterItsPuts) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  st.start([] {});
  s.hold_writes();
  st.append(entries(1, 1, 5), 0, 5);
  std::vector<raft::Entry> next = entries(1, 1, 2);
  add(next, 2, 3, 4);  // a new leader's entries conflict from index 3
  std::atomic<bool> replaced{false};
  std::thread t([&] {
    st.replace_log(0, 0, next);
    replaced = true;
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_FALSE(replaced.load()) << "replace_log returned before the append ahead of it ran";
  EXPECT_EQ(s.applied_count(), 0u);
  s.release_writes();
  t.join();
  EXPECT_EQ(st.durable_index(), 0u);  // nothing appended since the replace
  const auto ms = s.applied();
  std::vector<std::pair<bool, raft::Index>> got;
  for (const auto& m : ms) got.emplace_back(m.put, log_index(st, str(m.key)));
  const std::vector<std::pair<bool, raft::Index>> want{
      {true, 1},  {true, 2},  {true, 3},  {true, 4}, {true, 5},  // the append
      {false, 5}, {false, 4}, {false, 3},                        // the stale tail, top down
      {true, 3},  {true, 4},                                     // the new entries
  };
  EXPECT_EQ(got, want);
  st.stop();
  const auto ps = load_fresh(s);
  ASSERT_EQ(ps.log.size(), 4u);
  EXPECT_EQ(ps.log[1].term, 1u);
  EXPECT_EQ(ps.log[2].term, 2u);
  EXPECT_EQ(ps.log[3].term, 2u);
}

TEST(RkvLogStoreWriter, AWriteAbandonedAtStopEndsTheWriterAndEveryLaterCallThrows) {
  std::string addr;
  {
    KvServer gone;  // a port with nothing behind it once this closes
    addr = gone.addr();
  }
  rkv::RkvLogStore::Options o;
  o.client.addrs = {addr};
  o.ns = "t";
  o.replica = 1;
  o.attempt_timeout = std::chrono::milliseconds(100);
  o.stop_grace = std::chrono::milliseconds(200);
  rkv::RkvLogStore st(std::move(o));
  st.start([] {});
  st.append(entries(1, 1, 2), 0, 2);  // the writer retries the unavailable store
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  EXPECT_FALSE(st.abandoned()) << "no stop yet: retried without end";
  st.request_stop();
  ASSERT_TRUE(eventually([&] { return st.abandoned(); }, 3000));
  EXPECT_EQ(st.durable_index(), 0u);
  EXPECT_THROW(st.append(entries(1, 3, 3), 0, 3), raft::StoreStopped);
  EXPECT_THROW(st.save_meta(2, std::nullopt), raft::StoreStopped);
  st.stop();
}

// ---- issue 213: the image and the compaction off the loop -------------------

std::size_t keys_with(const KvServer& s, const std::string& prefix) {
  std::size_t n = 0;
  for (const auto& [k, v] : const_cast<KvServer&>(s).kv()) {
    if (str(k).rfind(prefix, 0) == 0) ++n;
  }
  return n;
}

// The host's own compaction on the rkv store: the image thread publishes the
// snapshot (chunks, then the manifest, on the low queue), and the loop's share is
// a save_snapshot() that sends nothing and a compact() it does not wait on. The
// loop waits for no request (the counts), every covered Delete comes after the
// manifest that covers it, ascending, and an append queued meanwhile goes out
// after at most one low request. rkv answers nothing from compact() until the
// append is queued: with replies flowing, a test thread descheduled between
// compact() and append() let the writer send further Deletes legitimately (the
// high queue was empty), so the order depended on the scheduler.
TEST(RkvLogStoreOffLoop, AnOwnCompactionCostsTheLoopNoRequestAndDeletesAfterTheManifest) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  st.start([] {});
  auto log = entries(1, 1, 10);
  st.append(log, 0, 10);
  st.drain();
  const std::size_t mark = s.applied_count();
  const std::string img = image(70);  // 5 chunks
  std::thread image_thread([&] { EXPECT_TRUE(st.publish_snapshot(6, 1, img)); });
  image_thread.join();  // the host posts the image only once this returned
  // The loop's next pass.
  st.save_snapshot(6, 1, img);  // held already: nothing sent
  s.hold_writes();              // rkv answers no Put or Delete until released
  EXPECT_TRUE(st.compact(6, 1));
  add(log, 1, 11, 12);
  st.append(log, 10, 12);
  // The writer ran compact's job (no request) and sent the low request due after
  // it, which rkv holds; the append's job waits behind that one request.
  ASSERT_TRUE(eventually([&] { return s.writes_in_flight() == 1; }));
  EXPECT_EQ(st.queued_high_jobs(), 1u) << "the append is queued behind the held request";
  s.release_writes();
  st.drain();
  EXPECT_EQ(st.waited_snapshot_requests(), 0u);
  EXPECT_EQ(st.waited_replace_requests(), 0u);
  EXPECT_EQ(st.waited_meta_requests(), 0u);
  const auto ms = s.applied();
  std::vector<std::string> kinds;  // c chunk, m manifest, d<i> delete, p<i> put
  for (std::size_t i = mark; i < ms.size(); ++i) {
    const std::string k = str(ms[i].key);
    if (k == st.snap_key()) {
      kinds.push_back("m");
    } else if (k.rfind(st.prefix() + "snapc/", 0) == 0) {
      kinds.push_back("c");
    } else {
      kinds.push_back((ms[i].put ? "p" : "d") + std::to_string(log_index(st, k)));
    }
  }
  const std::vector<std::string> want{"c",  "c",  "c",  "c",  "c",  "m",
                                      "d1", "d2", "d3", "d4", "d5", "d6"};
  std::vector<std::string> low;
  std::size_t p11 = kinds.size(), p12 = kinds.size();
  for (std::size_t i = 0; i < kinds.size(); ++i) {
    if (kinds[i] == "p11")
      p11 = i;
    else if (kinds[i] == "p12")
      p12 = i;
    else
      low.push_back(kinds[i]);
  }
  EXPECT_EQ(low, want) << "the image, then the covered entries ascending";
  ASSERT_LT(p11, kinds.size());
  EXPECT_LT(p11, p12);
  // The append was queued while the low request due after compact's high job was
  // held: at most that one low request went out before its Put.
  std::size_t first_delete = kinds.size();
  for (std::size_t i = 0; i < kinds.size(); ++i) {
    if (kinds[i][0] == 'd') {
      first_delete = i;
      break;
    }
  }
  ASSERT_LT(first_delete, kinds.size());
  EXPECT_LE(p11, first_delete + 1) << "the append waited behind the compaction's Deletes";
  st.stop();
  const auto ps = load_fresh(s);
  EXPECT_EQ(ps.snapshot_index, 6u);
  EXPECT_EQ(ps.snapshot, img);
  ASSERT_EQ(ps.log.size(), 6u);
  EXPECT_EQ(ps.log.front().index, 7u);
  EXPECT_EQ(keys_with(s, st.prefix() + "log/"), 6u) << "covered entries deleted";
}

// The other half of the fairness rule: low work is not starved by a stream of high
// jobs. Ten appends queued behind a compaction, one job each, while rkv answers
// nothing: once released, a covered Delete goes out after each high job, so all six
// are out before the tenth append's Put.
TEST(RkvLogStoreOffLoop, LowWorkRunsBetweenHighJobsUnderAStreamOfAppends) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  auto log = entries(1, 1, 10);
  st.append(log, 0, 10);
  st.save_snapshot(6, 1, image(20));  // before start(): run here
  st.start([] {});
  const std::size_t mark = s.applied_count();
  s.hold_writes();
  ASSERT_TRUE(st.compact(6, 1));
  for (raft::Index i = 11; i <= 20; ++i) {
    add(log, 1, i, i);
    st.append(log, log.size() - 1, i);
  }
  s.release_writes();
  st.drain();
  st.stop();
  const auto ms = s.applied();
  std::size_t deletes = 0, put20 = ms.size();
  for (std::size_t i = mark; i < ms.size(); ++i) {
    const raft::Index idx = log_index(st, str(ms[i].key));
    if (!ms[i].put && put20 == ms.size()) ++deletes;
    if (ms[i].put && idx == 20) put20 = i;
  }
  ASSERT_LT(put20, ms.size());
  EXPECT_EQ(deletes, 6u) << "covered Deletes waited for the appends to end";
}

// Condition 1 of the #213 approval: with a garbage collection of 100,000 Deletes
// queued on a slow store, an append waits for at most one low request, by the
// request order and by this test's clock. A writer that runs low work FIFO with
// high work sends the append after every Delete (100,000 x 5 ms here).
TEST(RkvLogStoreOffLoop, AnAppendWaitsAtMostOneLowRequestBehindAHundredThousandDeletes) {
  constexpr raft::Index kN = 100000;
  KvServer s;
  auto o = options(s);
  o.scan_page = 4096;
  {
    rkv_test::Kv kv;
    rkv::RkvLogStore probe(o);
    for (raft::Index i = 1; i <= kN; ++i) {
      rkv::Bytes v(8, 0);
      v[0] = 1;  // term 1
      v.push_back('e');
      kv[probe.log_key(i)] = v;
    }
    s.set_kv(std::move(kv));
  }
  rkv::RkvLogStore st(o);
  ASSERT_EQ(st.load().log.size(), kN);
  st.save_snapshot(kN, 1, image(20));  // before start(): run here
  st.start([] {});
  s.write_delay_us = 5000;
  ASSERT_TRUE(st.compact(kN, 1));
  // The garbage collection is under way.
  ASSERT_TRUE(
      eventually([&] { return s.applied_count() >= 2 + (image(20).size() + 15) / 16 + 3; }, 10000));
  const std::size_t mark = s.applied_count();
  const auto t0 = std::chrono::steady_clock::now();
  std::vector<raft::Entry> next{{1, kN + 1, std::string("e") + '\0'}};
  st.append(next, 0, kN + 1);
  const bool durable = eventually([&] { return st.durable_index() == kN + 1; }, 2000);
  const auto waited = std::chrono::steady_clock::now() - t0;
  ASSERT_TRUE(durable) << "the append is still queued after 2 s (400 Deletes' worth)";
  // Two writes of 5 ms: the low one in flight or due, then its own Put.
  EXPECT_LT(waited, std::chrono::milliseconds(1000));
  const auto ms = s.applied();
  std::size_t deletes_before = 0;
  bool found = false;
  for (std::size_t i = mark; i < ms.size(); ++i) {
    if (ms[i].put && log_index(st, str(ms[i].key)) == kN + 1) {
      found = true;
      break;
    }
    if (!ms[i].put) ++deletes_before;
  }
  ASSERT_TRUE(found);
  // One low request in flight when append() was called, plus at most one that
  // landed between reading the count and the call.
  EXPECT_LE(deletes_before, 2u);
  s.write_delay_us = 0;
  st.stop();  // drops the queued Deletes: load() deletes the rest
  EXPECT_FALSE(st.abandoned());
  EXPECT_GT(keys_with(s, st.prefix() + "log/"), kN / 2) << "stop() ran the queued Deletes";
}

// Condition 4: a compaction never overtakes its snapshot. compact(base) refuses
// until a manifest at or past base is acknowledged, so no covered entry is ever
// deleted under an older manifest: at every crash point the entries above the
// durable snapshot are all there.
TEST(RkvLogStoreOffLoop, ACompactionBeforeItsManifestIsRefusedAndNoCrashPointLosesAnEntry) {
  KvServer s;
  rkv_test::Kv kv0;
  std::size_t mark = 0;
  std::deque<Mutation> ms;
  rkv::RkvLogStore probe(options(s));
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    st.append(entries(1, 1, 10), 0, 10);
    kv0 = s.kv();
    mark = s.applied_count();
    EXPECT_FALSE(st.compact(6, 1)) << "no snapshot held";
    EXPECT_EQ(s.applied_count(), mark) << "a refused compaction sends nothing";
    EXPECT_TRUE(st.publish_snapshot(6, 1, image(70)));
    EXPECT_FALSE(st.compact(7, 1)) << "past the held snapshot";
    EXPECT_TRUE(st.compact(6, 1));
    ms = s.applied();
  }
  ASSERT_GE(ms.size() - mark, 5u + 1u + 6u);
  for (std::size_t n = 0; n <= ms.size() - mark; ++n) {
    SCOPED_TRACE("crash after " + std::to_string(n));
    rkv_test::Kv kv = kv0;
    for (std::size_t i = 0; i < n; ++i) rkv_test::apply_mutation(kv, ms[mark + i]);
    // The durable manifest, read straight from the map, and every entry above it.
    raft::Index si = 0;
    const auto m = kv.find(probe.snap_key());
    if (m != kv.end()) {
      for (unsigned b = 0; b < 8; ++b) si |= static_cast<raft::Index>(m->second[b]) << (8 * b);
    }
    for (raft::Index i = si + 1; i <= 10; ++i) {
      ASSERT_TRUE(kv.count(probe.log_key(i))) << "entry " << i << " gone under snapshot " << si;
    }
    KvServer t;
    t.set_kv(kv);
    const auto ps = load_fresh(t);
    EXPECT_EQ(ps.snapshot_index, si);
    ASSERT_EQ(ps.log.size(), 10 - si);
    EXPECT_EQ(ps.log.front().index, si + 1);
  }
}

// Condition 5: compact's high job sends nothing. A crash right after it (the
// manifest at 6 durable, no covered entry deleted yet) loads the snapshot and the
// entries after it; load() deletes the covered ones. Every later crash point (some
// covered Deletes done, ascending) loads the same.
TEST(RkvLogStoreOffLoop, ACrashRightAfterACompactionWithNoDeleteYetLoads) {
  KvServer s;
  std::size_t at_manifest = 0, after_compact = 0;
  rkv_test::Kv kv0;
  std::deque<Mutation> ms;
  std::size_t mark = 0;
  {
    rkv::RkvLogStore st(options(s));
    st.load();
    st.append(entries(1, 1, 10), 0, 10);
    kv0 = s.kv();
    mark = s.applied_count();
    st.start([] {});
    EXPECT_TRUE(st.publish_snapshot(6, 1, image(70)));  // returns once the manifest is in
    st.drain();
    at_manifest = s.applied_count() - mark;
    s.hold_writes();  // the compaction's first Delete waits here
    ASSERT_TRUE(st.compact(6, 1));
    ASSERT_TRUE(eventually([&] { return s.writes_in_flight() == 1; }))
        << "the first covered Delete";
    after_compact = s.applied_count() - mark;  // compact's high job ran; it sent nothing
    s.release_writes();
    st.drain();
    st.stop();
    ms = s.applied();
  }
  EXPECT_EQ(at_manifest, 6u);  // 5 chunks + the manifest
  EXPECT_EQ(after_compact, at_manifest) << "compact's high job writes nothing";
  EXPECT_EQ(ms.size() - mark, at_manifest + 6) << "then the six covered Deletes";
  for (std::size_t n = at_manifest; n <= ms.size() - mark; ++n) {
    SCOPED_TRACE("crash after " + std::to_string(n));
    rkv_test::Kv kv = kv0;
    for (std::size_t i = 0; i < n; ++i) rkv_test::apply_mutation(kv, ms[mark + i]);
    KvServer t;
    t.set_kv(kv);
    const auto ps = load_fresh(t);
    EXPECT_EQ(ps.snapshot_index, 6u);
    ASSERT_EQ(ps.log.size(), 4u);
    EXPECT_EQ(ps.log.front().index, 7u);
    rkv::RkvLogStore probe(options(t));
    EXPECT_EQ(keys_with(t, probe.prefix() + "log/"), 4u) << "load() deleted the covered entries";
  }
}

// Interleaved on the writer: an image published, a compaction, appends and a
// second image with its compaction, in the order the two queues sent them. Every
// prefix of that order loads to a state the node had.
TEST(RkvLogStoreOffLoop, CrashAtEveryPointOfPublishCompactAndAppendsInterleaved) {
  every_crash_point([](rkv::RkvLogStore& st) { st.append(entries(1, 1, 10), 0, 10); },
                    [](rkv::RkvLogStore& st) {
                      st.start([] {});
                      auto log = entries(1, 1, 10);
                      const std::string img = image(70);
                      std::thread t([&] { st.publish_snapshot(4, 1, img); });
                      t.join();
                      st.save_snapshot(4, 1, img);
                      ASSERT_TRUE(st.compact(4, 1));
                      add(log, 1, 11, 14);
                      st.append(log, 10, 14);
                      const std::string img2 = image(40);
                      std::thread t2([&] { st.publish_snapshot(9, 1, img2); });
                      st.append(log, 14, 14);  // nothing new: no request
                      add(log, 2, 15, 16);
                      st.append(log, 14, 16);
                      t2.join();
                      ASSERT_TRUE(st.compact(9, 1));
                      st.drain();
                      st.stop();
                    },
                    5 + 1 + 4 + 4 + 3 + 1 + 5 + 2, {{4, 1}});
}

// A snapshot installed from a leader whose log conflicts at its index, while an
// own compaction's Deletes are still queued: the marker Delete (the entry at the
// snapshot index, another term) goes out in the replace job, before its Puts.
TEST(RkvLogStoreOffLoop, CrashAtEveryPointOfAConflictingInstallWithGarbagePending) {
  every_crash_point([](rkv::RkvLogStore& st) { st.append(entries(1, 1, 10), 0, 10); },
                    [](rkv::RkvLogStore& st) {
                      st.start([] {});
                      st.publish_snapshot(4, 1, image(20));
                      ASSERT_TRUE(st.compact(4, 1));  // Deletes of 1..4 queued low
                      st.save_snapshot(8, 2, image(40));
                      st.replace_log(8, 2, entries(2, 9, 12));
                      st.drain();
                      st.stop();
                    },
                    2 + 1 + 3 + 1 + 4 + 2 + 1 + 4, {{4, 1}});
}

TEST(RkvLogStoreOffLoop, TheMarkerDeleteComesBeforeAnyPutOfTheReplacement) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  st.append(entries(1, 1, 10), 0, 10);
  st.start([] {});
  st.publish_snapshot(4, 1, image(20));
  ASSERT_TRUE(st.compact(4, 1));
  const std::size_t mark = s.applied_count();
  st.save_snapshot(8, 2, image(40));
  st.replace_log(8, 2, entries(2, 9, 12));
  st.drain();
  st.stop();
  const auto ms = s.applied();
  std::size_t manifest = ms.size(), marker = ms.size(), first_put = ms.size();
  for (std::size_t i = mark; i < ms.size(); ++i) {
    const std::string k = str(ms[i].key);
    if (k == st.snap_key() && manifest == ms.size()) manifest = i;
    const raft::Index idx = log_index(st, k);
    if (!ms[i].put && idx == 8) marker = i;
    if (ms[i].put && idx > 8 && first_put == ms.size()) first_put = i;
  }
  ASSERT_LT(marker, ms.size());
  EXPECT_LT(manifest, marker);
  EXPECT_LT(marker, first_put);
  const auto ps = load_fresh(s);
  EXPECT_EQ(ps.snapshot_index, 8u);
  ASSERT_EQ(ps.log.size(), 4u);
  EXPECT_EQ(ps.log.front().term, 2u);
}

// Condition 6: garbage is collected on the low queue. A publish dropped part way
// (an install past it landed between its chunks) deletes the chunks it wrote; a
// new manifest deletes the old snapshot's chunks.
TEST(RkvLogStoreOffLoop, ASkippedPublishAndAnOldSnapshotLeaveNoChunks) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  st.append(entries(1, 1, 10), 0, 10);
  st.start([] {});
  const std::string chunks6 = st.prefix() + "snapc/0000000000000006/";
  const std::string chunks8 = st.prefix() + "snapc/0000000000000008/";
  s.hold_writes();
  const std::string img = image(70);  // 5 chunks
  std::atomic<bool> published{false};
  std::thread image_thread([&] {
    st.publish_snapshot(6, 1, img);
    published = true;
  });
  ASSERT_TRUE(eventually([&] { return s.writes_in_flight() == 1; })) << "chunk 0 of 6 in flight";
  std::thread loop([&] { st.save_snapshot(8, 1, image(40)); });  // high: next after chunk 0
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  s.release_writes();
  loop.join();
  image_thread.join();
  st.drain();
  EXPECT_TRUE(published.load());
  EXPECT_EQ(keys_with(s, chunks6), 0u) << "the dropped publish's chunks are deleted";
  EXPECT_EQ(keys_with(s, chunks8), 3u);
  // An own image past it: the manifest switches, then 8's chunks go.
  EXPECT_TRUE(st.publish_snapshot(9, 1, image(20)));
  st.drain();
  EXPECT_EQ(keys_with(s, chunks8), 0u) << "the old snapshot's chunks are deleted";
  EXPECT_EQ(keys_with(s, st.prefix() + "snapc/"), 2u);
  st.stop();
  const auto ps = load_fresh(s);
  EXPECT_EQ(ps.snapshot_index, 9u);
}

// A publish dropped at its manifest step because an install at the same index
// landed meanwhile deletes the chunks it wrote, except those the installed
// snapshot now owns: the keys are the same (snapc/<index>/<part>). Holds fix the
// order: the publish's chunks 0 and 1 are in, its chunk 2 Put waits, the install
// is queued behind it as a high job, then chunk 2 goes, the install runs (all its
// chunks and its manifest), and the publish's manifest step finds index 8 stored.
TEST(RkvLogStoreOffLoop, ADroppedPublishKeepsTheChunksOfAnInstallAtTheSameIndex) {
  KvServer s;
  rkv::RkvLogStore st(options(s));
  st.load();
  st.append(entries(1, 1, 10), 0, 10);
  st.start([] {});
  const std::string chunks8 = st.prefix() + "snapc/0000000000000008/";
  const std::string img = image(40);  // 3 chunks
  s.hold_key(st.chunk_key(8, 2));
  std::atomic<bool> published{false};
  std::thread image_thread([&] {
    st.publish_snapshot(8, 1, img);
    published = true;
  });
  ASSERT_TRUE(eventually([&] { return s.writes_waiting_on_keys() == 1; }))
      << "the publish's chunk 2 Put waits";
  std::thread loop([&] { st.save_snapshot(8, 1, img); });  // the same snapshot, installed
  ASSERT_TRUE(eventually([&] { return st.queued_high_jobs() == 1; }))
      << "the install is queued behind the held chunk";
  s.release_key(st.chunk_key(8, 2));
  loop.join();
  image_thread.join();
  st.drain();
  EXPECT_TRUE(published.load());
  EXPECT_EQ(st.waited_snapshot_requests(), 4u) << "the install ran: 3 chunks and its manifest";
  EXPECT_EQ(keys_with(s, chunks8), 3u) << "the installed snapshot's chunks are kept";
  st.stop();
  const auto ps = load_fresh(s);  // exits 3 on a missing chunk
  EXPECT_EQ(ps.snapshot_index, 8u);
  EXPECT_EQ(ps.snapshot, img);
}

}  // namespace
