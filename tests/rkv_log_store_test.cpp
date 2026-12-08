// rkv::RkvLogStore against an in-process rkv stand-in (tests/rkv_kv_server.h):
// round trips, the request orders the header promises, and for append, conflict
// replace, compaction and an installed snapshot, a crash after EVERY prefix of
// the requests sent leaves a state that load() accepts and that the node had.
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "raft/raft.h"
#include "rkv/rkv_log_store.h"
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

rkv::Bytes bytes(const std::string& s) { return rkv::Bytes(s.begin(), s.end()); }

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
  auto u = rkv::parse_store_url("rkv://127.0.0.1:24100,127.0.0.1:24200/ns-1.a_b?cluster=18369602397475290863");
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
    st.append(log, 0, 5);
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
raft::Index log_index(const rkv::RkvLogStore& st, const rkv::Bytes& key) {
  const std::string k = str(key), p = st.prefix() + "log/";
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
    const raft::Index idx = log_index(st, ms[i].key);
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
    dels.push_back(log_index(st, ms[i].key));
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
void check_state(const raft::PersistentState& ps, const Shape& before, const Shape& after,
                 const std::string& where) {
  SCOPED_TRACE(where);
  ASSERT_TRUE((ps.snapshot_index == before.si && ps.snapshot_term == before.st) ||
              (ps.snapshot_index == after.si && ps.snapshot_term == after.st))
      << "snapshot " << ps.snapshot_index;
  raft::Term prev = ps.snapshot_term;
  for (std::size_t i = 0; i < ps.log.size(); ++i) {
    const auto& e = ps.log[i];
    EXPECT_EQ(e.index, ps.snapshot_index + 1 + i) << "consecutive, continuing the snapshot";
    EXPECT_GE(e.term, prev) << "terms never decrease (index " << e.index << ")";
    prev = e.term;
    const auto b = before.terms.find(e.index), a = after.terms.find(e.index);
    EXPECT_TRUE((b != before.terms.end() && b->second == e.term) || (a != after.terms.end() && a->second == e.term))
        << "entry " << e.index << " term " << e.term << " is in neither log";
    EXPECT_EQ(e.payload.substr(0, 1), "e");
  }
}

// Sets up `setup` on a fresh server, runs `op` on the store that did the setup,
// and then, for every prefix of the Puts and Deletes `op` sent, loads a fresh
// store from the map as it stood after that prefix.
void every_crash_point(const std::function<void(rkv::RkvLogStore&)>& setup,
                       const std::function<void(rkv::RkvLogStore&)>& op, std::size_t want_requests_at_least) {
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
    check_state(ps, before, after, "crash after " + std::to_string(n) + " of " + std::to_string(ms.size() - mark));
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
  every_crash_point([](rkv::RkvLogStore& st) {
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
  for (const auto& [k, v] : s.kv()) EXPECT_EQ(log_index(probe, k), 0u) << "the dropped log is deleted";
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
    kv.erase(bytes(st.log_key(3)));
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a missing chunk
    st.save_snapshot(2, 1, image(40));
    auto kv = s.kv();
    const std::string c = st.chunk_key(2, 1);
    kv.erase(rkv::Bytes(c.begin(), c.end()));
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a changed chunk byte
    st.save_snapshot(2, 1, image(40));
    auto kv = s.kv();
    const std::string c = st.chunk_key(2, 0);
    kv[rkv::Bytes(c.begin(), c.end())][3] ^= 1;
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a log that starts after the snapshot
    st.save_snapshot(2, 1, image(10));
    auto kv = s.kv();
    for (raft::Index i = 1; i <= 3; ++i) kv.erase(bytes(st.log_key(i)));
    s.set_kv(kv);
  });
  damaged([](KvServer& s, rkv::RkvLogStore& st) {  // a malformed meta
    auto kv = s.kv();
    const std::string k = st.meta_key();
    kv[rkv::Bytes(k.begin(), k.end())] = rkv::Bytes{1, 2, 3};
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

}  // namespace
