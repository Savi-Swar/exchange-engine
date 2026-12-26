// RaftHost on the rkv store, against the in-process rkv double (rkv_kv_server.h):
// what the host does with the store around its own image and compaction (issue
// 213). One replica, so the leader's own durable index is the whole commit rule,
// and holds on single keys of the double fix the order of every step. Only the
// stop test's bound is a clock (PR 206's); the other waits only bound a hang.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "rkv/rkv_log_store.h"
#include "rkv_kv_server.h"
#include "server/replica.h"

namespace {

using rkv_test::KvServer;
using namespace std::chrono_literals;

// The store as the host sees it, plus what the test needs to know about the
// loop's calls: the last index it handed to append() and how many compactions
// the store took.
class WatchedStore : public rkv::RkvLogStore {
 public:
  using RkvLogStore::RkvLogStore;
  void append(const std::vector<raft::Entry>& log, std::size_t from, raft::Index last) override {
    RkvLogStore::append(log, from, last);
    appended = last;
  }
  bool compact(raft::Index base, raft::Term base_term) override {
    const bool ok = RkvLogStore::compact(base, base_term);
    if (ok) ++compactions;
    return ok;
  }
  std::atomic<raft::Index> appended{0};
  std::atomic<int> compactions{0};
};

template <class F>
bool wait_for(F f, std::chrono::milliseconds limit = 10s) {
  const auto end = std::chrono::steady_clock::now() + limit;
  while (!f()) {
    if (std::chrono::steady_clock::now() > end) return false;
    std::this_thread::sleep_for(1ms);
  }
  return true;
}

exchange::Message order(uint64_t id) {
  exchange::Message m;
  std::memset(&m, 0, sizeof m);
  m.kind = exchange::MsgKind::New;
  m.order_id = id;
  m.account = 1;
  m.price = 100;
  m.qty = 1;
  return m;
}

struct Answer {
  std::atomic<bool> done{false};
  std::atomic<bool> applied{false};
};

void submit(exchange::RaftHost& h, uint64_t id, const std::shared_ptr<Answer>& a) {
  h.submit(order(id), 60s,
           [a](exchange::RaftHost::Result r, std::vector<exchange::Event>&&, const std::string&) {
             a->applied = r == exchange::RaftHost::Result::Applied;
             a->done = true;
           });
}

// One replica on a WatchedStore over the double, images every 20 entries at 20,
// 40, ... from an image copy that counts orders. Held keys are released before
// the host goes (a failed ASSERT returns with them held, and the host's stop would
// wait on a held Put through the store's grace).
struct Rig {
  explicit Rig(const std::function<void(rkv::RkvLogStore::Options&)>& tweak = {}) {
    rkv::RkvLogStore::Options o;
    o.client.addrs = {s.addr()};
    o.ns = "h";
    o.chunk_bytes = 16;
    if (tweak) tweak(o);
    store = std::make_shared<WatchedStore>(o);
    exchange::ReplicaConfig cfg;
    cfg.replicas = {"127.0.0.1:1"};  // one replica: never dialled
    cfg.id = 0;
    cfg.store = store;
    cfg.snapshot_every = 20;
    cfg.image_phase = 0;  // images at 20, 40, ...
    host = std::make_unique<exchange::RaftHost>(
        cfg, [this](const exchange::Message&, std::vector<exchange::Event>&) { ++applied; },
        [] { return std::string(); }, [](const std::string&) { return true; });
    exchange::RaftHost::ImageCopy copy;
    copy.apply = [this](const exchange::Message&) {
      std::lock_guard<std::mutex> g(copy_mu);
      ++copy_applied;
    };
    copy.restore = [](const std::string&) { return true; };
    copy.take = [this] {
      std::lock_guard<std::mutex> g(copy_mu);
      return "image after " + std::to_string(copy_applied) + " orders";
    };
    copy.before_publish = [this] { ++publishing; };
    host->set_image_copy(std::move(copy));
    host->start();
  }
  ~Rig() {
    for (const auto& k : held) s.release_key(k);
    host.reset();
  }
  void hold(const std::string& k) {
    held.push_back(k);
    s.hold_key(k);
  }
  // Leader, then orders until entry 19 is committed (1 is its no-op).
  void commit_to_19() {
    ASSERT_TRUE(wait_for([&] { return host->role() == raft::Role::Leader; }));
    ASSERT_TRUE(wait_for([&] { return host->commit_index() >= 1; }));
    for (uint64_t id = 1; host->commit_index() < 19; ++id) {
      auto a = std::make_shared<Answer>();
      submit(*host, id, a);
      ASSERT_TRUE(wait_for([&] { return a->done.load(); }));
      ASSERT_TRUE(a->applied);
    }
    ASSERT_EQ(host->commit_index(), 19u);
    ASSERT_EQ(host->snapshot_index(), 0u);
  }

  KvServer s;
  std::shared_ptr<WatchedStore> store;
  std::atomic<uint64_t> applied{0};
  std::mutex copy_mu;  // the image thread uses these until the host stops
  uint64_t copy_applied = 0;
  std::atomic<int> publishing{0};  // images handed to publish_snapshot()
  std::vector<std::string> held;
  std::unique_ptr<exchange::RaftHost> host;
};

// The leader's own compaction goes through LogStore::compact(), which changes no
// entry: it must not count as durable an entry whose Put is still queued (the
// replace_log() path marks the whole log durable because it waited for every Put).
// The image at 20 is published with its manifest Put held, entry 21 is appended
// behind it with its own Put held, then the manifest goes: the loop compacts to 20
// while 21's Put waits. 21 must not commit, and its order must not be answered,
// until that Put is acknowledged.
TEST(RaftHostRkv, AnOwnCompactionCountsNoEntryWhosePutIsQueued) {
  Rig r;
  auto& host = *r.host;
  auto& s = r.s;
  auto& store = r.store;
  ASSERT_NO_FATAL_FAILURE(r.commit_to_19());

  r.hold(store->snap_key());
  r.hold(store->log_key(21));
  auto a20 = std::make_shared<Answer>();
  submit(host, 1000, a20);  // index 20: its Put goes; then the image's manifest Put waits
  ASSERT_TRUE(wait_for([&] { return a20->done.load(); }));
  ASSERT_TRUE(a20->applied);
  ASSERT_TRUE(wait_for([&] { return s.writes_waiting_on_keys() == 1; }));  // the manifest
  auto a21 = std::make_shared<Answer>();
  submit(host, 1001, a21);  // index 21, appended behind the held manifest
  ASSERT_TRUE(wait_for([&] { return store->appended.load() == 21; }));
  EXPECT_EQ(store->compactions.load(), 0);

  s.release_key(store->snap_key());  // the manifest goes; 21's Put is next, and waits
  ASSERT_TRUE(wait_for([&] { return store->compactions.load() == 1; }));
  ASSERT_TRUE(wait_for([&] { return host.snapshot_index() == 20; }));
  ASSERT_TRUE(wait_for([&] { return s.writes_waiting_on_keys() == 1; }));  // 21's Put
  // A host that counted 21 durable at the compaction commits and answers it within
  // a pass or two; 2 s is ample. The right host cannot answer it at all here.
  EXPECT_FALSE(wait_for([&] { return a21->done.load(); }, 2s))
      << "21 answered while its Put was still held";
  EXPECT_EQ(host.commit_index(), 20u);
  EXPECT_EQ(store->durable_index(), 20u);
  EXPECT_EQ(store->waited_snapshot_requests(), 0u);
  EXPECT_EQ(store->waited_replace_requests(), 0u);

  s.release_key(store->log_key(21));
  ASSERT_TRUE(wait_for([&] { return a21->done.load(); }));
  EXPECT_TRUE(a21->applied);
  // The answer can come before the host publishes its commit index for the pass.
  EXPECT_TRUE(wait_for([&] { return host.commit_index() == 21; })) << host.commit_index();
  EXPECT_TRUE(wait_for([&] { return store->durable_index() == 21; })) << store->durable_index();
  host.request_stop();
  host.stop();
}

// stop() joins the image thread before the store's stop(), and that thread can be
// inside publish_snapshot(), waiting on a manifest Put the store does not answer
// (here a held key; an outage looks the same to the writer: each attempt fails at
// its deadline and is retried). After request_stop() the writer gives that Put up
// one attempt plus the grace later and marks the store abandoned, which must end
// the publish's wait, so the join, and the stop, return within PR 206's bound for
// a store write pending at a stop (one attempt + the grace + 3 s of slack; the
// server's bound adds its gRPC shutdown deadline, which a RaftHost has none of),
// and the stop counts as an abandoned write: exchange_server's exit 4.
TEST(RaftHostRkv, AStopWithTheImagesManifestPutUnansweredReturnsWithinTheBoundAsAbandoned) {
  constexpr auto kAttempt = 300ms, kGrace = 200ms;
  constexpr auto kBound = kAttempt + kGrace + 3s;
  Rig r([&](rkv::RkvLogStore::Options& o) {
    o.attempt_timeout = kAttempt;
    o.stop_grace = kGrace;
  });
  auto& host = *r.host;
  ASSERT_NO_FATAL_FAILURE(r.commit_to_19());

  r.hold(r.store->snap_key());
  auto a20 = std::make_shared<Answer>();
  submit(host, 1000, a20);  // index 20: the image at 20 is published; its manifest Put waits
  ASSERT_TRUE(wait_for([&] { return a20->done.load(); }));
  ASSERT_TRUE(wait_for([&] { return r.s.writes_waiting_on_keys() == 1; }));
  ASSERT_EQ(r.publishing.load(), 1);
  // The request retried is publish()'s low manifest step, checked rather than
  // inferred: the only held key is the manifest's, a second Put of it reaches the
  // double (the first attempt passed its deadline and was retried), no high job
  // is queued, and no waited (high) request was sent since the start.
  const std::string man = r.store->snap_key();
  ASSERT_TRUE(wait_for([&] { return r.s.held_put_attempts(man) >= 2; }))
      << r.s.held_put_attempts(man) << " Put attempts of the manifest";
  EXPECT_EQ(r.store->queued_high_jobs(), 0u);
  EXPECT_EQ(r.store->waited_snapshot_requests(), 0u);
  EXPECT_EQ(r.store->waited_replace_requests(), 0u);
  ASSERT_FALSE(r.store->abandoned()) << "no stop yet: retried without end";
  EXPECT_EQ(host.snapshot_index(), 0u);  // nothing compacted: the manifest is not in

  const auto t0 = std::chrono::steady_clock::now();
  host.request_stop();
  std::atomic<bool> stopped{false};
  std::thread stopper([&] {
    host.stop();
    stopped = true;
  });
  const bool in_bound = wait_for([&] { return stopped.load(); }, kBound);
  const auto ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0)
          .count();
  if (!wait_for([&] { return stopped.load(); }, 10s)) {
    // A hang: the image thread never left publish_snapshot(). Nothing can join it.
    std::fprintf(stderr, "host stop still running %lld ms after request_stop(): hung\n",
                 static_cast<long long>(ms) + 10000);
    std::fflush(stderr);
    std::_Exit(1);
  }
  stopper.join();
  EXPECT_TRUE(in_bound) << "stop took " << ms << " ms, bound "
                        << std::chrono::duration_cast<std::chrono::milliseconds>(kBound).count()
                        << " ms";
  std::printf("stop with the manifest Put unanswered returned in %lld ms\n",
              static_cast<long long>(ms));
  EXPECT_TRUE(r.store->abandoned());
  EXPECT_TRUE(host.store_write_abandoned()) << "exchange_server would exit 0, not 4";
}

}  // namespace
