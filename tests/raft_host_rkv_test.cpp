// RaftHost on the rkv store, against the in-process rkv double (rkv_kv_server.h):
// what the host does with the store around its own compaction (issue 213). One
// replica, so the leader's own durable index is the whole commit rule, and holds
// on single keys of the double fix the order of every step. No clock decides a
// result; the waits below only bound a hang.
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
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

// The leader's own compaction goes through LogStore::compact(), which changes no
// entry: it must not count as durable an entry whose Put is still queued (the
// replace_log() path marks the whole log durable because it waited for every Put).
// The image at 20 is published with its manifest Put held, entry 21 is appended
// behind it with its own Put held, then the manifest goes: the loop compacts to 20
// while 21's Put waits. 21 must not commit, and its order must not be answered,
// until that Put is acknowledged.
TEST(RaftHostRkv, AnOwnCompactionCountsNoEntryWhosePutIsQueued) {
  KvServer s;
  rkv::RkvLogStore::Options o;
  o.client.addrs = {s.addr()};
  o.ns = "h";
  o.chunk_bytes = 16;
  auto store = std::make_shared<WatchedStore>(o);

  exchange::ReplicaConfig cfg;
  cfg.replicas = {"127.0.0.1:1"};  // one replica: never dialled
  cfg.id = 0;
  cfg.store = store;
  cfg.snapshot_every = 20;
  cfg.image_phase = 0;  // images at 20, 40, ...
  std::atomic<uint64_t> applied{0};
  // Declared before the host: its image thread uses them until the host stops.
  std::mutex copy_mu;
  uint64_t copy_applied = 0;
  exchange::RaftHost host(
      cfg, [&](const exchange::Message&, std::vector<exchange::Event>&) { ++applied; },
      [] { return std::string(); }, [](const std::string&) { return true; });
  exchange::RaftHost::ImageCopy copy;
  copy.apply = [&](const exchange::Message&) {
    std::lock_guard<std::mutex> g(copy_mu);
    ++copy_applied;
  };
  copy.restore = [](const std::string&) { return true; };
  copy.take = [&] {
    std::lock_guard<std::mutex> g(copy_mu);
    return "image after " + std::to_string(copy_applied) + " orders";
  };
  copy.before_publish = [] {};
  host.set_image_copy(std::move(copy));
  host.start();
  // A failed ASSERT returns with keys held: release them before the host stops, or
  // its writer waits on a held Put for ever.
  struct Release {
    KvServer& s;
    std::vector<std::string> keys;
    ~Release() {
      for (const auto& k : keys) s.release_key(k);
    }
  } release{s, {store->snap_key(), store->log_key(21)}};

  ASSERT_TRUE(wait_for([&] { return host.role() == raft::Role::Leader; }));
  ASSERT_TRUE(wait_for([&] { return host.commit_index() >= 1; }));  // its no-op
  for (uint64_t id = 1; host.commit_index() < 19; ++id) {
    auto a = std::make_shared<Answer>();
    submit(host, id, a);
    ASSERT_TRUE(wait_for([&] { return a->done.load(); }));
    ASSERT_TRUE(a->applied);
  }
  ASSERT_EQ(host.commit_index(), 19u);
  ASSERT_EQ(host.snapshot_index(), 0u);

  s.hold_key(store->snap_key());
  s.hold_key(store->log_key(21));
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

}  // namespace
