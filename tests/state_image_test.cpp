// State images (the server's Raft snapshots, src/exchange/shard_image.h):
// cutting a flow at any point, saving the shard state, loading it into fresh
// objects and feeding both the rest of the flow must produce byte-identical
// events and market data. Version 2 images (written by builds before the
// per-order copies were folded into the book) must migrate to the same state,
// or be refused when their records disagree with the books.
#include <gtest/gtest.h>

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "exchange/market_data.h"
#include "exchange/risk.h"
#include "exchange/shard_image.h"
#include "legacy/image_v2.h"

using namespace exchange;

namespace {

std::vector<Message> fixture_flow() {
  std::vector<Message> v;
  FILE* f = std::fopen(EXCHANGE_FIXTURES "/flow_20k.bin", "rb");
  if (!f) return v;
  Message m;
  while (std::fread(&m, sizeof m, 1, f) == 1) v.push_back(m);
  std::fclose(f);
  return v;
}

// Random flow over 4 symbols and 6 accounts: limits, IOC, market orders,
// cancels and replaces of live and dead ids, so self-trade, risk rejects and
// replace-in-place all occur.
std::vector<Message> random_flow(uint64_t seed, size_t n) {
  uint64_t r = seed * 0x9E3779B97F4A7C15ull + 1;
  auto rnd = [&] {
    r ^= r << 13;
    r ^= r >> 7;
    r ^= r << 17;
    return r;
  };
  std::vector<Message> v;
  std::vector<std::pair<SymbolId, OrderId>> ids;
  // Ids count per symbol, as SDK ids do, so the same id lives on several
  // symbols at once and any state keyed by id alone would collide.
  OrderId next[4] = {1, 1, 1, 1};
  for (size_t i = 0; i < n; ++i) {
    Message m{};
    uint64_t k = rnd() % 100;
    m.symbol = static_cast<SymbolId>(rnd() % 4);
    if (k < 60 || ids.empty()) {
      m.kind = MsgKind::New;
      m.side = rnd() % 2 ? Side::Buy : Side::Sell;
      m.tif = rnd() % 10 == 0 ? TimeInForce::IOC : TimeInForce::GTC;
      m.order_id = next[m.symbol]++;
      m.account = static_cast<AccountId>(1 + rnd() % 6);
      m.price = rnd() % 25 == 0 ? 0 : static_cast<Price>(95 + rnd() % 11);
      m.qty = static_cast<Qty>(1 + rnd() % 20);
      ids.emplace_back(m.symbol, m.order_id);
    } else if (k < 80) {
      auto [s, id] = ids[rnd() % ids.size()];
      m.kind = MsgKind::Cancel;
      m.symbol = s;
      m.order_id = id;
    } else {
      auto [s, id] = ids[rnd() % ids.size()];
      m.kind = MsgKind::Replace;
      m.symbol = s;
      m.orig_order_id = id;
      m.order_id = next[m.symbol]++;
      m.price = static_cast<Price>(95 + rnd() % 11);
      m.qty = static_cast<Qty>(1 + rnd() % 30);
      ids.emplace_back(s, m.order_id);
    }
    v.push_back(m);
  }
  return v;
}

template <class Eng>
struct Shard {
  ShardLayout layout;
  RiskEngine<Eng> risk;
  MarketDataBuilder md;
  EventSink sink;
  uint64_t messages = 0, events_n = 0;
  std::string events;  // every event and md update, as bytes
  // What a build before the fold kept, tracked beside it for v2 images; the
  // old builder's feed must equal the current one's, update for update.
  bool legacy = true;
  legacy::MarketDataBuilderV2 old_md;
  legacy::OwnTrackerV2 old_own;

  explicit Shard(size_t symbols, RiskLimits l, const BookConfig& cfg = BookConfig{})
      : layout{0, 1, static_cast<uint32_t>(symbols)},
        risk(symbols, l, cfg),
        md(symbols),
        old_md(symbols),
        old_own(symbols) {}

  void apply(const Message& m) {
    sink.clear();
    risk.apply(m, sink);
    ++messages;
    events_n += sink.events.size();
    std::vector<MdUpdate> upd;
    md.on_events(m, sink.events.data(), sink.events.size(), risk.owners(), upd);
    if (legacy) {
      std::vector<MdUpdate> old_upd;
      old_md.on_events(m, sink.events.data(), sink.events.size(), old_upd);
      ASSERT_EQ(upd.size(), old_upd.size());
      ASSERT_EQ(std::memcmp(upd.data(), old_upd.data(), upd.size() * sizeof(MdUpdate)), 0)
          << "feed differs from the per-order builder's";
      old_own.track(m, sink.events.data(), sink.events.size());
    }
    events.append(reinterpret_cast<const char*>(sink.events.data()), sink.events.size() * sizeof(Event));
    events.append(reinterpret_cast<const char*>(upd.data()), upd.size() * sizeof(MdUpdate));
  }
  ShardCounters counters() const { return ShardCounters{sink.next_seq() - 1, messages, events_n}; }
  std::string save(int version = 3) {
    return write_shard_image(version, layout, risk, md, counters());
  }
  // A version 2 image exactly as the build before the fold wrote it.
  std::string save_frozen_v2() {
    return legacy::write_image_v2(layout, risk, legacy::decode_md_v2(old_md), counters(),
                                  old_own.maps());
  }
  bool load(const std::string& s, std::string* why = nullptr) {
    ShardCounters c;
    if (!read_shard_image(s, layout, risk, md, c, why)) return false;
    sink.set_last_seq(c.seq);
    messages = c.messages;
    events_n = c.events;
    legacy = false;  // its v2 trackers start empty: not comparable
    return true;
  }
};

template <class Eng>
void check_cuts(const std::vector<Message>& flow, size_t symbols, RiskLimits limits,
                const BookConfig& cfg = BookConfig{}) {
  ASSERT_FALSE(flow.empty());
  for (size_t cut : {size_t{0}, size_t{1}, flow.size() / 7, flow.size() / 2, flow.size() - 1}) {
    SCOPED_TRACE("cut at " + std::to_string(cut));
    Shard<Eng> a(symbols, limits, cfg);
    for (size_t i = 0; i < cut; ++i) a.apply(flow[i]);
    const std::string image = a.save();
    Shard<Eng> b(symbols, limits, cfg);
    ASSERT_TRUE(b.load(image));
    EXPECT_EQ(b.save(), image);  // the image is canonical: load then save is the identity
    // What a new market data subscriber sees right after the restore (the
    // snapshot carries the last sequence number) must match the original.
    for (SymbolId sym = 0; sym < symbols; ++sym) {
      std::vector<MdUpdate> sa, sb;
      a.md.snapshot(sym, 1000, sa);
      b.md.snapshot(sym, 1000, sb);
      ASSERT_EQ(sa.size(), sb.size());
      EXPECT_EQ(std::memcmp(sa.data(), sb.data(), sa.size() * sizeof(MdUpdate)), 0) << "symbol " << sym;
    }
    a.events.clear();
    for (size_t i = cut; i < flow.size(); ++i) {
      a.apply(flow[i]);
      b.apply(flow[i]);
    }
    ASSERT_EQ(a.events.size(), b.events.size());
    EXPECT_TRUE(a.events == b.events);
    EXPECT_EQ(a.save(), b.save());
  }
}

constexpr RiskLimits kLimits{25, 0, 60, 8};  // qty, notional (off), position, open orders

// random_flow with ids reused on purpose and Status queries mixed in, for the
// id history (DESIGN.md 14): every fourth New takes an id seen up to 60 ids
// earlier, and one message in ten becomes a Status on a recent or fresh id.
std::vector<Message> reuse_flow(uint64_t seed, size_t n) {
  std::vector<Message> v = random_flow(seed, n);
  std::vector<OrderId> seen[4];
  uint64_t r = seed + 77;
  for (Message& m : v) {
    r = r * 6364136223846793005ull + 1442695040888963407ull;
    const uint64_t k = r >> 33;
    auto& s = seen[m.symbol];
    if (k % 10 == 0) {
      m.kind = MsgKind::Status;
      m.order_id = s.empty() || k % 3 == 0 ? 100000 + k % 5000 : s[s.size() - 1 - k % std::min<size_t>(s.size(), 60)];
      continue;
    }
    if (m.kind == MsgKind::New && k % 4 == 1 && !s.empty())
      m.order_id = s[s.size() - 1 - k % std::min<size_t>(s.size(), 60)];
    if (m.kind == MsgKind::New || m.kind == MsgKind::Replace) s.push_back(m.order_id);
  }
  return v;
}

TEST(StateImage, RandomFlowFastBook) {
  for (uint64_t seed = 1; seed <= 5; ++seed) check_cuts<FastEngine>(random_flow(seed, 4000), 4, kLimits);
}

TEST(StateImage, RandomFlowMapBook) {
  for (uint64_t seed = 1; seed <= 3; ++seed) check_cuts<MapEngine>(random_flow(seed, 4000), 4, kLimits);
}

// The ring round-trips (ids, seqs, fence bits), the index is rebuilt, and a
// restored book rejects the same duplicates and answers the same Status: cuts
// fall before and after the small histories wrap.
TEST(StateImage, IdHistoryRoundTripsBeforeAndAfterTheRingWraps) {
  for (size_t n : {size_t{1}, size_t{7}, size_t{64}, size_t{1} << 18}) {
    SCOPED_TRACE("id_history " + std::to_string(n));
    BookConfig cfg;
    cfg.id_history = n;
    for (uint64_t seed = 1; seed <= 3; ++seed) {
      check_cuts<FastEngine>(reuse_flow(seed, 3000), 4, kLimits, cfg);
      check_cuts<MapEngine>(reuse_flow(seed, 3000), 4, kLimits, cfg);
    }
  }
}

// Books deeper than the id map's 1,024-order start (BookConfig::initial_ids): 8,000
// resting orders over 4 symbols that do not cross, then random_flow's mix with its ids
// moved past them. Cuts fall inside the deep part, so images hold books of up to ~2,000
// orders; a restore into a default book grows its id map while it restores.
std::vector<Message> deep_flow(uint64_t seed) {
  std::vector<Message> v;
  OrderId next[4] = {1, 1, 1, 1};
  for (size_t i = 0; i < 8000; ++i) {
    Message m{};
    m.kind = MsgKind::New;
    m.symbol = static_cast<SymbolId>(i % 4);
    m.side = (i / 4) % 2 ? Side::Buy : Side::Sell;
    m.tif = TimeInForce::GTC;
    m.order_id = next[m.symbol]++;
    m.account = static_cast<AccountId>(1 + i % 6);
    m.price = static_cast<Price>(m.side == Side::Buy ? 50 + i % 45 : 106 + i % 45);
    m.qty = static_cast<Qty>(1 + i % 20);
    v.push_back(m);
  }
  for (Message m : random_flow(seed, 4000)) {
    m.order_id += 100000;
    if (m.kind == MsgKind::Replace) m.orig_order_id += 100000;
    v.push_back(m);
  }
  return v;
}

TEST(StateImage, DeepBooksRestoreIntoTheDefaultIdMap) {
  for (uint64_t seed = 1; seed <= 2; ++seed) {
    check_cuts<FastEngine>(deep_flow(seed), 4, RiskLimits{});
    check_cuts<MapEngine>(deep_flow(seed), 4, RiskLimits{});
  }
}

// An image is the same whatever the id map's starting size: one written by a shard whose
// books start at 65,536 ids (the default before 2026-12-30, --initial-orders 65536) loads
// into a default shard, which then answers the rest of the flow exactly as the writer does.
TEST(StateImage, AnImageFromALargeIdMapLoadsIntoTheDefaultOne) {
  const auto flow = deep_flow(3);
  BookConfig big;
  big.initial_ids = size_t{1} << 16;
  for (size_t cut : {size_t{6000}, size_t{9000}}) {
    SCOPED_TRACE("cut at " + std::to_string(cut));
    Shard<FastEngine> a(4, RiskLimits{}, big), small(4, RiskLimits{});
    for (size_t i = 0; i < cut; ++i) {
      a.apply(flow[i]);
      small.apply(flow[i]);
    }
    const std::string image = a.save();
    EXPECT_EQ(small.save(), image);  // the starting size is not in the image
    Shard<FastEngine> b(4, RiskLimits{});
    ASSERT_TRUE(b.load(image));
    ASSERT_GE(b.risk.engine().book(0).open_orders(), 1500u);
    EXPECT_LT(b.risk.engine().book(0).id_slots(), a.risk.engine().book(0).id_slots());
    a.events.clear();
    for (size_t i = cut; i < flow.size(); ++i) {
      a.apply(flow[i]);
      b.apply(flow[i]);
    }
    EXPECT_TRUE(a.events == b.events);
    EXPECT_EQ(a.save(), b.save());
  }
}

TEST(StateImage, IdHistoryRefusesAnImageForASmallerRing) {
  BookConfig big, small;
  big.id_history = 64;
  small.id_history = 8;
  Shard<FastEngine> a(4, kLimits, big);
  for (const Message& m : reuse_flow(4, 2000)) a.apply(m);
  Shard<FastEngine> b(4, kLimits, small);
  EXPECT_FALSE(b.load(a.save()));
}

TEST(StateImage, FixtureFlowWithoutRiskLimits) {
  auto flow = fixture_flow();
  ASSERT_FALSE(flow.empty()) << "fixtures/flow_20k.bin missing";
  SymbolId symbols = 0;
  for (const Message& m : flow) symbols = std::max<SymbolId>(symbols, m.symbol + 1);
  check_cuts<FastEngine>(flow, symbols, RiskLimits{});
}

TEST(StateImage, TruncatedOrCorruptImagesAreRefused) {
  Shard<FastEngine> a(4, kLimits);
  for (const Message& m : random_flow(9, 2000)) a.apply(m);
  const std::string image = a.save();
  for (size_t len : {size_t{0}, size_t{7}, image.size() / 2, image.size() - 1}) {
    Shard<FastEngine> b(4, kLimits);
    EXPECT_FALSE(b.load(image.substr(0, len))) << "length " << len;
  }
  Shard<FastEngine> c(4, kLimits);
  EXPECT_FALSE(c.load(image + "x"));  // trailing bytes
  Shard<FastEngine> d(5, kLimits);
  EXPECT_FALSE(d.load(image));  // different symbol count
}

TEST(StateImage, RestoreRefusesANonEmptyBookAndCrossedOrders) {
  FastBook book(0);
  Order bid{};
  bid.id = 1;
  bid.price = 101;
  bid.remaining = 5;
  bid.side = Side::Buy;
  Order ask = bid;
  ask.id = 2;
  ask.price = 100;  // crosses the bid
  ask.side = Side::Sell;
  EXPECT_FALSE(book.restore_resting({bid, ask}));
  FastBook ok(0);
  ASSERT_TRUE(ok.restore_resting({bid}));
  EXPECT_FALSE(ok.restore_resting({bid}));
}

}  // namespace

namespace {

// Every v2 image the old server could have written along a flow migrates: the
// restored shard saves the same v3 image as the original, writes the same v2
// bytes the old build wrote (for replicas not yet upgraded), and then produces
// the same events and feed for the rest of the flow.
template <class Eng>
void check_v2_cuts(const std::vector<Message>& flow, size_t symbols, RiskLimits limits,
                   size_t every, const BookConfig& cfg = BookConfig{}) {
  Shard<Eng> a(symbols, limits, cfg);
  for (size_t cut = 0; cut <= flow.size(); ++cut) {
    if (cut % every == 0 || cut == flow.size()) {
      SCOPED_TRACE("cut at " + std::to_string(cut));
      const std::string v2 = a.save_frozen_v2();
      ASSERT_EQ(a.save(2), v2) << "the new build's v2 writer differs from the old build's";
      Shard<Eng> b(symbols, limits, cfg);
      std::string why;
      ASSERT_TRUE(b.load(v2, &why)) << why;
      ASSERT_EQ(b.save(), a.save());
      if (cut % (every * 8) == 0) {
        // A second original from the same prefix (the engine is not copyable),
        // continued beside the restored shard.
        Shard<Eng> c(symbols, limits, cfg);
        c.legacy = false;
        for (size_t i = 0; i < cut; ++i) c.apply(flow[i]);
        c.events.clear();
        for (size_t i = cut; i < flow.size(); ++i) {
          c.apply(flow[i]);
          b.apply(flow[i]);
        }
        ASSERT_TRUE(c.events == b.events);
        ASSERT_EQ(c.save(), b.save());
      }
    }
    if (cut < flow.size()) a.apply(flow[cut]);
    if (::testing::Test::HasFatalFailure()) return;
  }
}

TEST(StateImageV2, ImagesTheOldBuildWroteMigrateFastBook) {
  for (uint64_t seed = 1; seed <= 3; ++seed)
    check_v2_cuts<FastEngine>(random_flow(seed, 4000), 4, kLimits, 50);
}

TEST(StateImageV2, ImagesTheOldBuildWroteMigrateMapBook) {
  check_v2_cuts<MapEngine>(random_flow(4, 3000), 4, kLimits, 50);
}

TEST(StateImageV2, ImagesTheOldBuildWroteMigrateWithIdReuse) {
  BookConfig cfg;
  cfg.id_history = 64;
  check_v2_cuts<FastEngine>(reuse_flow(5, 3000), 4, kLimits, 50, cfg);
}

TEST(StateImageV2, FixtureFlowMigrates) {
  auto flow = fixture_flow();
  ASSERT_FALSE(flow.empty()) << "fixtures/flow_20k.bin missing";
  SymbolId symbols = 0;
  for (const Message& m : flow) symbols = std::max<SymbolId>(symbols, m.symbol + 1);
  check_v2_cuts<FastEngine>(flow, symbols, RiskLimits{}, 500);
}

// legacy::write_image_v2 with the ownership records given as written, in
// order, so a test can repeat one (the frozen writer takes a map, which cannot).
template <class Eng>
std::string write_image_v2_records(
    const ShardLayout& layout, RiskEngine<Eng>& engine, const legacy::MdV2& md,
    const ShardCounters& c,
    const std::vector<std::vector<std::pair<OrderId, legacy::OwnV2>>>& own) {
  StateWriter w;
  w.put(kImageMagicV2);
  w.put(layout.shard);
  w.put(layout.shards);
  w.put(layout.symbols);
  engine.save(w);
  w.put(md.last_seq);
  w.put<uint64_t>(md.live.size());
  for (const auto& l : md.live) {
    w.put(l.id);
    w.put(l.symbol);
    w.put(l.side);
    w.put(l.price);
    w.put(l.remaining);
    w.put(l.total);
  }
  w.put(c.seq);
  w.put(c.messages);
  w.put(c.events);
  for (const auto& recs : own) {
    w.put<uint64_t>(recs.size());
    for (const auto& [id, o] : recs) {
      w.put(id);
      w.put(o.account);
      w.put(o.total);
      w.put(o.filled);
    }
  }
  return w.take();
}

// A v2 image whose records disagree with its own books is refused, never
// misread: each tampering below is one the reader must catch.
TEST(StateImageV2, RecordsThatDisagreeWithTheBooksAreRefused) {
  Shard<FastEngine> a(4, kLimits);
  for (const Message& m : random_flow(7, 3000)) a.apply(m);
  const auto md = legacy::decode_md_v2(a.old_md);
  auto& own = a.old_own.maps();
  ASSERT_FALSE(md.live.empty());
  size_t sym = 0;
  while (own[sym].empty()) ++sym;
  const OrderId some = own[sym].begin()->first;

  auto refused = [&](const legacy::MdV2& m,
                     const std::vector<std::unordered_map<OrderId, legacy::OwnV2>>& o,
                     const char* what) {
    const std::string img = legacy::write_image_v2(a.layout, a.risk, m, a.counters(), o);
    Shard<FastEngine> b(4, kLimits);
    std::string why;
    EXPECT_FALSE(b.load(img, &why)) << what;
    EXPECT_FALSE(why.empty()) << what;
  };
  {  // the untampered image loads
    Shard<FastEngine> b(4, kLimits);
    std::string why;
    ASSERT_TRUE(b.load(legacy::write_image_v2(a.layout, a.risk, md, a.counters(), own), &why))
        << why;
  }
  {
    auto o = own;
    o[sym][some].account += 1;
    refused(md, o, "ownership: another account");
  }
  {
    auto o = own;
    o[sym][some].filled += 1;
    refused(md, o, "ownership: another fill");
  }
  {
    auto o = own;
    o[sym].erase(some);
    refused(md, o, "ownership: a resting order with no record");
  }
  {
    auto o = own;
    o[sym][999999] = legacy::OwnV2{1, 5, 0};
    refused(md, o, "ownership: a record for an order that is not resting");
  }
  {
    auto m = md;
    m.live[0].remaining += 1;
    refused(m, own, "market data: a level off by one");
  }
  {
    auto m = md;
    m.live[0].price += 1;
    refused(m, own, "market data: another price");
  }
  {
    auto m = md;
    m.live.pop_back();
    refused(m, own, "market data: a resting order with no live record");
  }
  {
    auto m = md;
    m.live.push_back(m.live[0]);
    m.live.back().id = 999999;
    refused(m, own, "market data: a live order that is not resting");
  }
  {  // one live order recorded twice in place of another of its symbol
    auto m = md;
    size_t i = 0, j = 1;
    for (; i < m.live.size(); ++i) {
      for (j = i + 1; j < m.live.size() && m.live[j].symbol != m.live[i].symbol; ++j) {
      }
      if (j < m.live.size()) break;
    }
    ASSERT_LT(j, m.live.size()) << "no symbol with two live orders";
    m.live[j] = m.live[i];
    refused(m, own, "market data: the same live order twice");
  }
  {  // one ownership record twice in place of another of its symbol
    std::vector<std::vector<std::pair<OrderId, legacy::OwnV2>>> recs(own.size());
    for (size_t s = 0; s < own.size(); ++s) {
      for (const auto& kv : own[s]) recs[s].emplace_back(kv.first, kv.second);
      std::sort(recs[s].begin(), recs[s].end(),
                [](const auto& x, const auto& y) { return x.first < y.first; });
    }
    {
      Shard<FastEngine> b(4, kLimits);
      std::string why;
      ASSERT_TRUE(b.load(write_image_v2_records(a.layout, a.risk, md, a.counters(), recs), &why))
          << why;
    }
    size_t s = 0;
    while (recs[s].size() < 2) ++s;
    recs[s][1] = recs[s][0];
    Shard<FastEngine> b(4, kLimits);
    std::string why;
    EXPECT_FALSE(b.load(write_image_v2_records(a.layout, a.risk, md, a.counters(), recs), &why))
        << "ownership: the same order twice";
    EXPECT_FALSE(why.empty());
  }
}

TEST(StateImageV2, UnknownVersionsAreRefused) {
  Shard<FastEngine> a(4, kLimits);
  for (const Message& m : random_flow(3, 500)) a.apply(m);
  std::string img = a.save();
  img[7] = '4';  // "EEXIMAG4"
  Shard<FastEngine> b(4, kLimits);
  std::string why;
  EXPECT_FALSE(b.load(img, &why));
  EXPECT_NE(why.find("version"), std::string::npos) << why;
}

}  // namespace
