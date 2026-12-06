// State images (the server's Raft snapshots): cutting a flow at any point,
// saving the shard state, loading it into fresh objects and feeding both the
// rest of the flow must produce byte-identical events and market data.
#include <gtest/gtest.h>

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "exchange/market_data.h"
#include "exchange/risk.h"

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
  RiskEngine<Eng> risk;
  MarketDataBuilder md;
  EventSink sink;
  std::string events;  // every event and md update, as bytes
  explicit Shard(size_t symbols, RiskLimits l, const BookConfig& cfg = BookConfig{})
      : risk(symbols, l, cfg), md(symbols) {}

  void apply(const Message& m) {
    sink.clear();
    risk.apply(m, sink);
    std::vector<MdUpdate> upd;
    md.on_events(m, sink.events.data(), sink.events.size(), upd);
    events.append(reinterpret_cast<const char*>(sink.events.data()), sink.events.size() * sizeof(Event));
    events.append(reinterpret_cast<const char*>(upd.data()), upd.size() * sizeof(MdUpdate));
  }
  std::string save() {
    StateWriter w;
    risk.save(w);
    md.save(w);
    w.put(sink.next_seq() - 1);
    return w.take();
  }
  bool load(const std::string& s) {
    StateReader r(s);
    if (!risk.load(r) || !md.load(r)) return false;
    sink.set_last_seq(r.get<SeqNo>());
    return r.ok() && r.done();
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
