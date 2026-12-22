// exchange_server --resume (exchange/shard_resume.h): a shard rebuilt from its own
// input.bin must hold exactly the state of the shard that wrote it (books, risk
// counts, id history, sequence numbers, market data), and any difference between
// what the replay produces and events.bin, or anything left over in either file,
// must refuse the resume with the place it was found.
#include "exchange/shard_resume.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdio>
#include <filesystem>
#include <string>
#include <vector>

#include "exchange/engine.h"
#include "exchange/shard_image.h"
#include "exchange/shard_state.h"

using namespace exchange;
namespace fs = std::filesystem;

namespace {

constexpr RiskLimits kLimits{25, 0, 60, 8};  // qty, notional (off), position, open orders
// Shard 0 of 2 over 4 symbols: symbols 1 and 3 are the other shard's, so the log
// also holds UnknownSymbol rejects.
const ShardLayout kLayout{0, 2, 4};

// Limits, IOC, market orders, cancels and replaces of live and dead ids over 4
// symbols and 6 accounts, so trades, self-trade cancels and risk rejects occur.
std::vector<Message> flow(uint64_t seed, size_t n) {
  uint64_t r = seed * 0x9E3779B97F4A7C15ull + 1;
  auto rnd = [&] {
    r ^= r << 13;
    r ^= r >> 7;
    r ^= r << 17;
    return r;
  };
  std::vector<Message> v;
  std::vector<std::pair<SymbolId, OrderId>> ids;
  OrderId next[4] = {1, 1, 1, 1};
  for (size_t i = 0; i < n; ++i) {
    Message m{};
    const uint64_t k = rnd() % 100;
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

// A shard as the server runs it: apply_state, then the message and its events
// appended to the logs; `out` also collects every event and md update as bytes.
struct Shard {
  RiskEngine<FastEngine> engine{kLayout.symbols, kLimits, BookConfig{}};
  MarketDataBuilder md{kLayout.symbols};
  EventSink sink;
  std::vector<MdUpdate> upd;
  uint64_t messages = 0, events = 0;
  std::string out;

  void apply(const Message& m, FILE* in = nullptr, FILE* ev = nullptr) {
    apply_state(kLayout, engine, md, sink, upd, m);
    ++messages;
    events += sink.events.size();
    if (in) std::fwrite(&m, sizeof m, 1, in);
    if (ev) std::fwrite(sink.events.data(), sizeof(Event), sink.events.size(), ev);
    out.append(reinterpret_cast<const char*>(sink.events.data()),
               sink.events.size() * sizeof(Event));
    out.append(reinterpret_cast<const char*>(upd.data()), upd.size() * sizeof(MdUpdate));
  }
  std::string image() {
    return write_shard_image(3, kLayout, engine, md,
                             ShardCounters{sink.next_seq() - 1, messages, events});
  }
  ResumeResult resume(const fs::path& dir) {
    ResumeResult r = resume_from_logs(dir.string(), kLayout, engine, md, sink, upd);
    if (r.ok) {
      messages = r.messages;
      events = r.events;
    }
    return r;
  }
};

class ShardResume : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = fs::temp_directory_path() /
           ("shard_resume_" + std::to_string(::testing::UnitTest::GetInstance()->random_seed()) +
            "_" + ::testing::UnitTest::GetInstance()->current_test_info()->name());
    fs::remove_all(dir_);
    fs::create_directories(dir_);
  }
  void TearDown() override { fs::remove_all(dir_); }

  // The first `cut` messages of `f` through a live shard into dir_'s logs.
  Shard write_logs(const std::vector<Message>& f, size_t cut) {
    Shard live;
    FILE* in = std::fopen((dir_ / "input.bin").c_str(), "wb");
    FILE* ev = std::fopen((dir_ / "events.bin").c_str(), "wb");
    for (size_t i = 0; i < cut; ++i) live.apply(f[i], in, ev);
    std::fclose(in);
    std::fclose(ev);
    return live;
  }
  std::string read(const char* name) {
    std::string s;
    FILE* f = std::fopen((dir_ / name).c_str(), "rb");
    char b[4096];
    size_t n;
    while ((n = std::fread(b, 1, sizeof b, f)) > 0) s.append(b, n);
    std::fclose(f);
    return s;
  }
  void write(const char* name, const std::string& s) {
    FILE* f = std::fopen((dir_ / name).c_str(), "wb");
    std::fwrite(s.data(), 1, s.size(), f);
    std::fclose(f);
  }
  ResumeResult resume_fresh() {
    Shard s;
    return s.resume(dir_);
  }

  fs::path dir_;
};

// Every cut point class: the resumed shard's image equals the live shard's, and the
// rest of the flow gives byte-identical events and market data on both.
TEST_F(ShardResume, ResumedShardContinuesExactlyAsTheOneThatWroteTheLogs) {
  const auto f = flow(7, 30000);
  for (size_t cut : {size_t{1}, size_t{777}, size_t{12345}, f.size() - 1}) {
    Shard live = write_logs(f, cut);
    Shard resumed;
    const ResumeResult r = resumed.resume(dir_);
    ASSERT_TRUE(r.ok) << r.why;
    EXPECT_EQ(r.messages, cut);
    EXPECT_EQ(r.events, live.events);
    EXPECT_EQ(resumed.sink.next_seq(), live.sink.next_seq());
    EXPECT_EQ(resumed.image(), live.image()) << "state after resume differs, cut " << cut;
    live.out.clear();
    for (size_t i = cut; i < f.size(); ++i) {
      live.apply(f[i]);
      resumed.apply(f[i]);
    }
    EXPECT_EQ(resumed.out, live.out)
        << "events or market data after the resume differ, cut " << cut;
  }
}

// The resume crosses the 65,536-message read chunk and the event chunk boundary.
TEST_F(ShardResume, LogsLongerThanOneReadChunk) {
  const auto f = flow(11, 150000);
  Shard live = write_logs(f, f.size());
  ASSERT_GT(live.events, uint64_t{1} << 17);
  Shard resumed;
  const ResumeResult r = resumed.resume(dir_);
  ASSERT_TRUE(r.ok) << r.why;
  EXPECT_EQ(r.messages, f.size());
  EXPECT_EQ(resumed.image(), live.image());
}

TEST_F(ShardResume, EmptyLogsResumeToAnEmptyShard) {
  write("input.bin", "");
  write("events.bin", "");
  const ResumeResult r = resume_fresh();
  ASSERT_TRUE(r.ok) << r.why;
  EXPECT_EQ(r.messages, 0u);
  EXPECT_EQ(r.events, 0u);
}

// One changed field anywhere in events.bin refuses, naming the message and event.
TEST_F(ShardResume, AChangedEventIsRefusedWithItsPosition) {
  const auto f = flow(3, 5000);
  write_logs(f, f.size());
  const std::string good = read("events.bin");
  const size_t n = good.size() / sizeof(Event);
  for (size_t at : {size_t{0}, n / 2, n - 1}) {
    std::string bad = good;
    bad[at * sizeof(Event) + offsetof(Event, qty)] ^= 1;
    write("events.bin", bad);
    const ResumeResult r = resume_fresh();
    EXPECT_FALSE(r.ok) << at;
    EXPECT_NE(r.why.find("event " + std::to_string(at) + ":"), std::string::npos) << r.why;
    EXPECT_NE(r.why.find("replay gives"), std::string::npos) << r.why;
  }
  // Every byte of an event counts, the reserved ones included: a compare that skips
  // any field (type, aux, symbol, seq, ids, price, qty) lets a changed log through.
  for (size_t byte = 0; byte < sizeof(Event); ++byte) {
    std::string bad = good;
    bad[(n / 2) * sizeof(Event) + byte] ^= 0x10;
    write("events.bin", bad);
    const ResumeResult r = resume_fresh();
    EXPECT_FALSE(r.ok) << "byte " << byte;
    EXPECT_NE(r.why.find("event " + std::to_string(n / 2) + ":"), std::string::npos)
        << byte << ": " << r.why;
  }
}

// A changed message changes what the replay produces, so it is refused the same way.
TEST_F(ShardResume, AChangedMessageIsRefused) {
  const auto f = flow(5, 5000);
  write_logs(f, f.size());
  std::string in = read("input.bin");
  // Every message's first event names its order id (Accepted, Rejected, Cancelled, Replaced).
  in[2500 * sizeof(Message) + offsetof(Message, order_id) + 5] ^= 1;
  write("input.bin", in);
  const ResumeResult r = resume_fresh();
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("message 2500,"), std::string::npos) << r.why;
}

TEST_F(ShardResume, EventsMissingAtTheEndAreRefused) {
  const auto f = flow(9, 3000);
  write_logs(f, f.size());
  std::string ev = read("events.bin");
  ev.resize(ev.size() - sizeof(Event));
  write("events.bin", ev);
  const ResumeResult r = resume_fresh();
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("ends after"), std::string::npos) << r.why;
}

TEST_F(ShardResume, EventsLeftOverAfterTheLastMessageAreRefused) {
  const auto f = flow(9, 3000);
  write_logs(f, f.size());
  std::string ev = read("events.bin");
  ev.append(ev.substr(0, sizeof(Event)));
  write("events.bin", ev);
  const ResumeResult r = resume_fresh();
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("has 1 events after"), std::string::npos) << r.why;
}

// A message logged without its events (the old shard died between the two writes)
// is a left-over message: its events are not in events.bin.
TEST_F(ShardResume, AMessageWithoutItsEventsIsRefused) {
  const auto f = flow(13, 3000);
  write_logs(f, f.size());
  std::string in = read("input.bin");
  in.append(reinterpret_cast<const char*>(&f[0]), sizeof(Message));  // id 1 again: a reject
  write("input.bin", in);
  const ResumeResult r = resume_fresh();
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("message 3000 produced event"), std::string::npos) << r.why;
}

TEST_F(ShardResume, PartialRecordsAreRefused) {
  const auto f = flow(17, 100);
  write_logs(f, f.size());
  const std::string in = read("input.bin"), ev = read("events.bin");
  write("input.bin", in + "x");
  ResumeResult r = resume_fresh();
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("partial message"), std::string::npos) << r.why;
  write("input.bin", in);
  write("events.bin", ev.substr(0, ev.size() - 1));
  r = resume_fresh();
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("partial event"), std::string::npos) << r.why;
}

TEST_F(ShardResume, MissingLogsOrALaterSegmentAreRefused) {
  ResumeResult r = resume_fresh();  // empty dir
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("nothing to resume"), std::string::npos) << r.why;
  write("input.bin", "");
  r = resume_fresh();  // no events.bin
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("events.bin"), std::string::npos) << r.why;
  write("events.bin", "");
  write("logs.base", std::string(16, '\0'));
  r = resume_fresh();
  EXPECT_FALSE(r.ok);
  EXPECT_NE(r.why.find("not at the beginning"), std::string::npos) << r.why;
}

}  // namespace
