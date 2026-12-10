#include "exchange/md_fanout_ring.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "exchange/md_log.h"

using exchange::MdFanoutRing;
using exchange::MdLog;
using Take = MdFanoutRing<int>::Take;

namespace {

// Bytes are ints here (entry i carries 100 + i), not strings: see the ASan note
// on std::vector<std::string> in CLAUDE.md.
MdFanoutRing<int> filled(size_t cap, uint64_t base, int n, std::vector<uint32_t> symbols) {
  MdFanoutRing<int> r(cap);
  r.restart(base, 0);
  for (int i = 0; i < n; ++i)
    r.push(symbols[static_cast<size_t>(i) % symbols.size()], 100 + static_cast<int>(base) + i);
  return r;
}

}  // namespace

TEST(MdFanoutRing, AReaderGetsEveryEntryAfterItsCursorInOrderThenWaits) {
  auto r = filled(8, 0, 5, {0});
  uint64_t next = 2;
  std::vector<int> out;
  EXPECT_EQ(r.take(next, 0, {}, out), Take::Ok);
  EXPECT_EQ(out, (std::vector<int>{102, 103, 104}));
  EXPECT_EQ(next, 5u);
  out.clear();
  EXPECT_EQ(r.take(next, 0, {}, out), Take::Wait);
  EXPECT_TRUE(out.empty());
  r.push(0, 105);
  EXPECT_EQ(r.take(next, 0, {}, out), Take::Ok);
  EXPECT_EQ(out, (std::vector<int>{105}));
}

TEST(MdFanoutRing, OnlyWantedSymbolsAreTakenButTheCursorPassesTheRest) {
  auto r = filled(8, 0, 6, {0, 1, 2});  // symbols 0 1 2 0 1 2
  uint64_t next = 0;
  std::vector<int> out;
  EXPECT_EQ(r.take(next, 0, {false, true, false}, out), Take::Ok);
  EXPECT_EQ(out, (std::vector<int>{101, 104}));
  EXPECT_EQ(next, 6u);
  // Nothing wanted among new entries: Ok with nothing taken, cursor still moves.
  r.push(0, 106);
  out.clear();
  EXPECT_EQ(r.take(next, 0, {false, true, false}, out), Take::Ok);
  EXPECT_TRUE(out.empty());
  EXPECT_EQ(next, 7u);
  // A symbol past the wants vector is not wanted.
  r.push(5, 107);
  EXPECT_EQ(r.take(next, 0, {false, true, false}, out), Take::Ok);
  EXPECT_TRUE(out.empty());
}

TEST(MdFanoutRing, ExactlyOneWindowBehindLosesNothingOneMoreIsBehind) {
  auto r = filled(4, 0, 4, {0});
  uint64_t next = 0;
  std::vector<int> out;
  EXPECT_EQ(r.take(next, 0, {}, out), Take::Ok);
  EXPECT_EQ(out, (std::vector<int>{100, 101, 102, 103}));
  r.push(0, 104);  // entry 0 leaves the window
  uint64_t late = 0;
  out.clear();
  EXPECT_EQ(r.take(late, 0, {}, out), Take::Behind);
  EXPECT_TRUE(out.empty());
  EXPECT_EQ(late, 0u);
  uint64_t edge = 1;
  EXPECT_EQ(r.take(edge, 0, {}, out), Take::Ok);
  EXPECT_EQ(out, (std::vector<int>{101, 102, 103, 104}));
}

TEST(MdFanoutRing, EpochsOlderAreBehindNewerWait) {
  auto r = filled(4, 10, 2, {0});
  r.restart(12, 3);  // a state restore at position 12
  uint64_t next = 11;
  std::vector<int> out;
  EXPECT_EQ(r.take(next, 2, {}, out), Take::Behind);
  next = 12;
  EXPECT_EQ(r.take(next, 2, {}, out), Take::Behind);  // same position, old epoch
  EXPECT_EQ(r.take(next, 4, {}, out), Take::Wait);    // the sender has not seen epoch 4
  EXPECT_EQ(r.take(next, 3, {}, out), Take::Wait);    // nothing after 12 yet
  r.push(1, 7);
  EXPECT_EQ(r.take(next, 3, {}, out), Take::Ok);
  EXPECT_EQ(out, (std::vector<int>{7}));
}

TEST(MdFanoutRing, AReaderAheadOfTheSenderWaits) {
  auto r = filled(8, 0, 3, {0});
  uint64_t next = 5;  // subscribed after entries the sender has not read yet
  std::vector<int> out;
  EXPECT_EQ(r.take(next, 0, {}, out), Take::Wait);
  EXPECT_EQ(next, 5u);
  r.push(0, 103);
  r.push(0, 104);
  EXPECT_EQ(r.take(next, 0, {}, out), Take::Wait);
  r.push(0, 105);
  EXPECT_EQ(r.take(next, 0, {}, out), Take::Ok);
  EXPECT_EQ(out, (std::vector<int>{105}));
}

TEST(MdFanoutRing, ASenderResumingAtTheLogsOldestCursorKeepsEveryRetainedEntry) {
  // A sender that fell out of MdLog's window resumes at oldest_cursor(): a
  // stream whose cursor is still in the log's window loses nothing.
  MdLog log(4);
  for (int i = 0; i < 6; ++i) log.append(0, {});
  MdLog::Cursor c = log.oldest_cursor();
  EXPECT_EQ(c.next, 2u);
  MdFanoutRing<int> r(4);
  r.restart(c.next, c.epoch);
  std::vector<MdLog::Entry> got;
  EXPECT_EQ(log.read(c, got, std::chrono::milliseconds(0)), MdLog::Read::Ok);
  for (size_t i = 0; i < got.size(); ++i) r.push(got[i].symbol, static_cast<int>(i));
  uint64_t stream = 2;
  std::vector<int> out;
  EXPECT_EQ(r.take(stream, 0, {}, out), Take::Ok);
  EXPECT_EQ(out.size(), 4u);
  uint64_t lost = 1;
  EXPECT_EQ(r.take(lost, 0, {}, out), Take::Behind);
  log.reset();
  EXPECT_EQ(log.oldest_cursor().epoch, 1u);
  EXPECT_EQ(log.oldest_cursor().next, log.head());
}
