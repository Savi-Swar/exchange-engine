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

namespace {

// Entry i of an epoch is always the same MdLog entry, so its value here is a
// function of (epoch, position) and its symbol alternates with the position.
void push_next(MdFanoutRing<int>& r) {
  const uint64_t i = r.head();
  r.push(static_cast<uint32_t>(i % 2), static_cast<int>(r.epoch() * 1000 + i));
}

// Every reader position around the window, every epoch near it: the copy must
// answer each take() as the source does, with the same encodings.
void expect_same_answers(const MdFanoutRing<int>& src, const MdFanoutRing<int>& copy) {
  EXPECT_EQ(copy.base(), src.base());
  EXPECT_EQ(copy.head(), src.head());
  EXPECT_EQ(copy.epoch(), src.epoch());
  for (uint64_t e = src.epoch() ? src.epoch() - 1 : 0; e <= src.epoch() + 1; ++e)
    for (uint64_t n = src.base() ? src.base() - 1 : 0; n <= src.head() + 1; ++n)
      for (const std::vector<bool>& wants : {std::vector<bool>{}, std::vector<bool>{true, false}}) {
        uint64_t a = n, b = n;
        std::vector<int> oa, ob;
        EXPECT_EQ(copy.take(a, e, wants, oa), src.take(b, e, wants, ob)) << n << " " << e;
        EXPECT_EQ(a, b);
        EXPECT_EQ(oa, ob);
      }
}

}  // namespace

TEST(MdFanoutRing, ACopySyncedOncePerPassAnswersEveryReaderAsTheSourceDoes) {
  MdFanoutRing<int> src(4), copy(4);
  src.restart(10, 0);
  copy.sync_from(src);  // empty source
  expect_same_answers(src, copy);
  for (int pass = 0; pass < 7; ++pass) {  // 0, 1 or 2 new entries a pass; wraps the window
    for (int k = 0; k < pass % 3; ++k) push_next(src);
    copy.sync_from(src);
    expect_same_answers(src, copy);
  }
}

TEST(MdFanoutRing, ACopyFollowsTheSourceAcrossRestarts) {
  MdFanoutRing<int> src(4), copy(4);
  src.restart(0, 0);
  for (int i = 0; i < 3; ++i) push_next(src);
  copy.sync_from(src);
  // A new epoch (the log was reset).
  src.restart(50, 1);
  push_next(src);
  copy.sync_from(src);
  expect_same_answers(src, copy);
  // Same epoch, resumed past everything the copy holds (the sender fell behind).
  src.restart(60, 1);
  push_next(src);
  push_next(src);
  copy.sync_from(src);
  expect_same_answers(src, copy);
  // Same epoch, resumed inside the copy's window (MdLog's oldest entry moved past
  // the copy's base), then more pushed before the next sync: the copy must not
  // keep entries the source no longer holds.
  src.restart(61, 1);
  push_next(src);
  push_next(src);
  copy.sync_from(src);
  expect_same_answers(src, copy);
  // Several passes skipped: more than a window of new entries at once.
  for (int i = 0; i < 9; ++i) push_next(src);
  copy.sync_from(src);
  expect_same_answers(src, copy);
}

TEST(MdFanoutRing, ACopyTakesANewEpochThatStartsWhereItsWindowIs) {
  // MdLog::reset() starts the new epoch at the current head: a copy holding
  // nothing at that position must still move to the new epoch, or readers of the
  // old epoch would get the new epoch's entries.
  MdFanoutRing<int> src(4), copy(4);
  src.restart(7, 0);
  copy.sync_from(src);
  src.restart(7, 1);
  push_next(src);
  copy.sync_from(src);
  expect_same_answers(src, copy);
}
