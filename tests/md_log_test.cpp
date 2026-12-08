#include "exchange/md_log.h"

#include <gtest/gtest.h>

#include <atomic>
#include <thread>
#include <vector>

using exchange::MdLog;
using exchange::MdType;
using exchange::MdUpdate;
using namespace std::chrono_literals;

namespace {

std::vector<MdUpdate> upd(uint64_t seq, uint32_t n = 1) {
  std::vector<MdUpdate> v;
  for (uint32_t i = 0; i < n; ++i) v.push_back(MdUpdate{MdType::Level, 0, 0, 0, seq, 100, 1});
  return v;
}

std::vector<uint64_t> seqs(const std::vector<MdLog::Entry>& es) {
  std::vector<uint64_t> out;
  for (const auto& e : es) {
    for (const auto& u : *e.updates) out.push_back(u.seq);
  }
  return out;
}

}  // namespace

TEST(MdLog, ReaderSeesEverythingAfterItsCursorOnceAndCoalesced) {
  MdLog log(16);
  log.append(0, upd(1));
  MdLog::Cursor late = log.tail_cursor();  // registered after seq 1
  log.append(1, upd(2, 2));
  log.append(0, upd(3));
  std::vector<MdLog::Entry> got;
  ASSERT_EQ(log.read(late, got, 0ms), MdLog::Read::Ok);
  EXPECT_EQ(seqs(got), (std::vector<uint64_t>{2, 2, 3}));  // one read takes all pending entries
  EXPECT_EQ(got[0].symbol, 1u);
  got.clear();
  EXPECT_EQ(log.read(late, got, 0ms), MdLog::Read::Timeout);  // nothing new: no repeats
  EXPECT_TRUE(got.empty());
  log.append(0, upd(4));
  ASSERT_EQ(log.read(late, got, 0ms), MdLog::Read::Ok);
  EXPECT_EQ(seqs(got), (std::vector<uint64_t>{4}));
}

TEST(MdLog, ReaderFurtherBehindThanCapacityIsOverrun) {
  MdLog log(4);
  MdLog::Cursor at_cap = log.tail_cursor();
  MdLog::Cursor over = log.tail_cursor();
  for (uint64_t s = 1; s <= 4; ++s) log.append(0, upd(s));
  std::vector<MdLog::Entry> got;
  ASSERT_EQ(log.read(at_cap, got, 0ms), MdLog::Read::Ok);  // exactly capacity behind: nothing lost
  EXPECT_EQ(seqs(got), (std::vector<uint64_t>{1, 2, 3, 4}));
  log.append(0, upd(5));  // entry 1 is discarded now
  got.clear();
  EXPECT_EQ(log.read(over, got, 0ms), MdLog::Read::Overrun);
  EXPECT_TRUE(got.empty());
  ASSERT_EQ(log.read(at_cap, got, 0ms), MdLog::Read::Ok);  // a reader that kept up is unaffected
  EXPECT_EQ(seqs(got), (std::vector<uint64_t>{5}));
}

TEST(MdLog, ResetOverrunsEveryExistingReader) {
  MdLog log(8);
  MdLog::Cursor c = log.tail_cursor();
  log.append(0, upd(1));
  std::vector<MdLog::Entry> got;
  ASSERT_EQ(log.read(c, got, 0ms), MdLog::Read::Ok);  // up to date
  log.reset();
  EXPECT_EQ(log.read(c, got, 0ms), MdLog::Read::Overrun);
  MdLog::Cursor fresh = log.tail_cursor();  // a resubscribe after the restore follows the new state
  log.append(0, upd(9));
  got.clear();
  ASSERT_EQ(log.read(fresh, got, 0ms), MdLog::Read::Ok);
  EXPECT_EQ(seqs(got), (std::vector<uint64_t>{9}));
}

TEST(MdLog, ManyBlockedReadersEachReceiveEveryEntryInOrder) {
  constexpr int kReaders = 16;
  constexpr uint64_t kEntries = 20000;
  MdLog log(kEntries);  // large enough that no reader is overrun
  std::vector<MdLog::Cursor> cursors(kReaders, log.tail_cursor());
  std::vector<std::vector<uint64_t>> seen(kReaders);
  std::atomic<int> bad{0};
  std::vector<std::thread> ts;
  for (int r = 0; r < kReaders; ++r) {
    ts.emplace_back([&, r] {
      std::vector<MdLog::Entry> got;
      while (seen[static_cast<size_t>(r)].size() < kEntries) {
        got.clear();
        auto res = log.read(cursors[static_cast<size_t>(r)], got, 50ms);
        if (res == MdLog::Read::Overrun) {
          ++bad;
          return;
        }
        for (uint64_t s : seqs(got)) seen[static_cast<size_t>(r)].push_back(s);
      }
    });
  }
  for (uint64_t s = 1; s <= kEntries; ++s) log.append(static_cast<uint32_t>(s % 4), upd(s));
  for (auto& t : ts) t.join();
  EXPECT_EQ(bad.load(), 0);
  for (const auto& v : seen) {
    ASSERT_EQ(v.size(), kEntries);
    for (uint64_t i = 0; i < kEntries; ++i) {
      ASSERT_EQ(v[i], i + 1);
    }
  }
}

// One append must wake every reader blocked on the log, not one of them: each
// stream thread waits in read() with the heartbeat as its timeout, and a reader
// left asleep would deliver the update only when that timeout expires. The other
// tests read with 0 ms or 50 ms timeouts, which hide a lost wake-up; here every
// reader waits up to 2 s and must return within 500 ms of the append.
//
// The readers announce themselves just before read() and the append comes 100 ms
// after the last one did. A reader that is slow to reach its wait cannot fail this
// test: it finds the entry already there and returns at once. It can only make the
// test weaker (a notify_one would then have fewer sleepers to miss), which is why
// there are four readers rather than two.
TEST(MdLog, OneAppendWakesEveryBlockedReader) {
  constexpr int kReaders = 4;
  constexpr auto kWait = 2000ms;
  constexpr auto kBound = 500ms;
  MdLog log(16);
  const MdLog::Cursor start = log.tail_cursor();
  std::atomic<int> ready{0};
  std::vector<MdLog::Read> res(kReaders, MdLog::Read::Timeout);
  std::vector<std::chrono::steady_clock::time_point> done(kReaders);
  std::vector<std::vector<uint64_t>> seen(kReaders);
  std::vector<std::thread> ts;
  for (int r = 0; r < kReaders; ++r) {
    ts.emplace_back([&, r] {
      const auto i = static_cast<size_t>(r);
      MdLog::Cursor c = start;
      std::vector<MdLog::Entry> got;
      ++ready;
      res[i] = log.read(c, got, kWait);
      done[i] = std::chrono::steady_clock::now();
      seen[i] = seqs(got);
    });
  }
  while (ready.load() < kReaders) std::this_thread::yield();
  std::this_thread::sleep_for(100ms);  // let the last reader reach its wait
  const auto appended = std::chrono::steady_clock::now();
  log.append(0, upd(7));
  for (auto& t : ts) t.join();
  for (size_t i = 0; i < static_cast<size_t>(kReaders); ++i) {
    EXPECT_EQ(res[i], MdLog::Read::Ok) << "reader " << i;
    EXPECT_EQ(seen[i], (std::vector<uint64_t>{7})) << "reader " << i;
    const auto took = std::chrono::duration_cast<std::chrono::milliseconds>(done[i] - appended);
    EXPECT_LT(took, kBound) << "reader " << i << " woke " << took.count() << " ms after the append";
  }
}
