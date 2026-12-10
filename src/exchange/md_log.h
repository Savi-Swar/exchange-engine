#pragma once
// MdLog: the market-data fan-out queue shared by every gRPC subscriber.
//
// The server appends each message's updates once, under the engine lock, as one
// immutable entry (O(1) whatever the number of subscribers). Its readers are the
// fan-out senders (src/server/md_publisher.h), a few threads that each encode
// every entry once and serve their share of the streams; a reader takes
// everything after its cursor in one read, so a stream that fell behind gets one
// coalesced batch instead of one per message. The log
// keeps the last `capacity` entries; a reader whose cursor fell out of that
// window has lost updates and is told so, as is every reader after reset() (state
// restore). The window counts every symbol's entries, so a reader that asked for
// a few symbols is dropped by traffic on the others too; only for a reader of
// every symbol is it the old per-subscriber queue overflowing at the same depth.
//
// Market data stays outside the matching core: nothing here touches the engine
// or its log, only the updates MarketDataBuilder derived from its events.
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <vector>

#include "exchange/market_data.h"

namespace exchange {

class MdLog {
 public:
  struct Entry {
    SymbolId symbol;
    std::shared_ptr<const std::vector<MdUpdate>> updates;
    int64_t t_ns = 0;  // steady_clock at append (the fan-out timing trace reads it)
  };
  enum class Read { Ok, Timeout, Overrun };

  explicit MdLog(size_t capacity) : cap_(capacity ? capacity : 1) {}

  // Cursor for a new reader: it sees every entry appended after this call.
  // Call it at the same point the snapshot is taken (under the engine lock).
  struct Cursor {
    uint64_t next = 0;
    uint64_t epoch = 0;
  };
  Cursor tail_cursor() const {
    std::lock_guard<std::mutex> g(mu_);
    return Cursor{head_, epoch_};
  }

  void append(SymbolId symbol, const std::vector<MdUpdate>& updates) {
    auto e = std::make_shared<const std::vector<MdUpdate>>(updates);
    {
      std::lock_guard<std::mutex> g(mu_);
      ring_.push_back(Entry{symbol, std::move(e),
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now().time_since_epoch())
                                .count()});
      ++head_;
      if (ring_.size() > cap_) {
        ring_.pop_front();
        ++base_;
      }
    }
    cv_.notify_all();
  }

  // Every reader's next read returns Overrun (the state they followed is gone).
  void reset() {
    {
      std::lock_guard<std::mutex> g(mu_);
      ++epoch_;
      base_ = head_;
      ring_.clear();
    }
    cv_.notify_all();
  }

  // Waits up to `wait` for entries after `c`, appends them to `out` in order and
  // advances `c`. Overrun: entries after `c` were discarded (too slow, or reset).
  Read read(Cursor& c, std::vector<Entry>& out, std::chrono::milliseconds wait) {
    std::unique_lock<std::mutex> lk(mu_);
    cv_.wait_for(lk, wait, [&] { return head_ > c.next || epoch_ != c.epoch; });
    if (epoch_ != c.epoch || c.next < base_) return Read::Overrun;
    if (head_ == c.next) return Read::Timeout;
    for (uint64_t i = c.next; i < head_; ++i) out.push_back(ring_[static_cast<size_t>(i - base_)]);
    c.next = head_;
    return Read::Ok;
  }

  uint64_t head() const {
    std::lock_guard<std::mutex> g(mu_);
    return head_;
  }

  // The oldest position still readable, in the current epoch: where a reader
  // that got Overrun resumes without losing anything the log still holds.
  Cursor oldest_cursor() const {
    std::lock_guard<std::mutex> g(mu_);
    return Cursor{base_, epoch_};
  }

 private:
  const size_t cap_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::deque<Entry> ring_;
  uint64_t base_ = 0;  // index of ring_.front()
  uint64_t head_ = 0;  // index one past the last entry
  uint64_t epoch_ = 0;
};

}  // namespace exchange
