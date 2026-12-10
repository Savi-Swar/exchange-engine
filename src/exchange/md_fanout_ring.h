#pragma once
// MdFanoutRing: the window of encoded market-data entries one fan-out sender keeps,
// indexed like MdLog (entry i of the ring is MdLog entry i).
//
// Each entry is encoded once (Bytes: the serialized MarketDataBatch of that
// entry's updates) and every stream gets a batch built from references to those
// encodings, so the cost of an update no longer grows with the number of streams
// that encode it. Concatenated MarketDataBatch encodings are themselves a valid
// MarketDataBatch holding every update in order (protobuf merges repeated
// fields), which is what lets a stream that fell behind get everything it
// missed as one batch without re-encoding.
//
// A reader is (next, epoch): the MdLog cursor taken with its snapshot. The ring
// says whether that reader has lost entries (Behind: the stream ends with the
// dropped flag, as the per-stream reader did), has nothing yet (Wait) or which
// encodings it needs (Ok). The ring knows nothing of gRPC: Bytes is a refcounted
// slice in the server and a string in the tests.
#include <cstdint>
#include <deque>
#include <vector>

#include "exchange/types.h"

namespace exchange {

template <class Bytes>
class MdFanoutRing {
 public:
  enum class Take { Ok, Wait, Behind };

  explicit MdFanoutRing(size_t capacity) : cap_(capacity ? capacity : 1) {}

  // Appends MdLog entry head() (callers push in MdLog order, one entry each).
  void push(SymbolId symbol, Bytes bytes) {
    items_.push_back(Item{symbol, std::move(bytes)});
    ++head_;
    if (items_.size() > cap_) {
      items_.pop_front();
      ++base_;
    }
  }

  // Starts over at MdLog position `next` of `epoch` (after a reset, or after the
  // sender itself fell out of MdLog's window): readers of an older epoch, or
  // before `next`, are Behind.
  void restart(uint64_t next, uint64_t epoch) {
    items_.clear();
    base_ = head_ = next;
    epoch_ = epoch;
  }

  // For a reader at (next, epoch) that wants symbol s iff wants[s] (every symbol
  // when wants is empty): appends the encodings it has not had to `out` in order,
  // moves `next` past everything the ring holds, and returns Ok even when no
  // wanted entry was among them (`out` unchanged). Wait: the reader is from a
  // newer epoch or ahead of the ring (the sender has not read that far yet).
  Take take(uint64_t& next, uint64_t epoch, const std::vector<bool>& wants,
            std::vector<Bytes>& out) const {
    if (epoch < epoch_) return Take::Behind;
    if (epoch > epoch_ || next >= head_) return Take::Wait;
    if (next < base_) return Take::Behind;
    for (uint64_t i = next; i < head_; ++i) {
      const Item& it = items_[static_cast<size_t>(i - base_)];
      if (wants.empty() || (it.symbol < wants.size() && wants[it.symbol])) out.push_back(it.bytes);
    }
    next = head_;
    return Take::Ok;
  }

  // Makes this ring what `src` is now: same epoch, window and entries, so take()
  // answers every reader as src would (Bytes are copied, so refcounted slices are
  // shared). Copies only the entries it lacks when it is a prefix of src, all of
  // them otherwise. Both rings must have the same capacity, and like every ring
  // here hold MdLog entries by position (entry i of an epoch is one entry). A fan-out sender keeps
  // such a copy and syncs it once per pass under the lock that guards `src`, then
  // serves its streams' take() from the copy without that lock.
  void sync_from(const MdFanoutRing& src) {
    if (src.epoch_ != epoch_ || src.base_ > head_ || src.head_ < head_ || src.base_ < base_)
      restart(src.base_, src.epoch_);
    copy_tail(src);
    if (base_ != src.base_) {  // src restarted inside our window: start over from it
      restart(src.base_, src.epoch_);
      copy_tail(src);
    }
  }

  size_t capacity() const { return cap_; }
  uint64_t base() const { return base_; }
  uint64_t head() const { return head_; }
  uint64_t epoch() const { return epoch_; }

 private:
  void copy_tail(const MdFanoutRing& src) {
    for (uint64_t i = head_; i < src.head_; ++i) {
      const auto& it = src.items_[static_cast<size_t>(i - src.base_)];
      push(it.symbol, it.bytes);
    }
  }

  struct Item {
    SymbolId symbol;
    Bytes bytes;
  };
  const size_t cap_;
  std::deque<Item> items_;
  uint64_t base_ = 0;
  uint64_t head_ = 0;
  uint64_t epoch_ = 0;
};

}  // namespace exchange
