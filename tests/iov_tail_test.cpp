#include "server/iov_tail.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

namespace {

using exchange::net::IovWrite;
using exchange::net::write_iov_tail;

// A socket that takes `budget` bytes in all, then reports EAGAIN; records every call.
struct Socket {
  explicit Socket(size_t b) : budget(b) {}
  size_t budget;
  std::string got;
  int calls = 0;
  ssize_t operator()(const iovec* v, int count) {
    ++calls;
    if (budget == 0) {
      errno = EAGAIN;
      return -1;
    }
    size_t took = 0;
    for (int k = 0; k < count && budget > 0; ++k) {
      const size_t m = std::min(budget, v[k].iov_len);
      got.append(static_cast<const char*>(v[k].iov_base), m);
      budget -= m;
      took += m;
    }
    return static_cast<ssize_t>(took);
  }
};

std::vector<iovec> iovs(std::vector<std::string>& frames) {
  std::vector<iovec> v;
  for (auto& f : frames) v.push_back({f.data(), f.size()});
  return v;
}

// Every stop point (0 to all bytes) and every chunk size: what the socket took followed
// by the tail is the batch, in order, and the result says whether all of it went out.
TEST(IovTail, EverySplitPointAndChunkSizeKeepsTheBytesInOrder) {
  std::vector<std::string> frames = {"a", "bcd", "efghij", "k", "lmnopqrst", "uv"};
  std::string all;
  for (auto& f : frames) all += f;
  auto v = iovs(frames);
  for (size_t chunk = 1; chunk <= frames.size() + 1; ++chunk) {
    for (size_t stop = 0; stop <= all.size() + 1; ++stop) {
      Socket s(stop);
      std::string tail;
      uint64_t shorts = 0;
      IovWrite r = write_iov_tail(v.data(), v.size(), chunk, s, tail, shorts);
      SCOPED_TRACE("chunk " + std::to_string(chunk) + " stop " + std::to_string(stop));
      EXPECT_EQ(s.got + tail, all);
      EXPECT_EQ(s.got, all.substr(0, std::min(stop, all.size())));
      if (stop >= all.size()) {
        EXPECT_EQ(r, IovWrite::kAll);
        EXPECT_EQ(shorts, 0u);
      } else {
        EXPECT_EQ(r, IovWrite::kShort);
        EXPECT_EQ(shorts, 1u);
      }
    }
  }
}

// A write that stops inside a frame puts that frame's rest first in the tail, and the
// writer is not called again after a short write.
TEST(IovTail, AStopInsideAFrameLeavesItsRestFirstAndWritesNoMore) {
  std::vector<std::string> frames = {"0123", "4567", "89"};
  auto v = iovs(frames);
  Socket s(6);
  std::string tail;
  uint64_t shorts = 0;
  EXPECT_EQ(write_iov_tail(v.data(), v.size(), 8, s, tail, shorts), IovWrite::kShort);
  EXPECT_EQ(s.got, "012345");
  EXPECT_EQ(tail, "6789");
  EXPECT_EQ(s.calls, 1);
}

// The tail is appended to what the connection already holds.
TEST(IovTail, TheTailIsAppended) {
  std::vector<std::string> frames = {"ab", "cd"};
  auto v = iovs(frames);
  Socket s(1);
  std::string tail = "held";
  uint64_t shorts = 0;
  write_iov_tail(v.data(), v.size(), 8, s, tail, shorts);
  EXPECT_EQ(tail, "heldbcd");
}

// Chunks: a socket with room takes the batch over ceil(n / chunk) calls.
TEST(IovTail, ChunksAreAtMostMaxChunkEntries) {
  std::vector<std::string> frames = {"a", "b", "c", "d", "e"};
  auto v = iovs(frames);
  Socket s(100);
  std::string tail;
  uint64_t shorts = 0;
  EXPECT_EQ(write_iov_tail(v.data(), v.size(), 2, s, tail, shorts), IovWrite::kAll);
  EXPECT_EQ(s.calls, 3);
  EXPECT_TRUE(tail.empty());
}

// Any other error: kError, and the caller drops the connection (the tail is not used).
TEST(IovTail, AnErrorOtherThanEagainIsReported) {
  std::vector<std::string> frames = {"ab"};
  auto v = iovs(frames);
  std::string tail;
  uint64_t shorts = 0;
  auto broken = [](const iovec*, int) -> ssize_t {
    errno = EPIPE;
    return -1;
  };
  EXPECT_EQ(write_iov_tail(v.data(), v.size(), 8, broken, tail, shorts), IovWrite::kError);
  EXPECT_EQ(shorts, 0u);
}

}  // namespace
