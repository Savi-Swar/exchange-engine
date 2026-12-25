// write_iov_tail: one connection's frames of a batch written with writev, in chunks of
// at most `max_chunk` entries, and every byte the socket did not take appended, in
// order, to `tail` (md_ws_gateway --write-mode shared keeps it as the connection's
// unsent buffer). A write that stops inside a frame leaves that frame's rest first.
//
// `wv(const iovec*, int count)` is writev's contract: bytes written, or -1 with errno
// (EAGAIN/EWOULDBLOCK: the socket is full). It is a parameter so tests can stop a
// write at every byte (tests/iov_tail_test.cpp). No sockets, no gRPC.
#pragma once

#include <sys/types.h>
#include <sys/uio.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <string>

namespace exchange::net {

enum class IovWrite { kAll, kShort, kError };

template <class WriteV>
IovWrite write_iov_tail(const iovec* iov, size_t n, size_t max_chunk, WriteV&& wv,
                        std::string& tail, uint64_t& short_writes) {
  size_t i = 0;
  IovWrite result = IovWrite::kAll;
  while (i < n) {
    const size_t end = i + std::min(n - i, max_chunk);
    const ssize_t r = wv(&iov[i], static_cast<int>(end - i));
    if (r < 0) {
      if (errno != EAGAIN && errno != EWOULDBLOCK) return IovWrite::kError;
      ++short_writes;
      result = IovWrite::kShort;
      break;
    }
    size_t done = static_cast<size_t>(r);
    while (i < end && done >= iov[i].iov_len) {
      done -= iov[i].iov_len;
      ++i;
    }
    if (i < end) {  // the socket took less than the chunk
      ++short_writes;
      result = IovWrite::kShort;
      if (done > 0) {
        tail.append(static_cast<const char*>(iov[i].iov_base) + done, iov[i].iov_len - done);
        ++i;
      }
      break;
    }
  }
  for (; i < n; ++i) tail.append(static_cast<const char*>(iov[i].iov_base), iov[i].iov_len);
  return result;
}

}  // namespace exchange::net
