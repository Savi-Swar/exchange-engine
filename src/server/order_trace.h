#pragma once
// Per-order timing records for the binary path (diagnostics only): replicated shards
// record each hop, unreplicated ones one Serve record per read.
// `exchange_server --order-trace` keeps them in memory and writes
// <log-dir>/order-trace.bin at shutdown; `loadgen --trace FILE` writes the client
// half. scripts/order_trace_report.py joins them into the time each order spent
// between its send and its answer, hop by hop (DESIGN.md 17.6).
//
// Off unless enabled: every call site tests `order_trace()` for null first, so a
// server without the flag pays one load of a global per site. On, a record is a
// fetch_add on one counter and a 64-byte store into a buffer allocated once;
// records past the capacity are counted and dropped, never reallocated.
//
// Times are steady_clock nanoseconds (CLOCK_MONOTONIC on Linux), the same clock in
// every process on the machine, so client, leader and follower records compare.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>

namespace exchange {

enum class TraceKind : uint8_t {
  Entry = 1,   // leader, Raft loop: an order's proposal was applied and answered
  Out = 2,     // sender thread: one Raft message written to a peer
  In = 3,      // gRPC thread: one Raft message received (RaftHost::step)
  Handle = 4,  // Raft loop: the pass that took a received message
  Flush = 5,   // binary worker: answers released on a connection were sent
  Serve = 6,   // binary worker, unreplicated: one read's requests answered and sent
};

// One record. Fields by kind (t[] in steady_clock ns; unused fields are 0):
//   Entry : idx = log index, sym/seq = the order's symbol and its sequence number on
//           its connection (its client tag), t = {read by the worker, proposed (the
//           pass start), committing pass start, answer handed to the worker}
//   Out   : type, peer = to, idx = last entry index (AppendEntries: prev + n) or
//           match index (AppendResp), seq = entries, t = {produced (pass start),
//           write start, write end}
//   In    : type, peer = from, idx as Out, t = {sender's produced time, received}
//   Handle: type, peer = from, idx as Out, t = {received, pass start}
//   Flush : sym = the connection's symbol, seq = answers released so far on it,
//           t = {taken from the released queue, send returned}
//   Serve : sym = the connection's symbol, seq = requests in this read, t = {recv
//           returned, handler returned (answers built), send returned}. The time a
//           request waited in the socket before the recv, and bytes a full socket sends
//           on a later POLLOUT, are outside it.
struct TraceRec {
  TraceKind kind;
  uint8_t type;
  uint16_t peer;
  uint32_t sym;
  uint64_t idx;
  uint64_t seq;
  int64_t t[5];
};
static_assert(sizeof(TraceRec) == 64);

class OrderTrace {
 public:
  explicit OrderTrace(size_t capacity) : cap_(capacity), recs_(new TraceRec[capacity]) {}

  void add(const TraceRec& r) {
    const uint64_t i = n_.fetch_add(1, std::memory_order_relaxed);
    if (i < cap_) recs_[i] = r;
  }
  uint64_t recorded() const { return std::min<uint64_t>(n_.load(), cap_); }
  uint64_t dropped() const { return n_.load() > cap_ ? n_.load() - cap_ : 0; }

  // After every writer has stopped. Header: magic, record size, count, dropped.
  bool write(const std::string& path) const {
    std::FILE* f = std::fopen(path.c_str(), "wb");
    if (!f) return false;
    const uint64_t head[4] = {kMagic, sizeof(TraceRec), recorded(), dropped()};
    bool ok = std::fwrite(head, sizeof head, 1, f) == 1;
    const uint64_t n = recorded();
    if (ok && n) ok = std::fwrite(recs_.get(), sizeof(TraceRec), n, f) == n;
    return std::fclose(f) == 0 && ok;
  }

  static int64_t now_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }
  template <class TP>
  static int64_t ns(TP tp) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(tp.time_since_epoch()).count();
  }

  static constexpr uint64_t kMagic = 0x3154524F'44524F45ULL;  // "EORDROT1" little-endian

 private:
  const size_t cap_;
  std::unique_ptr<TraceRec[]> recs_;  // default-initialized: pages are touched as written
  std::atomic<uint64_t> n_{0};
};

// Set once before any thread that records starts; never reset while they run.
inline OrderTrace*& order_trace_slot() {
  static OrderTrace* p = nullptr;
  return p;
}
inline OrderTrace* order_trace() {
  return order_trace_slot();
}

}  // namespace exchange
