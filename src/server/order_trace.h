#pragma once
// Per-order timing records for the binary path (diagnostics only).
// `exchange_server --order-trace` keeps them in memory and writes
// <log-dir>/order-trace.bin (or --order-trace-file) at shutdown; `loadgen --trace FILE`
// writes the client half. Replicated shards: scripts/order_trace_report.py joins them
// into the time each order spent between its send and its answer, hop by hop
// (DESIGN.md 17.6). Unreplicated shards (Batch, LogWrite, LogFlush):
// scripts/tenshard_diag.py splits each RTT into the wait before the worker read the
// request, the worker's batch, and the wait for the client's reader.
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
  Entry = 1,     // leader, Raft loop: an order's proposal was applied and answered
  Out = 2,       // sender thread: one Raft message written to a peer
  In = 3,        // gRPC thread: one Raft message received (RaftHost::step)
  Handle = 4,    // Raft loop: the pass that took a received message
  Flush = 5,     // binary worker: answers released on a connection were sent
  Batch = 6,     // binary worker, unreplicated: one connection's batch in one pass
  LogWrite = 7,  // matching path: a log fwrite that handed its stdio buffer to write()
  LogFlush = 8,  // main thread: the periodic log flush under the engine mutex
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
//   Batch : sym = the connection's symbol, seq = its first request's client tag,
//           idx = requests in the batch, t = {poll returned (the pass start), recv
//           returned, batch applied and logged, send returned, bytes left unsent}
//   LogWrite: type = 0 input.bin / 1 events.bin, idx = messages applied so far,
//           seq = bytes in the stdio buffer before the call, t = {start, end, the
//           buffer's size (0 before its first write)}
//   LogFlush: idx = messages applied so far, t = {lock wanted, engine mutex
//           acquired, fflush done, mutex released}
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
