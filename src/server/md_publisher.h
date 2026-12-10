#pragma once
// MdPublisher: SubscribeMarketData fan-out on the gRPC callback API.
//
// The sync version ran one thread per stream: every appended entry woke all of
// them on MdLog's one condition variable, and each encoded and wrote its own copy
// of the same updates. Here a few sender threads (--md-fanout-threads) share the
// work. Sender 0 is the reader: it reads MdLog, encodes every entry once into a
// refcounted slice in the one shared ring (MdFanoutRing), wakes the other senders
// if they have streams, and pumps its own streams; the others wait on the ring
// and pump theirs. Every sender starts the next write of each stream it owns, and
// the first subscription goes to the reader, so a lone stream costs one wake and
// one encode per entry, as with the per-stream thread. With no stream registered
// on any sender, the reader does not read MdLog at all: it waits on idle_cv_
// until a subscription registers (or 200 ms pass), so an order path with no
// subscriber costs no sender wake-up per entry (and MdLog's notify has no waiter).
// On resuming it reads the backlog from where it stopped; if MdLog dropped part of
// it, Overrun restarts the ring at the oldest entry MdLog still holds, which is
// never after a new stream's cursor (the head when its snapshot was taken) unless
// more than --md-queue-max entries came between that snapshot and the reader's
// read, and such a stream is Behind anyway. A first subscriber after an idle
// spell makes the reader encode up to --md-queue-max backlog entries.
// A stream's batch is the
// concatenation of the slices it has not had (a valid MarketDataBatch: protobuf
// merges repeated fields), so writing to N streams copies no update bytes. Each
// stream has at most one write in flight; one that is still writing when entries
// arrive gets all of them as one batch when its write completes (OnWriteDone
// pumps it), as the per-stream reader did after a late wake.
//
// Behaviour kept from the sync version (tools/tests/test_md_stream.py): snapshot
// first, then every wanted update once and in order; a heartbeat after 200 ms
// with nothing to write; a stream more than --md-queue-max entries behind, or one
// from before a state restore, gets flags = 1 and ends; while the file named by
// EXCHANGE_TEST_MD_STALL_FILE exists every sender stops reading and writing
// (test only).
//
// Lifetime: a stream is registered with its sender before its first write and
// deleted only by that sender's thread, after OnDone, outside any pump, so a
// pump never touches a deleted stream. StartWrite and Finish are called with the
// stream's lock released, in case gRPC runs a reaction inline; the sender holds
// its registry lock while pumping, which no reaction takes (OnDone only queues
// the stream for deletion under a separate lock).
#include <grpcpp/grpcpp.h>
#include <pthread.h>
#include <sys/stat.h>
#include <time.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "exchange.pb.h"
#include "exchange/market_data.h"
#include "exchange/md_fanout_ring.h"
#include "exchange/md_log.h"

namespace exchange {

class MdPublisher {
 public:
  // Encodes one MdLog entry as a MarketDataBatch holding its updates.
  using Encode = std::function<std::string(const MdLog::Entry&)>;
  using Clock = std::chrono::steady_clock;
  static constexpr auto kHeartbeat = std::chrono::milliseconds(200);

  MdPublisher(MdLog& log, size_t window, unsigned senders, Encode encode)
      : log_(log), encode_(std::move(encode)), ring_(window) {
    exchange::v1::MarketDataBatch hb;
    hb.add_updates()->set_type(static_cast<uint32_t>(MdType::Heartbeat));
    heartbeat_ = grpc::Slice(hb.SerializeAsString());
    exchange::v1::MarketDataBatch ov;
    ov.set_flags(1);
    overrun_ = grpc::Slice(ov.SerializeAsString());
    const char* stall = std::getenv("EXCHANGE_TEST_MD_STALL_FILE");
    stall_file_ = stall ? stall : "";
    const char* trace = std::getenv("EXCHANGE_MD_TRACE_FILE");
    trace_file_ = trace ? trace : "";
    // The ring starts where the log is now, before any subscription can take a
    // cursor, so no stream is ever behind a ring that has not started yet.
    reader_cur_ = log_.tail_cursor();
    ring_.restart(reader_cur_.next, reader_cur_.epoch);
    if (senders == 0) senders = 1;
    for (unsigned i = 0; i < senders; ++i)
      senders_.push_back(std::make_unique<Sender>(this, i == 0));
    for (size_t i = 0; i < senders_.size(); ++i)
      senders_[i]->thread = std::thread([p = senders_[i].get(), i] {
        name_thread(i);
        p->run();
      });
  }

  ~MdPublisher() { stop(); }

  // "md-send-<i>", so a profiler or top can tell the senders from gRPC's threads.
  static void name_thread(size_t i) {
    char name[16];
    std::snprintf(name, sizeof name, "md-send-%zu", i);
#if defined(__APPLE__)
    pthread_setname_np(name);
#elif defined(__linux__)
    pthread_setname_np(pthread_self(), name);
#endif
  }

  // Ends the sender threads (after the server's Shutdown: every stream is done
  // by then and only needs deleting).
  void stop() {
    if (stopping_.exchange(true)) return;
    {
      std::lock_guard<std::mutex> g(ring_mu_);
      gen_cv_.notify_all();
    }
    {
      std::lock_guard<std::mutex> g(idle_mu_);
      idle_cv_.notify_all();
    }
    for (auto& s : senders_)
      if (s->thread.joinable()) s->thread.join();
    for (auto& s : senders_) s->reap();
    write_trace();
  }

  // The reactor for a new subscription: writes `snapshot` (an encoded
  // MarketDataBatch), then every entry after `cur` whose symbol is wanted
  // (wants[s]; every symbol when empty). Call it with the snapshot and the cursor
  // taken together under the engine lock.
  grpc::ServerWriteReactor<grpc::ByteBuffer>* subscribe(const std::string& snapshot,
                                                        MdLog::Cursor cur,
                                                        std::vector<bool> wants) {
    Sender* s = senders_[next_sender_.fetch_add(1) % senders_.size()].get();
    return new Stream(s, grpc::Slice(snapshot), cur, std::move(wants));
  }

  unsigned senders() const { return static_cast<unsigned>(senders_.size()); }

 private:
  struct Sender;

  class Stream final : public grpc::ServerWriteReactor<grpc::ByteBuffer> {
   public:
    Stream(Sender* s, grpc::Slice snapshot, MdLog::Cursor cur, std::vector<bool> wants)
        : sender_(s), wants_(std::move(wants)), next_(cur.next), epoch_(cur.epoch) {
      buf_ = grpc::ByteBuffer(&snapshot, 1);
      in_flight_ = true;
      last_write_ = Clock::now();
      sender_->add(this);  // before the first write: OnDone may follow it at once
      StartWrite(&buf_);
    }

    // Starts this stream's next write if it has none in flight: the encodings of
    // every wanted entry it has not had, the dropped flag if it fell out of the
    // window, or a heartbeat after 200 ms of nothing.
    bool pump(Clock::time_point now) {
      {
        std::lock_guard<std::mutex> g(mu_);
        if (in_flight_ || finished_ || cancelled_) return false;
        parts_.clear();
        MdFanoutRing<grpc::Slice>::Take t;
        {
          std::lock_guard<std::mutex> r(sender_->pub->ring_mu_);
          t = sender_->pub->ring_.take(next_, epoch_, wants_, parts_);
        }
        if (t == MdFanoutRing<grpc::Slice>::Take::Behind) {
          ending_ = true;
          buf_ = grpc::ByteBuffer(&sender_->pub->overrun_, 1);
        } else if (!parts_.empty()) {
          buf_ = grpc::ByteBuffer(parts_.data(), parts_.size());
        } else if (now - last_write_ >= kHeartbeat) {
          buf_ = grpc::ByteBuffer(&sender_->pub->heartbeat_, 1);
        } else {
          return false;
        }
        in_flight_ = true;
        last_write_ = now;
      }
      StartWrite(&buf_);
      return true;
    }

    void OnWriteDone(bool ok) override {
      bool finish = false;
      {
        std::lock_guard<std::mutex> g(mu_);
        in_flight_ = false;
        if ((!ok || ending_ || cancelled_) && !finished_) finish = finished_ = true;
      }
      if (finish) {
        Finish(grpc::Status::OK);
        return;
      }
      if (sender_->pub->tracing()) sender_->note_done(Sender::ns(Clock::now()));
      if (!sender_->pub->stalled_.load(std::memory_order_relaxed)) pump(Clock::now());
    }

    void OnCancel() override {
      bool finish = false;
      {
        std::lock_guard<std::mutex> g(mu_);
        cancelled_ = true;
        if (!in_flight_ && !finished_) finish = finished_ = true;
      }
      if (finish) Finish(grpc::Status::OK);
    }

    void OnDone() override { sender_->retire(this); }

   private:
    Sender* const sender_;
    const std::vector<bool> wants_;
    uint64_t next_;
    const uint64_t epoch_;
    std::mutex mu_;
    bool in_flight_ = false;
    bool ending_ = false;    // the dropped-flag batch is being written
    bool finished_ = false;  // Finish called
    bool cancelled_ = false;
    Clock::time_point last_write_;
    std::vector<grpc::Slice> parts_;
    grpc::ByteBuffer buf_;  // the write in flight; valid until OnWriteDone
  };

  struct Sender {
    Sender(MdPublisher* p, bool is_reader) : pub(p), reader(is_reader) {}

    void add(Stream* s) {
      std::lock_guard<std::mutex> g(reg_mu);
      streams.push_back(s);
      count.fetch_add(1, std::memory_order_relaxed);
      pub->streams_changed(1);
    }
    void retire(Stream* s) {
      std::lock_guard<std::mutex> g(dead_mu);
      dead.push_back(s);
    }
    // Deletes the streams gRPC is done with. Only this sender's thread (or stop(),
    // after it ended) calls it, never during a pump.
    void reap() {
      std::vector<Stream*> d;
      {
        std::lock_guard<std::mutex> g(dead_mu);
        d.swap(dead);
      }
      if (d.empty()) return;
      {
        std::lock_guard<std::mutex> g(reg_mu);
        for (Stream* s : d) std::erase(streams, s);
        count.store(streams.size(), std::memory_order_relaxed);
      }
      pub->streams_changed(-static_cast<long>(d.size()));
      for (Stream* s : d) delete s;
    }

    void run() {
      MdLog& log = pub->log_;
      MdLog::Cursor cur = pub->reader_cur_;
      uint64_t seen_gen = 0;
      size_t seen_trace = 0;
      std::vector<MdLog::Entry> entries;
      std::vector<grpc::Slice> enc;
      std::vector<TraceIn> fresh;
      while (!pub->stopping_.load()) {
        if (!pub->stall_file_.empty()) {
          struct stat st{};
          bool stall = ::stat(pub->stall_file_.c_str(), &st) == 0;
          pub->stalled_.store(stall, std::memory_order_relaxed);
          if (stall) {
            reap();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            continue;
          }
        }
        bool woke = false;
        fresh.clear();
        if (reader && !pub->wait_for_streams()) {
          reap();
          continue;
        }
        if (reader) {
          entries.clear();
          const MdLog::Read r = log.read(cur, entries, std::chrono::milliseconds(50));
          if (r == MdLog::Read::Overrun) {
            // Restored state, or the reader fell out of the window: resume at the
            // oldest entry left; streams before it (or of an older epoch) are Behind.
            cur = log.oldest_cursor();
            std::lock_guard<std::mutex> g(pub->ring_mu_);
            pub->ring_.restart(cur.next, cur.epoch);
            ++pub->gen_;
          } else if (r == MdLog::Read::Ok) {
            woke = true;
            t_wake = Clock::now();
            enc.clear();
            for (const MdLog::Entry& e : entries) enc.emplace_back(pub->encode_(e));
            std::lock_guard<std::mutex> g(pub->ring_mu_);
            for (size_t i = 0; i < entries.size(); ++i) pub->ring_.push(entries[i].symbol, enc[i]);
            ++pub->gen_;
            if (pub->tracing())
              for (const MdLog::Entry& e : entries)
                pub->trace_in_.push_back(
                    TraceIn{e.updates->empty() ? 0 : e.updates->front().seq, e.t_ns});
          }
          if (r != MdLog::Read::Timeout && pub->others_have_streams()) pub->gen_cv_.notify_all();
        } else {
          std::unique_lock<std::mutex> lk(pub->ring_mu_);
          pub->gen_cv_.wait_for(lk, std::chrono::milliseconds(50),
                                [&] { return pub->gen_ != seen_gen || pub->stopping_.load(); });
          if (pub->gen_ != seen_gen) {
            seen_gen = pub->gen_;
            woke = true;
            t_wake = Clock::now();
          }
        }
        if (woke && pub->tracing()) {
          close_trace();
          std::lock_guard<std::mutex> g(pub->ring_mu_);
          fresh.assign(pub->trace_in_.begin() + static_cast<std::ptrdiff_t>(seen_trace),
                       pub->trace_in_.end());
          seen_trace = pub->trace_in_.size();
        }
        reap();
        const int64_t cpu0 = fresh.empty() ? 0 : thread_cpu_ns();
        const auto now = Clock::now();
        size_t started = 0;
        {
          std::lock_guard<std::mutex> g(reg_mu);
          for (Stream* s : streams) started += s->pump(now);
        }
        if (!fresh.empty()) {
          const int64_t t1 = ns(Clock::now());
          const int64_t cpu = thread_cpu_ns() - cpu0;
          for (const TraceIn& e : fresh)
            trace.push_back(TraceRow{e.seq, e.t_append, ns(t_wake), ns(now), t1, 0, started,
                                     fresh.size(), cpu});
        }
      }
    }

    // CPU time of the calling thread (tracing only): the write pass's own CPU, as
    // against its wall time, which includes waiting for a core.
    static int64_t thread_cpu_ns() {
      timespec ts{};
      ::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
      return static_cast<int64_t>(ts.tv_sec) * 1000000000 + ts.tv_nsec;
    }
    static int64_t ns(Clock::time_point t) {
      return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
    }
    // One row per MdLog entry this sender read: when it was appended, when the
    // sender woke with it, and the write pass that followed (start, end, writes
    // started, entries in the read, the sender thread's CPU time over the pass).
    // Kept only with EXCHANGE_MD_TRACE_FILE.
    // t_done is the latest OnWriteDone this sender's streams reported before its
    // next read (or stop): when gRPC finished with the pass's writes, as long as
    // the next entry came after they completed (true at low rates only).
    struct TraceRow {
      uint64_t seq;
      int64_t t_append, t_wake, t_pass0, t_pass1, t_done;
      size_t started, batch;
      int64_t cpu_pass;
    };
    void note_done(int64_t t) {
      int64_t prev = last_done.load(std::memory_order_relaxed);
      while (prev < t && !last_done.compare_exchange_weak(prev, t, std::memory_order_relaxed)) {
      }
    }
    void close_trace() {
      const int64_t t = last_done.load(std::memory_order_relaxed);
      for (size_t i = trace_open; i < trace.size(); ++i) trace[i].t_done = t;
      trace_open = trace.size();
    }
    std::vector<TraceRow> trace;
    size_t trace_open = 0;
    std::atomic<int64_t> last_done{0};
    Clock::time_point t_wake{};

    MdPublisher* const pub;
    const bool reader;             // sender 0: reads MdLog and fills the ring
    std::atomic<size_t> count{0};  // streams registered (for the reader's wake decision)
    std::mutex reg_mu;
    std::vector<Stream*> streams;
    std::mutex dead_mu;
    std::vector<Stream*> dead;
    std::thread thread;
  };

  bool tracing() const { return !trace_file_.empty(); }

  // Streams registered on any sender and not yet reaped; the reader idles at 0.
  void streams_changed(long d) {
    std::lock_guard<std::mutex> g(idle_mu_);
    live_ = static_cast<size_t>(static_cast<long>(live_) + d);
    if (live_ > 0) idle_cv_.notify_all();
  }
  // The reader's wait while nothing subscribes: true once a stream is registered.
  bool wait_for_streams() {
    std::unique_lock<std::mutex> lk(idle_mu_);
    idle_cv_.wait_for(lk, std::chrono::milliseconds(200),
                      [&] { return live_ > 0 || stopping_.load(); });
    return live_ > 0;
  }

  bool others_have_streams() const {
    for (size_t i = 1; i < senders_.size(); ++i)
      if (senders_[i]->count.load(std::memory_order_relaxed) > 0) return true;
    return false;
  }

  // An entry the reader put in the ring (tracing only): every sender's trace rows
  // name the entries its pass carried.
  struct TraceIn {
    uint64_t seq;
    int64_t t_append;
  };

  // Writes every sender's trace rows as CSV (diagnostics only: the fan-out
  // timing study in bench/predictions/2026-12-10-md-fanout-encode-once.md).
  void write_trace() {
    if (trace_file_.empty()) return;
    std::FILE* f = std::fopen(trace_file_.c_str(), "w");
    if (!f) return;
    std::fprintf(
        f,
        "sender,seq,t_append_ns,t_wake_ns,t_pass0_ns,t_pass1_ns,t_done_ns,writes_started,batch,"
        "cpu_pass_ns\n");
    for (size_t i = 0; i < senders_.size(); ++i) {
      senders_[i]->close_trace();
      for (const auto& r : senders_[i]->trace)
        std::fprintf(f, "%zu,%llu,%lld,%lld,%lld,%lld,%lld,%zu,%zu,%lld\n", i,
                     static_cast<unsigned long long>(r.seq), static_cast<long long>(r.t_append),
                     static_cast<long long>(r.t_wake), static_cast<long long>(r.t_pass0),
                     static_cast<long long>(r.t_pass1), static_cast<long long>(r.t_done), r.started,
                     r.batch, static_cast<long long>(r.cpu_pass));
    }
    std::fclose(f);
  }

  MdLog& log_;
  Encode encode_;
  grpc::Slice heartbeat_;
  grpc::Slice overrun_;
  std::string stall_file_;
  std::string trace_file_;
  std::atomic<bool> stalled_{false};
  std::atomic<bool> stopping_{false};
  std::atomic<size_t> next_sender_{0};
  MdLog::Cursor reader_cur_;
  // The shared ring: the reader pushes, every stream takes; gen_ counts the
  // reader's pushes and restarts, and gen_cv_ wakes the other senders on a change.
  std::mutex ring_mu_;
  std::condition_variable gen_cv_;
  std::mutex idle_mu_;  // guards live_; idle_cv_ wakes the reader on a first stream
  std::condition_variable idle_cv_;
  size_t live_ = 0;
  MdFanoutRing<grpc::Slice> ring_;
  uint64_t gen_ = 0;
  std::vector<TraceIn> trace_in_;
  std::vector<std::unique_ptr<Sender>> senders_;
};

}  // namespace exchange
