#pragma once
// MdPublisher: SubscribeMarketData fan-out on the gRPC callback API.
//
// The sync version ran one thread per stream: every appended entry woke all of
// them on MdLog's one condition variable, and each encoded and wrote its own copy
// of the same updates. Here a few sender threads (--md-fanout-threads) each read
// MdLog, encode every entry once into a refcounted slice (MdFanoutRing), and
// start the next write of each stream they own. A stream's batch is the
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
#include <sys/stat.h>

#include <atomic>
#include <chrono>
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
      : log_(log), encode_(std::move(encode)) {
    exchange::v1::MarketDataBatch hb;
    hb.add_updates()->set_type(static_cast<uint32_t>(MdType::Heartbeat));
    heartbeat_ = grpc::Slice(hb.SerializeAsString());
    exchange::v1::MarketDataBatch ov;
    ov.set_flags(1);
    overrun_ = grpc::Slice(ov.SerializeAsString());
    const char* stall = std::getenv("EXCHANGE_TEST_MD_STALL_FILE");
    stall_file_ = stall ? stall : "";
    if (senders == 0) senders = 1;
    for (unsigned i = 0; i < senders; ++i)
      senders_.push_back(std::make_unique<Sender>(this, window));
    for (auto& s : senders_) s->thread = std::thread([p = s.get()] { p->run(); });
  }

  ~MdPublisher() { stop(); }

  // Ends the sender threads (after the server's Shutdown: every stream is done
  // by then and only needs deleting).
  void stop() {
    if (stopping_.exchange(true)) return;
    for (auto& s : senders_)
      if (s->thread.joinable()) s->thread.join();
    for (auto& s : senders_) s->reap();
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
    void pump(Clock::time_point now) {
      {
        std::lock_guard<std::mutex> g(mu_);
        if (in_flight_ || finished_ || cancelled_) return;
        parts_.clear();
        MdFanoutRing<grpc::Slice>::Take t;
        {
          std::lock_guard<std::mutex> r(sender_->ring_mu);
          t = sender_->ring.take(next_, epoch_, wants_, parts_);
        }
        if (t == MdFanoutRing<grpc::Slice>::Take::Behind) {
          ending_ = true;
          buf_ = grpc::ByteBuffer(&sender_->pub->overrun_, 1);
        } else if (!parts_.empty()) {
          buf_ = grpc::ByteBuffer(parts_.data(), parts_.size());
        } else if (now - last_write_ >= kHeartbeat) {
          buf_ = grpc::ByteBuffer(&sender_->pub->heartbeat_, 1);
        } else {
          return;
        }
        in_flight_ = true;
        last_write_ = now;
      }
      StartWrite(&buf_);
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
    Sender(MdPublisher* p, size_t window) : pub(p), ring(window) {}

    void add(Stream* s) {
      std::lock_guard<std::mutex> g(reg_mu);
      streams.push_back(s);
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
      }
      for (Stream* s : d) delete s;
    }

    void run() {
      MdLog& log = pub->log_;
      MdLog::Cursor cur = log.tail_cursor();
      {
        std::lock_guard<std::mutex> g(ring_mu);
        ring.restart(cur.next, cur.epoch);
      }
      std::vector<MdLog::Entry> entries;
      std::vector<grpc::Slice> enc;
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
        entries.clear();
        const MdLog::Read r = log.read(cur, entries, std::chrono::milliseconds(50));
        if (r == MdLog::Read::Overrun) {
          // Restored state, or this sender fell out of the window: resume at the
          // oldest entry left; streams before it (or of an older epoch) are Behind.
          cur = log.oldest_cursor();
          std::lock_guard<std::mutex> g(ring_mu);
          ring.restart(cur.next, cur.epoch);
        } else if (r == MdLog::Read::Ok) {
          enc.clear();
          for (const MdLog::Entry& e : entries) enc.emplace_back(pub->encode_(e));
          std::lock_guard<std::mutex> g(ring_mu);
          for (size_t i = 0; i < entries.size(); ++i) ring.push(entries[i].symbol, enc[i]);
        }
        reap();
        const auto now = Clock::now();
        std::lock_guard<std::mutex> g(reg_mu);
        for (Stream* s : streams) s->pump(now);
      }
    }

    MdPublisher* const pub;
    std::mutex ring_mu;
    MdFanoutRing<grpc::Slice> ring;
    std::mutex reg_mu;
    std::vector<Stream*> streams;
    std::mutex dead_mu;
    std::vector<Stream*> dead;
    std::thread thread;
  };

  MdLog& log_;
  Encode encode_;
  grpc::Slice heartbeat_;
  grpc::Slice overrun_;
  std::string stall_file_;
  std::atomic<bool> stalled_{false};
  std::atomic<bool> stopping_{false};
  std::atomic<size_t> next_sender_{0};
  std::vector<std::unique_ptr<Sender>> senders_;
};

}  // namespace exchange
