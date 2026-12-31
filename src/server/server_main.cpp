// exchange_server: one shard. Owns an Engine over all symbols but accepts only
// symbols with symbol % shards == shard; others are rejected with UnknownSymbol.
//
// Quarter-1 simplification: gRPC handler threads serialize on one mutex around
// the engine. The matching itself is single-threaded (as designed); the mutex
// replaces the planned lock-free ring until the ring is measured to matter.
// The admitted input sequence and the event log are appended to files under
// --log-dir, so `replay <log-dir>/input.bin` must reproduce events.bin exactly.
// A replica that installed a Raft snapshot from its leader starts a new
// segment: <log-dir>/logs.base then records how many messages and events came
// before the first record of input.bin / events.bin (absent = 0, the whole
// history). With --keep-history the segment before it is kept as
// input.<base>.bin / events.<base>.bin (named by that older segment's own
// base); without it, it is dropped.
//
//   exchange_server [--port 50051] [--shard 0] [--shards 1] [--symbols 1]
//                   [--log-dir DIR] [--book fast|map]
#include <fcntl.h>
#include <grpcpp/grpcpp.h>
#include <poll.h>
#if defined(__GLIBC__)
#include <stdio_ext.h>  // __fpending, __fbufsize: the order trace's LogWrite records
#endif
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <memory>
#include <mutex>
#include <new>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "exchange.grpc.pb.h"
#include "exchange/engine.h"
#include "exchange/market_data.h"
#include "exchange/md_log.h"
#include "exchange/md_udp.h"
#include "exchange/md_udp_async.h"
#include "exchange/risk.h"
#include "exchange/shard_image.h"
#include "exchange/shard_meta.h"
#include "exchange/shard_resume.h"
#include "exchange/shard_state.h"
#include "md_publisher.h"
#include "replica.h"
#include "rkv/rkv_log_store.h"
#include "server/binary_server.h"
#include "server/order_trace.h"
#include "server/own_listener.h"

using namespace exchange;
namespace xv1 = exchange::v1;

namespace {

// Without --raft-tcp a replica's Raft TCP port is its --replicas port + this.
constexpr int kRaftTcpPortOffset = 1000;

struct Args {
  int port = 50051;
  uint32_t shard = 0;
  uint32_t shards = 1;
  uint32_t symbols = 1;
  std::string log_dir;
  std::string book = "fast";
  bool echo = false;  // reference mode: no matching, just echo the tag
  std::string md_udp;  // host:port (unicast or multicast group) for the UDP feed
  // --md-udp-publisher: inline (default) makes the sendto calls on the order path;
  // thread hands them to AsyncUdpPublisher (bench/predictions/2026-12-11-udp-publisher.md)
  bool md_udp_inline = true;
  // Market data: entries (one per message, any symbol) the shared MdLog keeps, so
  // how far a gRPC stream may fall behind before it is dropped. Executions: batches
  // queued per SubscribeExecutions subscriber before drop.
  size_t md_queue_max = 4096;
  // Fan-out sender threads for SubscribeMarketData (md_publisher.h): each encodes
  // every update once and writes to its share of the streams.
  unsigned md_fanout_threads = 2;
  // Pre-trade risk limits applied to every account (0 = off). Rejects carry
  // RejectReason 8..11 and are in the event log, so `replay` needs the same
  // flags to reproduce a risk-enabled shard's log.
  RiskLimits risk;
  // Ids each book remembers for the duplicate check and Status (DESIGN.md 14.2).
  // Part of the state machine: every replica of a shard must use the same value.
  BookConfig book_cfg;
  // What the history must cover: a client's retry window and the peak New rate on
  // one symbol. Startup refuses an --id-history that keeps an id for less.
  uint64_t retry_window_ms = exchange::kRetryWindowMs;
  uint64_t peak_new_rate = exchange::kPeakNewRatePerSymbol;
  // Replicated mode: this process is replica `replica_id` of the group `replicas`
  // (host:port list, index = Raft node id). Submit goes through Raft; every
  // replica applies the committed sequence and writes identical logs.
  std::vector<std::string> replicas;
  uint32_t replica_id = 0;
  int raft_tick_ms = 5;
  bool raft_fsync = false;
  bool raft_fsync_async = false;  // --raft-fsync-async: fsync off the Raft loop (implies --raft-fsync)
  // --raft-rename-over: without fsync, sync each image and rename new files over the
  // old ones (the path until 2026-12-14; raft/file_log_store.h).
  bool raft_rename_over = false;
  // --raft-files v1|v2: which raft.log / raft.meta files (server/replica.h,
  // ReplicaConfig::raft_files). v2 is the default since 2026-12-24 (the NVMe A/B,
  // bench/predictions/2026-12-23-raft-files-ab.md); v1, as before 2026-12-23,
  // stays selectable.
  int raft_files = 2;
  // --raft-stop-and-wait: replicate as before 2026-12-14, one unary call at a time
  // per peer (server/replica.h). Default: pipelined, one stream per peer.
  bool raft_stop_and_wait = false;
  // --raft-pipeline-window N: pipelined, the most entries outstanding to one peer
  // (raft::Config::pipeline_window, 4096). A peer that takes nothing is sent no
  // more than this before it answers.
  size_t raft_pipeline_window = 0;
  // --raft-tcp: one address per replica for Raft over plain TCP (raft_tcp.h).
  // Without it each replica's is its --replicas address with the port + 1000.
  // Every replica listens on its own; --raft-transport says how it sends: tcp
  // (the default on the pipelined path) or grpc (the Raft.Pipe stream).
  std::vector<std::string> raft_tcp;
  std::string raft_transport;  // "", "tcp" or "grpc"
  // --store rkv://h:p,h:p/<ns>[?cluster=N]: the Raft state in an rkv cluster
  // (rkv::RkvLogStore) instead of raft.log/raft.meta/raft.snap in --log-dir.
  std::string store;
  uint64_t snapshot_every = 100000;  // Raft log entries between state images (0 = never)
  // Keep the log segment a snapshot install replaces (audit and chaos runs);
  // off by default, so disk stays bounded like memory.
  bool keep_history = false;
  // Diagnostics: per-order timing records, written to <log-dir>/order-trace.bin (or
  // --order-trace-file) at shutdown (server/order_trace.h). Replicated shards with
  // binary order entry; on an unreplicated shard the binary worker's batches, the log
  // writes and the periodic flush (Batch, LogWrite, LogFlush).
  bool order_trace = false;
  std::string order_trace_file;
  // Diagnosis arms (bench/predictions/2026-12-24-tenshard-diag.md), off by default:
  // --log-buffer-bytes N gives each log a stdio buffer of N bytes the server allocates
  // (0: setvbuf with a null buffer, whose size glibc ignores: st_blksize, 4 KiB on ext4);
  // --initial-orders N reserves each book's order pool and id map for N orders
  // (BookConfig::initial_orders and initial_ids; without it the pool reserves 65,536 and
  // the id map starts at 1,024 and grows). Neither changes the event log.
  size_t log_buffer_bytes = 0;
  // --book-stats: at shutdown, one line per book with its resting orders, its pool's size
  // (the peak) and capacity, its id map's slots, and the capacity and slots the book had
  // when it was built: a growth changes capacity or slots (the scored reserve attempt,
  // bench/predictions/2026-12-25-tenshard-reserve.md, reads them). Off by default.
  bool book_stats = false;
  // State image version written (src/exchange/shard_image.h): 3, or 2 while a
  // replica set still has builds that read only version 2. Both are read.
  int image_version = 3;
  // Serialize the state image on the Raft loop, as before 2026-12-13, instead of
  // on the image thread from a second copy of the state (replica.h).
  bool image_on_loop = false;
  // The image thread takes this replica's images at the indexes congruent to
  // this modulo --snapshot-every. Unset: spread over the group by replica id
  // (raft/image_schedule.h), so that one replica works on an image at a time.
  std::optional<uint64_t> image_phase;
  // Binary order entry (binary_entry.h, DESIGN.md 17): a TCP port beside gRPC
  // (0 = off) and its worker threads. On a replicated shard each request is a Raft
  // proposal answered when it commits, or with a status frame (NotLeader with the
  // leader's replica index, or Timeout after binary_commit_timeout_ms).
  int binary_port = 0;
  unsigned binary_threads = 1;
  int binary_commit_timeout_ms = 2000;
  // --resume: continue the history in --log-dir (unreplicated only). input.bin is
  // applied from an empty state and every event must equal events.bin's, or the
  // server exits 3 without touching the files (exchange/shard_resume.h).
  bool resume = false;
  // Test only (tools/tests/test_server_stop.py): sleep this long just before the
  // first port is bound, or once every port listens, so a test can land a SIGTERM in
  // that window. Not a tuning knob; 0 (the default) skips them.
  int test_delay_before_bind_ms = 0;
  int test_delay_after_bind_ms = 0;
  // Test only (tools/tests/test_replication.py): sleep this long once every port
  // listens, before the Raft host starts, so a test can ask Info in that window.
  int test_delay_before_raft_start_ms = 0;
  // Test only, with --store, and kept out of usage(): set by tools/tests only.
  int test_rkv_attempt_ms = 0;     // 0: RkvLogStore's own attempt_timeout
  int test_rkv_stop_grace_ms = 0;  // 0: RkvLogStore's own stop_grace (2 s)
  bool replicated() const { return !replicas.empty(); }
};

[[noreturn]] void usage() {
  std::fprintf(stderr,
               "usage: exchange_server [--port P] [--max-order-qty Q] [--max-notional N] "
               "[--max-position P] [--max-open-orders K] [--shard I] [--shards N] [--symbols K] "
               "[--log-dir DIR] [--book fast|map] [--echo] [--md-udp HOST:PORT] "
               "[--md-udp-publisher thread|inline] [--md-queue-max N] "
               "[--md-fanout-threads N] "
               "[--id-history N (1..2^30)] [--binary-port P [--binary-threads K (1..64)] "
               "[--binary-commit-timeout-ms MS (replicated, 1..60000)]]\n"
               "       [--retry-window-ms MS] [--peak-new-rate PER_S (per symbol)]\n"
               "       [--resume (unreplicated, with --log-dir)]\n"
               "       [--replicas h:p,h:p,h:p --replica-id I [--raft-tick-ms N] "
               "[--raft-fsync | --raft-fsync-async] [--raft-rename-over] "
               "[--raft-files v1|v2 (default v2)] "
               "[--raft-stop-and-wait | "
               "--raft-pipeline-window N (1..1048576)] [--raft-transport tcp|grpc] "
               "[--raft-tcp h:p,h:p,h:p (default: each --replicas port + 1000)] "
               "[--snapshot-every N] "
               "[--keep-history] [--order-trace [--order-trace-file F]] [--log-buffer-bytes N] "
               "[--initial-orders N] [--book-stats] "
               "[--image-version 2|3] [--image-on-loop] [--image-phase N] "
               "[--store rkv://h:p,h:p/NS[?cluster=N]]]\n"
               "       [--test-delay-before-bind-ms MS] [--test-delay-after-bind-ms MS] "
               "(test only: a window for a SIGTERM during start-up)\n");
  std::exit(2);
}

Args parse(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    auto next = [&] {
      if (i + 1 >= argc) usage();
      return std::string(argv[++i]);
    };
    if (s == "--port")
      a.port = std::atoi(next().c_str());
    else if (s == "--shard")
      a.shard = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--shards")
      a.shards = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--symbols")
      a.symbols = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--log-dir")
      a.log_dir = next();
    else if (s == "--book")
      a.book = next();
    else if (s == "--echo")
      a.echo = true;
    else if (s == "--binary-port")
      a.binary_port = std::atoi(next().c_str());
    else if (s == "--binary-threads")
      a.binary_threads = static_cast<unsigned>(std::strtoul(next().c_str(), nullptr, 10));
    else if (s == "--binary-commit-timeout-ms")
      a.binary_commit_timeout_ms = std::atoi(next().c_str());
    else if (s == "--max-order-qty")
      a.risk.max_order_qty = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-notional")
      a.risk.max_notional = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-position")
      a.risk.max_position = std::strtoll(next().c_str(), nullptr, 10);
    else if (s == "--max-open-orders")
      a.risk.max_open_orders = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--md-udp")
      a.md_udp = next();
    else if (s == "--md-udp-publisher") {
      std::string v = next();
      if (v != "thread" && v != "inline") {
        std::fprintf(stderr, "--md-udp-publisher: thread or inline, not %s\n", v.c_str());
        std::exit(2);
      }
      a.md_udp_inline = v == "inline";
    } else if (s == "--md-queue-max")
      a.md_queue_max = static_cast<size_t>(std::strtoull(next().c_str(), nullptr, 10));
    else if (s == "--md-fanout-threads")
      a.md_fanout_threads = static_cast<unsigned>(std::strtoul(next().c_str(), nullptr, 10));
    else if (s == "--replicas" || s == "--raft-tcp") {
      auto& list = s == "--replicas" ? a.replicas : a.raft_tcp;
      std::string t = next();
      size_t pos = 0;
      while (pos <= t.size()) {
        size_t c = t.find(',', pos);
        if (c == std::string::npos) c = t.size();
        list.push_back(t.substr(pos, c - pos));
        pos = c + 1;
      }
    } else if (s == "--replica-id")
      a.replica_id = static_cast<uint32_t>(std::atoi(next().c_str()));
    else if (s == "--raft-tick-ms")
      a.raft_tick_ms = std::atoi(next().c_str());
    else if (s == "--raft-fsync")
      a.raft_fsync = true;
    else if (s == "--raft-fsync-async")
      a.raft_fsync = a.raft_fsync_async = true;
    else if (s == "--raft-rename-over")
      a.raft_rename_over = true;
    else if (s == "--raft-files") {
      const std::string v = next();
      if (v != "v1" && v != "v2") usage();
      a.raft_files = v == "v2" ? 2 : 1;
    } else if (s == "--raft-stop-and-wait")
      a.raft_stop_and_wait = true;
    else if (s == "--raft-transport") {
      a.raft_transport = next();
      if (a.raft_transport != "tcp" && a.raft_transport != "grpc") usage();
    } else if (s == "--raft-pipeline-window") {
      const long n = std::atol(next().c_str());
      if (n < 1 || n > (1 << 20)) usage();
      a.raft_pipeline_window = static_cast<size_t>(n);
    } else if (s == "--store")
      a.store = next();
    else if (s == "--snapshot-every")
      a.snapshot_every = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--image-phase")
      a.image_phase = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--keep-history")
      a.keep_history = true;
    else if (s == "--order-trace")
      a.order_trace = true;
    else if (s == "--order-trace-file")
      a.order_trace_file = next();
    else if (s == "--log-buffer-bytes")
      a.log_buffer_bytes = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--initial-orders")
      a.book_cfg.initial_orders = a.book_cfg.initial_ids =
          std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--book-stats")
      a.book_stats = true;
    else if (s == "--image-on-loop")
      a.image_on_loop = true;
    else if (s == "--image-version") {
      a.image_version = std::atoi(next().c_str());
      if (a.image_version != 2 && a.image_version != 3) usage();
    } else if (s == "--id-history")
      a.book_cfg.id_history = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--retry-window-ms")
      a.retry_window_ms = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--peak-new-rate")
      a.peak_new_rate = std::strtoull(next().c_str(), nullptr, 10);
    else if (s == "--resume")
      a.resume = true;
    else if (s == "--test-delay-before-bind-ms")
      a.test_delay_before_bind_ms = std::atoi(next().c_str());
    else if (s == "--test-delay-after-bind-ms")
      a.test_delay_after_bind_ms = std::atoi(next().c_str());
    else if (s == "--test-delay-before-raft-start-ms")
      a.test_delay_before_raft_start_ms = std::atoi(next().c_str());
    else if (s == "--test-rkv-attempt-ms")  // test only: one rkv request's deadline
      a.test_rkv_attempt_ms = std::atoi(next().c_str());
    else if (s == "--test-rkv-stop-grace-ms")  // test only: the rkv store's stop grace
      a.test_rkv_stop_grace_ms = std::atoi(next().c_str());
    else
      usage();
  }
  // Bounded so rate x window cannot overflow: a day, and 1e9 ids/s.
  if (a.retry_window_ms == 0 || a.retry_window_ms > 86'400'000 || a.peak_new_rate == 0 ||
      a.peak_new_rate > 1'000'000'000)
    usage();
  if (a.shards == 0 || a.shard >= a.shards || a.symbols == 0 || a.md_queue_max == 0 ||
      a.book_cfg.id_history == 0 || a.book_cfg.id_history > exchange::IdHistory::kMaxN ||
      a.book_cfg.initial_orders == 0 || a.book_cfg.initial_orders > (size_t{1} << 24) ||
      a.log_buffer_bytes > (size_t{1} << 28))
    usage();
  if (a.replicated() && (a.replica_id >= a.replicas.size() || a.replicas.size() < 2 || a.echo))
    usage();
  // A replica restarts from its Raft log; echo mode logs no matching to resume from.
  if (a.resume && (a.log_dir.empty() || a.replicated() || a.echo)) usage();
  // --raft-tcp: one address per replica. --raft-transport tcp needs the pipelined path.
  if (!a.raft_tcp.empty() && (!a.replicated() || a.raft_tcp.size() != a.replicas.size())) usage();
  if (!a.raft_transport.empty() &&
      (!a.replicated() || (a.raft_transport == "tcp" && a.raft_stop_and_wait)))
    usage();
  if (a.replicated() && a.raft_tcp.empty()) {
    for (const auto& r : a.replicas) {
      std::string host, port;
      const long p = exchange::raft_tcp::split_addr(r, &host, &port) ? std::atol(port.c_str()) : 0;
      if (p < 1 || p + kRaftTcpPortOffset > 65535) {
        std::fprintf(stderr,
                     "exchange_server: --replicas %s: no Raft TCP port %ld + %d; give --raft-tcp\n",
                     r.c_str(), p, kRaftTcpPortOffset);
        std::exit(2);
      }
      const bool v6 = host.find(':') != std::string::npos;
      a.raft_tcp.push_back((v6 ? "[" + host + "]" : host) + ":" +
                           std::to_string(p + kRaftTcpPortOffset));
    }
  }
  // The fsync flags are the file store's; --store needs a replicated shard.
  if (!a.store.empty() && (!a.replicated() || a.raft_fsync)) usage();
  if (a.binary_port < 0 || a.binary_port > 65535 || a.binary_threads == 0 || a.binary_threads > 64)
    usage();
  if (a.binary_commit_timeout_ms < 1 || a.binary_commit_timeout_ms > 60000) usage();
  if (a.test_delay_before_bind_ms < 0 || a.test_delay_before_bind_ms > 60000 ||
      a.test_delay_after_bind_ms < 0 || a.test_delay_after_bind_ms > 60000)
    usage();
  if (a.test_delay_before_raft_start_ms < 0 || a.test_delay_before_raft_start_ms > 60000 ||
      (a.test_delay_before_raft_start_ms > 0 && !a.replicated()))
    usage();
  if (a.test_rkv_attempt_ms < 0 || a.test_rkv_attempt_ms > 60000 ||
      (a.test_rkv_attempt_ms > 0 && a.store.empty()))
    usage();
  if (a.test_rkv_stop_grace_ms < 0 || a.test_rkv_stop_grace_ms > 60000 ||
      (a.test_rkv_stop_grace_ms > 0 && a.store.empty()))
    usage();
  const size_t need = exchange::min_id_history(a.peak_new_rate, a.retry_window_ms);
  if (need > exchange::IdHistory::kMaxN) {
    std::fprintf(stderr,
                 "exchange_server: --peak-new-rate %llu/s over --retry-window-ms %llu needs %zu ids, more than the "
                 "largest --id-history (2^30): no history size covers that window\n",
                 static_cast<unsigned long long>(a.peak_new_rate), static_cast<unsigned long long>(a.retry_window_ms),
                 need);
    std::exit(2);
  }
  if (a.book_cfg.id_history < need) {
    // An id would be forgotten before a retry of it could arrive: a late retry is
    // accepted as a new order, and a Status for it cannot say whether it ran.
    std::fprintf(stderr,
                 "exchange_server: --id-history %zu keeps an id for at least %zu newer ids, %.2f s at "
                 "--peak-new-rate %llu/s, shorter than --retry-window-ms %llu; use --id-history >= %zu\n",
                 a.book_cfg.id_history, a.book_cfg.id_history,
                 static_cast<double>(a.book_cfg.id_history) / static_cast<double>(a.peak_new_rate),
                 static_cast<unsigned long long>(a.peak_new_rate), static_cast<unsigned long long>(a.retry_window_ms),
                 need);
    std::exit(2);
  }
  return a;
}

Message to_message(const xv1::OrderRequest& r) {
  Message m{};
  m.kind = static_cast<MsgKind>(r.kind());
  m.side = static_cast<Side>(r.side());
  m.tif = static_cast<TimeInForce>(r.tif());
  m.symbol = r.symbol();
  m.order_id = r.order_id();
  m.orig_order_id = r.orig_order_id();
  m.account = r.account();
  m.price = r.price();
  m.qty = r.qty();
  return m;
}

void to_proto(const Event& e, xv1::Event* out) {
  out->set_type(static_cast<uint32_t>(e.type));
  out->set_aux(e.aux);
  out->set_symbol(e.symbol);
  out->set_seq(e.seq);
  out->set_id1(e.id1);
  out->set_id2(e.id2);
  out->set_price(e.price);
  out->set_qty(e.qty);
}

class Logs {
 public:
  Logs(const std::string& dir, bool keep_history, size_t buffer_bytes = 0)
      : dir_(dir), keep_history_(keep_history), buffer_bytes_(buffer_bytes) {}
  ~Logs() { close(); }

  // Continue the history from a state with `msgs` messages and `evs` events
  // behind it. If the files on disk hold that much history, keep exactly that
  // prefix (a restart from this replica's own snapshot); otherwise start a new
  // segment and record its base (a snapshot installed from the leader, whose
  // history this replica never saw). (0, 0) is a fresh start.
  void open_at(uint64_t msgs, uint64_t evs) {
    if (dir_.empty()) return;
    close();
    const std::string in = dir_ + "/input.bin", out = dir_ + "/events.bin", base = dir_ + "/logs.base";
    uint64_t bm = 0, be = 0;
    if (FILE* f = std::fopen(base.c_str(), "rb")) {
      if (std::fread(&bm, sizeof bm, 1, f) != 1 || std::fread(&be, sizeof be, 1, f) != 1) bm = be = 0;
      std::fclose(f);
    }
    const bool keep = (msgs != 0 || evs != 0) && msgs >= bm && evs >= be &&
                      file_size(in) >= (msgs - bm) * sizeof(Message) &&
                      file_size(out) >= (evs - be) * sizeof(Event);
    if (keep) {
      if (::truncate(in.c_str(), static_cast<off_t>((msgs - bm) * sizeof(Message))) != 0 ||
          ::truncate(out.c_str(), static_cast<off_t>((evs - be) * sizeof(Event))) != 0) {
        std::perror("truncate logs");
        std::exit(1);
      }
      input_ = std::fopen(in.c_str(), "ab");
      events_ = std::fopen(out.c_str(), "ab");
    } else {
      // With --keep-history a new segment keeps the old one under its base
      // offsets instead of truncating it: the input log is the audit record, and
      // a chaos run's checker stitches the whole history from every replica's
      // segments. Without it the old segment is dropped, so disk stays bounded.
      if (keep_history_ && msgs != 0 && (file_size(in) > 0 || file_size(out) > 0)) {
        const std::string old_in = dir_ + "/input." + std::to_string(bm) + ".bin";
        const std::string old_out = dir_ + "/events." + std::to_string(be) + ".bin";
        if (std::rename(in.c_str(), old_in.c_str()) != 0 || std::rename(out.c_str(), old_out.c_str()) != 0) {
          std::perror("keep old log segment");
          std::exit(1);
        }
      }
      input_ = std::fopen(in.c_str(), "wb");
      events_ = std::fopen(out.c_str(), "wb");
      if (msgs == 0 && evs == 0) {
        std::remove(base.c_str());
      } else if (FILE* f = std::fopen(base.c_str(), "wb")) {
        std::fwrite(&msgs, sizeof msgs, 1, f);
        std::fwrite(&evs, sizeof evs, 1, f);
        std::fclose(f);
      }
    }
    if (!input_ || !events_) {
      std::perror("log-dir");
      std::exit(1);
    }
    if (buffer_bytes_ != 0) {  // a buffer of that size, kept for the life of the files
      if (!input_buf_) input_buf_ = std::make_unique<char[]>(buffer_bytes_);
      if (!events_buf_) events_buf_ = std::make_unique<char[]>(buffer_bytes_);
      std::setvbuf(input_, input_buf_.get(), _IOFBF, buffer_bytes_);
      std::setvbuf(events_, events_buf_.get(), _IOFBF, buffer_bytes_);
    } else {
      std::setvbuf(input_, nullptr, _IOFBF, kBuf);
      std::setvbuf(events_, nullptr, _IOFBF, kBuf);
    }
  }

  void write(const Message& m, const Event* ev, size_t n) {
    if (dir_.empty()) return;
    if (!input_) open_at(0, 0);
    std::fwrite(&m, sizeof m, 1, input_);
    std::fwrite(ev, sizeof(Event), n, events_);
  }
  // The same writes, with a LogWrite record for each fwrite that hands its full stdio
  // buffer to write() (glibc's __fpending and __fbufsize tell which; elsewhere nothing
  // is recorded).
  // `messages`: messages applied before this one (the record's input position).
  void write_traced(const Message& m, const Event* ev, size_t n, uint64_t messages,
                    exchange::OrderTrace& tr) {
    if (dir_.empty()) return;
    if (!input_) open_at(0, 0);
    traced_fwrite(input_, &m, sizeof m, 1, 0, messages, tr);
    traced_fwrite(events_, ev, sizeof(Event), n, 1, messages, tr);
  }
  void flush() {
    if (input_) std::fflush(input_);
    if (events_) std::fflush(events_);
  }

 private:
  // The stdio buffer asked for. glibc ignores the size of setvbuf(f, nullptr, _IOFBF, n)
  // and allocates st_blksize (4 KiB on ext4); macOS allocates n.
  static constexpr size_t kBuf = size_t{1} << 20;

  static void traced_fwrite(std::FILE* f, const void* p, size_t size, size_t count, uint8_t type,
                            uint64_t messages, exchange::OrderTrace& tr) {
#if defined(__GLIBC__)
    const size_t before = __fpending(f), buf = __fbufsize(f);  // buf: 0 before the first write
    if (buf != 0 && before + size * count <= buf) {  // fits: a copy into the buffer, no write()
      std::fwrite(p, size, count, f);
      return;
    }
    const int64_t t0 = exchange::OrderTrace::now_ns();
    std::fwrite(p, size, count, f);
    tr.add({exchange::TraceKind::LogWrite,
            type,
            0,
            0,
            messages,
            before,
            {t0, exchange::OrderTrace::now_ns(), static_cast<int64_t>(buf), 0, 0}});
#else
    (void)type, (void)messages, (void)tr;
    std::fwrite(p, size, count, f);
#endif
  }

  static uint64_t file_size(const std::string& p) {
    struct stat st {};
    return ::stat(p.c_str(), &st) == 0 ? static_cast<uint64_t>(st.st_size) : 0;
  }
  void close() {
    if (input_) std::fclose(input_);
    if (events_) std::fclose(events_);
    input_ = events_ = nullptr;
  }

  std::string dir_;
  FILE* input_ = nullptr;
  bool keep_history_ = false;
  FILE* events_ = nullptr;
  size_t buffer_bytes_ = 0;
  std::unique_ptr<char[]> input_buf_, events_buf_;  // only with buffer_bytes_ (outlive the FILEs)
};

class ExecStream;

// One SubscribeExecutions subscriber: a bounded queue of batches fed by the
// matching path (under the engine lock) and written by its ExecStream, one
// write in flight. Shared with the stream; `stream` is cleared when the stream
// is done, and `closed` tells the matching path and the heartbeat thread to
// forget the subscriber.
struct ExecSubscriber {
  std::mutex mu;
  std::deque<std::vector<Event>> queue;
  std::vector<AccountId> accounts;  // sorted; empty = all
  bool dropped = false;
  bool closed = false;
  ExecStream* stream = nullptr;  // under mu
  bool writing = false;          // a write is in flight (until OnWriteDone)
  bool finished = false;         // Finish was called (or is owed by OnWriteDone)
  bool sent_drop = false;        // the dropped batch is the stream's last
  std::chrono::steady_clock::time_point last_write = std::chrono::steady_clock::now();
  bool wants(AccountId a) const {
    return accounts.empty() || std::binary_search(accounts.begin(), accounts.end(), a);
  }
  // Starts the next write if none is in flight and there is something to send:
  // a queued batch, the dropped flag, or (heartbeat) an empty batch when the queue
  // is empty, so a heartbeat still means "everything queued before it was
  // delivered". Never call with mu held: StartWrite may run OnWriteDone inline.
  void pump(bool heartbeat);
};

// The stream (callback API; it holds no gRPC thread while it waits). StartWrite
// and Finish are called with no lock held. Whoever sets `writing` under mu owns
// the next StartWrite; Finish comes only from a thread that saw no write in flight,
// so the reactor is never done (and deleted) between the two.
class ExecStream final : public grpc::ServerWriteReactor<xv1::ExecutionBatch> {
 public:
  explicit ExecStream(std::shared_ptr<ExecSubscriber> sub) : sub_(std::move(sub)) {
    std::lock_guard<std::mutex> g(sub_->mu);
    sub_->stream = this;
  }
  void OnWriteDone(bool ok) override {
    bool fin = false;
    {
      std::lock_guard<std::mutex> g(sub_->mu);
      sub_->writing = false;
      sub_->last_write = std::chrono::steady_clock::now();
      if (!ok || sub_->sent_drop) fin = sub_->finished = true;
    }
    if (fin) return Finish(grpc::Status::OK);
    sub_->pump(false);
  }
  void OnCancel() override {
    bool fin = false;
    {
      std::lock_guard<std::mutex> g(sub_->mu);
      if (!sub_->writing && !sub_->finished) fin = sub_->finished = true;
    }
    if (fin) Finish(grpc::Status::OK);
  }
  void OnDone() override {
    {
      std::lock_guard<std::mutex> g(sub_->mu);
      sub_->stream = nullptr;
      sub_->closed = true;
    }
    delete this;
  }
  xv1::ExecutionBatch out;  // written only by the owner of `writing`

 private:
  std::shared_ptr<ExecSubscriber> sub_;
};

void ExecSubscriber::pump(bool heartbeat) {
  ExecStream* st = nullptr;
  {
    std::lock_guard<std::mutex> g(mu);
    if (!stream || writing || finished) return;
    if (queue.empty() && !dropped && !heartbeat) return;
    st = stream;
    st->out.Clear();
    if (!queue.empty()) {
      for (const Event& e : queue.front()) to_proto(e, st->out.add_events());
      queue.pop_front();
    }
    if (dropped) {
      st->out.set_flags(1);
      sent_drop = true;
    }
    writing = true;
  }
  st->StartWrite(&st->out);
}

// Every Exchange method on the callback API: a sync method in the same server
// left gRPC 1.51's sync replies waiting ~90 ms about once a second whenever no
// callback stream was active (bench/predictions/2026-12-11-no-sync-grpc.md).
// serve() refuses to start if any registered service still has a sync method.
using ExchangeCallbackBase = xv1::Exchange::WithCallbackMethod_Submit<
    xv1::Exchange::WithCallbackMethod_SubmitStream<xv1::Exchange::WithCallbackMethod_Info<
        xv1::Exchange::WithRawCallbackMethod_SubscribeMarketData<
            xv1::Exchange::WithCallbackMethod_SubscribeExecutions<xv1::Exchange::Service>>>>>;

template <class Eng>
class Service final : public ExchangeCallbackBase {
 public:
  // The books' own reserves, read from every book's containers (the smallest of each):
  // what the diagnosis rounds record, so an arm can be checked to have taken effect.
  // Call before the server starts (the books are not locked here).
  std::pair<size_t, size_t> book_reserves() {
    size_t pool = SIZE_MAX, ids = SIZE_MAX;
    for (size_t s = 0; s < args_.symbols; ++s) {
      auto& b = engine_.engine().book(static_cast<exchange::SymbolId>(s));
      pool = std::min(pool, b.pool_capacity());
      ids = std::min(ids, b.id_slots());
    }
    return {pool, ids};
  }
  // --book-stats: one line per book, the current figures beside the ones it was built with.
  // Call after every thread that applies has stopped.
  void print_book_stats(unsigned shard) {
    for (size_t s = 0; s < args_.symbols; ++s) {
      auto& b = engine_.engine().book(static_cast<exchange::SymbolId>(s));
      std::fprintf(stderr,
                   "exchange_server shard %u book %zu: resting %zu peak %zu pool_capacity %zu "
                   "pool_initial %zu id_slots %zu id_initial %zu\n",
                   shard, s, b.open_orders(), b.pool_size(), b.pool_capacity(), built_[s].first,
                   b.id_slots(), built_[s].second);
    }
  }
  Service(const Args& a)
      : args_(a),
        engine_(a.symbols, a.risk, a.book_cfg),
        logs_(a.log_dir, a.keep_history, a.log_buffer_bytes),
        md_(a.symbols),
        md_log_(a.md_queue_max),
        md_pub_(md_log_, a.md_queue_max, a.md_fanout_threads, encode_entry) {
    // Each book's pool capacity and id slots as built, before --resume or a restore can
    // apply anything (--book-stats prints them beside the figures at shutdown).
    for (size_t sym = 0; sym < a.symbols; ++sym) {
      auto& b = engine_.engine().book(static_cast<exchange::SymbolId>(sym));
      built_.emplace_back(b.pool_capacity(), b.id_slots());
    }
    // A replica may restore a snapshot before its first entry; it opens its logs then.
    if (!a.replicated()) {
      if (a.resume)
        resume_or_exit();
      else
        logs_.open_at(0, 0);
    }
    exec_heartbeat_ = std::thread([this] { exec_heartbeat_loop(); });
    if (!a.md_udp.empty()) {
      auto c = a.md_udp.find(':');
      if (c != std::string::npos) {
        const std::string host = a.md_udp.substr(0, c);
        const int port = std::atoi(a.md_udp.c_str() + c + 1);
        // Diagnostics only: per-publish sendto timings (scripts/udp_cost_report.py).
        const char* tr = std::getenv("EXCHANGE_MD_UDP_TRACE_FILE");
        // Test only: every publish sleeps first on the sending thread (a slow sendto).
        const char* dl = std::getenv("EXCHANGE_TEST_MD_UDP_DELAY_US");
        const int64_t delay_us = dl ? std::atoll(dl) : 0;
        if (a.md_udp_inline) {
          udp_ = std::make_unique<UdpPublisher>(host, port);
          if (tr) udp_->trace_to(tr);
          udp_->set_test_delay_us(delay_us);
        } else {
          udp_async_ = std::make_unique<AsyncUdpPublisher>(host, port);
          if (tr) udp_async_->trace_to(tr);
          udp_async_->set_test_delay_us(delay_us);
        }
      }
    }
  }

  ~Service() {
    {
      std::lock_guard<std::mutex> g(exec_hb_mu_);
      exec_hb_stop_ = true;
    }
    exec_hb_cv_.notify_all();
    if (exec_heartbeat_.joinable()) exec_heartbeat_.join();
    std::vector<std::thread> delayed;
    {
      std::lock_guard<std::mutex> g(delayed_mu_);
      delayed.swap(delayed_);
    }
    for (auto& d : delayed) d.join();
  }

  grpc::ServerUnaryReactor* Submit(grpc::CallbackServerContext* ctx, const xv1::OrderRequest* req,
                                   xv1::OrderResponse* resp) override {
    grpc::ServerUnaryReactor* r = ctx->DefaultReactor();
    submit(ctx, *req, resp, [r](grpc::Status st) { r->Finish(std::move(st)); });
    return r;
  }

  grpc::ServerBidiReactor<xv1::OrderRequest, xv1::OrderResponse>* SubmitStream(
      grpc::CallbackServerContext* ctx) override {
    return new OrderStream(this, ctx);
  }

  void attach(RaftHost* host) { host_ = host; }

  // Binary order entry (binary_server.h): one connection's batch under one hold of
  // the engine mutex, one response frame per request, in order. Unreplicated only.
  // The EXCHANGE_TEST_SUBMIT_DELAY_* hooks are gRPC-only.
  void binary_batch(const binentry::Request* reqs, size_t n, std::string& out) {
    if (args_.echo) {  // transport-cost reference, as for gRPC: no lock, no engine
      for (size_t i = 0; i < n; ++i) binentry::append_response(out, reqs[i].client_tag, nullptr, 0);
      return;
    }
    std::lock_guard<std::mutex> g(mu_);
    if (auto* tr = exchange::order_trace()) {  // one test per batch; null unless --order-trace
      for (size_t i = 0; i < n; ++i) {
        apply_locked<true>(reqs[i].msg, tr);
        binentry::append_response(out, reqs[i].client_tag, sink_.events.data(),
                                  sink_.events.size());
      }
      return;
    }
    for (size_t i = 0; i < n; ++i) {
      apply_locked(reqs[i].msg);
      binentry::append_response(out, reqs[i].client_tag, sink_.events.data(), sink_.events.size());
    }
  }

  // Binary order entry on a replicated shard: every request of the batch becomes a
  // proposal, answered from the Raft loop when it commits (its events), or with a
  // status frame: NotLeader (the leader's index in --replicas, -1 if unknown) or
  // Timeout (not committed within --binary-commit-timeout-ms; outcome unknown).
  // The server releases a connection's answers in request order.
  void binary_batch_replicated(const binentry::Request* reqs, size_t n,
                               const std::shared_ptr<net::BinaryServer::Ordered>& to,
                               uint64_t first) {
    std::vector<Message> ms(n);
    for (size_t i = 0; i < n; ++i) ms[i] = reqs[i].msg;
    host_->submit_batch(
        ms.data(), n, std::chrono::milliseconds(args_.binary_commit_timeout_ms),
        [&](size_t i) -> RaftHost::Done {
          return [this, to, seq = first + i, tag = reqs[i].client_tag](
                     RaftHost::Result r, std::vector<Event>&& events, const std::string& leader) {
            std::string f;
            switch (r) {
              case RaftHost::Result::Applied:
                binentry::append_response(f, tag, events.data(), events.size());
                break;
              case RaftHost::Result::NotLeader:
                binentry::append_status(f, tag, binentry::kStatusNotLeader, replica_index(leader));
                break;
              case RaftHost::Result::Timeout:
                binentry::append_status(f, tag, binentry::kStatusTimeout, -1);
                break;
            }
            net::BinaryServer::finish(to, seq, f);
          };
        },
        first);
  }
  int32_t replica_index(const std::string& addr) const {
    for (size_t i = 0; i < args_.replicas.size(); ++i)
      if (args_.replicas[i] == addr) return static_cast<int32_t>(i);
    return -1;
  }

  // Called by the Raft loop for every committed entry, on every replica.
  void apply_committed(const Message& m, std::vector<Event>& out) {
    std::lock_guard<std::mutex> g(mu_);
    apply_locked(m);
    out.assign(sink_.events.begin(), sink_.events.end());
  }

  // ---- Raft snapshots: the whole state machine as one image ----
  // Taken on the Raft loop thread after an entry is applied, so it is exactly
  // the state after that entry. Holds the engine mutex while it serializes.
  // Format and versions: src/exchange/shard_image.h.
  std::string snapshot() {
    std::lock_guard<std::mutex> g(mu_);
    logs_.flush();  // a restart from this image keeps the log prefix it covers
    return write_shard_image(args_.image_version, layout(), engine_, md_,
                             ShardCounters{sink_.next_seq() - 1, messages_, events_});
  }

  // The image thread's copy of the state machine (replica.h ImageCopy). It applies
  // the same committed messages through the same apply_state, so its image at an
  // index is the image snapshot() would give there.
  RaftHost::ImageCopy image_copy() {
    image_copy_ =
        std::make_unique<ShardCopy<Eng>>(layout(), args_.risk, args_.book_cfg, args_.image_version);
    RaftHost::ImageCopy c;
    c.apply = [this](const Message& m) { image_copy_->apply(m); };
    c.restore = [this](const std::string& image) {
      std::string why;
      if (image_copy_->restore(image, &why)) return true;
      std::fprintf(stderr, "shard %u: the image copy refused a state image: %s\n", args_.shard,
                   why.c_str());
      return false;
    };
    c.take = [this] { return image_copy_->image(); };
    c.before_publish = [this] {  // image thread
      std::lock_guard<std::mutex> g(mu_);
      logs_.flush();  // a restart from the image keeps the log prefix it covers
    };
    c.verify = [this](const std::string& image, const std::vector<Message>& after) {
      ShardCopy<Eng> scratch(layout(), args_.risk, args_.book_cfg, args_.image_version);
      std::string why;
      if (!scratch.restore(image, &why)) return false;
      for (const auto& m : after) scratch.apply(m);
      return scratch.image() == snapshot();
    };
    return c;
  }

  // Replaces the state machine with an image (on restart, or when the leader
  // sends one because the entries this replica needs were compacted away).
  // Builds the new state aside and swaps it in only if the whole image parses
  // (and, for a version 2 image, agrees with its own books).
  bool restore(const std::string& image) {
    RiskEngine<Eng> engine(args_.symbols, args_.risk, args_.book_cfg);
    MarketDataBuilder md(args_.symbols);
    ShardCounters c;
    std::string why;
    if (!read_shard_image(image, layout(), engine, md, c, &why)) {
      std::fprintf(stderr, "shard %u: state image refused: %s\n", args_.shard, why.c_str());
      return false;
    }
    const SeqNo seq = c.seq;
    const uint64_t messages = c.messages, events = c.events;
    std::lock_guard<std::mutex> g(mu_);
    engine_ = std::move(engine);
    md_ = std::move(md);
    sink_ = EventSink{};
    sink_.set_last_seq(seq);
    messages_ = messages;
    events_ = events;
    logs_.open_at(messages, events);
    // Streams that were following the old state would see it jump: end them
    // with the dropped flag so clients resubscribe (and get a fresh snapshot).
    md_log_.reset();
    {
      std::lock_guard<std::mutex> lk(exec_subs_mu_);
      for (auto& sub : exec_subs_) {
        {
          std::lock_guard<std::mutex> l2(sub->mu);
          sub->dropped = true;
          sub->queue.clear();
        }
        sub->pump(false);
      }
    }
    return true;
  }

  ShardLayout layout() const { return ShardLayout{args_.shard, args_.shards, args_.symbols}; }

  // --resume, before any thread or listener: rebuild the state from --log-dir and
  // append to the same files, or exit 3 leaving them as they were.
  void resume_or_exit() {
    const ResumeResult r = resume_from_logs(args_.log_dir, layout(), engine_, md_, sink_, md_upd_);
    if (!r.ok) {
      std::fprintf(stderr, "exchange_server: --resume refused: the logs in %s do not replay: %s\n",
                   args_.log_dir.c_str(), r.why.c_str());
      std::exit(3);
    }
    messages_ = r.messages;
    events_ = r.events;
    logs_.open_at(r.messages, r.events);
    std::fprintf(stderr, "exchange_server: resumed %llu messages, %llu events from %s\n",
                 static_cast<unsigned long long>(r.messages),
                 static_cast<unsigned long long>(r.events), args_.log_dir.c_str());
  }

  grpc::ServerUnaryReactor* Info(grpc::CallbackServerContext* ctx, const xv1::InfoRequest*,
                                 xv1::InfoResponse* r) override {
    info(r);
    grpc::ServerUnaryReactor* re = ctx->DefaultReactor();
    re->Finish(grpc::Status::OK);
    return re;
  }

  void info(xv1::InfoResponse* r) {
    std::lock_guard<std::mutex> g(mu_);
    r->set_shard(args_.shard);
    r->set_shards(args_.shards);
    r->set_symbols(args_.symbols);
    r->set_messages(messages_);
    r->set_events(events_);
    r->set_last_seq(sink_.next_seq() - 1);
    uint64_t resting = 0;
    for (uint32_t sym = 0; sym < args_.symbols; ++sym)
      resting += engine_.engine().book(static_cast<SymbolId>(sym)).open_orders();
    r->set_resting_orders(resting);
    if (host_) {
      r->set_replica(args_.replica_id);
      switch (host_->role()) {
        case raft::Role::Leader: r->set_role("leader"); break;
        case raft::Role::Candidate: r->set_role("candidate"); break;
        case raft::Role::Follower: r->set_role("follower"); break;
      }
      r->set_leader(host_->leader_address());
      r->set_term(host_->term());
      r->set_commit_index(host_->commit_index());
      r->set_snapshot_index(host_->snapshot_index());
      r->set_snapshots_taken(host_->snapshots_taken());
      r->set_snapshots_installed(host_->snapshots_installed());
      r->set_snapshot_max_us(host_->snapshot_max_us());
      r->set_image_loop_max_us(host_->image_loop_max_us());
      r->set_image_lag_max(host_->image_lag_max());
      r->set_image_on_loop(host_->image_on_loop());
      r->set_raft_rename_over(host_->rename_over());
      r->set_image_phase(host_->image_phase());
      r->set_image_flush_max_us(host_->image_flush_max_us());
      r->set_image_compact_max_us(host_->image_compact_max_us());
      r->set_snapshot_save_max_us(host_->snapshot_save_max_us());
      r->set_log_rewrite_max_us(host_->log_rewrite_max_us());
      r->set_log_append_max_us(host_->log_append_max_us());
      for (std::size_t i = 0; i < static_cast<std::size_t>(raft::Stage::kCount); ++i) {
        const auto stage = static_cast<raft::Stage>(i);
        const raft::StageStat& st = host_->stage(stage);
        auto* out = r->add_raft_stages();
        out->set_name(raft::stage_name(stage));
        out->set_count(st.count());
        out->set_sum_ns(st.sum_ns());
        for (std::size_t b = 0; b < raft::StageStat::kBuckets; ++b) out->add_hist(st.in_bucket(b));
      }
      // Read call before hold: a sender adds to hold before its call (with a release
      // fence before the call), so this order keeps call <= hold even when a send
      // completes between the two reads.
      const auto call_sum = host_->sender_stage(true);
      std::atomic_thread_fence(std::memory_order_acquire);
      const auto hold_sum = host_->sender_stage(false);
      for (const bool call : {false, true}) {
        const auto& sum = call ? call_sum : hold_sum;
        auto* out = r->add_raft_stages();
        out->set_name(call ? "call" : "hold");
        out->set_count(sum.count);
        out->set_sum_ns(sum.sum_ns);
        for (const uint64_t c : sum.hist) out->add_hist(c);
      }
      if (const raft::RewriteProfile* rp = host_->rewrite_profile()) {
        for (std::size_t i = 0; i < static_cast<std::size_t>(raft::RewritePart::kCount); ++i) {
          const auto part = static_cast<raft::RewritePart>(i);
          const raft::StageStat& st = rp->part(part);
          auto* out = r->add_raft_stages();
          out->set_name(raft::rewrite_part_name(part));
          out->set_count(st.count());
          out->set_sum_ns(st.sum_ns());
          for (std::size_t b = 0; b < raft::StageStat::kBuckets; ++b)
            out->add_hist(st.in_bucket(b));
        }
        r->set_rewrite_entries(rp->entries.load(std::memory_order_relaxed));
        r->set_rewrite_bytes(rp->bytes.load(std::memory_order_relaxed));
        r->set_rewrite_voluntary_switches(rp->voluntary_switches.load(std::memory_order_relaxed));
        r->set_rewrite_involuntary_switches(
            rp->involuntary_switches.load(std::memory_order_relaxed));
      }
      if (const raft::StoreSyncStats* ss = host_->store_sync_stats()) {
        ss->each([&](const char* name, const raft::StageStat& st) {
          auto* out = r->add_raft_stages();
          out->set_name(name);
          out->set_count(st.count());
          out->set_sum_ns(st.sum_ns());
          for (std::size_t b = 0; b < raft::StageStat::kBuckets; ++b)
            out->add_hist(st.in_bucket(b));
        });
      }
      r->set_appends_built(host_->appends_built());
      r->set_entries_built(host_->entries_built());
      r->set_appends_sent(host_->appends_sent());
      r->set_entries_sent(host_->entries_sent());
      r->set_raft_pipeline(host_->pipeline());
      r->set_pipe_opens(host_->pipe_opens());
      r->set_answers_merged(host_->answers_merged());
      r->set_step_calls(host_->step_calls());
      r->set_raft_tcp_connects(host_->tcp_connects());
      r->set_raft_tcp_accepted(host_->tcp_accepted());
      r->set_raft_send_busy_ms(host_->send_busy_ms());
      r->set_snapshot_bytes(host_->snapshot_bytes());
      r->set_pre_vote_rounds(host_->pre_vote_rounds());
      r->set_pre_votes_refused_leader_alive(host_->pre_votes_refused_leader_alive());
      r->set_last_fired_timeout_ticks(host_->last_fired_timeout());
      r->set_effective_timeout_ticks(host_->effective_timeout());
      r->set_dropped_ticks(host_->dropped_ticks());
      r->set_leader_changes(host_->leader_changes());
      r->set_appends_received(host_->appends_received());
      r->set_append_gap_max_us(host_->append_gap_max_us());
      r->set_append_delay_max_us(host_->append_delay_max_us());
      r->set_step_failures(host_->send_failures());
      r->set_appends_coalesced(host_->coalesced());
    } else {
      r->set_role("standalone");
    }
  }

  // Callback API with raw bytes (md_publisher.h): a few sender threads encode
  // every update once and write it to their share of the streams. The snapshot
  // and the stream's cursor are taken together under the engine lock, so no
  // update is missed or repeated. Falling more than --md-queue-max entries behind,
  // counting every symbol's entries and not only the requested ones (or a state
  // restore), ends the stream with the dropped flag.
  grpc::ServerWriteReactor<grpc::ByteBuffer>* SubscribeMarketData(
      grpc::CallbackServerContext*, const grpc::ByteBuffer* request) override {
    xv1::MarketDataRequest req;
    std::vector<grpc::Slice> slices;
    std::string raw;
    if (request->Dump(&slices).ok())
      for (const grpc::Slice& s : slices)
        raw.append(reinterpret_cast<const char*>(s.begin()), s.size());
    if (!req.ParseFromString(raw))
      return new FailedStream(
          grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "bad MarketDataRequest"));
    std::vector<bool> wants(args_.symbols, req.symbols_size() == 0);
    for (uint32_t s : req.symbols())
      if (s < args_.symbols) wants[s] = true;
    size_t depth = req.depth() ? req.depth() : 10;
    xv1::MarketDataBatch snap;
    MdLog::Cursor cur;
    {
      std::lock_guard<std::mutex> g(mu_);
      std::vector<MdUpdate> v;
      for (SymbolId s = 0; s < args_.symbols; ++s)
        if (wants[s]) md_.snapshot(s, depth, v);
      for (const MdUpdate& u : v) md_to_proto(u, snap.add_updates());
      cur = md_log_.tail_cursor();
    }
    return md_pub_.subscribe(snap.SerializeAsString(), cur, std::move(wants));
  }

  // A stream refused before it started.
  class FailedStream final : public grpc::ServerWriteReactor<grpc::ByteBuffer> {
   public:
    explicit FailedStream(grpc::Status s) { Finish(std::move(s)); }
    void OnDone() override { delete this; }
  };

  static std::string encode_entry(const MdLog::Entry& e) {
    xv1::MarketDataBatch b;
    for (const MdUpdate& u : *e.updates) md_to_proto(u, b.add_updates());
    return b.SerializeAsString();
  }

  grpc::ServerWriteReactor<xv1::ExecutionBatch>* SubscribeExecutions(
      grpc::CallbackServerContext*, const xv1::ExecutionRequest* req) override {
    auto sub = std::make_shared<ExecSubscriber>();
    for (uint32_t a : req->accounts()) sub->accounts.push_back(a);
    std::sort(sub->accounts.begin(), sub->accounts.end());
    auto* stream = new ExecStream(sub);
    {
      std::lock_guard<std::mutex> g(mu_);  // register at a message boundary
      std::lock_guard<std::mutex> g2(exec_subs_mu_);
      exec_subs_.push_back(std::move(sub));
    }
    return stream;
  }

  void flush() {
    auto* tr = exchange::order_trace();  // the LogFlush record: once per flush, off by default
    const int64_t t_want = tr ? exchange::OrderTrace::now_ns() : 0;
    int64_t t_locked = 0, t_flushed = 0;
    uint64_t messages = 0;
    {
      std::lock_guard<std::mutex> g(mu_);
      if (tr) t_locked = exchange::OrderTrace::now_ns();
      logs_.flush();
      if (tr) t_flushed = exchange::OrderTrace::now_ns(), messages = messages_;
    }
    if (tr)
      tr->add({exchange::TraceKind::LogFlush,
               0,
               0,
               0,
               messages,
               0,
               {t_want, t_locked, t_flushed, exchange::OrderTrace::now_ns(), 0}});
  }

 private:
  // SubmitStream: Read -> submit -> Write, one message in flight, driven by gRPC's
  // callbacks. On a replicated shard the write starts from the Raft loop when the
  // entry commits.
  class OrderStream final : public grpc::ServerBidiReactor<xv1::OrderRequest, xv1::OrderResponse> {
   public:
    OrderStream(Service* svc, grpc::CallbackServerContext* ctx) : svc_(svc), ctx_(ctx) {
      StartRead(&req_);
    }
    void OnReadDone(bool ok) override {
      if (!ok) return Finish(grpc::Status::OK);  // the client finished writing
      resp_.Clear();
      svc_->submit(ctx_, req_, &resp_, [this](grpc::Status st) {
        if (!st.ok()) return Finish(std::move(st));  // e.g. leadership moved: reconnect
        StartWrite(&resp_);
      });
    }
    void OnWriteDone(bool ok) override {
      if (!ok) return Finish(grpc::Status::OK);  // the stream is gone, as the sync loop's break
      StartRead(&req_);
    }
    void OnDone() override { delete this; }

   private:
    Service* svc_;
    grpc::CallbackServerContext* ctx_;
    xv1::OrderRequest req_;
    xv1::OrderResponse resp_;
  };

  // One order, on a gRPC callback thread. `done` gets the status once the response
  // is filled: here (unreplicated), or from the Raft loop (replicated), never
  // blocking a callback thread on a commit.
  using Done = std::function<void(grpc::Status)>;
  void submit(grpc::ServerContextBase* ctx, const xv1::OrderRequest& req, xv1::OrderResponse* resp,
              Done done) {
    resp->set_client_tag(req.client_tag());
    if (args_.echo)
      return done(grpc::Status::OK);  // transport-cost reference: no lock, no engine, no log
    Message m = to_message(req);
    // Test hook: a new order or replace of this qty (and, with ..._CANCELS=1, every
    // cancel) is applied this many ms late, after a client deadline shorter than that
    // has passed (the gateway's ambiguous-outcome tests). Read once at startup and inert
    // unless set; never set them on a server that takes real flow, since every matching
    // order would be delayed.
    static const long test_delay_ms = [] {
      const char* v = std::getenv("EXCHANGE_TEST_SUBMIT_DELAY_MS");
      return v ? std::atol(v) : 0L;
    }();
    static const long test_delay_qty = [] {
      const char* v = std::getenv("EXCHANGE_TEST_SUBMIT_DELAY_QTY");
      return v ? std::atol(v) : 0L;
    }();
    static const bool test_delay_cancels = [] {
      const char* v = std::getenv("EXCHANGE_TEST_SUBMIT_DELAY_CANCELS");
      return v && std::string_view(v) == "1";
    }();
    if (test_delay_ms > 0 &&
        (((m.kind == MsgKind::New || m.kind == MsgKind::Replace) && m.qty == test_delay_qty) ||
         (m.kind == MsgKind::Cancel && test_delay_cancels))) {
      // Off the callback thread: the delay must not hold one (test only).
      std::lock_guard<std::mutex> g(delayed_mu_);
      delayed_.emplace_back([this, ctx, m, resp, done = std::move(done)]() mutable {
        std::this_thread::sleep_for(std::chrono::milliseconds(test_delay_ms));
        execute(ctx, m, resp, std::move(done));
      });
      return;
    }
    execute(ctx, m, resp, std::move(done));
  }

  void execute(grpc::ServerContextBase* ctx, const Message& m, xv1::OrderResponse* resp,
               Done done) {
    if (host_) {
      auto deadline = ctx->deadline();
      auto budget = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::system_clock::now());
      if (budget.count() <= 0 || budget > std::chrono::seconds(5)) budget = std::chrono::seconds(5);
      host_->submit(
          m, budget,
          [ctx, resp, done = std::move(done)](RaftHost::Result r, std::vector<Event>&& events,
                                              const std::string& leader) {
            switch (r) {
              case RaftHost::Result::Applied:
                resp->mutable_events()->Reserve(static_cast<int>(events.size()));
                for (const Event& e : events) to_proto(e, resp->add_events());
                return done(grpc::Status::OK);
              case RaftHost::Result::NotLeader:
                ctx->AddTrailingMetadata("leader", leader);
                return done(
                    grpc::Status(grpc::StatusCode::UNAVAILABLE, "not leader; leader=" + leader));
              case RaftHost::Result::Timeout:
                return done(grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED,
                                         "not committed before deadline"));
            }
          });
      return;
    }
    {
      std::lock_guard<std::mutex> g(mu_);
      apply_locked(m);
      resp->mutable_events()->Reserve(static_cast<int>(sink_.events.size()));
      for (const Event& e : sink_.events) to_proto(e, resp->add_events());
    }
    done(grpc::Status::OK);
  }

  // Drop-copy heartbeats: an empty batch to every stream that wrote nothing for
  // 200 ms (checked every 50 ms), and forgets the subscribers whose stream is done.
  void exec_heartbeat_loop() {
    std::unique_lock<std::mutex> lk(exec_hb_mu_);
    while (!exec_hb_stop_) {
      exec_hb_cv_.wait_for(lk, std::chrono::milliseconds(50));
      if (exec_hb_stop_) break;
      lk.unlock();
      const auto now = std::chrono::steady_clock::now();
      {
        std::lock_guard<std::mutex> g(exec_subs_mu_);
        std::erase_if(exec_subs_, [](const std::shared_ptr<ExecSubscriber>& s) {
          std::lock_guard<std::mutex> l(s->mu);
          return s->closed;
        });
        for (auto& s : exec_subs_) {
          bool due;
          {
            std::lock_guard<std::mutex> l(s->mu);
            due = now - s->last_write >= std::chrono::milliseconds(200);
          }
          if (due) s->pump(true);
        }
      }
      lk.lock();
    }
  }

  // Under mu_: match, log, feed, drop copy. Leaves the events in sink_.
  // The state change is apply_state (shard_state.h), shared with the image copy.
  // Traced (the binary path under --order-trace only): the log writes leave LogWrite
  // records in *tr. The untraced instantiation is the code without any test.
  template <bool Traced = false>
  void apply_locked(const Message& m, exchange::OrderTrace* tr = nullptr) {
    apply_state(layout(), engine_, md_, sink_, md_upd_, m);
    if constexpr (Traced)
      logs_.write_traced(m, sink_.events.data(), sink_.events.size(), messages_, *tr);
    else
      logs_.write(m, sink_.events.data(), sink_.events.size());
    ++messages_;
    events_ += sink_.events.size();
    if (!md_upd_.empty()) publish_md(m.symbol);
    if (m.symbol < args_.symbols) route_executions(m);
  }

  // Called under mu_: the UDP publish (ordered by the engine mutex; by default the
  // sendto calls themselves, with --md-udp-publisher thread a copy into the
  // publisher thread's ring) and one append to the gRPC fan-out log, whatever the number of
  // subscribers.
  void publish_md(SymbolId sym) {
    if (udp_async_)
      udp_async_->publish(md_upd_);
    else if (udp_)
      udp_->publish(md_upd_);
    md_log_.append(sym, md_upd_);
  }

  // Called under mu_. Fans each event out to the execution subscribers of the
  // accounts it touches. Who owns the order an event is about comes from the
  // book (the risk layer's per-event owners, see Owner), so nothing per order is
  // kept here:
  //   Accepted   the taker: m.account.
  //   Trade      the maker's owner, and the taker (this message's order: its
  //              Accepted or Replaced owner earlier in the batch).
  //   Cancelled, Replaced   the order's owner.
  //   Rejected   a New: m.account; a Replace or Cancel: the owner of the order
  //              it names if that order rests, else nobody.
  //   Status     nobody (the answer goes only to the caller).
  void route_executions(const Message& m) {
    const OwnerSpan owners = engine_.owners();
    exec_owners_.clear();
    exec_owners_.resize(sink_.events.size());
    bool has_taker = false;
    AccountId taker = 0;
    for (size_t i = 0; i < sink_.events.size(); ++i) {
      const Event& e = sink_.events[i];
      const Owner* w = owners.at(i);
      auto& [a1, a2, has1, has2] = exec_owners_[i];
      has1 = has2 = false;
      switch (e.type) {
        case EventType::Accepted:
          a1 = m.account;
          has1 = true;
          taker = m.account;
          has_taker = true;
          break;
        case EventType::Rejected:
          if (m.kind == MsgKind::New) {
            a1 = m.account;
            has1 = true;
          } else if (w) {
            a1 = w->account;
            has1 = true;
          } else if (m.kind == MsgKind::Replace && !owners.covers(i)) {
            // Refused by the risk layer before the book saw it: the order the
            // Replace names (if it rests) is still where the risk check found it.
            if (const Order* o = engine_.engine().book(m.symbol).find(m.orig_order_id)) {
              a1 = o->account;
              has1 = true;
            }
          }
          break;
        case EventType::Trade:
          if (w) {
            a1 = w->account;
            has1 = true;
          }
          a2 = taker;
          has2 = has_taker;
          break;
        case EventType::Cancelled:
        case EventType::Replaced:
          if (w) {
            a1 = w->account;
            has1 = true;
          }
          if (e.type == EventType::Replaced && w) {
            taker = w->account;
            has_taker = true;
          }
          break;
        case EventType::Status:
          break;
      }
    }
    std::lock_guard<std::mutex> g(exec_subs_mu_);
    if (exec_subs_.empty()) return;
    for (auto& sub : exec_subs_) {
      std::vector<Event> batch;
      for (size_t i = 0; i < sink_.events.size(); ++i) {
        const auto& [a1, a2, has1, has2] = exec_owners_[i];
        if ((has1 && sub->wants(a1)) || (has2 && sub->wants(a2))) batch.push_back(sink_.events[i]);
      }
      if (batch.empty()) continue;
      {
        std::lock_guard<std::mutex> lk(sub->mu);
        if (sub->dropped || sub->closed) continue;
        if (sub->queue.size() >= args_.md_queue_max) {
          sub->dropped = true;
          sub->queue.clear();
        } else {
          sub->queue.push_back(std::move(batch));
        }
      }
      sub->pump(false);
    }
  }

  static void md_to_proto(const MdUpdate& u, xv1::MarketDataUpdate* out) {
    out->set_type(static_cast<uint32_t>(u.type));
    out->set_side(u.side);
    out->set_symbol(u.symbol);
    out->set_seq(u.seq);
    out->set_price(u.price);
    out->set_qty(u.qty);
  }

  Args args_;
  // Each book's pool capacity and id slots as built (read once in the constructor).
  std::vector<std::pair<size_t, size_t>> built_;
  RaftHost* host_ = nullptr;
  std::unique_ptr<ShardCopy<Eng>> image_copy_;  // the image thread's; null on the old path
  std::mutex mu_;
  RiskEngine<Eng> engine_;  // pre-trade checks in front of the matching engine
  EventSink sink_;
  Logs logs_;
  uint64_t messages_ = 0;
  uint64_t events_ = 0;
  MarketDataBuilder md_;
  std::vector<MdUpdate> md_upd_;
  std::unique_ptr<UdpPublisher> udp_;             // default: --md-udp-publisher inline
  std::unique_ptr<AsyncUdpPublisher> udp_async_;  // --md-udp-publisher thread
  MdLog md_log_;
  MdPublisher md_pub_;  // after md_log_: its senders read it
  std::vector<std::tuple<AccountId, AccountId, bool, bool>> exec_owners_;
  std::mutex exec_subs_mu_;
  std::vector<std::shared_ptr<ExecSubscriber>> exec_subs_;
  std::mutex exec_hb_mu_;
  std::condition_variable exec_hb_cv_;
  bool exec_hb_stop_ = false;
  std::thread exec_heartbeat_;
  std::mutex delayed_mu_;
  std::vector<std::thread> delayed_;  // EXCHANGE_TEST_SUBMIT_DELAY_* only
};

class RaftService final : public xv1::Raft::CallbackService {
 public:
  explicit RaftService(RaftHost* h) : host_(h) {
    // Test only: answer Pipe as a build from before it existed does, so a test
    // can put such a replica in a group without a second build.
    const char* v = std::getenv("EXCHANGE_TEST_NO_PIPE");
    no_pipe_ = v && *v == '1';
  }
  grpc::ServerUnaryReactor* Step(grpc::CallbackServerContext* ctx, const xv1::RaftMessage* m,
                                 xv1::RaftAck*) override {
    host_->step(*m);  // only enqueues for the Raft loop
    grpc::ServerUnaryReactor* r = ctx->DefaultReactor();
    r->Finish(grpc::Status::OK);
    return r;
  }
  // A peer's stream: each message is enqueued as it arrives, in order.
  grpc::ServerReadReactor<xv1::RaftMessage>* Pipe(grpc::CallbackServerContext* ctx,
                                                  xv1::RaftAck*) override {
    return new PipeReader(this, ctx);
  }
  // Before the server shuts down: end the peers' streams. A live peer never ends
  // its own, so Shutdown would wait out its whole deadline for them.
  void stop() {
    std::lock_guard<std::mutex> g(mu_);
    stopping_ = true;
    for (PipeReader* r : readers_) r->cancel();
  }

 private:
  class PipeReader final : public grpc::ServerReadReactor<xv1::RaftMessage> {
   public:
    PipeReader(RaftService* svc, grpc::CallbackServerContext* ctx) : svc_(svc), ctx_(ctx) {
      bool stopping;
      {
        std::lock_guard<std::mutex> g(svc_->mu_);
        stopping = svc_->stopping_;
        if (!stopping) svc_->readers_.insert(this);
      }
      if (svc_->no_pipe_) {
        Finish(grpc::Status(grpc::StatusCode::UNIMPLEMENTED, ""));
      } else if (stopping) {
        Finish(grpc::Status(grpc::StatusCode::UNAVAILABLE, "stopping"));
      } else {
        StartRead(&m_);
      }
    }
    void cancel() { ctx_->TryCancel(); }  // under svc_->mu_: OnDone has not erased it
    void OnReadDone(bool ok) override {
      if (!ok) return Finish(grpc::Status::OK);  // the peer ended it, or it broke
      svc_->host_->step(m_);
      StartRead(&m_);
    }
    void OnDone() override {
      {
        std::lock_guard<std::mutex> g(svc_->mu_);
        svc_->readers_.erase(this);
      }
      delete this;
    }

   private:
    RaftService* svc_;
    grpc::CallbackServerContext* ctx_;
    xv1::RaftMessage m_;
  };

  RaftHost* host_;
  bool no_pipe_ = false;
  std::mutex mu_;
  bool stopping_ = false;
  std::set<PipeReader*> readers_;
};

std::atomic<bool> g_stop{false};
// Exit code of a stop that abandoned a pending Raft store write: the rkv store was
// unavailable for its whole stop grace (RkvLogStore::Options::stop_grace), so the
// replica ended as after a crash at that write (DESIGN.md, the rkv store's Limits).
// A clean stop exits 0; 1, 2 and 3 are taken (errors, usage, refused logs), 5 by a
// test-only crash (RaftHost's exit after publish).
constexpr int kExitStopAbandonedWrite = 4;
// How long a stop lets open calls run (order and market data streams) before the
// gRPC server cancels them. The Raft loop keeps going meanwhile, so a store write
// can start this late in a stop; with the store down it then takes up to one rkv
// attempt plus the stop grace to give up (DESIGN.md, the rkv store's Limits).
constexpr std::chrono::seconds kShutdownDeadline{2};
// SIGTERM/SIGINT set g_stop and write a byte here, so the main loop wakes at once
// instead of at its next 200 ms flush (a pod's shard stops sooner; k8s/podkill_phases.py).
// A signal handled on the main thread also ends its poll() with EINTR (sleep_for resumed
// its sleep); the byte is what wakes it when another thread takes the signal (any thread
// may), or when the signal lands between the g_stop check and poll().
// tools/tests/test_server_stop.py sends SIGTERM to the process and to another thread.
int g_wake[2] = {-1, -1};
void on_signal(int) {
  g_stop = true;
  if (g_wake[1] >= 0) {
    const int saved = errno;
    const char b = 1;
    [[maybe_unused]] const ssize_t w = ::write(g_wake[1], &b, 1);  // async-signal-safe
    errno = saved;
  }
}

template <class Eng>
int serve(const Args& a) {
  Service<Eng> service(a);
  const auto reserves = service.book_reserves();  // before any thread touches the books
  std::unique_ptr<RaftHost> host;
  std::unique_ptr<RaftService> raft_service;
  if (a.replicated()) {
    ReplicaConfig rc;
    rc.replicas = a.replicas;
    rc.id = a.replica_id;
    rc.tick_ms = a.raft_tick_ms;
    rc.dir = a.log_dir;
    rc.fsync = a.raft_fsync;
    rc.fsync_async = a.raft_fsync_async;
    rc.rename_over = a.raft_rename_over;
    rc.raft_files = a.raft_files;
    rc.pipeline = !a.raft_stop_and_wait;
    rc.tcp = a.raft_tcp;
    rc.tcp_send = a.raft_transport != "grpc";
    // Test only: how long a stream write may be stopped before the loop cancels it.
    if (const char* v = std::getenv("EXCHANGE_TEST_PIPE_STUCK_MS"); v && *v)
      rc.pipe_stuck_ms = std::atoi(v);
    // Test only: TCP_USER_TIMEOUT of the Raft TCP connections. On Linux it also ends a
    // connection whose peer has read nothing (a zero window) for that long.
    if (const char* v = std::getenv("EXCHANGE_TEST_TCP_USER_TIMEOUT_MS"); v && *v)
      rc.tcp_opts.user_timeout_ms = std::atoi(v);
    if (a.raft_pipeline_window) rc.raft.pipeline_window = a.raft_pipeline_window;
    rc.snapshot_every = a.snapshot_every;
    rc.image_on_loop = a.image_on_loop;
    rc.image_phase = a.image_phase;
    if (!a.store.empty()) {
      auto url = rkv::parse_store_url(a.store);
      if (!url) {
        std::fprintf(stderr, "exchange_server: --store %s: %s\n", a.store.c_str(), url.error.c_str());
        std::exit(2);
      }
      rkv::RkvLogStore::Options so;
      so.client.addrs = url.value->addrs;
      so.client.cluster = url.value->cluster;
      so.ns = url.value->ns;
      so.shard = a.shard;
      so.replica = a.replica_id;
      if (a.test_rkv_attempt_ms > 0)
        so.attempt_timeout = std::chrono::milliseconds(a.test_rkv_attempt_ms);
      if (a.test_rkv_stop_grace_ms > 0)
        so.stop_grace = std::chrono::milliseconds(a.test_rkv_stop_grace_ms);
      // Test only, a slow store: each Put of an appended entry first sleeps the
      // milliseconds this file holds at that moment (missing or empty: none).
      if (const char* f = std::getenv("EXCHANGE_TEST_RKV_PUT_DELAY_FILE")) so.put_delay_file = f;
      rc.store = std::make_shared<rkv::RkvLogStore>(std::move(so));
    }
    host = std::make_unique<RaftHost>(
        rc, [&service](const Message& m, std::vector<Event>& out) { service.apply_committed(m, out); },
        [&service] { return service.snapshot(); },
        [&service](const std::string& image) { return service.restore(image); });
    if (!a.image_on_loop && a.snapshot_every > 0) host->set_image_copy(service.image_copy());
    service.attach(host.get());
    raft_service = std::make_unique<RaftService>(host.get());
  }
  // The stop handlers, before any port is bound (tools/tests/test_server_stop.py). A
  // harness that sends SIGTERM as soon as a port connects must find them: until
  // 2026-12-25 they came after the ports listened, and such a SIGTERM killed the shard
  // outright, without its shutdown or log flush. Not earlier than here: until this
  // point start-up can wait without bound (RaftHost's constructor loads its state
  // through the rkv store, whose must() retries an unavailable store forever), and a
  // signal there must still kill the process, as it always did. Nothing listens
  // before this line: the Raft TCP listener binds in host->start(). From here a
  // signal only sets g_stop: start-up runs to the end (every wait left is bounded),
  // the main loop is skipped and the shutdown after it stops what was started.
  if (::pipe(g_wake) == 0) {
    for (const int f : g_wake) ::fcntl(f, F_SETFL, ::fcntl(f, F_GETFL) | O_NONBLOCK);
  } else {
    g_wake[0] = g_wake[1] = -1;  // then the loop just sleeps 200 ms per pass
  }
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  // Before any thread that records starts; written after every one has stopped.
  std::unique_ptr<exchange::OrderTrace> trace;
  if (a.order_trace) {
    if (a.log_dir.empty() && a.order_trace_file.empty()) {
      std::fprintf(stderr,
                   "exchange_server: --order-trace needs --log-dir or --order-trace-file\n");
      return 2;
    }
    trace = std::make_unique<exchange::OrderTrace>(size_t{1} << 23);  // 8M records, 512 MiB
    exchange::order_trace_slot() = trace.get();
  }
  grpc::EnableDefaultHealthCheckService(true);
  grpc::ServerBuilder b;
  std::string addr = "0.0.0.0:" + std::to_string(a.port);
  // The server accepts its own connections (net::OwnListener, own_listener.h):
  // gRPC's listener stops accepting for good after one connection reset before
  // accept on macOS. No SO_REUSEPORT: a second server on a taken port fails here,
  // not sharing the port and receiving another shard's connections (whose orders
  // it would reject as UnknownSymbol).
  exchange::net::OwnListener listener;
  std::string bind_err;
  if (a.test_delay_before_bind_ms > 0) {
    std::fprintf(stderr, "exchange_server: test: %d ms before binding\n",
                 a.test_delay_before_bind_ms);
    std::this_thread::sleep_for(std::chrono::milliseconds(a.test_delay_before_bind_ms));
    std::fprintf(stderr, "exchange_server: test: hold over\n");
  }
  if (!listener.bind(a.port, &bind_err)) {
    std::fprintf(stderr, "failed to bind %s: %s\n", addr.c_str(), bind_err.c_str());
    return 1;
  }
  listener.attach(b);
  // No sync method may share this server with the callback ones (see
  // ExchangeCallbackBase); a method added to a service later fails here.
  if (service.has_synchronous_methods() ||
      (raft_service && raft_service->has_synchronous_methods())) {
    std::fprintf(stderr, "exchange_server: a registered service has a sync method\n");
    return 1;
  }
  b.RegisterService(&service);
  if (raft_service) b.RegisterService(raft_service.get());
  b.SetMaxReceiveMessageSize(1 << 30);  // InstallSnapshot carries the whole state image
  // Test only: take 1 KiB per stream before the handler reads, and never more
  // (64 KiB and growing by default), so a test's stopped replica blocks its
  // peers' stream writes after about twenty orders instead of some megabytes.
  if (const char* v = std::getenv("EXCHANGE_TEST_SMALL_WINDOWS"); v && *v == '1') {
    b.AddChannelArgument(GRPC_ARG_HTTP2_STREAM_LOOKAHEAD_BYTES, 1024);
    b.AddChannelArgument(GRPC_ARG_HTTP2_BDP_PROBE, 0);
  }
  std::unique_ptr<grpc::Server> server(b.BuildAndStart());
  if (!server) {
    std::fprintf(stderr, "failed to start the gRPC server on %s\n", addr.c_str());
    return 1;
  }
  std::unique_ptr<exchange::net::BinaryServer> binary;
  if (a.binary_port && host) {
    binary = std::make_unique<exchange::net::BinaryServer>(
        exchange::net::BinaryServer::AsyncHandler(
            [&service](const exchange::binentry::Request* r, size_t n,
                       const std::shared_ptr<exchange::net::BinaryServer::Ordered>& to,
                       uint64_t first) { service.binary_batch_replicated(r, n, to, first); }),
        a.binary_threads);
  } else if (a.binary_port) {
    binary = std::make_unique<exchange::net::BinaryServer>(
        exchange::net::BinaryServer::Handler(
            [&service](const exchange::binentry::Request* r, size_t n, std::string& out) {
              service.binary_batch(r, n, out);
            }),
        a.binary_threads);
  }
  if (binary) {
    std::string err;
    if (!binary->bind(a.binary_port, &err)) {
      std::fprintf(stderr, "failed to bind the binary port %d: %s\n", a.binary_port, err.c_str());
      server->Shutdown();
      return 1;
    }
  }
  listener.start();
  if (binary) binary->start();
  if (a.log_buffer_bytes != 0 || a.book_cfg.initial_orders != exchange::BookConfig{}.initial_orders)
    std::fprintf(
        stderr,
        "exchange_server diagnosis arms: log buffer %zu bytes, initial orders %zu per book\n",
        a.log_buffer_bytes, a.book_cfg.initial_orders);
  if (a.order_trace || a.log_buffer_bytes != 0 ||
      a.book_cfg.initial_orders != exchange::BookConfig{}.initial_orders)
    std::fprintf(stderr,
                 "exchange_server books reserve: %zu orders, %zu id slots (smallest per book)\n",
                 reserves.first, reserves.second);
  if (host && a.test_delay_before_raft_start_ms > 0) {
    std::fprintf(stderr, "exchange_server: test: %d ms before the Raft host starts\n",
                 a.test_delay_before_raft_start_ms);
    std::this_thread::sleep_for(std::chrono::milliseconds(a.test_delay_before_raft_start_ms));
    std::fprintf(stderr, "exchange_server: test: Raft host starting\n");
  }
  if (host) host->start();
  std::fprintf(stderr,
               "exchange_server shard %u/%u, %u symbols, %s book%s, listening on %s%s%s, "
               "callback API only\n",
               a.shard, a.shards, a.symbols, a.book.c_str(), a.echo ? ", ECHO MODE" : "",
               addr.c_str(),
               a.binary_port ? (", binary order entry on " + std::to_string(a.binary_port) + " (" +
                                std::to_string(a.binary_threads) + " threads)")
                                   .c_str()
                             : "",
               a.replicated() ? (", replica " + std::to_string(a.replica_id) + " of " +
                                 std::to_string(a.replicas.size()))
                                    .c_str()
                              : "");
  if (a.test_delay_after_bind_ms > 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(a.test_delay_after_bind_ms));
    std::fprintf(stderr, "exchange_server: test: hold over\n");
  }
  while (!g_stop) {
    if (g_wake[0] >= 0) {
      pollfd p{g_wake[0], POLLIN, 0};
      ::poll(&p, 1, 200);  // the signal's byte, or 200 ms: the flush period
    } else {
      std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    if (!g_stop) service.flush();
  }
  // First: server->Shutdown below waits for orders that only the Raft loop answers.
  if (host) host->request_stop();
  if (binary) {
    binary->stop();
    std::fprintf(
        stderr,
        "exchange_server: binary order entry: %llu connections, %llu requests, %llu malformed, "
        "%llu paused passes\n",
        static_cast<unsigned long long>(binary->connections()),
        static_cast<unsigned long long>(binary->requests()),
        static_cast<unsigned long long>(binary->malformed()),
        static_cast<unsigned long long>(binary->paused()));
  }
  listener.stop();
  if (raft_service) raft_service->stop();
  server->Shutdown(std::chrono::system_clock::now() + kShutdownDeadline);
  listener.report("exchange_server");
  bool abandoned = false;
  if (host) {
    host->stop();
    abandoned = host->store_write_abandoned();
    std::fprintf(stderr,
                 "replica %u: applied %llu entries, %llu leader changes, %llu appends coalesced, "
                 "%llu sends failed\n",
                 a.replica_id, static_cast<unsigned long long>(host->applied()),
                 static_cast<unsigned long long>(host->leader_changes()),
                 static_cast<unsigned long long>(host->coalesced()),
                 static_cast<unsigned long long>(host->send_failures()));
  }
  service.flush();
  if (trace) {
    exchange::order_trace_slot() = nullptr;
    const std::string path =
        a.order_trace_file.empty() ? a.log_dir + "/order-trace.bin" : a.order_trace_file;
    bool ok = trace->write(path);
    // The steady clock read beside the wall clock, so a reader can put the records on
    // the wall clock (another machine's steady clock is unrelated). Beside a trace in
    // the log dir only: an --order-trace-file run's directory is left as it was.
    if (a.order_trace_file.empty()) {
      if (std::FILE* f = std::fopen((a.log_dir + "/order-trace-clock.json").c_str(), "w")) {
        const long long steady = exchange::OrderTrace::now_ns();
        const long long wall = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                   std::chrono::system_clock::now().time_since_epoch())
                                   .count();
        std::fprintf(f, "{\"steady_ns\": %lld, \"unix_ns\": %lld}\n", steady, wall);
        ok = std::fclose(f) == 0 && ok;
      } else {
        ok = false;
      }
    }
    std::fprintf(stderr, "exchange_server: order trace: %llu records, %llu dropped, %s %s\n",
                 static_cast<unsigned long long>(trace->recorded()),
                 static_cast<unsigned long long>(trace->dropped()),
                 ok ? "written to" : "FAILED to write", path.c_str());
  }
  if (a.book_stats) service.print_book_stats(a.shard);
  std::fprintf(stderr, "exchange_server shard %u stopped%s\n", a.shard,
               abandoned ? " with a store write abandoned" : "");
  return abandoned ? kExitStopAbandonedWrite : 0;
}

}  // namespace

// The log dir records the layout and id history its logs were written under
// (shard_meta.h). A dir written under another one, or by a server that did not
// record N, is refused: appending would leave a log that no single replay
// reproduces.
// With --resume the meta must already be there (it is what says the logs were written
// under this layout and N), and every refusal exits 3, as a log that does not replay does.
void check_log_dir_layout(const Args& a) {
  if (a.log_dir.empty()) return;
  const std::string path = a.log_dir + "/" + exchange::kShardMetaFile;
  const exchange::ShardMeta want{a.shard, a.shards, a.symbols, a.book_cfg.id_history};
  const int refuse = a.resume ? 3 : 2;
  const char* why = a.resume ? "exchange_server: --resume refused: " : "";
  std::string err;
  if (auto have = exchange::read_shard_meta(path, err)) {
    if (*have == want) return;
    std::fprintf(stderr, "%s%s holds logs of %s; this server is %s. Use another --log-dir.\n", why,
                 a.log_dir.c_str(), have->describe().c_str(), want.describe().c_str());
    std::exit(refuse);
  }
  if (!err.empty()) {
    std::fprintf(stderr, "%s%s\n", why, err.c_str());
    std::exit(refuse);
  }
  if (a.resume) {
    std::fprintf(stderr,
                 "%s%s does not exist: nothing records the layout the logs were written under\n",
                 why, path.c_str());
    std::exit(3);
  }
  if (!exchange::write_shard_meta(path, want)) {
    std::perror(path.c_str());
    std::exit(1);
  }
}

int main(int argc, char** argv) {
  Args a = parse(argc, argv);
  check_log_dir_layout(a);
  try {
    return a.book == "map" ? serve<MapEngine>(a) : serve<FastEngine>(a);
  } catch (const std::bad_alloc&) {
    // Each book reserves its id history up front (DESIGN.md 14.2: about 64 bytes per id of N
    // per symbol, committed only as used); a large --id-history times --symbols can exceed it.
    std::fprintf(stderr, "exchange_server: out of memory (--id-history %zu, --symbols %u)\n",
                 a.book_cfg.id_history, a.symbols);
    return 1;
  }
}
