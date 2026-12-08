// Blocking TCP client for one shard of an rkv cluster (storage-engine's
// docs/protocol.md, "A minimal client"). Step one of the LogStore seam: the
// Raft log of a replicated shard stored in an rkv cluster.
//
// What it does, per call:
//   - one connection at a time, one request in flight on it; responses with
//     another id (an earlier attempt's) are skipped;
//   - optional Hello with the expected cluster id on every new connection; a node
//     of another cluster is dropped like a dead one and reported as WrongCluster
//     if nothing else answered;
//   - NotLeader with a hint: move to the hint at once. A hint not in the
//     configured list is remembered, at most kMaxHinted of them (the oldest is
//     forgotten first). After more hints in a row than the configured list
//     holds, the client backs off as for any miss, so nodes that keep naming
//     new addresses cannot hold it in a connect loop;
//     NotLeader with no hint, a connection error, or Timeout: the next replica,
//     after a backoff that starts at 10 ms and doubles up to 200 ms (per call);
//   - stops at the caller's deadline; every socket wait and every backoff is
//     clipped to it, so a call returns within a few ms of it. Name resolution
//     (getaddrinfo) is not: a host name that resolves slowly can overrun the
//     deadline. Numeric addresses (127.0.0.1:7000) never wait on it;
//   - every Put and Delete carries the session trailer (a random 64-bit session
//     id per client, seq 1, 2, 3, ... per write); a retry keeps the seq;
//   - Error is returned as Rejected at once, never retried;
//   - a request whose frame would be longer than the protocol allows (256 MiB,
//     `max_frame`) is refused before anything is sent, as TooLarge, and takes
//     no seq;
//   - a reply frame is read into a buffer of the size its 4-byte header claims
//     (up to 256 MiB) before its bytes arrive, as storage's reference transport
//     does: a peer can make the client allocate that much.
//
// What it does not do: sharded routing. WrongShard and Frozen are decoded and
// returned as their own error kinds (with the decoded body), not followed; a
// cluster that has split needs a shard map this client does not keep. No
// transactions, no admin requests, no async or pipelined I/O, not thread-safe
// (one caller at a time per Client).
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <optional>
#include <string>
#include <variant>

#include "rkv/codec.h"

namespace rkv {

using Clock = std::chrono::steady_clock;

struct ClientOptions {
  std::deque<std::string> addrs;  // host:port of each replica (numeric, or a name: see above)
  std::uint64_t cluster = 0;      // nonzero: open each connection with a Hello carrying it
  std::chrono::milliseconds rpc_timeout{2000};      // one attempt: connect, send, reply
  std::chrono::milliseconds connect_timeout{300};   // TCP connect alone
  std::chrono::milliseconds backoff_initial{10};
  std::chrono::milliseconds backoff_max{200};
  std::uint64_t session_id = 0;  // 0: random
  // Longest frame (tag + payload) this client sends: the protocol's limit. Tests
  // lower it to exercise TooLarge without a 256 MiB value.
  std::size_t max_frame = kMaxFrame;
  // Negative control only (RKV_DRIVER_BREAK=no-session in the driver): writes go
  // out without the session trailer, so a retried write may be applied twice.
  bool session_trailer = true;
  // Test seam: called with each backoff before it is slept (after clipping).
  std::function<void(std::chrono::milliseconds)> on_backoff;
};

enum class ErrorKind {
  Rejected,      // the server refused (Error body, or an unexpected body)
  Unavailable,   // no node answered in time
  WrongCluster,  // only nodes of another cluster answered the Hello
  WrongShard,    // the key belongs to another shard (sharding is not implemented)
  Frozen,        // the shard is being merged (sharding is not implemented)
  TooLarge,      // the request's frame exceeds max_frame; nothing was sent
};

const char* error_kind_name(ErrorKind k);

struct ClientError {
  ErrorKind kind = ErrorKind::Unavailable;
  std::string message;
  std::variant<std::monostate, WrongShard, Frozen> detail;
};

template <class T>
struct Outcome {
  std::variant<T, ClientError> v;
  bool ok() const { return v.index() == 0; }
  const T& value() const { return std::get<0>(v); }
  const ClientError& error() const { return std::get<1>(v); }
};

struct Unit {};

class Client {
 public:
  explicit Client(ClientOptions opts);
  ~Client();
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  Outcome<Unit> put(const Bytes& key, const Bytes& value, Clock::time_point deadline);
  Outcome<Unit> del(const Bytes& key, Clock::time_point deadline);
  Outcome<std::optional<Bytes>> get(const Bytes& key, Clock::time_point deadline);
  // Keys in [start, end); nullopt end is unbounded; at most `limit` rows.
  Outcome<Kvs> scan(const Bytes& start, const std::optional<Bytes>& end, std::uint64_t limit,
                    Clock::time_point deadline);

  // The response body for any request kind, after redirects and retries. Puts
  // and Deletes get a session trailer here.
  Outcome<ResponseBody> call(RequestKind kind, Clock::time_point deadline);

  std::uint64_t session_id() const { return session_id_; }
  std::uint64_t last_seq() const { return seq_; }
  const std::string& current_addr() const { return opts_.addrs[cur_]; }
  // The configured addresses followed by the remembered hinted ones.
  const std::deque<std::string>& known_addrs() const { return opts_.addrs; }

  // Most hinted addresses remembered beyond the configured list.
  static constexpr std::size_t kMaxHinted = 8;

 private:
  enum class Attempt { Reply, ConnError, Foreign };
  Attempt attempt(const Request& req, Clock::time_point deadline, Response& out, std::string& why);
  bool ensure_conn(Clock::time_point until, std::string& why, bool& foreign);
  void close_conn();
  void rotate();
  void switch_to(const std::string& addr);
  void pause(std::chrono::milliseconds& backoff, Clock::time_point deadline);

  ClientOptions opts_;
  std::size_t configured_ = 0;  // opts_.addrs[0, configured_) came from the caller
  std::size_t cur_ = 0;
  int fd_ = -1;
  std::uint64_t next_id_ = 1;
  std::uint64_t session_id_ = 0;
  std::uint64_t seq_ = 0;
};

}  // namespace rkv
