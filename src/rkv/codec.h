// Codec for storage-engine's rkv client protocol (docs/protocol.md in
// Savi-Swar/storage-engine; the vendored golden frames and the commit they come
// from are in fixtures/rkv/). Covered: LEB128 varints, byte strings, frames,
// Hello, the four client requests (Put, Delete, Get, Scan) with the optional
// session trailer, and response bodies 0..7 and 9. Admin requests, transactions
// and bodies 8 (Status) and 10 (Txn) are not.
//
// Decoding is total: every decode_* takes a byte span and returns either a value
// or an error string. Truncated, overlong or malformed input never reads past the
// span and never throws. A count is checked against the bytes left before
// anything is reserved for it, and reserves at most kMaxReserve elements, so a
// count alone cannot make the decoder allocate much more than the input's size
// (a decoded value's memory still grows with what it holds: an empty Kvs pair
// is 2 bytes on the wire and about 48 in memory).
#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace rkv {

using Bytes = std::vector<std::uint8_t>;
using ByteSpan = std::span<const std::uint8_t>;

inline constexpr std::uint8_t kTagRequest = 2;
inline constexpr std::uint8_t kTagResponse = 3;
inline constexpr std::uint8_t kTagHello = 4;
// A frame's length field counts the tag and the payload; longer is refused.
inline constexpr std::size_t kMaxFrame = std::size_t{256} << 20;
// Most elements a decoded count reserves up front (storage's `claimed()` cap).
inline constexpr std::size_t kMaxReserve = 1024;

// A value or the reason there is none.
template <class T>
struct Result {
  std::optional<T> value;
  std::string error;

  static Result ok(T v) { return Result{std::move(v), {}}; }
  static Result fail(std::string why) { return Result{std::nullopt, std::move(why)}; }
  explicit operator bool() const { return value.has_value(); }
};

// ---- primitives -----------------------------------------------------------

void put_varint(Bytes& out, std::uint64_t v);
void put_bytes(Bytes& out, ByteSpan b);
void put_bytes(Bytes& out, const std::string& s);

// A cursor over input. Every read checks the bounds and returns false (leaving
// the output unspecified) when the input is short or malformed.
class Reader {
 public:
  explicit Reader(ByteSpan b) : b_(b) {}
  bool varint(std::uint64_t& v);
  bool u8(std::uint8_t& v);
  bool bytes(Bytes& v);
  bool string(std::string& v);
  bool done() const { return pos_ == b_.size(); }
  std::size_t remaining() const { return b_.size() - pos_; }

 private:
  ByteSpan b_;
  std::size_t pos_ = 0;
};

// ---- messages -------------------------------------------------------------

struct Hello {
  std::uint64_t cluster = 0;  // 0: none
  bool operator==(const Hello&) const = default;
};

struct Session {
  std::uint64_t id = 0;
  std::uint64_t seq = 0;
  bool operator==(const Session&) const = default;
};

struct Put {
  Bytes key, value;
  bool operator==(const Put&) const = default;
};
struct Delete {
  Bytes key;
  bool operator==(const Delete&) const = default;
};
struct Get {
  Bytes key;
  bool operator==(const Get&) const = default;
};
// Keys in [start, end); an empty end is unbounded; at most `limit` rows.
struct Scan {
  Bytes start, end;
  std::uint64_t limit = 0;
  bool operator==(const Scan&) const = default;
};
using RequestKind = std::variant<Put, Delete, Get, Scan>;

struct Request {
  std::uint64_t id = 0;
  RequestKind kind;
  std::optional<Session> session;  // written only when set
  bool operator==(const Request&) const = default;
};

struct Ok {
  bool operator==(const Ok&) const = default;
};
struct Value {
  std::optional<Bytes> value;  // nullopt: the key is absent (body 1)
  bool operator==(const Value&) const = default;
};
struct Kvs {
  std::vector<std::pair<Bytes, Bytes>> kvs;
  bool operator==(const Kvs&) const = default;
};
struct NotLeader {
  std::string hint;  // empty: leader unknown
  bool operator==(const NotLeader&) const = default;
};
struct Timeout {
  bool operator==(const Timeout&) const = default;
};
struct Error {
  std::string message;
  bool operator==(const Error&) const = default;
};
struct WrongShard {
  std::uint64_t shard = 0;
  Bytes start, end;
  std::deque<std::string> addrs;
  bool operator==(const WrongShard&) const = default;
};
struct Frozen {
  std::uint64_t into = 0;
  bool operator==(const Frozen&) const = default;
};
using ResponseBody = std::variant<Ok, Value, Kvs, NotLeader, Timeout, Error, WrongShard, Frozen>;

struct Response {
  std::uint64_t id = 0;
  ResponseBody body;
  bool operator==(const Response&) const = default;
};

using Message = std::variant<Hello, Request, Response>;

// ---- payloads (no frame header) ---------------------------------------------

Bytes encode_payload(const Hello& h);
// Bytes a varint takes, and the length field of a request's frame (tag + payload)
// computed without encoding it.
std::size_t varint_len(std::uint64_t v);
std::size_t request_frame_len(const Request& r);
Bytes encode_payload(const Request& r);
Bytes encode_payload(const Response& r);

Result<Hello> decode_hello(ByteSpan payload);
Result<Request> decode_request(ByteSpan payload);
Result<Response> decode_response(ByteSpan payload);

// ---- frames ----------------------------------------------------------------

// len u32 LE (tag + payload) | tag | payload. Fails if the frame would be too long.
Result<Bytes> encode_frame(std::uint8_t tag, ByteSpan payload);
Result<Bytes> encode(const Message& m);

// Splitting a stream into frames: reads the 4-byte header. Fails on a length of 0
// or above kMaxFrame; `need` is then the number of bytes after the header.
Result<std::size_t> frame_body_len(ByteSpan header4);

// One whole frame, exactly (no trailing bytes), into a message.
Result<Message> decode(ByteSpan frame);
// The tag byte and payload of a frame body (what follows the length header).
Result<Message> decode_body(ByteSpan body);

// Diagnostic names ("Ok", "NotLeader", ...).
const char* body_name(const ResponseBody& b);

}  // namespace rkv
