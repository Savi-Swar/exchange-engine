// Binary order entry (EBO1): the wire format of exchange_server --binary-port.
// No sockets here; tested in tests/binary_entry_test.cpp. DESIGN.md section 17.
//
// A length-prefixed frame over plain TCP, little-endian, fixed layouts:
//
//   header (16 bytes)   u32 length   bytes after this field (12 + body)
//                       u16 type     1 = order request, 2 = order response,
//                                    3 = status (no events; replicated shards only)
//                       u16 flags    0
//                       u64 client_tag   echoed back unchanged
//   request body (48)   the engine's Message layout: u8 kind, u8 side, u8 tif,
//                       u8 flags (0), u32 symbol, u64 order_id, u64 orig_order_id,
//                       u32 account, u32 reserved (0), i64 price, i64 qty
//   response body       n x 48-byte events, the engine's Event layout: u8 type,
//                       u8 aux, u16 reserved, u32 symbol, u64 seq, u64 id1,
//                       u64 id2, i64 price, i64 qty; n = (length - 12) / 48
//   status body (8)     u32 code, i32 leader (replica index from --replicas, or -1)
//                       code 1 NotLeader: not applied here; send it to `leader`.
//                       code 2 Timeout: not committed before the server's deadline;
//                       the outcome is unknown (it may still commit), so a client
//                       resends the same order id, which the engine deduplicates.
//
// One response or status per request, in request order on that connection. A
// client may pipeline. A frame that is not a valid request (wrong length or type, nonzero
// flags, a kind/side/tif out of range) ends the connection.
#pragma once

#include <bit>
#include <cstdint>
#include <cstring>
#include <string>

#include "exchange/types.h"

namespace exchange::binentry {

static_assert(std::endian::native == std::endian::little,
              "EBO1 is little-endian and copies fields as stored");

inline constexpr uint16_t kTypeRequest = 1;
inline constexpr uint16_t kTypeResponse = 2;
inline constexpr uint16_t kTypeStatus = 3;
inline constexpr uint32_t kStatusNotLeader = 1;
inline constexpr uint32_t kStatusTimeout = 2;
inline constexpr size_t kStatusBody = 8;
inline constexpr size_t kHeader = 16;  // u32 length, u16 type, u16 flags, u64 client_tag
inline constexpr size_t kBody = 48;    // one Message or one Event
inline constexpr size_t kRequestFrame = kHeader + kBody;
inline constexpr uint32_t kRequestLength = static_cast<uint32_t>(kRequestFrame - 4);

struct Request {
  Message msg;
  uint64_t client_tag;
};

template <class T>
inline T load(const unsigned char* p) {
  T v;
  std::memcpy(&v, p, sizeof v);
  return v;
}
template <class T>
inline void store(unsigned char* p, T v) {
  std::memcpy(p, &v, sizeof v);
}

enum class Parse { Ok, NeedMore, Bad };

// One request frame from the front of [p, p + n). On Ok, `used` is the frame size.
inline Parse parse_request(const unsigned char* p, size_t n, Request& out, size_t& used) {
  if (n < 4) return Parse::NeedMore;
  if (load<uint32_t>(p) != kRequestLength) return Parse::Bad;
  if (n < kRequestFrame) return Parse::NeedMore;
  if (load<uint16_t>(p + 4) != kTypeRequest || load<uint16_t>(p + 6) != 0) return Parse::Bad;
  out.client_tag = load<uint64_t>(p + 8);
  const unsigned char* b = p + kHeader;
  const uint8_t kind = b[0], side = b[1], tif = b[2], flags = b[3];
  if (kind > static_cast<uint8_t>(MsgKind::Status) || side > 1 || tif > 1 || flags != 0)
    return Parse::Bad;
  Message& m = out.msg;
  m = Message{};
  m.kind = static_cast<MsgKind>(kind);
  m.side = static_cast<Side>(side);
  m.tif = static_cast<TimeInForce>(tif);
  m.symbol = load<SymbolId>(b + 4);
  m.order_id = load<OrderId>(b + 8);
  m.orig_order_id = load<OrderId>(b + 16);
  m.account = load<AccountId>(b + 24);
  m.price = load<Price>(b + 32);
  m.qty = load<Qty>(b + 40);
  used = kRequestFrame;
  return Parse::Ok;
}

inline void append_request(std::string& out, const Message& m, uint64_t client_tag) {
  unsigned char f[kRequestFrame] = {};
  store<uint32_t>(f, kRequestLength);
  store<uint16_t>(f + 4, kTypeRequest);
  store<uint64_t>(f + 8, client_tag);
  unsigned char* b = f + kHeader;
  b[0] = static_cast<uint8_t>(m.kind);
  b[1] = static_cast<uint8_t>(m.side);
  b[2] = static_cast<uint8_t>(m.tif);
  store<SymbolId>(b + 4, m.symbol);
  store<OrderId>(b + 8, m.order_id);
  store<OrderId>(b + 16, m.orig_order_id);
  store<AccountId>(b + 24, m.account);
  store<Price>(b + 32, m.price);
  store<Qty>(b + 40, m.qty);
  out.append(reinterpret_cast<const char*>(f), sizeof f);
}

inline void store_event(unsigned char* b, const Event& e) {
  std::memset(b, 0, kBody);
  b[0] = static_cast<uint8_t>(e.type);
  b[1] = e.aux;
  store<SymbolId>(b + 4, e.symbol);
  store<SeqNo>(b + 8, e.seq);
  store<OrderId>(b + 16, e.id1);
  store<OrderId>(b + 24, e.id2);
  store<Price>(b + 32, e.price);
  store<Qty>(b + 40, e.qty);
}

inline void append_response(std::string& out, uint64_t client_tag, const Event* ev, size_t n) {
  const size_t at = out.size();
  out.resize(at + kHeader + n * kBody);
  auto* f = reinterpret_cast<unsigned char*>(out.data() + at);
  store<uint32_t>(f, static_cast<uint32_t>(kHeader - 4 + n * kBody));
  store<uint16_t>(f + 4, kTypeResponse);
  store<uint16_t>(f + 6, 0);
  store<uint64_t>(f + 8, client_tag);
  for (size_t i = 0; i < n; ++i) store_event(f + kHeader + i * kBody, ev[i]);
}

inline void append_status(std::string& out, uint64_t client_tag, uint32_t code, int32_t leader) {
  unsigned char f[kHeader + kStatusBody];
  store<uint32_t>(f, static_cast<uint32_t>(sizeof f - 4));
  store<uint16_t>(f + 4, kTypeStatus);
  store<uint16_t>(f + 6, 0);
  store<uint64_t>(f + 8, client_tag);
  store<uint32_t>(f + kHeader, code);
  store<int32_t>(f + kHeader + 4, leader);
  out.append(reinterpret_cast<const char*>(f), sizeof f);
}

// One response or status frame from the front of [p, p + n): its tag, and either
// the event count and first event's bytes (status 0) or the status code and
// leader hint (no events). Frames come from the server, so a bad one is Bad.
struct ResponseView {
  uint64_t client_tag;
  size_t events;
  const unsigned char* first;
  uint32_t status = 0;
  int32_t leader = -1;
};
inline Parse parse_response(const unsigned char* p, size_t n, ResponseView& out, size_t& used) {
  if (n < 6) return Parse::NeedMore;  // length and type first
  const uint32_t len = load<uint32_t>(p);
  const uint16_t type = load<uint16_t>(p + 4);
  if (type == kTypeStatus) {
    if (len != kHeader - 4 + kStatusBody) return Parse::Bad;
  } else if (type != kTypeResponse || len < kHeader - 4 || (len - (kHeader - 4)) % kBody != 0) {
    return Parse::Bad;
  }
  if (n < 4 + static_cast<size_t>(len)) return Parse::NeedMore;
  out.client_tag = load<uint64_t>(p + 8);
  out.first = p + kHeader;
  if (type == kTypeStatus) {
    out.events = 0;
    out.status = load<uint32_t>(p + kHeader);
    out.leader = load<int32_t>(p + kHeader + 4);
    if (out.status != kStatusNotLeader && out.status != kStatusTimeout) return Parse::Bad;
  } else {
    out.events = (len - (kHeader - 4)) / kBody;
    out.status = 0;
    out.leader = -1;
  }
  used = 4 + static_cast<size_t>(len);
  return Parse::Ok;
}

inline Event load_event(const unsigned char* b) {
  Event e{};
  e.type = static_cast<EventType>(b[0]);
  e.aux = b[1];
  e.symbol = load<SymbolId>(b + 4);
  e.seq = load<SeqNo>(b + 8);
  e.id1 = load<OrderId>(b + 16);
  e.id2 = load<OrderId>(b + 24);
  e.price = load<Price>(b + 32);
  e.qty = load<Qty>(b + 40);
  return e;
}

// The order-entry wire for net::BasicBinaryServer (binary_server.h).
struct Codec {
  using Request = binentry::Request;
  static Parse parse(const unsigned char* p, size_t n, Request& out, size_t& used) {
    return parse_request(p, n, out, used);
  }
  static uint32_t trace_symbol(const Request& r) { return r.msg.symbol; }
};

}  // namespace exchange::binentry
