// Binary auction entry (EBA1): the wire of auction_server --binary-port.
// No sockets here; tested in tests/auction_entry_test.cpp. DESIGN.md section 11.3.
//
// The frame is EBO1's (server/binary_entry.h): little-endian, over plain TCP,
//
//   header (16 bytes)   u32 length   bytes after this field (12 + body)
//                       u16 type     4 = auction request, 5 = auction response
//                       u16 flags    0
//                       u64 client_tag   echoed back unchanged
//   request body (32)   i64 bidfloor_micros, u32 tmax_ms (0: the server's), u32 placement,
//                       u32 site, u32 user, u16 w, u16 h, u32 reserved (0)
//   response body (40)  u64 seq, i64 clearing_price_micros, i64 winning_bid_micros,
//                       u32 winner, u16 bidders_asked, u16 bids_received,
//                       u16 bids_timed_out, u16 admitted, u8 sold, u8 reserved[3] (0)
//
// One response per request, in request order on that connection; a client may
// pipeline. A frame that is not a valid request (wrong length or type, nonzero
// flags or reserved bytes, a negative floor) ends the connection. EBA1 carries
// integer placement, site and user ids where proto/auction.proto has strings.
#pragma once

#include <cstdint>
#include <string>

#include "server/binary_entry.h"

namespace exchange::auctionentry {

using binentry::load;
using binentry::Parse;
using binentry::store;

inline constexpr uint16_t kTypeRequest = 4;
inline constexpr uint16_t kTypeResponse = 5;
inline constexpr size_t kHeader = binentry::kHeader;
inline constexpr size_t kRequestBody = 32;
inline constexpr size_t kResponseBody = 40;
inline constexpr size_t kRequestFrame = kHeader + kRequestBody;
inline constexpr size_t kResponseFrame = kHeader + kResponseBody;
inline constexpr uint32_t kRequestLength = static_cast<uint32_t>(kRequestFrame - 4);
inline constexpr uint32_t kResponseLength = static_cast<uint32_t>(kResponseFrame - 4);

struct Request {
  int64_t bidfloor_micros = 0;
  uint32_t tmax_ms = 0, placement = 0, site = 0, user = 0;
  uint16_t w = 0, h = 0;
  uint64_t client_tag = 0;
};

struct Response {
  uint64_t seq = 0;
  int64_t clearing_price_micros = 0, winning_bid_micros = 0;
  uint32_t winner = 0;
  uint16_t bidders_asked = 0, bids_received = 0, bids_timed_out = 0, admitted = 0;
  bool sold = false;
  uint64_t client_tag = 0;
};

inline void put_header(unsigned char* p, uint32_t length, uint16_t type, uint64_t tag) {
  store(p, length);
  store(p + 4, type);
  store(p + 6, uint16_t{0});
  store(p + 8, tag);
}

inline Parse parse_request(const unsigned char* p, size_t n, Request& out, size_t& used) {
  if (n < 4) return Parse::NeedMore;
  if (load<uint32_t>(p) != kRequestLength) return Parse::Bad;
  if (n < kRequestFrame) return Parse::NeedMore;
  if (load<uint16_t>(p + 4) != kTypeRequest || load<uint16_t>(p + 6) != 0) return Parse::Bad;
  const unsigned char* b = p + kHeader;
  out.client_tag = load<uint64_t>(p + 8);
  out.bidfloor_micros = load<int64_t>(b);
  out.tmax_ms = load<uint32_t>(b + 8);
  out.placement = load<uint32_t>(b + 12);
  out.site = load<uint32_t>(b + 16);
  out.user = load<uint32_t>(b + 20);
  out.w = load<uint16_t>(b + 24);
  out.h = load<uint16_t>(b + 26);
  if (load<uint32_t>(b + 28) != 0 || out.bidfloor_micros < 0) return Parse::Bad;
  used = kRequestFrame;
  return Parse::Ok;
}

inline void append_request(std::string& out, const Request& r) {
  unsigned char f[kRequestFrame];
  put_header(f, kRequestLength, kTypeRequest, r.client_tag);
  unsigned char* b = f + kHeader;
  store(b, r.bidfloor_micros);
  store(b + 8, r.tmax_ms);
  store(b + 12, r.placement);
  store(b + 16, r.site);
  store(b + 20, r.user);
  store(b + 24, r.w);
  store(b + 26, r.h);
  store(b + 28, uint32_t{0});
  out.append(reinterpret_cast<const char*>(f), sizeof f);
}

inline void append_response(std::string& out, const Response& r) {
  unsigned char f[kResponseFrame];
  put_header(f, kResponseLength, kTypeResponse, r.client_tag);
  unsigned char* b = f + kHeader;
  store(b, r.seq);
  store(b + 8, r.clearing_price_micros);
  store(b + 16, r.winning_bid_micros);
  store(b + 24, r.winner);
  store(b + 28, r.bidders_asked);
  store(b + 30, r.bids_received);
  store(b + 32, r.bids_timed_out);
  store(b + 34, r.admitted);
  b[36] = r.sold ? 1 : 0;
  b[37] = b[38] = b[39] = 0;
  out.append(reinterpret_cast<const char*>(f), sizeof f);
}

// One response frame from the front of [p, p + n); the client side.
inline Parse parse_response(const unsigned char* p, size_t n, Response& out, size_t& used) {
  if (n < 4) return Parse::NeedMore;
  if (load<uint32_t>(p) != kResponseLength) return Parse::Bad;
  if (n < kResponseFrame) return Parse::NeedMore;
  if (load<uint16_t>(p + 4) != kTypeResponse || load<uint16_t>(p + 6) != 0) return Parse::Bad;
  const unsigned char* b = p + kHeader;
  out.client_tag = load<uint64_t>(p + 8);
  out.seq = load<uint64_t>(b);
  out.clearing_price_micros = load<int64_t>(b + 8);
  out.winning_bid_micros = load<int64_t>(b + 16);
  out.winner = load<uint32_t>(b + 24);
  out.bidders_asked = load<uint16_t>(b + 28);
  out.bids_received = load<uint16_t>(b + 30);
  out.bids_timed_out = load<uint16_t>(b + 32);
  out.admitted = load<uint16_t>(b + 34);
  if (b[36] > 1 || b[37] || b[38] || b[39]) return Parse::Bad;
  out.sold = b[36] == 1;
  used = kResponseFrame;
  return Parse::Ok;
}

// The auction wire for net::BasicBinaryServer (server/binary_server.h).
struct Codec {
  using Request = auctionentry::Request;
  static Parse parse(const unsigned char* p, size_t n, Request& out, size_t& used) {
    return parse_request(p, n, out, used);
  }
  static uint32_t trace_symbol(const Request& r) { return r.placement; }
};

}  // namespace exchange::auctionentry
