// Zero-copy Nasdaq TotalView-ITCH 5.0 parser (DESIGN.md 19, DECISIONS.md).
//
// The input is the file as Nasdaq serves it once decompressed: every message is
// a 2-byte big-endian length followed by that many bytes, the first of which is
// the message type. Integers are big-endian; a Price(4) field counts 1/10000
// dollar; the timestamp is 6 bytes of nanoseconds since midnight. Layouts are
// "Nasdaq TotalView-ITCH 5.0" section 1 (BX TotalView-ITCH 5.0 section 4 is the
// same without K and O). Messages are read in place: a view is a pointer into
// the buffer and its accessors load the field at the spec's offset.
//
// parse() walks whole messages and calls the visitor once per message. A type
// byte the spec does not have is counted (`unknown`) and skipped by its framing
// length (a zero-length frame has no type byte and counts as type 0x00); a known
// type with another length is counted (`bad_length`) and skipped. Neither stops the walk: the
// 2-byte length is enough to find the next message.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace itch {

inline uint16_t be16(const uint8_t* p) {
  uint16_t v;
  std::memcpy(&v, p, 2);
  return __builtin_bswap16(v);
}
inline uint32_t be32(const uint8_t* p) {
  uint32_t v;
  std::memcpy(&v, p, 4);
  return __builtin_bswap32(v);
}
inline uint64_t be64(const uint8_t* p) {
  uint64_t v;
  std::memcpy(&v, p, 8);
  return __builtin_bswap64(v);
}
inline uint64_t be48(const uint8_t* p) {
  return (uint64_t{be16(p)} << 32) | uint64_t{be32(p + 2)};
}

// Total length per type, the type byte included (last field's offset + its length).
constexpr std::array<uint8_t, 256> make_lengths() {
  std::array<uint8_t, 256> l{};
  l['S'] = 12;  // system event
  l['R'] = 39;  // stock directory
  l['H'] = 25;  // stock trading action
  l['Y'] = 20;  // Reg SHO restriction
  l['L'] = 26;  // market participant position
  l['V'] = 35;  // MWCB decline level
  l['W'] = 12;  // MWCB status
  l['K'] = 28;  // IPO quoting period update
  l['J'] = 35;  // LULD auction collar
  l['h'] = 21;  // operational halt
  l['A'] = 36;  // add order
  l['F'] = 40;  // add order with MPID attribution
  l['E'] = 31;  // order executed
  l['C'] = 36;  // order executed with price
  l['X'] = 23;  // order cancel (partial)
  l['D'] = 19;  // order delete
  l['U'] = 35;  // order replace
  l['P'] = 44;  // trade (non-cross)
  l['Q'] = 40;  // cross trade
  l['B'] = 19;  // broken trade
  l['I'] = 50;  // net order imbalance indicator
  l['N'] = 20;  // retail price improvement indicator
  l['O'] = 48;  // direct listing with capital raise price discovery
  return l;
}
inline constexpr std::array<uint8_t, 256> kLength = make_lengths();
inline constexpr char kTypes[] = "SRHYLVWKJhAFECXDUPQBINO";

// Common header: type (0, 1), stock locate (1, 2), tracking number (3, 2), timestamp (5, 6).
struct View {
  const uint8_t* p;
  uint8_t type() const { return p[0]; }
  uint16_t locate() const { return be16(p + 1); }
  uint16_t tracking() const { return be16(p + 3); }
  uint64_t timestamp() const { return be48(p + 5); }
};

struct AddOrder : View {  // 'A' and 'F' (F adds attribution at 36, 4)
  uint64_t ref() const { return be64(p + 11); }
  uint8_t side() const { return p[19]; }  // 'B' or 'S'
  uint32_t shares() const { return be32(p + 20); }
  const uint8_t* stock() const { return p + 24; }  // 8 bytes, space padded
  uint32_t price() const { return be32(p + 32); }
};
struct OrderExecuted : View {  // 'E'
  uint64_t ref() const { return be64(p + 11); }
  uint32_t shares() const { return be32(p + 19); }
  uint64_t match() const { return be64(p + 23); }
};
struct OrderExecutedWithPrice : View {  // 'C'
  uint64_t ref() const { return be64(p + 11); }
  uint32_t shares() const { return be32(p + 19); }
  uint64_t match() const { return be64(p + 23); }
  uint8_t printable() const { return p[31]; }  // 'Y' or 'N'
  uint32_t price() const { return be32(p + 32); }
};
struct OrderCancel : View {  // 'X'
  uint64_t ref() const { return be64(p + 11); }
  uint32_t shares() const { return be32(p + 19); }  // cancelled shares
};
struct OrderDelete : View {  // 'D'
  uint64_t ref() const { return be64(p + 11); }
};
struct OrderReplace : View {  // 'U'
  uint64_t orig_ref() const { return be64(p + 11); }
  uint64_t new_ref() const { return be64(p + 19); }
  uint32_t shares() const { return be32(p + 27); }
  uint32_t price() const { return be32(p + 31); }
};
struct Trade : View {  // 'P' (a match against a non-displayed order)
  uint64_t ref() const { return be64(p + 11); }
  uint8_t side() const { return p[19]; }
  uint32_t shares() const { return be32(p + 20); }
  const uint8_t* stock() const { return p + 24; }
  uint32_t price() const { return be32(p + 32); }
  uint64_t match() const { return be64(p + 36); }
};
struct CrossTrade : View {  // 'Q'
  uint64_t shares() const { return be64(p + 11); }
  const uint8_t* stock() const { return p + 19; }
  uint32_t price() const { return be32(p + 27); }
  uint64_t match() const { return be64(p + 31); }
  uint8_t cross_type() const { return p[39]; }
};
struct BrokenTrade : View {  // 'B'
  uint64_t match() const { return be64(p + 11); }
};
struct StockDirectory : View {  // 'R'
  const uint8_t* stock() const { return p + 11; }
  uint8_t market_category() const { return p[19]; }
  uint32_t round_lot() const { return be32(p + 21); }
};
struct TradingAction : View {  // 'H'
  const uint8_t* stock() const { return p + 11; }
  uint8_t state() const {
    return p[19];
  }  // 'H' halted, 'P' paused, 'Q' quotation only, 'T' trading
};
struct SystemEvent : View {  // 'S'
  uint8_t code() const { return p[11]; }
};

// What a walk saw at the framing level. Per-type counts live in the visitor.
struct FrameStats {
  uint64_t messages = 0;    // whole frames walked (every type, good or bad)
  uint64_t unknown = 0;     // type byte not in the spec
  uint64_t bad_length = 0;  // known type, length not the spec's
  uint64_t bytes = 0;       // bytes consumed (whole frames only)
  bool operator==(const FrameStats&) const = default;
};

// Walk the whole messages of buf[0, n). Returns the bytes consumed; a trailing
// partial frame is left (consumed < n) for the caller to report or carry over.
// The visitor gets on(View) for every well-formed message; it switches on type.
// With `limit`, the walk stops once fs.messages reaches it (checkpoints at exact counts).
template <class Visitor>
size_t parse(const uint8_t* buf, size_t n, Visitor& v, FrameStats& fs,
             uint64_t limit = ~uint64_t{0}) {
  size_t pos = 0;
  while (pos + 2 <= n && fs.messages < limit) {  // 2: a zero-length frame is whole
    const size_t len = be16(buf + pos);
    const size_t end = pos + 2 + len;
    if (end > n) break;
    const uint8_t* m = buf + pos + 2;
    const uint8_t t = len ? m[0] : uint8_t{0};  // a zero-length frame has no type byte
    ++fs.messages;
    if (kLength[t] == len && len) [[likely]] {
      v.on(View{m});
    } else if (kLength[t] == 0) {
      ++fs.unknown;
      v.on_unknown(t);
    } else {
      ++fs.bad_length;
      v.on_bad_length(t);
    }
    pos = end;
  }
  fs.bytes += pos;
  return pos;
}

}  // namespace itch
