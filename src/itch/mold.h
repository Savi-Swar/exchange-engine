// MoldUDP64 framing, as Nasdaq sends TotalView-ITCH over UDP ("MoldUDP64 Protocol
// Specification" v1.00): a 20-byte header (session, 10 ASCII bytes; sequence number
// of the first message, 8 bytes big-endian; message count, 2 bytes big-endian) and
// then that many message blocks, each a 2-byte big-endian length and the message.
//
// A message block is the same frame as the ITCH file's (2-byte length, message), so a
// packet's payload is a run of the file's frames copied as they are. plan_packets()
// cuts the file into such runs before the clock starts; the sender only copies.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

#include "itch/itch.h"

namespace itch {

inline constexpr size_t kMoldHeader = 20;
inline constexpr uint16_t kMoldEndOfSession = 0xFFFF;  // count value: no more messages

struct MoldHeader {
  char session[10];
  uint64_t seq = 0;    // sequence number of the first message in the packet
  uint16_t count = 0;  // message blocks that follow (0: heartbeat)
};

inline void put_be16(uint8_t* p, uint16_t v) {
  p[0] = static_cast<uint8_t>(v >> 8);
  p[1] = static_cast<uint8_t>(v);
}
inline void put_be64(uint8_t* p, uint64_t v) {
  for (int i = 0; i < 8; ++i) p[i] = static_cast<uint8_t>(v >> (56 - 8 * i));
}

inline void write_mold_header(uint8_t* p, const MoldHeader& h) {
  std::memcpy(p, h.session, 10);
  put_be64(p + 10, h.seq);
  put_be16(p + 18, h.count);
}

inline bool read_mold_header(const uint8_t* p, size_t n, MoldHeader& h) {
  if (n < kMoldHeader) return false;
  std::memcpy(h.session, p, 10);
  h.seq = be64(p + 10);
  h.count = be16(p + 18);
  return true;
}

// One packet: frames [begin, end) of the file (byte offsets), `count` messages, the
// first of them message number `seq` (1-based, as MoldUDP64 numbers them).
struct PacketPlan {
  size_t begin = 0;
  size_t end = 0;
  uint16_t count = 0;
  uint64_t seq = 0;
};

// Cut the file's whole frames into packets of at most `max_payload` bytes after the
// header (a frame longer than that gets a packet of its own) and at most `max_count`
// messages. Stops at `limit` messages. A trailing partial frame is left out.
inline std::vector<PacketPlan> plan_packets(const uint8_t* buf, size_t n, size_t max_payload,
                                            uint16_t max_count = 0xFFFE,
                                            uint64_t limit = ~uint64_t{0}) {
  std::vector<PacketPlan> out;
  size_t pos = 0;
  uint64_t seq = 1;
  PacketPlan cur{0, 0, 0, 1};
  while (pos + 2 <= n && seq <= limit) {
    const size_t end = pos + 2 + be16(buf + pos);
    if (end > n) break;
    if (cur.count && (end - cur.begin > max_payload || cur.count == max_count)) {
      out.push_back(cur);
      cur = PacketPlan{pos, pos, 0, seq};
    }
    if (!cur.count) cur.begin = pos;
    cur.end = end;
    ++cur.count;
    ++seq;
    pos = end;
  }
  if (cur.count) out.push_back(cur);
  return out;
}

}  // namespace itch
