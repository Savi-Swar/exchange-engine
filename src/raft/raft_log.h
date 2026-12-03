// raft.log: the replicated server's append-only Raft log on disk.
//
// Record: term (u64, host order) | len (u32) | crc (u32) | payload (len bytes),
// where crc is CRC32C over the term, len and payload bytes. Index is the
// record's position (1-based).
//
// A crash can leave a torn last record: short, or complete but failing its
// checksum. Recovery reads every good record, reports how many bytes they
// cover, and the host must truncate the file to that size before appending
// again; otherwise new records land behind the torn bytes, and the next restart
// reads the torn record's length field as truth and swallows them.
//
// A record that fails its checksum and is followed by more bytes is not a torn
// write but corruption: `corrupt` is set and the host must refuse to start
// rather than drop entries a quorum may have counted.
#pragma once

#include <unistd.h>

#include <array>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "raft/raft.h"

namespace raft {

struct LoadedLog {
  std::vector<Entry> entries;
  uint64_t good_bytes = 0;  // bytes covered by good records
  bool torn = false;        // the last record is short or fails its checksum
  bool corrupt = false;     // a record before the last fails its checksum
};

// CRC32C (Castagnoli), bitwise-table form; fast enough for a log append.
inline uint32_t crc32c(const void* data, size_t n, uint32_t crc = 0) {
  static const auto table = [] {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int k = 0; k < 8; ++k) c = (c & 1) ? (c >> 1) ^ 0x82F63B78u : c >> 1;
      t[i] = c;
    }
    return t;
  }();
  const auto* p = static_cast<const unsigned char*>(data);
  crc = ~crc;
  for (size_t i = 0; i < n; ++i) crc = table[(crc ^ p[i]) & 0xFFu] ^ (crc >> 8);
  return ~crc;
}

inline uint32_t record_crc(Term term, uint32_t len, const std::string& payload) {
  uint32_t c = crc32c(&term, sizeof term);
  c = crc32c(&len, sizeof len, c);
  return crc32c(payload.data(), payload.size(), c);
}

inline LoadedLog read_log(const std::string& path) {
  LoadedLog r;
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return r;
  for (;;) {
    uint64_t term = 0;
    uint32_t len = 0, crc = 0;
    const size_t got_term = std::fread(&term, 1, sizeof term, f);
    if (got_term == 0 && std::feof(f)) break;  // clean end
    if (got_term != sizeof term || std::fread(&len, 1, sizeof len, f) != sizeof len ||
        std::fread(&crc, 1, sizeof crc, f) != sizeof crc) {
      r.torn = true;
      break;
    }
    std::string payload(len, '\0');
    if (len && std::fread(payload.data(), 1, len, f) != len) {
      r.torn = true;
      break;
    }
    if (crc != record_crc(term, len, payload)) {
      const bool last = std::fgetc(f) == EOF;
      (last ? r.torn : r.corrupt) = true;
      break;
    }
    r.entries.push_back({term, r.entries.size() + 1, std::move(payload)});
    r.good_bytes += sizeof term + sizeof len + sizeof crc + len;
  }
  std::fclose(f);
  return r;
}

inline bool truncate_log(const std::string& path, uint64_t size) {
  return ::truncate(path.c_str(), static_cast<off_t>(size)) == 0;
}

inline void append_entry(FILE* f, Term term, const std::string& payload) {
  const auto len = static_cast<uint32_t>(payload.size());
  const uint32_t crc = record_crc(term, len, payload);
  std::fwrite(&term, sizeof term, 1, f);
  std::fwrite(&len, sizeof len, 1, f);
  std::fwrite(&crc, sizeof crc, 1, f);
  if (len) std::fwrite(payload.data(), 1, len, f);
}

}  // namespace raft
