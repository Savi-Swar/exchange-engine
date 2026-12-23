// FROZEN copy of the raft.log v1 reader and writer as every build before the v2
// files (main at 2d01bff, src/raft/raft_log.h) has them. Test-only: the
// conversion tests write genuine v1 logs with it, and the refusal test reads a
// v2 log with it exactly as an old build does at start (it must come back
// corrupt, which makes the old build exit 3). Do not change.
#pragma once

#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "raft/raft.h"

namespace raft::legacy_v1 {

struct LoadedLog {
  Index base_index = 0;  // entries[0] is base_index + 1
  Term base_term = 0;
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
    r.good_bytes += sizeof term + sizeof len + sizeof crc + len;
    if (term == 0 && len == 16 && r.good_bytes == 32 && r.entries.empty()) {  // base header
      std::memcpy(&r.base_index, payload.data(), 8);
      std::memcpy(&r.base_term, payload.data() + 8, 8);
      continue;
    }
    r.entries.push_back({term, r.base_index + r.entries.size() + 1, std::move(payload)});
  }
  std::fclose(f);
  return r;
}

inline void append_entry(FILE* f, Term term, const std::string& payload) {
  const auto len = static_cast<uint32_t>(payload.size());
  const uint32_t crc = record_crc(term, len, payload);
  std::fwrite(&term, sizeof term, 1, f);
  std::fwrite(&len, sizeof len, 1, f);
  std::fwrite(&crc, sizeof crc, 1, f);
  if (len) std::fwrite(payload.data(), 1, len, f);
}

inline std::string base_payload(Index base_index, Term base_term) {
  std::string p(16, '\0');
  std::memcpy(p.data(), &base_index, 8);
  std::memcpy(p.data() + 8, &base_term, 8);
  return p;
}

inline bool sync_and_close(FILE* f, bool fsync_it) {
  bool ok = std::fflush(f) == 0 && std::ferror(f) == 0;
  (void)fsync_it;  // the frozen copy writes fixtures only: never synced
  return std::fclose(f) == 0 && ok;
}

// Writes a whole log file at `path` itself: header (if base_index > 0) then
// `entries`.
inline bool write_log_file(const std::string& path, Index base_index, Term base_term,
                           const std::vector<Entry>& entries, bool fsync_it) {
  FILE* f = std::fopen(path.c_str(), "wb");
  if (!f) return false;
  if (base_index > 0) append_entry(f, 0, base_payload(base_index, base_term));
  for (const Entry& e : entries) append_entry(f, e.term, e.payload);
  return sync_and_close(f, fsync_it);
}

}  // namespace raft::legacy_v1
