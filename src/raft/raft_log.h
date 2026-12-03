// raft.log: the replicated server's append-only Raft log on disk.
//
// Record: term (u64, host order) | len (u32) | payload (len bytes). Index is the
// record's position (1-based). A crash can leave a torn last record. Recovery
// reads every complete record, reports how many bytes they cover, and the host
// must truncate the file to that size before appending again: otherwise new
// records land behind the torn bytes, and the next restart reads the torn
// record's length field as truth and swallows them.
//
// No checksums yet: a bit flip inside a complete record is not detected.
#pragma once

#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "raft/raft.h"

namespace raft {

struct LoadedLog {
  std::vector<Entry> entries;
  uint64_t good_bytes = 0;  // bytes covered by complete records
  bool torn = false;        // trailing bytes that do not form a complete record
};

inline LoadedLog read_log(const std::string& path) {
  LoadedLog r;
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return r;
  for (;;) {
    uint64_t term = 0;
    uint32_t len = 0;
    const size_t got_term = std::fread(&term, 1, sizeof term, f);
    if (got_term == 0 && std::feof(f)) break;  // clean end
    if (got_term != sizeof term || std::fread(&len, 1, sizeof len, f) != sizeof len) {
      r.torn = true;
      break;
    }
    std::string payload(len, '\0');
    if (len && std::fread(payload.data(), 1, len, f) != len) {
      r.torn = true;
      break;
    }
    r.entries.push_back({term, r.entries.size() + 1, std::move(payload)});
    r.good_bytes += sizeof term + sizeof len + len;
  }
  std::fclose(f);
  return r;
}

inline bool truncate_log(const std::string& path, uint64_t size) {
  return ::truncate(path.c_str(), static_cast<off_t>(size)) == 0;
}

inline void append_entry(FILE* f, Term term, const std::string& payload) {
  const auto len = static_cast<uint32_t>(payload.size());
  std::fwrite(&term, sizeof term, 1, f);
  std::fwrite(&len, sizeof len, 1, f);
  if (len) std::fwrite(payload.data(), 1, len, f);
}

}  // namespace raft
