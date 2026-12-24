// The v1 raft.log / raft.snap formats, frozen as on main before the v2 files
// (2026-12-23, raft/raft_log.h): the store of --raft-files v1 (the default
// until 2026-12-24) reads and writes through this copy, in its own namespace.
// Change it only to fix a bug in v1 itself; the v2 formats live in
// raft/raft_log.h.
//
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
//
// After compaction the log starts at a snapshot: its first record is a header
// with term 0 (no real entry has term 0) and a 16-byte payload holding the
// base index and term, and the next record is entry base + 1. A log without a
// header starts at index 1. The log is rewritten (write_log: temp file then
// rename) after the snapshot file it follows is in place, so a crash between
// the two leaves a log whose base is at or below the snapshot.
//
// raft.snap: magic | index | term | len (u64 each) | crc32c (u32) | data, also
// written to a temp file and renamed into place.
#pragma once

#include <fcntl.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include <vector>

#include "raft/raft.h"

namespace raft::files_v1 {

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

inline std::string base_payload(Index base_index, Term base_term) {
  std::string p(16, '\0');
  std::memcpy(p.data(), &base_index, 8);
  std::memcpy(p.data() + 8, &base_term, 8);
  return p;
}

// Everything written to `f` so far reached the kernel. A failed fwrite leaves
// only the stream's error flag behind, and a later fflush with nothing left to
// write succeeds, so both are checked.
inline bool flush_ok(FILE* f) {
  return std::fflush(f) == 0 && std::ferror(f) == 0;
}

// How many fsyncs the helpers below have asked for in this process, files and
// directories. For tests: a path that must sync nothing leaves it unchanged.
inline std::atomic<uint64_t>& fsyncs_asked() {
  static std::atomic<uint64_t> n{0};
  return n;
}

inline bool sync_and_close(FILE* f, bool fsync_it) {
  bool ok = flush_ok(f);
  if (fsync_it) {
    ++fsyncs_asked();
    ok = ::fsync(fileno(f)) == 0 && ok;
  }
  return std::fclose(f) == 0 && ok;
}

// fsyncs the directory that holds `path`. A rename is durable only once its
// directory is: without this a power loss can bring the old file back under a
// name whose new contents were already acknowledged.
inline bool sync_dir_of(const std::string& path) {
  const size_t slash = path.find_last_of('/');
  std::string dir = ".";
  if (slash != std::string::npos) dir = slash == 0 ? "/" : path.substr(0, slash);
  const int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd < 0) return false;
  ++fsyncs_asked();
  const bool ok = ::fsync(fd) == 0;
  return ::close(fd) == 0 && ok;
}

// Moves a finished temporary file over `path`; with fsync_it, durably.
inline bool replace_file(const std::string& tmp, const std::string& path, bool fsync_it) {
  return std::rename(tmp.c_str(), path.c_str()) == 0 && (!fsync_it || sync_dir_of(path));
}

// Takes `path` out of the way, to `aside`, so that a new file can be renamed
// into a free name. On ext4 a rename over an existing file starts the new
// file's write-out inside the call and frees the old one there; a rename into
// a free name does neither. True also when there is no file at `path`.
inline bool move_aside(const std::string& path, const std::string& aside) {
  return std::rename(path.c_str(), aside.c_str()) == 0 || errno == ENOENT;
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

// Replaces the log file, by a temporary file renamed over it.
inline bool write_log(const std::string& path, Index base_index, Term base_term,
                      const std::vector<Entry>& entries, bool fsync_it) {
  const std::string tmp = path + ".tmp";
  return files_v1::write_log_file(tmp, base_index, base_term, entries, fsync_it) &&
         replace_file(tmp, path, fsync_it);
}

constexpr uint64_t kSnapMagic = 0x31504E5354464152ull;  // "RAFTSNP1"

// Writes a snapshot file at `path` itself (no temporary file): for a path that
// is not yet the snapshot, which the caller renames into place.
inline bool write_snapshot_file(const std::string& path, const Snapshot& s, bool fsync_it) {
  FILE* f = std::fopen(path.c_str(), "wb");
  if (!f) return false;
  const uint64_t len = s.data.size();
  uint32_t crc = crc32c(&s.index, sizeof s.index);
  crc = crc32c(&s.term, sizeof s.term, crc);
  crc = crc32c(s.data.data(), s.data.size(), crc);
  std::fwrite(&kSnapMagic, sizeof kSnapMagic, 1, f);
  std::fwrite(&s.index, sizeof s.index, 1, f);
  std::fwrite(&s.term, sizeof s.term, 1, f);
  std::fwrite(&len, sizeof len, 1, f);
  std::fwrite(&crc, sizeof crc, 1, f);
  if (len) std::fwrite(s.data.data(), 1, s.data.size(), f);
  return sync_and_close(f, fsync_it);
}

inline bool write_snapshot(const std::string& path, const Snapshot& s, bool fsync_it) {
  const std::string tmp = path + ".tmp";
  return files_v1::write_snapshot_file(tmp, s, fsync_it) && replace_file(tmp, path, fsync_it);
}

struct LoadedSnapshot {
  std::optional<Snapshot> snapshot;  // empty if there is no file
  bool corrupt = false;              // a file that is short or fails its checksum
};

inline LoadedSnapshot read_snapshot(const std::string& path) {
  LoadedSnapshot r;
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return r;
  uint64_t magic = 0, len = 0;
  uint32_t crc = 0;
  Snapshot s;
  bool ok = std::fread(&magic, sizeof magic, 1, f) == 1 && magic == kSnapMagic &&
            std::fread(&s.index, sizeof s.index, 1, f) == 1 &&
            std::fread(&s.term, sizeof s.term, 1, f) == 1 &&
            std::fread(&len, sizeof len, 1, f) == 1 && std::fread(&crc, sizeof crc, 1, f) == 1 &&
            len < (uint64_t{1} << 40);
  if (ok) {
    s.data.resize(static_cast<size_t>(len));
    ok = (len == 0 || std::fread(s.data.data(), 1, s.data.size(), f) == s.data.size()) &&
         std::fgetc(f) == EOF;
    uint32_t c = crc32c(&s.index, sizeof s.index);
    c = crc32c(&s.term, sizeof s.term, c);
    ok = ok && crc32c(s.data.data(), s.data.size(), c) == crc;
  }
  std::fclose(f);
  if (ok)
    r.snapshot = std::move(s);
  else
    r.corrupt = true;
  return r;
}

}  // namespace raft::files_v1
