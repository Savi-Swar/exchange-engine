// raft.log: the replicated server's Raft log on disk, version 2 (since
// 2026-12-23; DESIGN.md 9, "raft.log v2").
//
// The first 4096 bytes are a header: "EXRLOG02" (read as the term field of a v1
// record, a term no real log reaches), 16 (a v1 length), a checksum of the v1
// kind that is deliberately wrong, then version 2, the base index and term
// (what a snapshot covers; 0 0 without one) and a CRC32C over all of that. A
// build from before v2 reads the header as a record that fails its checksum
// with more bytes after it: corruption, so it refuses to start (exit 3, "raft.log
// fails its checksum ... refusing to start"). That message is the old build's
// own; the refusal is the point.
//
// Records start at byte 4096, framed as in v1: term (u64, host order) | len
// (u32) | crc (u32, CRC32C over term, len and payload) | payload. Index is the
// record's position after the base (base + 1 first). A real entry has term >= 1,
// so a 16-byte record header of zeros is the end of the data. The file past the
// data is zeros that were WRITTEN (never fallocate: an unwritten extent turns
// into a written one on the first write into it, a metadata change that needs
// the journal), so an append is a write into allocated, written space at a size
// that does not change, and its fdatasync needs no journal commit on ext4.
//
// Recovery (read_log): a bad record (short, failing its checksum, or of term
// 0) is a torn write when every byte after the region it could have written,
// start + 16 + min(len, bytes left), is zero and no valid record starts
// anywhere after it (a crash tears only the last write; a damaged len can claim
// a region that swallows later records, or reach past the end of the file).
// Anything else is corruption, and the host refuses to start rather than drop
// entries a quorum may have counted. Zeros end the data, and nonzero bytes behind them (a power
// loss wrote a later page of an unacknowledged batch and not an earlier one) are
// stale: the host zeroes everything from the data end to the last nonzero byte
// before it appends again (`stale_end`).
//
// A v1 file (no header; records from byte 0, an optional base record of term 0
// first) is still read, by read_log_v1, to convert it: the host writes the v2
// file in its place once and never writes v1 again.
//
// raft.snap: magic | index | term | len (u64 each) | crc32c (u32) | data,
// written to a temp file and renamed into place. raft.meta: raft/raft_meta.h.
#pragma once

#include <fcntl.h>
#include <sys/types.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "raft/raft.h"

namespace raft {

struct LoadedLog {
  Index base_index = 0;  // entries[0] is base_index + 1
  Term base_term = 0;
  std::vector<Entry> entries;
  // v1: bytes covered by good records. v2: the data end, the offset just past
  // the last good record (4096 with none).
  uint64_t good_bytes = 0;
  bool torn = false;        // the last record is short or fails its checksum
  bool corrupt = false;     // a bad record with bytes after it that a torn write does not explain
  int version = 0;          // 0: no file; 1 or 2
  bool bad_header = false;  // v2 magic, but a short header or one that fails its checks
  uint64_t file_size = 0;
  // v2: just past the last nonzero byte at or after good_bytes (good_bytes when
  // there is none). Bytes in [good_bytes, stale_end) must be zeroed before the
  // next append.
  uint64_t stale_end = 0;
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

inline uint32_t record_crc(Term term, uint32_t len, std::string_view payload) {
  uint32_t c = crc32c(&term, sizeof term);
  c = crc32c(&len, sizeof len, c);
  return crc32c(payload.data(), payload.size(), c);
}

// A v1 file, as every build before v2 read it (tests/legacy/raft_log_v1.h is
// the frozen copy), for the conversion.
inline LoadedLog read_log_v1(const std::string& path) {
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
  r.version = 1;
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

// ---- v2 --------------------------------------------------------------------

inline constexpr char kLogMagic[] = "EXRLOG02";  // 8 bytes, no terminator on disk
constexpr uint64_t kLogHeaderBytes = 4096;
constexpr uint32_t kLogVersion = 2;
// Header layout: magic 0..8 | len 8..12 (16) | v1-kind crc 12..16 (inverted) |
// version 16..20 | base_index 20..28 | base_term 28..36 | header_crc 36..40.
constexpr std::size_t kLogHeaderCrcAt = 36;

inline uint64_t round_up(uint64_t n, uint64_t to) {
  return (n + to - 1) / to * to;
}

inline std::string encode_log_header(Index base_index, Term base_term) {
  std::string h(kLogHeaderBytes, '\0');
  std::memcpy(h.data(), kLogMagic, 8);
  const uint32_t len = 16;
  std::memcpy(h.data() + 8, &len, 4);
  std::memcpy(h.data() + 16, &kLogVersion, 4);
  std::memcpy(h.data() + 20, &base_index, 8);
  std::memcpy(h.data() + 28, &base_term, 8);
  // What a v1 reader checks for this "record": term, len and the 16 bytes after
  // the crc field as its payload. Inverted, so it can never match.
  uint64_t as_term = 0;
  std::memcpy(&as_term, h.data(), 8);
  uint32_t v1 = crc32c(&as_term, sizeof as_term);
  v1 = crc32c(&len, sizeof len, v1);
  v1 = ~crc32c(h.data() + 16, 16, v1);
  std::memcpy(h.data() + 12, &v1, 4);
  const uint32_t hc = crc32c(h.data(), kLogHeaderCrcAt);
  std::memcpy(h.data() + kLogHeaderCrcAt, &hc, 4);
  return h;
}

// One record appended to `out`, framed as append_entry writes it.
inline void encode_entry(std::string& out, Term term, const std::string& payload) {
  const auto len = static_cast<uint32_t>(payload.size());
  const uint32_t crc = record_crc(term, len, payload);
  out.append(reinterpret_cast<const char*>(&term), sizeof term);
  out.append(reinterpret_cast<const char*>(&len), sizeof len);
  out.append(reinterpret_cast<const char*>(&crc), sizeof crc);
  out.append(payload);
}

// The data end of a v2 file holding `entries` after its header.
inline uint64_t log_data_end(const std::vector<Entry>& entries) {
  uint64_t n = kLogHeaderBytes;
  for (const Entry& e : entries) n += 16 + e.payload.size();
  return n;
}

inline bool all_zero(const char* p, std::size_t n) {
  static const std::array<char, 4096> zeros{};
  while (n > 0) {
    const std::size_t k = n < zeros.size() ? n : zeros.size();
    if (std::memcmp(p, zeros.data(), k) != 0) return false;
    p += k;
    n -= k;
  }
  return true;
}

// Whether the file at `path` starts with the v2 magic.
inline bool is_log_v2(const std::string& path) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return false;
  char m[8] = {};
  const bool v2 = std::fread(m, 1, 8, f) == 8 && std::memcmp(m, kLogMagic, 8) == 0;
  std::fclose(f);
  return v2;
}

// True if a record that could follow a record of term `min_term` (term at
// least that, len within the file, checksum right) starts at any byte offset
// from `from` on, before the last non-zero byte. Also true once the checksums
// tried pass kFrameSearchBytes: a search that long is taken as a find, so a
// file built to make it slow is refused, never read as torn.
constexpr uint64_t kFrameSearchBytes = uint64_t{64} << 20;  // 64 MiB of crc32c, ~0.1 s
inline bool valid_record_after(const std::string& b, uint64_t from, Term min_term) {
  uint64_t last = b.size();
  while (last > from && b[static_cast<std::size_t>(last - 1)] == '\0') --last;
  uint64_t tried = 0;
  for (uint64_t at = from; at + 16 <= last; ++at) {
    uint64_t term = 0;
    uint32_t n = 0, crc = 0;
    std::memcpy(&term, b.data() + at, 8);
    if (term == 0 || term < min_term) continue;
    std::memcpy(&n, b.data() + at + 8, 4);
    if (n > b.size() - at - 16) continue;
    std::memcpy(&crc, b.data() + at + 12, 4);
    tried += 16 + n;
    if (tried > kFrameSearchBytes) return true;
    const std::string_view payload(b.data() + at + 16, n);
    if (crc == record_crc(term, n, payload)) return true;
  }
  return false;
}

// The header and records of a v2 file, by the rules at the top of this file.

inline LoadedLog read_log_v2(const std::string& path) {
  LoadedLog r;
  r.version = 2;
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return r;
  std::string b;
  char chunk[65536];
  for (std::size_t got; (got = std::fread(chunk, 1, sizeof chunk, f)) > 0;) b.append(chunk, got);
  std::fclose(f);
  r.file_size = b.size();
  if (b.size() < kLogHeaderBytes || std::memcmp(b.data(), kLogMagic, 8) != 0) {
    r.bad_header = true;
    return r;
  }
  uint32_t len = 0, version = 0, hc = 0;
  std::memcpy(&len, b.data() + 8, 4);
  std::memcpy(&version, b.data() + 16, 4);
  std::memcpy(&hc, b.data() + kLogHeaderCrcAt, 4);
  if (len != 16 || version != kLogVersion || hc != crc32c(b.data(), kLogHeaderCrcAt)) {
    r.bad_header = true;
    return r;
  }
  std::memcpy(&r.base_index, b.data() + 20, 8);
  std::memcpy(&r.base_term, b.data() + 28, 8);
  const uint64_t size = b.size();
  uint64_t off = kLogHeaderBytes;
  while (off < size) {
    const uint64_t left = size - off;
    if (left < 16) {  // a partial record header: zeros end the data, anything else is torn
      if (!all_zero(b.data() + off, static_cast<std::size_t>(left))) r.torn = true;
      break;
    }
    uint64_t term = 0;
    uint32_t n = 0, crc = 0;
    std::memcpy(&term, b.data() + off, 8);
    std::memcpy(&n, b.data() + off + 8, 4);
    std::memcpy(&crc, b.data() + off + 12, 4);
    if (term == 0 && n == 0 && crc == 0) break;  // the end of the data
    const uint64_t room = left - 16;
    bool bad = term == 0 || n > room;
    if (!bad) {
      std::string payload(b.data() + off + 16, n);
      if (crc == record_crc(term, n, payload)) {
        r.entries.push_back({term, r.base_index + r.entries.size() + 1, std::move(payload)});
        off += 16 + n;
        continue;
      }
      bad = true;
    }
    // Torn or corrupt. A crash tears only the last write, so a bad record is
    // corrupt if a valid record starts anywhere after it (whatever its len
    // claims: a damaged len can reach past them, or past the end of the file).
    // Otherwise the region it could have written ends at start + 16 +
    // min(len, left); a torn write leaves only zeros after that.
    const uint64_t region_end = off + 16 + (n < room ? n : room);
    const Term min_term = r.entries.empty() ? r.base_term : r.entries.back().term;
    if (valid_record_after(b, off + 1, min_term == 0 ? 1 : min_term) ||
        !all_zero(b.data() + region_end, static_cast<std::size_t>(size - region_end)))
      r.corrupt = true;
    else
      r.torn = true;
    break;
  }
  r.good_bytes = off;
  uint64_t last = size;
  while (last > off && b[static_cast<std::size_t>(last - 1)] == '\0') --last;
  r.stale_end = last;
  return r;
}

// Either version, by the magic: what is at `path` now. No file: version 0.
inline LoadedLog read_log(const std::string& path) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return {};
  std::fclose(f);
  return is_log_v2(path) ? read_log_v2(path) : read_log_v1(path);
}

// Everything written to `f` so far reached the kernel. A failed fwrite leaves
// only the stream's error flag behind, and a later fflush with nothing left to
// write succeeds, so both are checked.
inline bool flush_ok(FILE* f) { return std::fflush(f) == 0 && std::ferror(f) == 0; }

// How many syncs the helpers below have asked for in this process: fsync and
// fdatasync of files and fsync of directories, all counted here. For tests: a
// path that must sync nothing leaves it unchanged. The two counters after it
// split out the fdatasyncs and the directory fsyncs.
inline std::atomic<uint64_t>& fsyncs_asked() {
  static std::atomic<uint64_t> n{0};
  return n;
}
inline std::atomic<uint64_t>& fdatasyncs_asked() {
  static std::atomic<uint64_t> n{0};
  return n;
}
inline std::atomic<uint64_t>& dir_fsyncs_asked() {
  static std::atomic<uint64_t> n{0};
  return n;
}

// fdatasync where there is one (Linux): the data and what is needed to read it
// back, without the timestamps. macOS has no fdatasync worth the name; fsync.
inline bool data_sync(int fd) {
  ++fsyncs_asked();
  ++fdatasyncs_asked();
#ifdef __linux__
  return ::fdatasync(fd) == 0;
#else
  return ::fsync(fd) == 0;
#endif
}

inline bool full_sync(int fd) {
  ++fsyncs_asked();
  return ::fsync(fd) == 0;
}

// Every byte of `n` from `p` at offset `off`, retrying short writes.
inline bool pwrite_all(int fd, const char* p, std::size_t n, uint64_t off) {
  while (n > 0) {
    const ssize_t w = ::pwrite(fd, p, n, static_cast<off_t>(off));
    if (w < 0 && errno == EINTR) continue;
    if (w <= 0) return false;
    const auto k = static_cast<std::size_t>(w);
    p += k;
    n -= k;
    off += k;
  }
  return true;
}

// Writes `n` zero bytes at `off`: real writes, never fallocate (the top of this file).
inline bool pwrite_zeros(int fd, uint64_t off, uint64_t n) {
  static const std::array<char, 65536> zeros{};
  while (n > 0) {
    const std::size_t k = n < zeros.size() ? static_cast<std::size_t>(n) : zeros.size();
    if (!pwrite_all(fd, zeros.data(), k, off)) return false;
    off += k;
    n -= k;
  }
  return true;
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
  ++dir_fsyncs_asked();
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

// Writes a whole v2 log file at `path` itself: the header, `entries`, then
// written zeros up to `size` (rounded up to 4 KiB; nothing past the data if it
// is not above the data end).
inline bool write_log_file(const std::string& path, Index base_index, Term base_term,
                           const std::vector<Entry>& entries, bool fsync_it, uint64_t size = 0) {
  FILE* f = std::fopen(path.c_str(), "wb");
  if (!f) return false;
  const std::string header = encode_log_header(base_index, base_term);
  std::fwrite(header.data(), 1, header.size(), f);
  for (const Entry& e : entries) append_entry(f, e.term, e.payload);
  const uint64_t end = log_data_end(entries);
  static const std::array<char, 65536> zeros{};
  for (uint64_t left = size > end ? round_up(size, 4096) - end : 0; left > 0;) {
    const std::size_t k = left < zeros.size() ? static_cast<std::size_t>(left) : zeros.size();
    std::fwrite(zeros.data(), 1, k, f);
    left -= k;
  }
  return sync_and_close(f, fsync_it);
}

// Replaces the log file, by a temporary file renamed over it.
inline bool write_log(const std::string& path, Index base_index, Term base_term,
                      const std::vector<Entry>& entries, bool fsync_it, uint64_t size = 0) {
  const std::string tmp = path + ".tmp";
  return write_log_file(tmp, base_index, base_term, entries, fsync_it, size) &&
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
  return write_snapshot_file(tmp, s, fsync_it) && replace_file(tmp, path, fsync_it);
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
            std::fread(&s.term, sizeof s.term, 1, f) == 1 && std::fread(&len, sizeof len, 1, f) == 1 &&
            std::fread(&crc, sizeof crc, 1, f) == 1 && len < (uint64_t{1} << 40);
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

}  // namespace raft
