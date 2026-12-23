// raft.meta, version 2 (since 2026-12-23; DESIGN.md 9): the term and the vote in
// two fixed slots, overwritten in place.
//
// The file is 8192 bytes: slot 0 at offset 0 and slot 1 at 4096, each in its own
// 4 KiB block, so a torn write of one cannot touch the other. A slot is
//
//   magic "EXRMETA2" (8) | version 2 (u32) | seq (u64) | term (u64) |
//   voted (u32, votedFor + 1, 0 = none) | crc (u32, CRC32C over the 32 bytes
//   before it) | zeros to 4096
//
// The file is created once, whole (a new replica or the conversion of a v1
// file), through a temporary file renamed into place; after that it keeps its
// size and its inode. Each save writes the next seq into the slot that does NOT
// hold the last one and syncs it with fdatasync: no rename, no directory fsync,
// no size change, so on ext4 no journal commit. A save torn by a crash belongs
// to a save nobody saw (the host acts on a term or vote only after save_meta
// returns), and the other slot still holds the last one that returned.
//
// Recovery takes the valid slot (magic, version and crc check) with the highest
// seq. Neither valid, or both valid with the same seq: damage a crash does not
// explain, and the host refuses to start.
//
// v1 (every build before): 12 bytes, term (u64) | voted (u32), written to a
// temporary file and renamed. read_meta still reads it, for the conversion.
#pragma once

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>

#include "raft/raft.h"
#include "raft/raft_log.h"

namespace raft {

inline constexpr char kMetaMagic[] = "EXRMETA2";  // 8 bytes on disk
constexpr std::size_t kMetaSlotBytes = 4096;
constexpr std::size_t kMetaFileBytes = 2 * kMetaSlotBytes;
constexpr uint32_t kMetaVersion = 2;
constexpr std::size_t kMetaCrcAt = 32;

struct MetaSlot {
  uint64_t seq = 0;
  Term term = 0;
  uint32_t voted = 0;  // votedFor + 1; 0 = none
};

inline std::string encode_meta_slot(const MetaSlot& m) {
  std::string s(kMetaSlotBytes, '\0');
  std::memcpy(s.data(), kMetaMagic, 8);
  std::memcpy(s.data() + 8, &kMetaVersion, 4);
  std::memcpy(s.data() + 12, &m.seq, 8);
  std::memcpy(s.data() + 20, &m.term, 8);
  std::memcpy(s.data() + 28, &m.voted, 4);
  const uint32_t crc = crc32c(s.data(), kMetaCrcAt);
  std::memcpy(s.data() + kMetaCrcAt, &crc, 4);
  return s;
}

// The slot at `p` (kMetaSlotBytes long), if it is valid.
inline bool decode_meta_slot(const char* p, MetaSlot& out) {
  if (std::memcmp(p, kMetaMagic, 8) != 0) return false;
  uint32_t version = 0, crc = 0;
  std::memcpy(&version, p + 8, 4);
  std::memcpy(&crc, p + kMetaCrcAt, 4);
  if (version != kMetaVersion || crc != crc32c(p, kMetaCrcAt)) return false;
  std::memcpy(&out.seq, p + 12, 8);
  std::memcpy(&out.term, p + 20, 8);
  std::memcpy(&out.voted, p + 28, 4);
  return true;
}

struct LoadedMeta {
  enum class Kind { Missing, V1, V2, Damaged };
  Kind kind = Kind::Missing;
  MetaSlot slot;     // what to load (V1: seq 0)
  int slot_at = -1;  // V2: which slot holds it
  std::string why;   // Damaged: what is wrong
};

inline LoadedMeta read_meta(const std::string& path) {
  LoadedMeta r;
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) return r;
  std::string b;
  char chunk[4096];
  for (std::size_t got; (got = std::fread(chunk, 1, sizeof chunk, f)) > 0;) b.append(chunk, got);
  std::fclose(f);
  const bool magic0 = b.size() >= 8 && std::memcmp(b.data(), kMetaMagic, 8) == 0;
  const bool magic1 =
      b.size() >= kMetaSlotBytes + 8 && std::memcmp(b.data() + kMetaSlotBytes, kMetaMagic, 8) == 0;
  if (!magic0 && !magic1 && b.size() != kMetaFileBytes) {  // v1, as the v1 reader read it
    r.kind = LoadedMeta::Kind::V1;
    if (b.size() >= 12) {
      std::memcpy(&r.slot.term, b.data(), 8);
      std::memcpy(&r.slot.voted, b.data() + 8, 4);
    }
    return r;
  }
  if (b.size() != kMetaFileBytes) {
    r.kind = LoadedMeta::Kind::Damaged;
    r.why = "it is " + std::to_string(b.size()) + " bytes, not 8192";
    return r;
  }
  MetaSlot s[2];
  const bool ok[2] = {decode_meta_slot(b.data(), s[0]),
                      decode_meta_slot(b.data() + kMetaSlotBytes, s[1])};
  if (!ok[0] && !ok[1]) {
    r.kind = LoadedMeta::Kind::Damaged;
    r.why = "neither slot is valid";
    return r;
  }
  if (ok[0] && ok[1] && s[0].seq == s[1].seq) {
    r.kind = LoadedMeta::Kind::Damaged;
    r.why = "both slots hold seq " + std::to_string(s[0].seq);
    return r;
  }
  r.kind = LoadedMeta::Kind::V2;
  r.slot_at = !ok[0] ? 1 : !ok[1] ? 0 : (s[1].seq > s[0].seq ? 1 : 0);
  r.slot = s[r.slot_at];
  return r;
}

// A whole v2 file at `path` itself with `first` in slot 0 and zeros in slot 1,
// synced with `fsync_it`: for a path that is not yet raft.meta, which the caller
// renames into place.
inline bool write_meta_file(const std::string& path, const MetaSlot& first, bool fsync_it) {
  FILE* f = std::fopen(path.c_str(), "wb");
  if (!f) return false;
  const std::string slot = encode_meta_slot(first);
  const std::string zeros(kMetaSlotBytes, '\0');
  std::fwrite(slot.data(), 1, slot.size(), f);
  std::fwrite(zeros.data(), 1, zeros.size(), f);
  return sync_and_close(f, fsync_it);
}

}  // namespace raft
