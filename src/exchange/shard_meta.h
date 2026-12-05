// The configuration a shard's logs were written under, kept next to them.
//
// exchange_server rejects symbols its shard does not serve (shard_owns), so
// replaying a shard's input log reproduces its event log only under the same
// shard, shard count and symbol count. The server writes them to
// <log-dir>/shard.meta at startup (and refuses a log dir written under another
// configuration); replay reads the file beside its input and refuses flags that
// contradict it. A log dir therefore cannot be replayed under the wrong layout.
//
// Format: text, one "key value" per line after a version line.
//   exchange-shard-meta 1
//   shard 0
//   shards 2
//   symbols 4
#pragma once

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <optional>
#include <string>

namespace exchange {

struct ShardMeta {
  uint32_t shard = 0;
  uint32_t shards = 1;
  uint64_t symbols = 0;

  bool operator==(const ShardMeta&) const = default;

  std::string describe() const {
    return "shard " + std::to_string(shard) + " of " + std::to_string(shards) + ", " +
           std::to_string(symbols) + " symbols";
  }
};

inline constexpr const char* kShardMetaFile = "shard.meta";

// nullopt if the file does not exist; `err` set (and nullopt) if it exists but
// is not a valid meta file.
inline std::optional<ShardMeta> read_shard_meta(const std::string& path, std::string& err) {
  err.clear();
  FILE* f = std::fopen(path.c_str(), "r");
  if (!f) return std::nullopt;
  ShardMeta m;
  char key[32];
  unsigned long long v = 0;
  bool version = false, shard = false, shards = false, symbols = false;
  while (std::fscanf(f, "%31s %llu", key, &v) == 2) {
    if (!std::strcmp(key, "exchange-shard-meta")) version = v == 1;
    else if (!std::strcmp(key, "shard")) m.shard = static_cast<uint32_t>(v), shard = true;
    else if (!std::strcmp(key, "shards")) m.shards = static_cast<uint32_t>(v), shards = true;
    else if (!std::strcmp(key, "symbols")) m.symbols = v, symbols = true;
  }
  std::fclose(f);
  if (!version || !shard || !shards || !symbols || m.shards == 0 || m.shard >= m.shards ||
      m.symbols == 0)
    err = path + " is not a valid shard meta file (version 1 with shard < shards and symbols > 0)";
  if (!err.empty()) return std::nullopt;
  return m;
}

// Writes atomically (temporary file, then rename). False on any I/O error.
inline bool write_shard_meta(const std::string& path, const ShardMeta& m) {
  const std::string tmp = path + ".tmp";
  FILE* f = std::fopen(tmp.c_str(), "w");
  if (!f) return false;
  const bool ok = std::fprintf(f, "exchange-shard-meta 1\nshard %u\nshards %u\nsymbols %llu\n",
                               m.shard, m.shards, static_cast<unsigned long long>(m.symbols)) > 0;
  if (std::fclose(f) != 0 || !ok) return false;
  return std::rename(tmp.c_str(), path.c_str()) == 0;
}

}  // namespace exchange
