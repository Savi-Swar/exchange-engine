// Load an ITCH file into memory: plain bytes as they are, gzip (one or more
// members) decompressed with zlib when the build has it (ITCH_HAVE_ZLIB). The
// handler then parses from memory, so timed loops measure parsing and books,
// not the disk or the decompressor.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#ifdef ITCH_HAVE_ZLIB
#include <zlib.h>
#endif

namespace itch {

inline bool read_file(const std::string& path, std::vector<uint8_t>& out, std::string& err) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) {
    err = path + ": cannot open";
    return false;
  }
  out.clear();
  uint8_t chunk[1 << 16];
  size_t k;
  while ((k = std::fread(chunk, 1, sizeof chunk, f)) > 0) out.insert(out.end(), chunk, chunk + k);
  const bool bad = std::ferror(f) != 0;
  std::fclose(f);
  if (bad) err = path + ": read error";
  return !bad;
}

inline bool is_gzip(const std::vector<uint8_t>& raw) {
  return raw.size() >= 2 && raw[0] == 0x1f && raw[1] == 0x8b;
}

// Decompress every gzip member of `raw` into `out`. False with `err` on damage
// or a truncated stream.
inline bool gunzip(const std::vector<uint8_t>& raw, std::vector<uint8_t>& out, std::string& err) {
#ifdef ITCH_HAVE_ZLIB
  out.clear();
  out.reserve(raw.size() * 3);
  size_t in_pos = 0;
  while (in_pos < raw.size()) {
    z_stream zs{};
    if (inflateInit2(&zs, 16 + MAX_WBITS) != Z_OK) {
      err = "inflateInit2 failed";
      return false;
    }
    int rc = Z_OK;
    while (rc != Z_STREAM_END) {
      if (out.capacity() - out.size() < (1u << 20)) out.reserve(out.capacity() * 2 + (1u << 20));
      const size_t old = out.size();
      const size_t room = out.capacity() - old;
      out.resize(old + room);
      const size_t avail_in = raw.size() - in_pos;
      zs.next_in = const_cast<Bytef*>(raw.data() + in_pos);
      zs.avail_in = static_cast<uInt>(avail_in > (1u << 30) ? (1u << 30) : avail_in);
      zs.next_out = out.data() + old;
      zs.avail_out = static_cast<uInt>(room > (1u << 30) ? (1u << 30) : room);
      const uInt in_before = zs.avail_in;
      const uInt out_before = zs.avail_out;
      rc = inflate(&zs, Z_NO_FLUSH);
      in_pos += in_before - zs.avail_in;
      out.resize(old + (out_before - zs.avail_out));
      if (rc != Z_OK && rc != Z_STREAM_END) {
        inflateEnd(&zs);
        err = rc == Z_BUF_ERROR ? "gzip stream ends early (file truncated?)"
                                : "gzip stream is damaged";
        return false;
      }
      if (rc == Z_OK && in_before == zs.avail_in && out_before == zs.avail_out) {
        inflateEnd(&zs);
        err = "gzip stream ends early (file truncated?)";
        return false;
      }
    }
    inflateEnd(&zs);
  }
  return true;
#else
  (void)raw;
  (void)out;
  err = "this build has no zlib: decompress the file first (gunzip -k)";
  return false;
#endif
}

// The file's bytes ready to parse: decompressed when it is gzip.
inline bool load(const std::string& path, std::vector<uint8_t>& out, std::string& err) {
  std::vector<uint8_t> raw;
  if (!read_file(path, raw, err)) return false;
  if (!is_gzip(raw)) {
    out.swap(raw);
    return true;
  }
  return gunzip(raw, out, err);
}

// Stream the file at `path` through `sink` without holding it whole: plain bytes as they
// are, gzip decompressed as it is read (every member; zlib checks each member's CRC-32
// and length at its end, and a damaged or truncated stream is an error). `sink(p, n)` is
// handed the bytes it left unconsumed last time followed by about `chunk` new ones, and
// returns how many it consumed from the front. On success `*left` is the count it never
// consumed (a partial message at the end of the file). For days too large to load twice
// over (D30); load() above stays the path for timed loops.
template <class Sink>
inline bool stream_file(const std::string& path, size_t chunk, Sink&& sink, size_t* left,
                        std::string& err) {
  FILE* f = std::fopen(path.c_str(), "rb");
  if (!f) {
    err = path + ": cannot open";
    return false;
  }
  std::vector<uint8_t> in(chunk);
  std::vector<uint8_t> pending;  // unconsumed bytes, then new ones
  auto give = [&](size_t old, size_t added) {
    pending.resize(old + added);
    const size_t used = sink(static_cast<const uint8_t*>(pending.data()), pending.size());
    pending.erase(pending.begin(), pending.begin() + static_cast<std::ptrdiff_t>(used));
  };
  size_t k = std::fread(in.data(), 1, in.size(), f);
  const bool gz = k >= 2 && in[0] == 0x1f && in[1] == 0x8b;
  bool ok = true;
  if (!gz) {
    while (k > 0) {
      const size_t old = pending.size();
      pending.resize(old + k);
      std::copy(in.begin(), in.begin() + static_cast<std::ptrdiff_t>(k),
                pending.begin() + static_cast<std::ptrdiff_t>(old));
      give(old, k);
      k = std::fread(in.data(), 1, in.size(), f);
    }
  } else {
#ifdef ITCH_HAVE_ZLIB
    z_stream zs{};
    if (inflateInit2(&zs, 16 + MAX_WBITS) != Z_OK) {
      err = "inflateInit2 failed";
      std::fclose(f);
      return false;
    }
    zs.next_in = in.data();
    zs.avail_in = static_cast<uInt>(k);
    bool ended = false;  // the last member ended and no input is left
    while (ok && !ended) {
      if (zs.avail_in == 0) {
        k = std::fread(in.data(), 1, in.size(), f);
        zs.next_in = in.data();
        zs.avail_in = static_cast<uInt>(k);
      }
      const size_t old = pending.size();
      pending.resize(old + chunk);
      zs.next_out = pending.data() + old;
      zs.avail_out = static_cast<uInt>(chunk);
      const uInt in_before = zs.avail_in;
      const int rc = inflate(&zs, Z_NO_FLUSH);
      const size_t got = chunk - zs.avail_out;
      if (rc != Z_OK && rc != Z_STREAM_END) {
        err = rc == Z_BUF_ERROR ? "gzip stream ends early (file truncated?)"
                                : "gzip stream is damaged";
        ok = false;
        break;
      }
      if (rc == Z_OK && got == 0 && in_before == 0) {  // no input left mid-member
        err = "gzip stream ends early (file truncated?)";
        ok = false;
        break;
      }
      give(old, got);
      if (rc == Z_STREAM_END) {
        if (zs.avail_in == 0) {
          k = std::fread(in.data(), 1, in.size(), f);
          zs.next_in = in.data();
          zs.avail_in = static_cast<uInt>(k);
        }
        if (zs.avail_in == 0) {
          ended = true;
        } else if (inflateReset(&zs) != Z_OK) {
          err = "inflateReset failed";
          ok = false;
        }
      }
    }
    inflateEnd(&zs);
#else
    err = "this build has no zlib: decompress the file first (gunzip -k)";
    ok = false;
#endif
  }
  if (ok && std::ferror(f) != 0) {
    err = path + ": read error";
    ok = false;
  }
  std::fclose(f);
  if (ok) *left = pending.size();
  return ok;
}

}  // namespace itch
