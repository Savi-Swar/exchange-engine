// The auction exchange's append-only log (`<log-dir>/auctions.bin`): one 'R'
// record per registered advertiser, one 'A' record per auction with the bids it
// saw, in the order the auction saw them. `auction_loadgen --verify-log` replays it.
//
//   'R' u32 advertiser, i64 daily budget (micros)
//   'A' u64 seq, i64 reserve, u32 n, n x (u32 advertiser, i64 amount),
//       u8 sold, u32 winner, i64 clearing price
//
// Fields are packed, little-endian, as stored. Each record is built in a local
// buffer and written with one call (until 2026-12-17 every field was its own
// write; the bytes are the same).
#pragma once

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "auction/auction.h"

namespace auction {

class AuctionLog {
 public:
  AuctionLog() = default;
  // Opens `path` for writing, truncating it. An empty path disables the log.
  explicit AuctionLog(const std::string& path) { open(path); }
  bool open(const std::string& path) {
    if (path.empty()) return false;
    buf_ = std::make_unique<char[]>(kFileBuffer);
    f_.rdbuf()->pubsetbuf(buf_.get(), kFileBuffer);
    f_.open(path, std::ios::binary | std::ios::trunc);
    if (!f_) std::fprintf(stderr, "auction log: cannot open %s\n", path.c_str());
    return static_cast<bool>(f_);
  }
  bool enabled() const { return f_.is_open(); }

  void reg(AdvertiserId id, Micros budget) {
    if (!f_.is_open()) return;
    rec_.clear();
    put('R');
    put(id);
    put(budget);
    f_.write(rec_.data(), static_cast<std::streamsize>(rec_.size()));
  }
  void auction(uint64_t seq, Micros reserve, const std::vector<Bid>& bids, const AuctionResult& r) {
    if (!f_.is_open()) return;
    rec_.clear();
    put('A');
    put(seq);
    put(reserve);
    put(static_cast<uint32_t>(bids.size()));
    for (const auto& b : bids) {
      put(b.advertiser);
      put(b.amount);
    }
    put(static_cast<uint8_t>(r.sold ? 1 : 0));
    put(r.winner);
    put(r.clearing_price);
    f_.write(rec_.data(), static_cast<std::streamsize>(rec_.size()));
  }
  void flush() {
    if (f_.is_open()) f_.flush();
  }

 private:
  static constexpr size_t kFileBuffer = 1 << 20;
  template <class T>
  void put(const T& v) {
    const size_t at = rec_.size();
    rec_.resize(at + sizeof v);
    std::memcpy(rec_.data() + at, &v, sizeof v);
  }
  std::unique_ptr<char[]> buf_;  // set before open(): the filebuf's buffer
  std::ofstream f_;
  std::vector<char> rec_;
};

}  // namespace auction
