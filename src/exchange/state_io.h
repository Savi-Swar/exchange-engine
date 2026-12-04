// Byte encoding for state images (Raft snapshots of a shard's state machine).
// Fixed-width little-endian integers; the reader fails closed: any short read
// sets ok() false and every later read returns zero.
#pragma once

#include <cstdint>
#include <cstring>
#include <string>
#include <type_traits>

namespace exchange {

class StateWriter {
 public:
  template <class T>
  void put(T v) {
    static_assert(std::is_integral_v<T> || std::is_enum_v<T>);
    using U = std::conditional_t<std::is_enum_v<T>, std::underlying_type<T>, std::type_identity<T>>;
    auto u = static_cast<std::make_unsigned_t<typename U::type>>(v);
    for (size_t i = 0; i < sizeof u; ++i) out_.push_back(static_cast<char>((u >> (8 * i)) & 0xFF));
  }
  void bytes(const std::string& s) {
    put<uint64_t>(s.size());
    out_ += s;
  }
  std::string take() { return std::move(out_); }
  size_t size() const { return out_.size(); }

 private:
  std::string out_;
};

class StateReader {
 public:
  explicit StateReader(const std::string& s) : p_(s.data()), end_(s.data() + s.size()) {}

  template <class T>
  T get() {
    static_assert(std::is_integral_v<T> || std::is_enum_v<T>);
    using U = std::conditional_t<std::is_enum_v<T>, std::underlying_type<T>, std::type_identity<T>>;
    using UU = std::make_unsigned_t<typename U::type>;
    if (!ok_ || static_cast<size_t>(end_ - p_) < sizeof(UU)) {
      ok_ = false;
      return T{};
    }
    UU u = 0;
    for (size_t i = 0; i < sizeof u; ++i)
      u = static_cast<UU>(u | (static_cast<UU>(static_cast<unsigned char>(p_[i])) << (8 * i)));
    p_ += sizeof u;
    return static_cast<T>(u);
  }
  std::string bytes() {
    auto n = get<uint64_t>();
    if (!ok_ || static_cast<uint64_t>(end_ - p_) < n) {
      ok_ = false;
      return {};
    }
    std::string s(p_, static_cast<size_t>(n));
    p_ += n;
    return s;
  }
  // A count about to drive a loop: refuse one larger than the bytes left could hold.
  uint64_t count(size_t min_item_bytes) {
    auto n = get<uint64_t>();
    if (min_item_bytes && n > static_cast<uint64_t>(end_ - p_) / min_item_bytes) ok_ = false;
    return ok_ ? n : 0;
  }
  bool ok() const { return ok_; }
  bool done() const { return p_ == end_; }

 private:
  const char* p_;
  const char* end_;
  bool ok_ = true;
};

}  // namespace exchange
