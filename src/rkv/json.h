// A small JSON reader for the conformance driver's input lines and the golden
// protocol vectors (no dependency beyond the standard library). Numbers keep
// their source text so a u64 above 2^53 reads back exactly. Parsing is total:
// malformed input returns nullopt and an error, never throws or reads past the end.
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace rkv::json {

struct Value {
  enum class Type { Null, Bool, Number, String, Array, Object };
  Type type = Type::Null;
  bool boolean = false;
  std::string text;  // String: the decoded string; Number: the source text
  std::vector<Value> items;
  std::vector<std::pair<std::string, Value>> members;

  bool is_null() const { return type == Type::Null; }
  // Members by key (first match); a missing key or a non-object yields nullptr.
  const Value* get(std::string_view key) const;
  // The number as an unsigned integer; nullopt for a negative, fractional or
  // out-of-range number, or a non-number.
  std::optional<std::uint64_t> as_u64() const;
};

// One JSON document; trailing whitespace is allowed, anything else is an error.
// Nesting deeper than 64 levels is refused.
std::optional<Value> parse(std::string_view s, std::string* error = nullptr);

// A JSON string literal (with quotes) for `s`; bytes >= 0x80 pass through.
std::string quote(std::string_view s);

}  // namespace rkv::json
