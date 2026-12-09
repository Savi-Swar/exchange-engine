// FIX 4.4 tag=value message: parse one framed message from a byte buffer and
// serialize one with correct BodyLength (9) and CheckSum (10).
//
// Only the framing lives here. Session semantics (sequence numbers, logon,
// heartbeats, resend) are in fix_session.h; order semantics are in the gateway.
#pragma once

#include <charconv>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace exchange::fix {

constexpr char kSoh = '\x01';
constexpr std::string_view kBeginString = "FIX.4.4";

// Tags used by the gateway. Named so the code reads like the spec.
namespace tag {
constexpr int BeginString = 8, BodyLength = 9, CheckSum = 10, MsgType = 35;
constexpr int SenderCompID = 49, TargetCompID = 56, MsgSeqNum = 34, SendingTime = 52;
constexpr int PossDupFlag = 43, OrigSendingTime = 122;
constexpr int Account = 1, AvgPx = 6, ClOrdID = 11, CumQty = 14, ExecID = 17, LastPx = 31;
constexpr int LastQty = 32, OrderID = 37, OrderQty = 38, OrdStatus = 39, OrdType = 40;
constexpr int OrigClOrdID = 41, Price = 44, Side = 54, Symbol = 55, Text = 58;
constexpr int TimeInForce = 59, LeavesQty = 151, ExecType = 150, OrdRejReason = 103;
constexpr int CxlRejReason = 102, CxlRejResponseTo = 434, TransactTime = 60;
constexpr int EncryptMethod = 98, HeartBtInt = 108, TestReqID = 112, ResetSeqNumFlag = 141;
constexpr int BeginSeqNo = 7, EndSeqNo = 16, NewSeqNo = 36, GapFillFlag = 123;
constexpr int RefSeqNum = 45, RefTagID = 371, RefMsgType = 372, SessionRejectReason = 373;
}  // namespace tag

namespace msg {
constexpr std::string_view Heartbeat = "0", TestRequest = "1", ResendRequest = "2", Reject = "3",
                           SequenceReset = "4", Logout = "5", Logon = "A", NewOrderSingle = "D",
                           ExecutionReport = "8", OrderCancelReject = "9", OrderCancelRequest = "F",
                           OrderCancelReplaceRequest = "G";
}  // namespace msg

struct Field {
  int tag;
  std::string value;
};

// Body fields in insertion order. BeginString/BodyLength/CheckSum are never
// stored; encode() derives them.
class Message {
 public:
  void set(int tag, std::string_view v) { fields_.push_back({tag, std::string(v)}); }
  template <typename I, typename = std::enable_if_t<std::is_integral_v<I> && !std::is_same_v<I, char>>>
  void set(int tag, I v) { fields_.push_back({tag, std::to_string(static_cast<int64_t>(v))}); }
  void set(int tag, char c) { fields_.push_back({tag, std::string(1, c)}); }
  // Replace the first occurrence or append.
  void put(int tag, std::string_view v) {
    for (auto& f : fields_)
      if (f.tag == tag) {
        f.value = v;
        return;
      }
    set(tag, v);
  }
  void put(int tag, int64_t v) { put(tag, std::string_view(std::to_string(v))); }
  void erase(int tag) {
    std::erase_if(fields_, [&](const Field& f) { return f.tag == tag; });
  }
  bool has(int tag) const { return get(tag) != nullptr; }
  const std::string* get(int tag) const {
    for (const auto& f : fields_)
      if (f.tag == tag) return &f.value;
    return nullptr;
  }
  std::string_view get_or(int tag, std::string_view def = "") const {
    const std::string* v = get(tag);
    return v ? std::string_view(*v) : def;
  }
  std::optional<int64_t> get_int(int tag) const {
    const std::string* v = get(tag);
    if (!v || v->empty()) return std::nullopt;
    int64_t out = 0;
    auto [p, ec] = std::from_chars(v->data(), v->data() + v->size(), out);
    if (ec != std::errc() || p != v->data() + v->size()) return std::nullopt;
    return out;
  }
  std::string_view type() const { return get_or(tag::MsgType); }
  const std::vector<Field>& fields() const { return fields_; }
  std::vector<Field>& fields() { return fields_; }
  bool empty() const { return fields_.empty(); }

  // Full wire form: 8=FIX.4.4|9=len|<fields>|10=sum|. The caller is responsible
  // for the header fields being first (the session layer does this).
  std::string encode() const {
    std::string body;
    for (const auto& f : fields_) {
      body += std::to_string(f.tag);
      body += '=';
      body += f.value;
      body += kSoh;
    }
    std::string out;
    out.reserve(body.size() + 32);
    out += "8=";
    out += kBeginString;
    out += kSoh;
    out += "9=";
    out += std::to_string(body.size());
    out += kSoh;
    out += body;
    unsigned sum = 0;
    for (char c : out) sum += static_cast<unsigned char>(c);
    char cs[4];
    std::snprintf(cs, sizeof cs, "%03u", sum % 256);
    out += "10=";
    out += cs;
    out += kSoh;
    return out;
  }

 private:
  std::vector<Field> fields_;
};

enum class ParseStatus { Ok, Incomplete, Malformed };

// Parse one message from the front of buf. On Ok, consumed is the number of
// bytes used and out holds the body fields (8, 9 and 10 stripped). Malformed
// covers a bad BeginString, a non-numeric BodyLength, a missing or wrong
// CheckSum, or a field without '='. It also covers a BodyLength over `max_body`,
// decided from the header alone: a reader that passes a limit never has to buffer
// the body of a message it will refuse (a peer declaring 1 MB is refused after
// its first bytes, not after the whole megabyte arrives).
inline ParseStatus parse(std::string_view buf, Message& out, size_t& consumed,
                         std::string* error = nullptr,
                         size_t max_body = std::numeric_limits<size_t>::max()) {
  auto fail = [&](const char* why) {
    if (error) *error = why;
    return ParseStatus::Malformed;
  };
  consumed = 0;
  const std::string_view head = "8=FIX.4.4\x01" "9=";
  if (buf.size() < head.size()) return ParseStatus::Incomplete;
  if (buf.substr(0, head.size()) != head) return fail("bad BeginString");
  size_t p = head.size();
  // Every size_t has at most 20 digits: a longer BodyLength is no number, and
  // waiting for its SOH would buffer digits without end.
  constexpr size_t kMaxLenDigits = 20;
  size_t soh = buf.find(kSoh, p);
  if (soh == std::string_view::npos)
    return buf.size() - p > kMaxLenDigits ? fail("bad BodyLength") : ParseStatus::Incomplete;
  size_t body_len = 0;
  auto [ptr, ec] = std::from_chars(buf.data() + p, buf.data() + soh, body_len);
  if (ec != std::errc() || ptr != buf.data() + soh || soh == p) return fail("bad BodyLength");
  if (body_len > max_body) return fail("BodyLength over the limit");
  size_t body_begin = soh + 1;
  constexpr size_t kTrailer = 7;  // "10=xxx\x01"
  // A BodyLength near SIZE_MAX (20 digits pass the guard above) would wrap
  // body_begin + body_len + kTrailer to a small number, pass the size check
  // below, and make substr() throw: one header could end the process. No
  // buffer can hold such a message, so it is malformed, limit or not.
  if (body_len > std::numeric_limits<size_t>::max() - body_begin - kTrailer)
    return fail("bad BodyLength");
  size_t body_end = body_begin + body_len;
  if (buf.size() < body_end + kTrailer) return ParseStatus::Incomplete;
  std::string_view trailer = buf.substr(body_end, kTrailer);
  if (trailer.substr(0, 3) != "10=" || trailer[6] != kSoh) return fail("bad CheckSum framing");
  unsigned sum = 0;
  for (size_t i = 0; i < body_end; ++i) sum += static_cast<unsigned char>(buf[i]);
  unsigned want = 0;
  auto [p2, ec2] = std::from_chars(trailer.data() + 3, trailer.data() + 6, want);
  if (ec2 != std::errc() || p2 != trailer.data() + 6 || want != sum % 256)
    return fail("CheckSum mismatch");
  out = Message{};
  size_t i = body_begin;
  while (i < body_end) {
    size_t eq = buf.find('=', i);
    size_t end = buf.find(kSoh, i);
    if (eq == std::string_view::npos || end == std::string_view::npos || eq > end || end >= body_end + 1)
      return fail("field without '=' or SOH");
    int tag = 0;
    auto [p3, ec3] = std::from_chars(buf.data() + i, buf.data() + eq, tag);
    if (ec3 != std::errc() || p3 != buf.data() + eq || tag <= 0) return fail("bad tag");
    out.set(tag, buf.substr(eq + 1, end - eq - 1));
    i = end + 1;
  }
  if (i != body_end) return fail("BodyLength does not end on a field boundary");
  consumed = body_end + kTrailer;
  return ParseStatus::Ok;
}

// "YYYYMMDD-HH:MM:SS.sss" from milliseconds since the Unix epoch (UTC).
inline std::string utc_timestamp(int64_t unix_ms) {
  int64_t secs = unix_ms / 1000;
  int ms = static_cast<int>(unix_ms % 1000);
  int64_t days = secs / 86400;
  int64_t rem = secs % 86400;
  // Civil-from-days (Howard Hinnant's algorithm).
  int64_t z = days + 719468;
  int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  int64_t doe = z - era * 146097;
  int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  int64_t y = yoe + era * 400;
  int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  int64_t mp = (5 * doy + 2) / 153;
  int64_t d = doy - (153 * mp + 2) / 5 + 1;
  int64_t m = mp < 10 ? mp + 3 : mp - 9;
  if (m <= 2) ++y;
  char buf[128];  // generous so GCC can prove no truncation
  std::snprintf(buf, sizeof buf, "%04lld%02d%02d-%02d:%02d:%02d.%03d", static_cast<long long>(y),
                static_cast<int>(m), static_cast<int>(d), static_cast<int>(rem / 3600),
                static_cast<int>(rem % 3600 / 60), static_cast<int>(rem % 60), ms);
  return buf;
}

}  // namespace exchange::fix
