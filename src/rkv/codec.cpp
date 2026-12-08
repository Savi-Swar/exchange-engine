#include "rkv/codec.h"

#include <algorithm>
#include <type_traits>

namespace rkv {

void put_varint(Bytes& out, std::uint64_t v) {
  while (v >= 0x80) {
    out.push_back(static_cast<std::uint8_t>((v & 0x7f) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<std::uint8_t>(v));
}

void put_bytes(Bytes& out, ByteSpan b) {
  put_varint(out, b.size());
  out.insert(out.end(), b.begin(), b.end());
}

void put_bytes(Bytes& out, const std::string& s) {
  put_varint(out, s.size());
  out.insert(out.end(), s.begin(), s.end());
}

bool Reader::varint(std::uint64_t& v) {
  v = 0;
  for (unsigned shift = 0; shift < 64; shift += 7) {
    if (pos_ >= b_.size()) return false;
    const std::uint8_t byte = b_[pos_++];
    // The tenth byte holds bit 63 only; anything more overflows a u64.
    if (shift == 63 && (byte & 0x7e) != 0) return false;
    v |= static_cast<std::uint64_t>(byte & 0x7f) << shift;
    if ((byte & 0x80) == 0) return true;
  }
  return false;  // an 11th byte would be needed
}

bool Reader::u8(std::uint8_t& v) {
  if (pos_ >= b_.size()) return false;
  v = b_[pos_++];
  return true;
}

bool Reader::bytes(Bytes& v) {
  std::uint64_t n = 0;
  if (!varint(n) || n > remaining()) return false;
  const auto len = static_cast<std::size_t>(n);
  v.assign(b_.begin() + static_cast<std::ptrdiff_t>(pos_),
           b_.begin() + static_cast<std::ptrdiff_t>(pos_ + len));
  pos_ += len;
  return true;
}

bool Reader::string(std::string& v) {
  std::uint64_t n = 0;
  if (!varint(n) || n > remaining()) return false;
  const auto len = static_cast<std::size_t>(n);
  v.assign(reinterpret_cast<const char*>(b_.data() + pos_), len);
  pos_ += len;
  return true;
}

namespace {

constexpr std::uint8_t kKindPut = 1, kKindDelete = 2, kKindGet = 3, kKindScan = 4;
constexpr std::uint8_t kBodyOk = 0, kBodyAbsent = 1, kBodyValue = 2, kBodyKvs = 3,
                       kBodyNotLeader = 4, kBodyTimeout = 5, kBodyError = 6, kBodyWrongShard = 7,
                       kBodyStatus = 8, kBodyFrozen = 9, kBodyTxn = 10;

}  // namespace

std::size_t varint_len(std::uint64_t v) {
  std::size_t n = 1;
  while (v >= 0x80) {
    v >>= 7;
    ++n;
  }
  return n;
}

std::size_t request_frame_len(const Request& r) {
  auto bytes_len = [](const Bytes& b) { return varint_len(b.size()) + b.size(); };
  std::size_t n = 1 + varint_len(r.id) + 1;  // tag, id, kind
  std::visit(
      [&](const auto& k) {
        using K = std::decay_t<decltype(k)>;
        if constexpr (std::is_same_v<K, Put>) {
          n += bytes_len(k.key) + bytes_len(k.value);
        } else if constexpr (std::is_same_v<K, Scan>) {
          n += bytes_len(k.start) + bytes_len(k.end) + varint_len(k.limit);
        } else {
          n += bytes_len(k.key);
        }
      },
      r.kind);
  if (r.session) n += varint_len(r.session->id) + varint_len(r.session->seq);
  return n;
}

Bytes encode_payload(const Hello& h) {
  Bytes out;
  put_varint(out, h.cluster);
  return out;
}

Bytes encode_payload(const Request& r) {
  Bytes out;
  put_varint(out, r.id);
  std::visit(
      [&](const auto& k) {
        using K = std::decay_t<decltype(k)>;
        if constexpr (std::is_same_v<K, Put>) {
          out.push_back(kKindPut);
          put_bytes(out, k.key);
          put_bytes(out, k.value);
        } else if constexpr (std::is_same_v<K, Delete>) {
          out.push_back(kKindDelete);
          put_bytes(out, k.key);
        } else if constexpr (std::is_same_v<K, Get>) {
          out.push_back(kKindGet);
          put_bytes(out, k.key);
        } else {
          out.push_back(kKindScan);
          put_bytes(out, k.start);
          put_bytes(out, k.end);
          put_varint(out, k.limit);
        }
      },
      r.kind);
  if (r.session) {
    put_varint(out, r.session->id);
    put_varint(out, r.session->seq);
  }
  return out;
}

Bytes encode_payload(const Response& r) {
  Bytes out;
  put_varint(out, r.id);
  std::visit(
      [&](const auto& b) {
        using B = std::decay_t<decltype(b)>;
        if constexpr (std::is_same_v<B, Ok>) {
          out.push_back(kBodyOk);
        } else if constexpr (std::is_same_v<B, Value>) {
          if (b.value) {
            out.push_back(kBodyValue);
            put_bytes(out, *b.value);
          } else {
            out.push_back(kBodyAbsent);
          }
        } else if constexpr (std::is_same_v<B, Kvs>) {
          out.push_back(kBodyKvs);
          put_varint(out, b.kvs.size());
          for (const auto& [k, v] : b.kvs) {
            put_bytes(out, k);
            put_bytes(out, v);
          }
        } else if constexpr (std::is_same_v<B, NotLeader>) {
          out.push_back(kBodyNotLeader);
          put_bytes(out, b.hint);
        } else if constexpr (std::is_same_v<B, Timeout>) {
          out.push_back(kBodyTimeout);
        } else if constexpr (std::is_same_v<B, Error>) {
          out.push_back(kBodyError);
          put_bytes(out, b.message);
        } else if constexpr (std::is_same_v<B, WrongShard>) {
          out.push_back(kBodyWrongShard);
          put_varint(out, b.shard);
          put_bytes(out, b.start);
          put_bytes(out, b.end);
          put_varint(out, b.addrs.size());
          for (const auto& a : b.addrs) put_bytes(out, a);
        } else {
          out.push_back(kBodyFrozen);
          put_varint(out, b.into);
        }
      },
      r.body);
  return out;
}

Result<Hello> decode_hello(ByteSpan payload) {
  Reader rd(payload);
  Hello h;
  if (!rd.varint(h.cluster)) return Result<Hello>::fail("hello: bad cluster id");
  if (!rd.done()) return Result<Hello>::fail("hello: trailing bytes");
  return Result<Hello>::ok(h);
}

Result<Request> decode_request(ByteSpan payload) {
  using R = Result<Request>;
  Reader rd(payload);
  Request r;
  std::uint8_t kind = 0;
  if (!rd.varint(r.id)) return R::fail("request: bad id");
  if (!rd.u8(kind)) return R::fail("request: missing kind");
  switch (kind) {
    case kKindPut: {
      Put p;
      if (!rd.bytes(p.key) || !rd.bytes(p.value)) return R::fail("put: truncated");
      r.kind = std::move(p);
      break;
    }
    case kKindDelete: {
      Delete d;
      if (!rd.bytes(d.key)) return R::fail("delete: truncated");
      r.kind = std::move(d);
      break;
    }
    case kKindGet: {
      Get g;
      if (!rd.bytes(g.key)) return R::fail("get: truncated");
      r.kind = std::move(g);
      break;
    }
    case kKindScan: {
      Scan s;
      if (!rd.bytes(s.start) || !rd.bytes(s.end) || !rd.varint(s.limit)) {
        return R::fail("scan: truncated");
      }
      r.kind = std::move(s);
      break;
    }
    default:
      return R::fail("request: unsupported kind " + std::to_string(kind));
  }
  // The trailer is optional: either nothing follows, or exactly two varints.
  // Like the reference decoder, any request kind may carry one.
  if (!rd.done()) {
    Session s;
    if (!rd.varint(s.id) || !rd.varint(s.seq)) return R::fail("request: bad session trailer");
    r.session = s;
  }
  if (!rd.done()) return R::fail("request: trailing bytes");
  return R::ok(std::move(r));
}

Result<Response> decode_response(ByteSpan payload) {
  using R = Result<Response>;
  Reader rd(payload);
  Response r;
  std::uint8_t body = 0;
  if (!rd.varint(r.id)) return R::fail("response: bad id");
  if (!rd.u8(body)) return R::fail("response: missing body");
  switch (body) {
    case kBodyOk:
      r.body = Ok{};
      break;
    case kBodyAbsent:
      r.body = Value{};
      break;
    case kBodyValue: {
      Bytes v;
      if (!rd.bytes(v)) return R::fail("value: truncated");
      r.body = Value{std::move(v)};
      break;
    }
    case kBodyKvs: {
      std::uint64_t n = 0;
      if (!rd.varint(n)) return R::fail("kvs: bad count");
      // Each pair takes at least two bytes: a count the input cannot hold is
      // refused. An empty pair is 2 bytes on the wire but 48 in memory, so the
      // count reserves at most kMaxReserve pairs; more grow as they decode.
      if (n > rd.remaining() / 2) return R::fail("kvs: count exceeds the payload");
      Kvs k;
      k.kvs.reserve(static_cast<std::size_t>(std::min<std::uint64_t>(n, kMaxReserve)));
      for (std::uint64_t i = 0; i < n; ++i) {
        Bytes key, val;
        if (!rd.bytes(key) || !rd.bytes(val)) return R::fail("kvs: truncated");
        k.kvs.emplace_back(std::move(key), std::move(val));
      }
      r.body = std::move(k);
      break;
    }
    case kBodyNotLeader: {
      NotLeader nl;
      if (!rd.string(nl.hint)) return R::fail("not leader: truncated");
      r.body = std::move(nl);
      break;
    }
    case kBodyTimeout:
      r.body = Timeout{};
      break;
    case kBodyError: {
      Error e;
      if (!rd.string(e.message)) return R::fail("error: truncated");
      r.body = std::move(e);
      break;
    }
    case kBodyWrongShard: {
      WrongShard w;
      std::uint64_t n = 0;
      if (!rd.varint(w.shard) || !rd.bytes(w.start) || !rd.bytes(w.end) || !rd.varint(n)) {
        return R::fail("wrong shard: truncated");
      }
      if (n > rd.remaining()) return R::fail("wrong shard: count exceeds the payload");
      for (std::uint64_t i = 0; i < n; ++i) {
        std::string a;
        if (!rd.string(a)) return R::fail("wrong shard: truncated address");
        w.addrs.push_back(std::move(a));
      }
      r.body = std::move(w);
      break;
    }
    case kBodyFrozen: {
      Frozen f;
      if (!rd.varint(f.into)) return R::fail("frozen: truncated");
      r.body = f;
      break;
    }
    case kBodyStatus:
    case kBodyTxn:
      return R::fail("response: admin/transaction body " + std::to_string(body) +
                     " is not supported");
    default:
      return R::fail("response: unknown body " + std::to_string(body));
  }
  if (!rd.done()) return R::fail("response: trailing bytes");
  return R::ok(std::move(r));
}

Result<Bytes> encode_frame(std::uint8_t tag, ByteSpan payload) {
  const std::size_t len = payload.size() + 1;
  if (len > kMaxFrame) return Result<Bytes>::fail("frame too long");
  Bytes out;
  out.reserve(4 + len);
  for (unsigned i = 0; i < 4; ++i) out.push_back(static_cast<std::uint8_t>(len >> (8 * i)));
  out.push_back(tag);
  out.insert(out.end(), payload.begin(), payload.end());
  return Result<Bytes>::ok(std::move(out));
}

Result<Bytes> encode(const Message& m) {
  return std::visit(
      [](const auto& x) {
        using X = std::decay_t<decltype(x)>;
        std::uint8_t tag = kTagHello;
        if constexpr (std::is_same_v<X, Request>) tag = kTagRequest;
        if constexpr (std::is_same_v<X, Response>) tag = kTagResponse;
        return encode_frame(tag, encode_payload(x));
      },
      m);
}

Result<std::size_t> frame_body_len(ByteSpan header4) {
  using R = Result<std::size_t>;
  if (header4.size() < 4) return R::fail("frame: short header");
  std::size_t len = 0;
  for (unsigned i = 0; i < 4; ++i) len |= static_cast<std::size_t>(header4[i]) << (8 * i);
  if (len == 0) return R::fail("frame: zero length");
  if (len > kMaxFrame) return R::fail("frame: longer than 256 MiB");
  return R::ok(len);
}

Result<Message> decode_body(ByteSpan body) {
  using R = Result<Message>;
  if (body.empty()) return R::fail("frame: missing tag");
  const ByteSpan payload = body.subspan(1);
  switch (body[0]) {
    case kTagHello: {
      auto h = decode_hello(payload);
      return h ? R::ok(*h.value) : R::fail(h.error);
    }
    case kTagRequest: {
      auto q = decode_request(payload);
      return q ? R::ok(std::move(*q.value)) : R::fail(q.error);
    }
    case kTagResponse: {
      auto s = decode_response(payload);
      return s ? R::ok(std::move(*s.value)) : R::fail(s.error);
    }
    default:
      return R::fail("frame: unsupported tag " + std::to_string(body[0]));
  }
}

Result<Message> decode(ByteSpan frame) {
  using R = Result<Message>;
  auto len = frame_body_len(frame);
  if (!len) return R::fail(len.error);
  if (frame.size() - 4 < *len.value) return R::fail("frame: truncated");
  if (frame.size() - 4 > *len.value) return R::fail("frame: trailing bytes");
  return decode_body(frame.subspan(4));
}

const char* body_name(const ResponseBody& b) {
  static constexpr const char* kNames[] = {"Ok",      "Value", "Kvs",        "NotLeader",
                                           "Timeout", "Error", "WrongShard", "Frozen"};
  return kNames[b.index()];
}

}  // namespace rkv
