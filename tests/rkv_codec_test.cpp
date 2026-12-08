// rkv codec: the golden frames vendored from storage-engine (fixtures/rkv/, the
// source commit in fixtures/rkv/SOURCE) encode to the same bytes and decode to the
// same fields; malformed input is refused without reading out of bounds.
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <fstream>
#include <new>
#include <memory>
#include <random>
#include <set>
#include <sstream>
#include <string>

#include "rkv/codec.h"
#include "rkv/json.h"

// Largest single allocation made on this thread while g_track is set (the Kvs
// reserve test). Every other allocation in the binary passes straight through.
namespace {
thread_local bool g_track = false;
thread_local std::size_t g_largest = 0;
}  // namespace

void* operator new(std::size_t n) {
  if (g_track && n > g_largest) g_largest = n;
  if (void* p = std::malloc(n != 0 ? n : 1)) return p;
  throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }

namespace {

using rkv::Bytes;
using rkv::json::Value;

Bytes unhex(const std::string& s) {
  Bytes out;
  for (std::size_t i = 0; i + 1 < s.size(); i += 2) {
    out.push_back(static_cast<std::uint8_t>(std::stoul(s.substr(i, 2), nullptr, 16)));
  }
  return out;
}

Value load_vectors() {
  std::ifstream f(std::string(EXCHANGE_FIXTURES) + "/rkv/protocol-vectors.json");
  std::stringstream ss;
  ss << f.rdbuf();
  std::string err;
  auto v = rkv::json::parse(ss.str(), &err);
  EXPECT_TRUE(v.has_value()) << err;
  return v.value_or(Value{});
}

// Reads the vector's fields into a message, recording which keys it used so a
// field this codec does not model makes the test fail (protocol drift).
struct FieldReader {
  const Value& f;
  std::set<std::string> used;

  const Value& at(const std::string& k) {
    used.insert(k);
    const Value* v = f.get(k);
    if (v == nullptr) {
      ADD_FAILURE() << "missing field " << k;
      static const Value null;
      return null;
    }
    return *v;
  }
  bool has(const std::string& k) const { return f.get(k) != nullptr; }
  std::uint64_t u64(const std::string& k) { return at(k).as_u64().value_or(~0ULL); }
  Bytes bytes(const std::string& k) { return hexobj(at(k)); }
  static Bytes hexobj(const Value& v) {
    const Value* h = v.get("hex");
    EXPECT_NE(h, nullptr);
    return h ? unhex(h->text) : Bytes{};
  }
  std::string str_or_empty(const std::string& k) {
    const Value& v = at(k);
    return v.is_null() ? std::string{} : v.text;
  }
  void expect_all_used() const {
    for (const auto& [k, _] : f.members) EXPECT_TRUE(used.count(k)) << "unmodelled field " << k;
  }
};

rkv::Message expected(const std::string& name, const std::string& dir, const Value& fields) {
  FieldReader r{fields, {}};
  rkv::Message m;
  if (dir == "either") {
    m = rkv::Hello{r.u64("cluster")};
  } else if (dir == "request") {
    rkv::Request q;
    q.id = r.u64("id");
    if (r.has("limit")) {
      q.kind = rkv::Scan{r.bytes("start"), r.bytes("end"), r.u64("limit")};
    } else if (r.has("value")) {
      q.kind = rkv::Put{r.bytes("key"), r.bytes("value")};
    } else if (name.rfind("delete", 0) == 0) {
      q.kind = rkv::Delete{r.bytes("key")};
    } else {
      q.kind = rkv::Get{r.bytes("key")};
    }
    if (r.has("session")) {
      const Value& s = r.at("session");
      EXPECT_EQ(s.items.size(), 2u);
      if (s.items.size() == 2) {
        q.session = rkv::Session{s.items[0].as_u64().value(), s.items[1].as_u64().value()};
      }
    }
    m = q;
  } else {
    EXPECT_EQ(dir, "response");
    rkv::Response s;
    s.id = r.u64("id");
    if (r.has("value")) {
      const Value& v = r.at("value");
      s.body = v.is_null() ? rkv::Value{} : rkv::Value{FieldReader::hexobj(v)};
    } else if (r.has("kvs")) {
      rkv::Kvs k;
      for (const Value& p : r.at("kvs").items) {
        k.kvs.emplace_back(FieldReader::hexobj(p.items.at(0)), FieldReader::hexobj(p.items.at(1)));
      }
      s.body = k;
    } else if (r.has("hint")) {
      s.body = rkv::NotLeader{r.str_or_empty("hint")};
    } else if (r.has("message")) {
      s.body = rkv::Error{r.at("message").text};
    } else if (r.has("shard")) {
      rkv::WrongShard w{r.u64("shard"), r.bytes("start"), r.bytes("end"), {}};
      for (const Value& a : r.at("addrs").items) w.addrs.push_back(a.text);
      s.body = w;
    } else if (r.has("into")) {
      s.body = rkv::Frozen{r.u64("into")};
    } else if (name == "timeout") {
      s.body = rkv::Timeout{};
    } else {
      EXPECT_EQ(name, "ok");
      s.body = rkv::Ok{};
    }
    m = s;
  }
  r.expect_all_used();
  return m;
}

TEST(RkvCodec, GoldenFramesEncodeAndDecode) {
  const Value doc = load_vectors();
  const Value* frames = doc.get("frames");
  ASSERT_NE(frames, nullptr);
  ASSERT_EQ(frames->items.size(), 21u) << "vector count changed: re-vendor and re-check";
  std::set<std::size_t> bodies;
  std::set<std::size_t> kinds;
  int sessions = 0;
  for (const Value& fr : frames->items) {
    const std::string name = fr.get("name")->text;
    SCOPED_TRACE(name);
    const Bytes want = unhex(fr.get("frame_hex")->text);
    const rkv::Message m = expected(name, fr.get("direction")->text, *fr.get("fields"));
    auto enc = rkv::encode(m);
    ASSERT_TRUE(enc) << enc.error;
    EXPECT_EQ(*enc.value, want);
    auto dec = rkv::decode(want);
    ASSERT_TRUE(dec) << dec.error;
    EXPECT_TRUE(*dec.value == m);
    if (auto* s = std::get_if<rkv::Response>(&m)) bodies.insert(s->body.index());
    if (auto* q = std::get_if<rkv::Request>(&m)) {
      EXPECT_EQ(rkv::request_frame_len(*q), want.size() - 4) << "length without encoding";
      kinds.insert(q->kind.index());
      sessions += q->session.has_value();
    }
  }
  EXPECT_EQ(bodies.size(), std::variant_size_v<rkv::ResponseBody>) << "every body 0..7, 9 has a vector";
  EXPECT_EQ(kinds.size(), std::variant_size_v<rkv::RequestKind>);
  EXPECT_EQ(sessions, 3);
}

// Every proper prefix of every golden frame is refused, and so is one extra byte.
TEST(RkvCodec, TruncatedAndPaddedFramesAreRefused) {
  const Value doc = load_vectors();
  for (const Value& fr : doc.get("frames")->items) {
    const Bytes full = unhex(fr.get("frame_hex")->text);
    for (std::size_t n = 0; n < full.size(); ++n) {
      EXPECT_FALSE(rkv::decode(rkv::ByteSpan(full.data(), n))) << fr.get("name")->text << " " << n;
    }
    Bytes padded = full;
    padded.push_back(0);
    EXPECT_FALSE(rkv::decode(padded));
    // The payload alone with one byte cut: the decoder reports, never overreads.
    Bytes body(full.begin() + 4, full.end() - 1);
    EXPECT_FALSE(rkv::decode_body(body)) << fr.get("name")->text;
  }
}

TEST(RkvCodec, VarintLimits) {
  for (std::uint64_t v : {0ULL, 1ULL, 127ULL, 128ULL, 300ULL, (1ULL << 63), ~0ULL}) {
    Bytes b;
    rkv::put_varint(b, v);
    rkv::Reader r(b);
    std::uint64_t got = 0;
    ASSERT_TRUE(r.varint(got));
    EXPECT_EQ(got, v);
    EXPECT_TRUE(r.done());
  }
  Bytes max;
  rkv::put_varint(max, ~0ULL);
  EXPECT_EQ(max.size(), 10u);
  EXPECT_EQ(max.back(), 0x01);
  Bytes over = max;
  over.back() = 0x02;  // bit 64
  std::uint64_t v = 0;
  EXPECT_FALSE(rkv::Reader(over).varint(v));
  Bytes eleven(10, 0x80);
  eleven.push_back(0x00);
  EXPECT_FALSE(rkv::Reader(eleven).varint(v));
  Bytes unterminated{0x80, 0x80};
  EXPECT_FALSE(rkv::Reader(unterminated).varint(v));
}

TEST(RkvCodec, FrameLengthLimits) {
  auto hdr = [](std::uint32_t n) {
    return Bytes{static_cast<std::uint8_t>(n), static_cast<std::uint8_t>(n >> 8),
                 static_cast<std::uint8_t>(n >> 16), static_cast<std::uint8_t>(n >> 24)};
  };
  EXPECT_FALSE(rkv::frame_body_len(hdr(0)));
  auto at_max = rkv::frame_body_len(hdr(static_cast<std::uint32_t>(rkv::kMaxFrame)));
  ASSERT_TRUE(at_max);
  EXPECT_EQ(*at_max.value, rkv::kMaxFrame);
  EXPECT_FALSE(rkv::frame_body_len(hdr(static_cast<std::uint32_t>(rkv::kMaxFrame + 1))));
  EXPECT_FALSE(rkv::frame_body_len(hdr(0xffffffffu)));
  EXPECT_FALSE(rkv::frame_body_len(Bytes{1, 0, 0}));
  // A header that promises more than the buffer holds.
  Bytes f = hdr(100);
  f.push_back(rkv::kTagResponse);
  EXPECT_FALSE(rkv::decode(f));
}

TEST(RkvCodec, MalformedPayloadsAreRefused) {
  auto resp = [](Bytes payload) { return rkv::decode_response(payload); };
  // A Kvs count far beyond the payload: refused before any allocation.
  EXPECT_FALSE(resp({1, 3, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}));
  EXPECT_FALSE(resp({1, 3, 2, 1, 'a', 1, 'b'}));  // second pair missing
  // WrongShard address count beyond the payload.
  EXPECT_FALSE(resp({1, 7, 1, 0, 0, 0xff, 0xff, 0x03}));
  // A byte string whose length runs past the end.
  EXPECT_FALSE(resp({1, 2, 5, 'a', 'b'}));
  EXPECT_FALSE(resp({1, 8}));   // Status: admin, not supported
  EXPECT_FALSE(resp({1, 10}));  // Txn: not supported
  EXPECT_FALSE(resp({1, 11}));  // unknown
  EXPECT_FALSE(resp({1}));      // no body byte
  EXPECT_FALSE(resp({}));
  EXPECT_FALSE(resp({1, 0, 0}));  // Ok with a trailing byte

  auto req = [](Bytes payload) { return rkv::decode_request(payload); };
  EXPECT_FALSE(req({1, 5}));                    // Chaos: admin kind
  EXPECT_FALSE(req({1, 0}));                    // unknown kind
  EXPECT_FALSE(req({1, 1, 1, 'a', 1, 'b', 7}));  // session trailer with one varint
  EXPECT_FALSE(req({1, 1, 1, 'a', 1, 'b', 7, 1, 0}));  // trailer then garbage
  auto ok = req({1, 1, 1, 'a', 1, 'b', 7, 1});
  ASSERT_TRUE(ok);
  EXPECT_EQ(ok.value->session, (rkv::Session{7, 1}));

  EXPECT_FALSE(rkv::decode_hello(Bytes{}));
  EXPECT_FALSE(rkv::decode_hello(Bytes{0, 0}));
  EXPECT_FALSE(rkv::decode_body(Bytes{1, 0}));  // tag 1 is Raft traffic
  EXPECT_FALSE(rkv::decode_body(Bytes{}));
}

// Random bytes, and random corruptions of golden frames: decode returns (either
// way) without touching memory outside the input. Meaningful under ASan.
TEST(RkvCodec, RandomInputNeverOverreads) {
  std::mt19937_64 rng(42);
  const Value doc = load_vectors();
  std::vector<Bytes> seeds;
  for (const Value& fr : doc.get("frames")->items) seeds.push_back(unhex(fr.get("frame_hex")->text));
  int decoded = 0;
  for (int i = 0; i < 20000; ++i) {
    Bytes b;
    if (i % 2 == 0) {
      b.resize(rng() % 40);
      for (auto& x : b) x = static_cast<std::uint8_t>(rng());
      if (b.size() >= 5) {  // a plausible header so the payload decoders run
        const std::size_t n = b.size() - 4;
        b[0] = static_cast<std::uint8_t>(n);
        b[1] = b[2] = b[3] = 0;
        b[4] = static_cast<std::uint8_t>(2 + rng() % 3);
      }
    } else {
      b = seeds[rng() % seeds.size()];
      const std::size_t flips = 1 + rng() % 3;
      for (std::size_t k = 0; k < flips; ++k) {
        b[4 + rng() % (b.size() - 4)] = static_cast<std::uint8_t>(rng());
      }
    }
    // Copy into an exact-size heap buffer so ASan sees any overread.
    std::unique_ptr<std::uint8_t[]> exact(new std::uint8_t[b.size() + (b.empty() ? 1 : 0)]);
    std::copy(b.begin(), b.end(), exact.get());
    decoded += static_cast<bool>(rkv::decode(rkv::ByteSpan(exact.get(), b.size())));
  }
  EXPECT_GT(decoded, 0);
}

TEST(RkvCodec, FrameLengthWithoutEncoding) {
  for (std::uint64_t v : {0ULL, 127ULL, 128ULL, 16383ULL, 16384ULL, ~0ULL}) {
    Bytes b;
    rkv::put_varint(b, v);
    EXPECT_EQ(rkv::varint_len(v), b.size()) << v;
  }
  const rkv::Request rs[] = {
      {~0ULL, rkv::Put{Bytes(200, 'k'), Bytes(20000, 'v')}, rkv::Session{~0ULL, 300}},
      {5, rkv::Delete{Bytes(129, 'k')}, rkv::Session{1, 1}},
      {5, rkv::Get{Bytes{}}, std::nullopt},
      {5, rkv::Scan{Bytes(3, 'a'), Bytes(130, 'z'), 1ULL << 40}, std::nullopt},
  };
  for (const auto& r : rs) {
    auto f = rkv::encode(r);
    ASSERT_TRUE(f);
    EXPECT_EQ(rkv::request_frame_len(r), f.value->size() - 4);
  }
}

TEST(RkvCodec, SessionOnlyWhenSet) {
  rkv::Request q{9, rkv::Get{{'k'}}, std::nullopt};
  auto a = rkv::encode(q);
  q.session = rkv::Session{1, 2};
  auto b = rkv::encode(q);
  ASSERT_TRUE(a && b);
  EXPECT_EQ(b.value->size(), a.value->size() + 2);
}

// A Kvs count the payload can hold (two bytes a pair) reserves at most
// kMaxReserve pairs: 4 MiB of input claiming 2M pairs, whose first key is cut
// short, must not reserve 2M * sizeof(pair) (about 100 MB) before failing.
TEST(RkvCodec, KvsCountReservesAtMostTheCap) {
  constexpr std::uint64_t n = std::uint64_t{1} << 21;
  Bytes p;
  rkv::put_varint(p, 7);  // id
  p.push_back(3);         // Kvs
  rkv::put_varint(p, n);
  rkv::put_varint(p, 3 * n);  // the first key claims more than is left
  p.resize(p.size() + 2 * n - 4, 0);
  ASSERT_LE(n, (p.size() - 6) / 2) << "the count passes the payload check";
  g_largest = 0;
  g_track = true;
  auto r = rkv::decode_response(p);
  g_track = false;
  ASSERT_FALSE(r);
  EXPECT_NE(r.error.find("kvs"), std::string::npos) << r.error;
  EXPECT_LE(g_largest, rkv::kMaxReserve * sizeof(std::pair<Bytes, Bytes>));
  // A count within the cap still decodes in full.
  Bytes q;
  rkv::put_varint(q, 7);
  q.push_back(3);
  rkv::put_varint(q, 3000);
  q.resize(q.size() + 6000, 0);
  auto ok = rkv::decode_response(q);
  ASSERT_TRUE(ok) << ok.error;
  EXPECT_EQ(std::get<rkv::Kvs>(ok.value->body).kvs.size(), 3000u);
}

TEST(RkvJson, ParsesWhatTheDriverAndVectorsUse) {
  auto v = rkv::json::parse(
      R"({"op":"scan","start":"61","end":null,"limit":5,"big":18446744073709551615,"s":"a\"\\\u00e9\ud83d\ude00","arr":[[],{},true,false,-1.5e3]})");
  ASSERT_TRUE(v);
  EXPECT_EQ(v->get("op")->text, "scan");
  EXPECT_TRUE(v->get("end")->is_null());
  EXPECT_EQ(v->get("limit")->as_u64(), 5u);
  EXPECT_EQ(v->get("big")->as_u64(), ~0ULL);
  EXPECT_EQ(v->get("s")->text, "a\"\\\xc3\xa9\xf0\x9f\x98\x80");
  EXPECT_EQ(v->get("arr")->items.size(), 5u);
  EXPECT_FALSE(v->get("arr")->items[4].as_u64());
  EXPECT_EQ(v->get("missing"), nullptr);
  auto over = rkv::json::parse("18446744073709551616");
  ASSERT_TRUE(over);
  EXPECT_FALSE(over->as_u64());
}

TEST(RkvJson, RefusesMalformedInput) {
  for (const char* bad : {"", "{", "{\"a\"", "{\"a\":}", "[1,]", "[1 2]", "\"abc", "\"\\x\"",
                          "\"\\u12\"", "\"\\ud800\"", "nul", "01x", "-", "1.", "1e", "{} {}",
                          "{\"a\":1,}", "\"\x01\""}) {
    EXPECT_FALSE(rkv::json::parse(bad)) << bad;
  }
  EXPECT_FALSE(rkv::json::parse(std::string(100, '[') + std::string(100, ']')));
  EXPECT_EQ(rkv::json::quote("a\"b\\\n\x01"), "\"a\\\"b\\\\\\n\\u0001\"");
}

}  // namespace
