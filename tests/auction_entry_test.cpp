// EBA1 codec (src/auction/auction_entry.h): layouts, round trips, and the frames
// a server or client must refuse. No sockets: tools/tests/test_auction_binary.py
// drives the real server.
#include "auction/auction_entry.h"

#include <gtest/gtest.h>

#include <cstring>
#include <string>

namespace ae = exchange::auctionentry;

namespace {

ae::Request sample_request() {
  ae::Request r;
  r.bidfloor_micros = 250'000;
  r.tmax_ms = 80;
  r.placement = 7;
  r.site = 0x01020304;
  r.user = 99'999;
  r.w = 300;
  r.h = 250;
  r.client_tag = 0x1122334455667788ULL;
  return r;
}

ae::Response sample_response() {
  ae::Response r;
  r.seq = 1'234'567;
  r.clearing_price_micros = 812'345;
  r.winning_bid_micros = 1'500'000;
  r.winner = 17;
  r.bidders_asked = 20;
  r.bids_received = 13;
  r.bids_timed_out = 0;
  r.admitted = 12;
  r.sold = true;
  r.client_tag = 42;
  return r;
}

const unsigned char* bytes(const std::string& s) {
  return reinterpret_cast<const unsigned char*>(s.data());
}

template <class T>
T at(const std::string& s, size_t off) {
  T v;
  std::memcpy(&v, s.data() + off, sizeof v);
  return v;
}

template <class T>
void poke(std::string& s, size_t off, T v) {
  std::memcpy(s.data() + off, &v, sizeof v);
}

}  // namespace

TEST(AuctionEntry, RequestRoundTripsAndHasTheDocumentedLayout) {
  std::string f;
  ae::append_request(f, sample_request());
  ASSERT_EQ(f.size(), 48u);
  EXPECT_EQ(at<uint32_t>(f, 0), 44u);  // bytes after the length field
  EXPECT_EQ(at<uint16_t>(f, 4), 4u);
  EXPECT_EQ(at<uint16_t>(f, 6), 0u);
  EXPECT_EQ(at<uint64_t>(f, 8), 0x1122334455667788ULL);
  EXPECT_EQ(at<int64_t>(f, 16), 250'000);
  EXPECT_EQ(at<uint32_t>(f, 24), 80u);
  EXPECT_EQ(at<uint32_t>(f, 28), 7u);
  EXPECT_EQ(at<uint32_t>(f, 32), 0x01020304u);
  EXPECT_EQ(at<uint32_t>(f, 36), 99'999u);
  EXPECT_EQ(at<uint16_t>(f, 40), 300u);
  EXPECT_EQ(at<uint16_t>(f, 42), 250u);
  EXPECT_EQ(at<uint32_t>(f, 44), 0u);

  ae::Request r;
  size_t used = 0;
  ASSERT_EQ(ae::parse_request(bytes(f), f.size(), r, used), ae::Parse::Ok);
  EXPECT_EQ(used, 48u);
  const ae::Request s = sample_request();
  EXPECT_EQ(r.bidfloor_micros, s.bidfloor_micros);
  EXPECT_EQ(r.tmax_ms, s.tmax_ms);
  EXPECT_EQ(r.placement, s.placement);
  EXPECT_EQ(r.site, s.site);
  EXPECT_EQ(r.user, s.user);
  EXPECT_EQ(r.w, s.w);
  EXPECT_EQ(r.h, s.h);
  EXPECT_EQ(r.client_tag, s.client_tag);
  EXPECT_EQ(ae::Codec::trace_symbol(r), 7u);
}

TEST(AuctionEntry, EveryPrefixOfARequestNeedsMoreAndTwoParseInTurn) {
  std::string f;
  ae::append_request(f, sample_request());
  for (size_t n = 0; n < f.size(); ++n) {
    ae::Request r;
    size_t used = 0;
    EXPECT_EQ(ae::parse_request(bytes(f), n, r, used), ae::Parse::NeedMore) << n;
  }
  ae::Request second = sample_request();
  second.client_tag = 43;
  ae::append_request(f, second);
  ae::Request r;
  size_t used = 0;
  ASSERT_EQ(ae::Codec::parse(bytes(f), f.size(), r, used), ae::Parse::Ok);
  ASSERT_EQ(ae::Codec::parse(bytes(f) + used, f.size() - used, r, used), ae::Parse::Ok);
  EXPECT_EQ(r.client_tag, 43u);
}

TEST(AuctionEntry, MalformedRequestsAreRefused) {
  std::string good;
  ae::append_request(good, sample_request());
  auto refused = [](const std::string& f) {
    ae::Request r;
    size_t used = 0;
    return ae::parse_request(bytes(f), f.size(), r, used) == ae::Parse::Bad;
  };
  std::string f = good;
  poke<uint32_t>(f, 0, 45);  // wrong length: refused before the body arrives
  EXPECT_TRUE(refused(f.substr(0, 4)));
  f = good;
  poke<uint16_t>(f, 4, 1);  // an order-entry (EBO1) request type
  EXPECT_TRUE(refused(f));
  f = good;
  poke<uint16_t>(f, 4, 5);  // a response sent as a request
  EXPECT_TRUE(refused(f));
  f = good;
  poke<uint16_t>(f, 6, 1);  // flags
  EXPECT_TRUE(refused(f));
  f = good;
  poke<uint32_t>(f, 44, 1);  // reserved
  EXPECT_TRUE(refused(f));
  f = good;
  poke<int64_t>(f, 16, -1);  // negative floor
  EXPECT_TRUE(refused(f));
  f = good;
  poke<int64_t>(f, 16, 0);  // a zero floor is a request
  EXPECT_FALSE(refused(f));
}

TEST(AuctionEntry, ResponseRoundTripsAndHasTheDocumentedLayout) {
  std::string f;
  ae::append_response(f, sample_response());
  ASSERT_EQ(f.size(), 56u);
  EXPECT_EQ(at<uint32_t>(f, 0), 52u);
  EXPECT_EQ(at<uint16_t>(f, 4), 5u);
  EXPECT_EQ(at<uint64_t>(f, 8), 42u);
  EXPECT_EQ(at<uint64_t>(f, 16), 1'234'567u);
  EXPECT_EQ(at<int64_t>(f, 24), 812'345);
  EXPECT_EQ(at<int64_t>(f, 32), 1'500'000);
  EXPECT_EQ(at<uint32_t>(f, 40), 17u);
  EXPECT_EQ(at<uint16_t>(f, 44), 20u);
  EXPECT_EQ(at<uint16_t>(f, 46), 13u);
  EXPECT_EQ(at<uint16_t>(f, 48), 0u);
  EXPECT_EQ(at<uint16_t>(f, 50), 12u);
  EXPECT_EQ(static_cast<unsigned char>(f[52]), 1u);
  EXPECT_EQ(f[53] | f[54] | f[55], 0);

  ae::Response r;
  size_t used = 0;
  ASSERT_EQ(ae::parse_response(bytes(f), f.size(), r, used), ae::Parse::Ok);
  EXPECT_EQ(used, 56u);
  const ae::Response s = sample_response();
  EXPECT_EQ(r.seq, s.seq);
  EXPECT_EQ(r.clearing_price_micros, s.clearing_price_micros);
  EXPECT_EQ(r.winning_bid_micros, s.winning_bid_micros);
  EXPECT_EQ(r.winner, s.winner);
  EXPECT_EQ(r.bidders_asked, s.bidders_asked);
  EXPECT_EQ(r.bids_received, s.bids_received);
  EXPECT_EQ(r.bids_timed_out, s.bids_timed_out);
  EXPECT_EQ(r.admitted, s.admitted);
  EXPECT_TRUE(r.sold);
  EXPECT_EQ(r.client_tag, 42u);
  for (size_t n = 0; n < f.size(); ++n)
    EXPECT_EQ(ae::parse_response(bytes(f), n, r, used), ae::Parse::NeedMore) << n;
}

TEST(AuctionEntry, MalformedResponsesAreRefused) {
  std::string good;
  ae::append_response(good, sample_response());
  auto refused = [](const std::string& f) {
    ae::Response r;
    size_t used = 0;
    return ae::parse_response(bytes(f), f.size(), r, used) == ae::Parse::Bad;
  };
  std::string f = good;
  poke<uint32_t>(f, 0, 44);  // a request's length
  EXPECT_TRUE(refused(f));
  f = good;
  poke<uint16_t>(f, 4, 4);  // a request's type
  EXPECT_TRUE(refused(f));
  f = good;
  f[52] = 2;  // sold is 0 or 1
  EXPECT_TRUE(refused(f));
  f = good;
  f[55] = 1;  // reserved
  EXPECT_TRUE(refused(f));
  f = good;
  f[52] = 0;
  EXPECT_FALSE(refused(f));
}
