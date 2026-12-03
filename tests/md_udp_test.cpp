#include "exchange/md_udp.h"

#include <gtest/gtest.h>

using namespace exchange;

TEST(MdUdp, EncodeDecodeRoundTrip) {
  std::vector<MdUpdate> in;
  for (int i = 0; i < 95; ++i)
    in.push_back(MdUpdate{MdType::Level, 0, 0, 1, static_cast<SeqNo>(i), 100 + i, 10});
  uint64_t seq = 7;
  std::vector<std::vector<char>> pkts;
  EXPECT_EQ(encode_packets(in.data(), in.size(), seq, pkts), 3u);  // 40 + 40 + 15
  EXPECT_EQ(seq, 10u);
  std::vector<MdUpdate> out;
  for (const auto& p : pkts) {
    MdPacketHeader h{};
    ASSERT_TRUE(decode_packet(p.data(), p.size(), h, out));
    EXPECT_EQ(h.magic, kMdMagic);
  }
  ASSERT_EQ(out.size(), in.size());
  EXPECT_EQ(std::memcmp(out.data(), in.data(), in.size() * sizeof(MdUpdate)), 0);
  MdPacketHeader h{};
  EXPECT_FALSE(decode_packet(pkts[0].data(), pkts[0].size() - 1, h, out));
  char junk[64] = {};
  EXPECT_FALSE(decode_packet(junk, sizeof junk, h, out));
}

TEST(MdUdp, LoopbackUnicastWithGapDetection) {
  int port = 47000 + static_cast<int>(getpid() % 1000);
  UdpSubscriber sub(port, "", 500);
  ASSERT_TRUE(sub.ok());
  UdpPublisher pub("127.0.0.1", port);
  ASSERT_TRUE(pub.ok());
  std::vector<MdUpdate> u(1, MdUpdate{MdType::Trade, 1, 0, 0, 1, 100, 5});
  pub.publish(u);  // seq 0
  pub.publish(u);  // seq 1
  std::vector<MdUpdate> got;
  ASSERT_TRUE(sub.receive(got));
  ASSERT_TRUE(sub.receive(got));
  EXPECT_EQ(got.size(), 2u);
  EXPECT_EQ(sub.gaps(), 0u);
  // Simulate loss: encode seq 2 and 3, send only 3.
  uint64_t seq = 2;
  std::vector<std::vector<char>> pkts;
  encode_packets(u.data(), 1, seq, pkts);
  encode_packets(u.data(), 1, seq, pkts);
  UdpPublisher raw("127.0.0.1", port);
  (void)raw;
  int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
  sockaddr_in dst{};
  dst.sin_family = AF_INET;
  dst.sin_port = htons(static_cast<uint16_t>(port));
  ::inet_pton(AF_INET, "127.0.0.1", &dst.sin_addr);
  ::sendto(fd, pkts[1].data(), pkts[1].size(), 0, reinterpret_cast<sockaddr*>(&dst), sizeof dst);
  ::close(fd);
  ASSERT_TRUE(sub.receive(got));
  EXPECT_EQ(sub.gaps(), 1u);
  EXPECT_EQ(sub.packets(), 3u);
  EXPECT_FALSE(sub.receive(got));  // timeout, nothing else
}
