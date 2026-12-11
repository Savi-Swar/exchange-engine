#include "exchange/md_udp.h"

#include <gtest/gtest.h>

#include <atomic>
#include <thread>

#include "exchange/md_udp_async.h"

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

// The publisher thread sends what the inline path would: every publish encoded as
// one unit, in order, packet sequence unbroken. A 2-slot ring makes the producer
// wait (a 95-update publish needs 3 slots), and stop() sends what is queued.
TEST(MdUdpAsync, SendsEveryPublishInOrderThroughASmallRing) {
  int port = 48000 + static_cast<int>(getpid() % 1000);
  UdpSubscriber sub(port, "", 1000);
  ASSERT_TRUE(sub.ok());
  const size_t sizes[] = {1, 95, 40, 41, 3, 80, 2};
  std::vector<MdUpdate> want;
  size_t packets = 0;
  std::vector<std::vector<MdUpdate>> pubs;
  SeqNo s = 1;
  for (int round = 0; round < 3; ++round)
    for (size_t n : sizes) {
      std::vector<MdUpdate> v;
      for (size_t i = 0; i < n; ++i)
        v.push_back(MdUpdate{MdType::Level, 0, 0, 1, s++, 100 + static_cast<Price>(i), 10});
      want.insert(want.end(), v.begin(), v.end());
      packets += (n + kMdMaxPerPacket - 1) / kMdMaxPerPacket;
      pubs.push_back(std::move(v));
    }
  std::vector<MdUpdate> got;
  std::thread rx([&] {
    while (got.size() < want.size() && sub.receive(got)) {
    }
  });
  uint64_t full_waits = 0;
  {
    AsyncUdpPublisher pub("127.0.0.1", port, 2);
    ASSERT_TRUE(pub.ok());
    for (const auto& v : pubs) pub.publish(v);
    pub.stop();
    EXPECT_EQ(pub.publishes(), pubs.size());
    full_waits = pub.full_waits();
  }
  rx.join();
  EXPECT_GE(full_waits, 1u);
  EXPECT_EQ(sub.gaps(), 0u);
  EXPECT_EQ(sub.packets(), packets);
  ASSERT_EQ(got.size(), want.size());
  EXPECT_EQ(std::memcmp(got.data(), want.data(), want.size() * sizeof(MdUpdate)), 0);
}

// Publishes with gaps longer than the spin make the thread sleep; each must still
// be sent promptly (the producer wakes it), not at the next publish or at stop().
TEST(MdUdpAsync, WakesASleepingPublisher) {
  int port = 49000 + static_cast<int>(getpid() % 1000);
  UdpSubscriber sub(port, "", 1000);
  ASSERT_TRUE(sub.ok());
  AsyncUdpPublisher pub("127.0.0.1", port);
  std::vector<MdUpdate> u(1, MdUpdate{MdType::Trade, 1, 0, 0, 1, 100, 5});
  std::vector<MdUpdate> got;
  for (int i = 0; i < 5; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    pub.publish(u);
    ASSERT_TRUE(sub.receive(got)) << "publish " << i << " not sent within 1 s";
  }
  EXPECT_EQ(got.size(), 5u);
  EXPECT_EQ(sub.gaps(), 0u);
}

// stop() right after a publish that woke a sleeping publisher thread: stop() can
// take the lock before the woken thread runs, so the thread sees stopping with a
// slot still queued and must send it before exiting. Repeated, since it is a race.
TEST(MdUdpAsync, StopSendsWhatAWokenThreadHasNotSentYet) {
  int port = 50000 + static_cast<int>(getpid() % 1000);
  UdpSubscriber sub(port, "", 1000);
  ASSERT_TRUE(sub.ok());
  std::vector<MdUpdate> u(1, MdUpdate{MdType::Trade, 1, 0, 0, 1, 100, 5});
  std::vector<MdUpdate> got;
  for (int i = 0; i < 50; ++i) {
    AsyncUdpPublisher pub("127.0.0.1", port);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));  // past the spin: asleep
    pub.publish(u);
    pub.stop();
    ASSERT_TRUE(sub.receive(got)) << "iteration " << i << ": the queued publish was dropped";
  }
  EXPECT_EQ(got.size(), 50u);
}

// A publish bigger than the ring while the thread sleeps: the producer fills the
// ring with its first slots and must wake the thread before waiting for space,
// or both wait for each other. A deadlock here fails after 2 s, and stop() frees
// the producer so the test ends instead of hanging.
TEST(MdUdpAsync, APublishThatFillsTheRingWakesASleepingThread) {
  int port = 51000 + static_cast<int>(getpid() % 1000);
  UdpSubscriber sub(port, "", 1000);
  ASSERT_TRUE(sub.ok());
  std::vector<MdUpdate> v;
  for (int i = 0; i < 95; ++i)  // 3 slots in a 2-slot ring
    v.push_back(MdUpdate{MdType::Level, 0, 0, 1, static_cast<SeqNo>(i + 1), 100 + i, 10});
  for (int round = 0; round < 5; ++round) {
    AsyncUdpPublisher pub("127.0.0.1", port, 2);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));  // past the spin: asleep
    std::atomic<bool> done{false};
    std::thread producer([&] {
      pub.publish(v);
      done = true;
    });
    for (int i = 0; i < 200 && !done; ++i)
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    EXPECT_TRUE(done) << "round " << round << ": producer and publisher thread deadlocked";
    pub.stop();
    producer.join();
    if (!done) return;
    std::vector<MdUpdate> got;
    while (got.size() < v.size() && sub.receive(got)) {
    }
    ASSERT_EQ(got.size(), v.size()) << "round " << round;
  }
}
