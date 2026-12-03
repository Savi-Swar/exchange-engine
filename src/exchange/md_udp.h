// UDP transport for market data: fixed-layout packets of MdUpdate records with
// a packet sequence number so receivers detect loss. Works with unicast or a
// multicast group (in-cluster fan-out). POSIX sockets, no dependencies.
#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>
#include <string>
#include <vector>

#include "exchange/market_data.h"

namespace exchange {

struct MdPacketHeader {
  uint32_t magic;  // 'M','D','v','1'
  uint32_t count;
  uint64_t packet_seq;
};
static_assert(sizeof(MdPacketHeader) == 16);

constexpr uint32_t kMdMagic = 0x3176444du;  // "MDv1" little-endian
constexpr size_t kMdMaxPerPacket = 40;      // 16 + 40*32 = 1296 bytes < 1500 MTU

inline size_t encode_packets(const MdUpdate* upd, size_t n, uint64_t& next_seq,
                             std::vector<std::vector<char>>& out) {
  size_t packets = 0;
  for (size_t off = 0; off < n; off += kMdMaxPerPacket) {
    size_t cnt = std::min(kMdMaxPerPacket, n - off);
    std::vector<char> buf(sizeof(MdPacketHeader) + cnt * sizeof(MdUpdate));
    MdPacketHeader h{kMdMagic, static_cast<uint32_t>(cnt), next_seq++};
    std::memcpy(buf.data(), &h, sizeof h);
    std::memcpy(buf.data() + sizeof h, upd + off, cnt * sizeof(MdUpdate));
    out.push_back(std::move(buf));
    ++packets;
  }
  return packets;
}

// Returns false if the packet is malformed. Appends the updates.
inline bool decode_packet(const char* data, size_t len, MdPacketHeader& h,
                          std::vector<MdUpdate>& out) {
  if (len < sizeof(MdPacketHeader)) return false;
  std::memcpy(&h, data, sizeof h);
  if (h.magic != kMdMagic) return false;
  if (len != sizeof h + h.count * sizeof(MdUpdate)) return false;
  size_t before = out.size();
  out.resize(before + h.count);
  std::memcpy(out.data() + before, data + sizeof h, h.count * sizeof(MdUpdate));
  return true;
}

class UdpPublisher {
 public:
  UdpPublisher(const std::string& host, int port, int ttl = 1) {
    fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
    std::memset(&dst_, 0, sizeof dst_);
    dst_.sin_family = AF_INET;
    dst_.sin_port = htons(static_cast<uint16_t>(port));
    ::inet_pton(AF_INET, host.c_str(), &dst_.sin_addr);
    if (IN_MULTICAST(ntohl(dst_.sin_addr.s_addr))) {
      ::setsockopt(fd_, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof ttl);
      int loop = 1;
      ::setsockopt(fd_, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof loop);
    }
  }
  ~UdpPublisher() {
    if (fd_ >= 0) ::close(fd_);
  }
  UdpPublisher(const UdpPublisher&) = delete;
  UdpPublisher& operator=(const UdpPublisher&) = delete;

  bool ok() const { return fd_ >= 0; }
  uint64_t packets_sent() const { return next_seq_; }

  void publish(const MdUpdate* upd, size_t n) {
    if (n == 0 || fd_ < 0) return;
    scratch_.clear();
    encode_packets(upd, n, next_seq_, scratch_);
    for (const auto& p : scratch_)
      ::sendto(fd_, p.data(), p.size(), 0, reinterpret_cast<const sockaddr*>(&dst_), sizeof dst_);
  }
  void publish(const std::vector<MdUpdate>& v) { publish(v.data(), v.size()); }

 private:
  int fd_ = -1;
  sockaddr_in dst_{};
  uint64_t next_seq_ = 0;
  std::vector<std::vector<char>> scratch_;
};

class UdpSubscriber {
 public:
  // group: multicast group to join, or empty for unicast on `port`.
  UdpSubscriber(int port, const std::string& group = "", int timeout_ms = 1000) {
    fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
    int reuse = 1;
    ::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);
#ifdef SO_REUSEPORT
    ::setsockopt(fd_, SOL_SOCKET, SO_REUSEPORT, &reuse, sizeof reuse);
#endif
    timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    bound_ = ::bind(fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) == 0;
    if (bound_ && !group.empty()) {
      ip_mreq mreq{};
      ::inet_pton(AF_INET, group.c_str(), &mreq.imr_multiaddr);
      mreq.imr_interface.s_addr = htonl(INADDR_ANY);
      ::setsockopt(fd_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof mreq);
    }
  }
  ~UdpSubscriber() {
    if (fd_ >= 0) ::close(fd_);
  }
  UdpSubscriber(const UdpSubscriber&) = delete;
  UdpSubscriber& operator=(const UdpSubscriber&) = delete;

  bool ok() const { return fd_ >= 0 && bound_; }

  // Receives one packet (blocking up to the timeout). Returns false on timeout
  // or malformed data. Tracks gaps in packet_seq.
  bool receive(std::vector<MdUpdate>& out) {
    char buf[2048];
    ssize_t n = ::recv(fd_, buf, sizeof buf, 0);
    if (n <= 0) return false;
    MdPacketHeader h{};
    if (!decode_packet(buf, static_cast<size_t>(n), h, out)) {
      ++malformed_;
      return false;
    }
    if (have_seq_ && h.packet_seq != last_seq_ + 1) {
      if (h.packet_seq > last_seq_ + 1) gaps_ += h.packet_seq - last_seq_ - 1;
      else ++reordered_;
    }
    last_seq_ = h.packet_seq;
    have_seq_ = true;
    ++packets_;
    return true;
  }

  uint64_t packets() const { return packets_; }
  uint64_t gaps() const { return gaps_; }
  uint64_t reordered() const { return reordered_; }
  uint64_t malformed() const { return malformed_; }

 private:
  int fd_ = -1;
  bool bound_ = false;
  bool have_seq_ = false;
  uint64_t last_seq_ = 0;
  uint64_t packets_ = 0, gaps_ = 0, reordered_ = 0, malformed_ = 0;
};

}  // namespace exchange
