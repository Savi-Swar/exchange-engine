// Raft peer channels must bound how long a stale address survives: a connect to
// an IP that no longer exists and the interval between DNS re-resolutions
// (channel_args.h, bench/predictions/2026-12-08-zone-return-catch-up.md).
#include <gtest/gtest.h>

#include <optional>
#include <string>

#include "server/channel_args.h"

namespace {

std::optional<int> int_arg(const grpc::ChannelArguments& ca, const std::string& key) {
  grpc_channel_args c = ca.c_channel_args();
  for (size_t i = 0; i < c.num_args; ++i)
    if (key == c.args[i].key && c.args[i].type == GRPC_ARG_INTEGER) return c.args[i].value.integer;
  return std::nullopt;
}

TEST(PeerChannelArgs, BoundTheStaleAddress) {
  grpc::ChannelArguments ca = exchange::net::peer_channel_args();
  auto resolve = int_arg(ca, GRPC_ARG_DNS_MIN_TIME_BETWEEN_RESOLUTIONS_MS);
  auto connect = int_arg(ca, GRPC_ARG_MIN_RECONNECT_BACKOFF_MS);
  ASSERT_TRUE(resolve.has_value());
  ASSERT_TRUE(connect.has_value());
  EXPECT_LE(*resolve, 1000);  // gRPC default 30 s
  EXPECT_LE(*connect, 1000);  // gRPC default 20 s
}

TEST(PeerChannelArgs, KeepTheExistingBackoffAndKeepalive) {
  grpc::ChannelArguments ca = exchange::net::peer_channel_args();
  EXPECT_EQ(int_arg(ca, GRPC_ARG_KEEPALIVE_TIME_MS).value_or(-1), 1000);
  EXPECT_EQ(int_arg(ca, GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS).value_or(-1), 50);
  EXPECT_EQ(int_arg(ca, GRPC_ARG_MAX_RECONNECT_BACKOFF_MS).value_or(-1), 200);
}

// A failed lookup backs the resolver off by 1 s growing 1.6x (not a channel
// argument in gRPC 1.51); replica.h replaces a failing peer's channel this often.
TEST(PeerChannelArgs, RenewAFailingPeerChannelOften) {
  EXPECT_GT(exchange::net::kPeerChannelRenewMs, 0);
  EXPECT_LE(exchange::net::kPeerChannelRenewMs, 1000);
}

}  // namespace
