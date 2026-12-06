// Reconnect backoff for every gRPC client of the venue: the FIX and websocket
// gateways' channels to the shards, the C++ SDK client, and the auction
// exchange's channels to its bidders. (Replica-to-replica channels set their own,
// tighter values in replica.h.) The Python SDK uses the same numbers
// (exchange_sdk/client.py CHANNEL_OPTIONS).
//
// gRPC's default backoff starts at 1 s and grows x1.6 per failed attempt (with
// jitter) up to 120 s. A client whose peer was down for 30 s therefore makes its
// next attempt up to ~17 s after the peer is back, and every channel to the same
// target with the same arguments shares that state through the global subchannel
// pool, so a fresh channel waits too. A replica restarted after a failover, or a
// shard restarted under a gateway, stays unreachable for that long although it
// answers a new connection at once. Capped at 500 ms, recovery is bounded by
// the restart, not the client.
//
// The minimum connect timeout (GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, 20 s by
// default) bounds one attempt against a peer that drops SYNs (a pod IP that no
// longer exists); 1 s is plenty inside one cluster.
//
// The cap alone is not enough on gRPC before the EventEngine (Ubuntu 24.04 ships
// 1.51; CI and the Docker image use it). There a synchronous client whose RPCs fail
// fast has nothing polling its channel between calls, so a connect attempt's
// outcome is noticed only by the client channel's backup poller, every 5 s by
// default: a shard restarted under the FIX gateway stayed unreachable 3.6 to 4.7 s
// with the cap in place (each attempt ran into the 1 s connect timeout unnoticed).
// Polling every 50 ms brought it to 0.2 to 0.6 s. The interval is read once, when
// gRPC initializes, so it is set before the first channel (and first thing in each
// venue main); an explicit GRPC_CLIENT_CHANNEL_BACKUP_POLL_INTERVAL_MS wins.
// Newer gRPC (Homebrew's 1.85, recent grpcio) was never affected.
#pragma once

#include <grpcpp/support/channel_arguments.h>

#include <cstdlib>

namespace exchange::net {

constexpr int kInitialReconnectBackoffMs = 100;
constexpr int kMaxReconnectBackoffMs = 500;
constexpr int kMinConnectTimeoutMs = 1000;
constexpr const char* kBackupPollIntervalMs = "50";

inline void poll_client_channels_often() {
  setenv("GRPC_CLIENT_CHANNEL_BACKUP_POLL_INTERVAL_MS", kBackupPollIntervalMs, /*overwrite=*/0);
}

inline void cap_reconnect_backoff(grpc::ChannelArguments& ca) {
  ca.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, kInitialReconnectBackoffMs);
  ca.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, kMaxReconnectBackoffMs);
  ca.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, kMinConnectTimeoutMs);
}

inline grpc::ChannelArguments client_channel_args() {
  poll_client_channels_often();
  grpc::ChannelArguments ca;
  cap_reconnect_backoff(ca);
  return ca;
}

}  // namespace exchange::net
