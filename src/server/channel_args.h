// Reconnect backoff for every gRPC client of the venue: the FIX and websocket
// gateways' channels to the shards, the C++ SDK client, and the auction
// exchange's channels to its bidders. (Replica-to-replica channels use
// peer_channel_args() below, with tighter values.) The Python SDK uses the same
// numbers (exchange_sdk/client.py CHANNEL_OPTIONS).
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

// Raft peer channels (replica.h). Replicas address each other by name
// (shard0-N.shard0 on Kubernetes) and a replaced pod comes back with a new IP.
// A channel keeps the address it last resolved until a connect attempt fails;
// gRPC's defaults let an attempt to an IP that no longer exists run 20 s (the
// minimum connect timeout) and re-resolve a name at most every 30 s
// (grpc.dns_min_time_between_resolutions_ms). On kind, a leader whose channel
// resolved the old pod's IP during a zone loss sent the returning replica
// nothing until the next resolution, up to 8.5 s after the replica was Ready; and
// a survivor whose channel to the other survivor still held that peer's IP from
// before an earlier replacement stalled the election (client saw no success for up
// to 10.8 s). bench/predictions/2026-12-08-zone-return-catch-up.md has the trace.
// Both bounds at 1 s. The two arguments exist in gRPC 1.51 (Ubuntu 24.04, the
// image) and 1.85 (Homebrew).
constexpr int kPeerKeepaliveTimeMs = 1000;
constexpr int kPeerInitialReconnectBackoffMs = 50;
constexpr int kPeerMaxReconnectBackoffMs = 200;
constexpr int kPeerMinConnectTimeoutMs = 1000;
constexpr int kPeerMinTimeBetweenResolutionsMs = 1000;
// A lookup that fails (the name does not resolve while the pod is Pending) puts
// the resolver in a backoff of 1 s growing by 1.6, fixed at compile time in
// gRPC 1.51 (no channel argument, and ChannelResetConnectionBackoff resets only
// the subchannels). With the bounds above a leader failed 6 lookups during a
// 20 s hold and its next lookup came 2.8 to 8 s after the pod was Ready. So
// replica.h replaces a peer's channel (new resolver, no backoff) once Steps to it
// have failed this long without a success, at most this often.
constexpr int kPeerChannelRenewMs = 1000;

inline grpc::ChannelArguments peer_channel_args() {
  grpc::ChannelArguments ca;
  ca.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, kPeerKeepaliveTimeMs);
  ca.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, kPeerInitialReconnectBackoffMs);
  ca.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, kPeerMaxReconnectBackoffMs);
  ca.SetInt(GRPC_ARG_MIN_RECONNECT_BACKOFF_MS, kPeerMinConnectTimeoutMs);
  ca.SetInt(GRPC_ARG_DNS_MIN_TIME_BETWEEN_RESOLUTIONS_MS, kPeerMinTimeBetweenResolutionsMs);
  return ca;
}

}  // namespace exchange::net
