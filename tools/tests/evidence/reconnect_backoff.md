# Evidence: clients reach a restarted shard or replica within ~0.5 s, not 5 to 7 s

Recorded 2026-12-06 ~06:00 to 06:25Z on an Apple Silicon Mac (macOS 27.2.1, 10 cores),
through `~/Projects/bin/guarded`. Release build with `EXCHANGE_BUILD_GRPC=ON`. The
1-minute load average was 2.2 to 3.2 (other sessions building). These are seconds-scale
effects; no number here is a latency benchmark.

## The question

Test channels in `test_replication.py` sat in gRPC's reconnect backoff for 8 to 17 s
(PR 24). Do the venue's real clients do the same? gRPC's default backoff starts at 1 s
and grows x1.6 per failed attempt (with jitter) up to 120 s. A client that watched its
peer stay down therefore waits up to the next scheduled attempt after the peer is back,
and new channels to the same address with the same arguments share that state through
the global subchannel pool.

## Every client channel

| Client | Before | Affected |
|---|---|---|
| Replica to replica (`replica.h`) | 50 ms initial, 200 ms max | no |
| FIX gateway to shards (one channel per shard for its life) | gRPC default | yes, measured |
| Websocket gateway to shards (`md_ws_gateway`) | gRPC default | no, measured: it drops the channel and builds a new one on every resubscribe, so no failed subchannel survives |
| Python SDK `ExchangeClient` (also what the chaos harness's client uses) | gRPC default | yes, measured |
| Chaos harness's own Info stubs (`chaos.Group`, used by `rejoin_ms`) | gRPC default | yes (same code path as the SDK) |
| C++ SDK `exchange_sdk::Client` | gRPC default | yes (one channel per shard for its life, like the FIX gateway); not measured separately |
| Auction exchange to bidders | gRPC default | yes (a restarted bidder); not measured |
| `sdk_bot_host` (PR 25, not on main yet) | gRPC default | yes; capped in that branch once this lands |
| Benchmark tools (`loadgen`, `md_fanout`, `auction_loadgen`, `mdwatch`) | gRPC default | not changed: they connect once to a running server |

All of them, except the replica channels and the benchmark tools, now use 100 ms
initial, 500 ms max, 1 s minimum connect timeout: `src/server/channel_args.h` (C++) and
`exchange_sdk/client.py` `CHANNEL_OPTIONS` (Python).

## Restart of an unreplicated shard (tools/tests/test_reconnect_backoff.py)

Each test keeps its client connected, SIGKILLs the shard, leaves it down 10 s while the
client keeps trying, restarts it on the same port, and times from the port accepting
connections to the client's first success. Bound in the test: 2 s.

| Client, 10 s down | Before (ms) | After, capped (ms) |
|---|---|---|
| FIX gateway: first order not rejected as "shard unavailable" | 403, 4534, 4675, 5204, 5720, 7080 | 117, 242, 395 |
| Python SDK: first answered Info | 4850, 5540, 5802, 5969, 6936, 7100, 7436 | 96, 222, 403 |
| Websocket gateway: first heartbeat to a websocket client | 199, 204 | 195, 204, 362 |

"Before" for the gateways is `main`'s `fix_gateway` and `md_ws_gateway` (built from the
`claude/cpp-fix-bots` branch at 0772585, which does not change them), run with
`EXCHANGE_BUILD` pointing at that build; for the SDK it is this branch with
`CHANNEL_OPTIONS` emptied. The one fast "before" FIX run (403 ms) is a backoff timer that
happened to fire just after the restart.

## Failover benchmark: election, client failover, and client reach to the restarted replica

`chaos` now records three times per kill:

- `election_ms`: kill to the first Info in which a live replica reports itself leader
  of a newer term (one Info round trip of resolution).
- `failover_ms` (unchanged): kill to the first success of a client call started after
  the kill.
- `client_reachable_ms` minus `restart_ready_ms` = `client_backoff_ms`: after the killed
  replica is restarted, the time from a new channel getting an Info answer to the
  client's own channel to that replica (the one that failed while it was down) getting
  one.

`backoff_ab.py` in `reconnect_backoff/` runs it: 3 replicas, 5 kills, each killed
leader restarted after 10 s, tick 5 ms. Raw results:
`reconnect_backoff/chaos-10s-down-{capped,default}.json`.

| 5 kills, 10 s down | capped | gRPC default |
|---|---|---|
| election_ms median (max) | 66.9 (75.5) | 59.2 (187.3) |
| failover_ms median (max) | 98.2 (117.6) | 99.7 (198.4) |
| restart_ready_ms per kill | 130, 137, 127, 141, 134 | 117, 140, 135, 125, 141 |
| client_reachable_ms per kill | 583, 379, 572, 185, 341 | 6709, 6799, 211, 5880, 5806 |
| client_backoff_ms median (max) | 241.5 (453.3) | 5754.7 (6659.5) |
| lost acknowledged / duplicate accepts / logs identical | 0 / 0 / yes | 0 / 0 / yes |

So the "failover under 100 ms" figure measures what it says: the client moving to a
replica that stayed up, which never needed a reconnect. It does not cover the restarted
replica, which with gRPC's defaults the client could not use for 5.8 s (median) after it
was serving again. If that replica is elected next while the client's channel to it is
still waiting, the client's failover includes that wait. The plausible path was not hit
in these 5 kills, because the client also tries the other live replica. With the cap,
the wait is at most ~0.5 s plus jitter.

## gRPC 1.51 (Linux CI): the cap needs the backup poller too

CI failed the FIX gateway test at 4.70 s (run 47618484217). CI builds against
Ubuntu 24.04's gRPC 1.51.1, the Mac against Homebrew's 1.85.4. Reproduced in the
`exchange-engine:ci-build` image (gRPC 1.51.1, arm64) with the test's steps driven
from the Mac: 3664 and 3642 ms. A `GRPC_TRACE=subchannel,pick_first` log showed the
cap applied ("backing off for -870 ms": the 500 ms had long passed) but most connect
attempts ending in "tcp handshaker shutdown" exactly 1 s after they started (the 1 s
connect timeout), even after the shard was back, and the only attempts that saw a
result 5 s apart. In 1.51 a synchronous client whose calls fail fast has nothing
polling its channel, so a connect's outcome is noticed only by the client channel's
backup poller, every 5 s by default.

With `GRPC_CLIENT_CHANNEL_BACKUP_POLL_INTERVAL_MS=50` set for the gateway: 580, 180,
449 ms. `channel_args.h` now sets it (unless already set) before gRPC initializes;
rebuilt in the container without the variable: 123, 1, 336, 295 ms. On the Mac
(1.85.4) after the change: FIX gateway 294 ms, SDK 221 ms, websocket gateway 281 ms.
`scripts/ci-local.sh` ran the Python suites only against the Mac build, which is why it
passed there. It now also runs the grpc-build job's suite list and the compete smoke in
the `pytest` stage of the Dockerfile, against the Linux build and gRPC 1.51, before
every push.

## Background QoS distorts failover numbers

The first runs went through `taskpolicy -b`, and the replicas inherit macOS background
QoS, which coalesces the 5 ms Raft ticks. At the published configuration (restart after
0.5 s, 10 kills) that gave failover median 1057 ms, election 714 ms, and 600 ms to start
a replica. The same run at normal QoS gave failover median 76.8 ms, election 61.9 ms,
restart 136 ms. The tables above are from normal-QoS runs. Failover measurements must
not run under background QoS; the latency-bound tests already skip under it (PR 19).
