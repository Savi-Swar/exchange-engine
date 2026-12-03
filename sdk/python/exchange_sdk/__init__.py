"""exchange-sdk: talk to an exchange-engine venue.

- :mod:`exchange_sdk.client`  gRPC order entry, market data and drop-copy streams
- :mod:`exchange_sdk.book`    local level-2 book maintained from the feed
- :mod:`exchange_sdk.fix`     FIX 4.4 initiator (simplefix) for the gateway
- :mod:`exchange_sdk.bots`    bot framework: write ``on_tick``, the runner does the rest
- :mod:`exchange_sdk.leaderboard`  PnL per account from a shard's logs
"""

import os

# The harnesses fork shard processes from a process that already uses gRPC;
# gRPC's fork handlers only log noise in that case, so turn them off up front.
os.environ.setdefault("GRPC_ENABLE_FORK_SUPPORT", "0")

from exchange_sdk.book import L2Book  # noqa: E402
from exchange_sdk.client import Event, ExchangeClient  # noqa: E402
from exchange_sdk.wire import Message  # noqa: E402

__all__ = ["Event", "ExchangeClient", "L2Book", "Message"]
