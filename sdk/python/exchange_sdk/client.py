"""gRPC client for a sharded exchange-engine venue.

    c = ExchangeClient(["127.0.0.1:50051", "127.0.0.1:50052"], account=7)
    events = c.new(symbol=0, side=BUY, qty=10, price=100)      # -> [Event(...)]
    c.cancel(symbol=0, order_id=events[0].id1)
    for e in c.executions():                                    # drop copy incl. resting fills
        ...
    for sym, upd in c.market_data([0, 1]):                      # (symbol, MarketDataUpdate)
        ...

Routing: symbol s lives on shard s % len(targets). A target may name a replica
group as "h:p|h:p|h:p"; the client follows the leader hint the venue returns
(gRPC UNAVAILABLE with trailing metadata "leader") and retries until its
timeout. Order ids are allocated as (account << 48) | n so they are unique per
account across symbols and never collide with the FIX gateway's
(0xFF00 | gateway_id) << 48 range.

Retry semantics: a retried NEW after an unknown outcome (deadline) may come back
as a DuplicateOrder reject, which means the first attempt was applied.
"""

from __future__ import annotations

import contextlib
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass

import grpc

from exchange_sdk.pb import exchange_pb2 as pb
from exchange_sdk.pb import exchange_pb2_grpc as rpc
from exchange_sdk.wire import ACCEPTED, BUY, CANCELLED, GTC, IOC, REJECTED, REPLACED, SELL, TRADE

__all__ = [
    "ACCEPTED",
    "BUY",
    "CANCELLED",
    "GTC",
    "IOC",
    "REJECTED",
    "REPLACED",
    "SELL",
    "TRADE",
    "Event",
    "ExchangeClient",
    "RouteError",
]

# Reconnect backoff for every channel to the venue (src/server/channel_args.h has the
# same numbers for the C++ clients). gRPC's default starts at 1 s and grows x1.6 per
# failed attempt up to 120 s, so after a peer was down for 30 s its next attempt can
# come ~17 s after the peer is back, and a new channel to the same address shares that
# state. Capped at 500 ms, a restarted replica or shard is reachable within 0.5 s of
# answering. The minimum connect timeout (default 20 s) bounds an attempt against a
# peer that drops SYNs.
CHANNEL_OPTIONS = [
    ("grpc.initial_reconnect_backoff_ms", 100),
    ("grpc.max_reconnect_backoff_ms", 500),
    ("grpc.min_reconnect_backoff_ms", 1000),
]


def channel(address: str, options: list[tuple[str, int]] | None = None) -> grpc.Channel:
    """An insecure channel to a venue process with the capped reconnect backoff."""
    return grpc.insecure_channel(address, CHANNEL_OPTIONS + list(options or []))


# Retries while a replica group has no leader. The first comes 1 ms after a
# refusal and each later one 5% later than the one before, up to 50 ms apart, so
# the client sees a new leader within about 5% of the time it has been waiting
# (the old schedule, 2 ms x attempt, put whole 15 to 30 ms rungs between tries
# near a 50 to 100 ms election). A replica that failed without answering (no
# "leader" metadata: its process is gone) is not tried again for DOWN_FOR_S even
# if a survivor's hint names it: survivors name the dead leader until they hear
# from the new one.
RETRY_FIRST_S = 0.001
RETRY_GROWTH = 1.05
RETRY_MAX_S = 0.05
DOWN_FOR_S = 0.25


def retry_delay(attempt: int) -> float:
    """Sleep before retry number attempt + 1 (attempt counts from 0)."""
    if attempt > 200:  # 1.05**80 already passes the cap; avoid float overflow
        return RETRY_MAX_S
    return min(RETRY_MAX_S, RETRY_FIRST_S * RETRY_GROWTH**attempt)


REJECT_TEXT = {
    1: "unknown order",
    2: "duplicate order id",
    3: "bad quantity",
    4: "bad price",
    5: "price outside band",
    6: "replace qty not above filled",
    7: "unknown symbol",
}
CANCEL_TEXT = {0: "user", 1: "IOC remainder", 2: "market remainder", 3: "self-trade prevention"}


@dataclass(frozen=True)
class Heartbeat:
    """An empty batch on a drop-copy stream (only with heartbeats=True). The server
    sends one only when this subscriber's queue is empty, and registers the
    subscriber before the first, so: the first heartbeat on a stream means the
    subscription is live, and a heartbeat sent after an order's Submit returned
    means every event of that order was already delivered on this stream."""

    shard: int


@dataclass(slots=True, frozen=True)
class Event:
    type: int
    aux: int
    symbol: int
    seq: int
    id1: int
    id2: int
    price: int
    qty: int

    @classmethod
    def from_proto(cls, e) -> Event:
        return cls(e.type, e.aux, e.symbol, e.seq, e.id1, e.id2, e.price, e.qty)

    def describe(self) -> str:
        t = self.type
        if t == ACCEPTED:
            return f"accepted {self.id1} {self.qty}@{self.price or 'mkt'}"
        if t == REJECTED:
            return f"rejected {self.id1}: {REJECT_TEXT.get(self.aux, self.aux)}"
        if t == TRADE:
            return f"trade maker={self.id1} taker={self.id2} {self.qty}@{self.price}"
        if t == CANCELLED:
            return f"cancelled {self.id1} rem={self.qty} ({CANCEL_TEXT.get(self.aux, self.aux)})"
        return f"replaced {self.id1}->{self.id2} {self.qty}@{self.price}"


class RouteError(ValueError):
    pass


class ExchangeClient:
    def __init__(
        self, targets: Iterable[str], account: int, timeout: float = 2.0, id_base: int = 0
    ):
        """`id_base` starts the order-id counter elsewhere, so a later process for the
        same account (the next competition day) never reuses an earlier one's ids."""
        self.targets = list(targets)
        if not self.targets:
            raise RouteError("need at least one shard target")
        if not 0 < account < 0xFF00:
            raise ValueError("account must be in 1..65279 (0xFF00+ is reserved for gateways)")
        self.account = account
        self.timeout = timeout
        # Per shard: the replica addresses, their channels/stubs, and the index we believe leads.
        self._replicas: list[list[str]] = [t.split("|") for t in self.targets]
        self._chans = [[channel(a) for a in reps] for reps in self._replicas]
        self._shard_stubs = [[rpc.ExchangeStub(ch) for ch in chs] for chs in self._chans]
        self._leader = [0] * len(self.targets)
        self._stubs = [stubs[0] for stubs in self._shard_stubs]  # current leader stub per shard
        if not 0 <= id_base < 1 << 48:
            raise ValueError("id_base must fit in 48 bits")
        self._next = id_base
        self._lock = threading.Lock()
        self.redirects = 0
        self.retries = 0
        # Called as on_error(replica_address, status_name) for every failed attempt,
        # retried or not (the zone-loss harness reads its silences from these).
        self.on_error: Callable[[str, str], None] | None = None

    # -- ids -------------------------------------------------------------
    def next_id(self) -> int:
        with self._lock:
            self._next += 1
            return (self.account << 48) | self._next

    def shard_of(self, symbol: int) -> int:
        return symbol % len(self._stubs)

    # -- order entry -----------------------------------------------------
    def _submit(self, req: pb.OrderRequest) -> list[Event]:
        shard = self.shard_of(req.symbol)
        reps = self._replicas[shard]
        deadline = time.monotonic() + self.timeout
        attempt = 0
        down: dict[int, float] = {}  # replica -> when it last failed without answering
        while True:
            idx = self._leader[shard]
            stub = self._shard_stubs[shard][idx]
            per_call = max(0.05, min(0.5, deadline - time.monotonic()))
            try:
                resp = stub.Submit(req, timeout=per_call)
                return [Event.from_proto(e) for e in resp.events]
            except grpc.RpcError as e:
                code = e.code()
                if self.on_error is not None:
                    self.on_error(reps[idx], code.name)
                if len(reps) == 1 and code != grpc.StatusCode.UNAVAILABLE:
                    raise
                if time.monotonic() >= deadline:
                    raise
                now = time.monotonic()
                hint = None  # None: no answer from the replica (refused, reset)
                if code == grpc.StatusCode.UNAVAILABLE:
                    with contextlib.suppress(Exception):
                        hint = dict(e.trailing_metadata() or ()).get("leader")
                    if hint is None:
                        down[idx] = now
                    else:
                        down.pop(idx, None)

                def up(i: int, now: float = now) -> bool:
                    return now - down.get(i, -DOWN_FOR_S) >= DOWN_FOR_S

                if hint in reps and reps.index(hint) != idx and up(reps.index(hint)):
                    self._leader[shard] = reps.index(hint)
                    self.redirects += 1
                else:
                    order = [(idx + k) % len(reps) for k in range(1, len(reps) + 1)]
                    self._leader[shard] = next((i for i in order if up(i)), order[0])
                self._stubs[shard] = self._shard_stubs[shard][self._leader[shard]]
                self.retries += 1
                time.sleep(retry_delay(attempt))
                attempt += 1

    def new(
        self,
        symbol: int,
        side: int,
        qty: int,
        price: int = 0,
        tif: int = GTC,
        order_id: int | None = None,
    ) -> list[Event]:
        """Limit (price > 0) or market (price == 0) order. Returns the events it caused."""
        oid = self.next_id() if order_id is None else order_id
        return self._submit(
            pb.OrderRequest(
                kind=0,
                side=side,
                tif=tif,
                symbol=symbol,
                order_id=oid,
                account=self.account,
                price=price,
                qty=qty,
            )
        )

    def cancel(self, symbol: int, order_id: int) -> list[Event]:
        return self._submit(pb.OrderRequest(kind=1, symbol=symbol, order_id=order_id))

    def replace(
        self, symbol: int, orig_order_id: int, qty: int, price: int, order_id: int | None = None
    ) -> list[Event]:
        """qty is the new TOTAL quantity (filled + remaining). Returns events; the new id is
        events[0].id2 on success."""
        oid = self.next_id() if order_id is None else order_id
        return self._submit(
            pb.OrderRequest(
                kind=2,
                symbol=symbol,
                order_id=oid,
                orig_order_id=orig_order_id,
                price=price,
                qty=qty,
            )
        )

    # -- info ------------------------------------------------------------
    def info(self, shard: int = 0, timeout: float | None = None) -> dict:
        r = self._stubs[shard].Info(pb.InfoRequest(), timeout=timeout or self.timeout)
        return {
            "shard": r.shard,
            "shards": r.shards,
            "symbols": r.symbols,
            "messages": r.messages,
            "events": r.events,
            "last_seq": r.last_seq,
        }

    # -- streams ---------------------------------------------------------
    def executions(
        self,
        shard: int | None = None,
        accounts: Iterable[int] | None = None,
        cancel_holder: list | None = None,
        heartbeats: bool = False,
    ) -> Iterator[Event | Heartbeat]:
        """Drop copy for this account (default) on one shard (default: all shards, merged by
        a thread per shard). Pass cancel_holder=[] to get the stream call objects for cancel().
        With heartbeats=True, empty batches are yielded as Heartbeat(shard)."""
        accts = [self.account] if accounts is None else list(accounts)
        shards = list(range(len(self._stubs))) if shard is None else [shard]
        if len(shards) == 1:
            s = shards[0]
            call = self._stubs[s].SubscribeExecutions(pb.ExecutionRequest(accounts=accts))
            if cancel_holder is not None:
                cancel_holder.append(call)
            for batch in call:
                if heartbeats and not batch.events:
                    yield Heartbeat(s)
                yield from (Event.from_proto(e) for e in batch.events)
            return
        yield from _merge(self, shards, accts, cancel_holder, heartbeats)

    def market_data(
        self,
        symbols: Iterable[int] = (),
        depth: int = 10,
        shard: int = 0,
        cancel_holder: list | None = None,
    ):
        """Yield (symbol, type, side, price, qty, seq) tuples from one shard's feed."""
        call = self._stubs[shard].SubscribeMarketData(
            pb.MarketDataRequest(symbols=list(symbols), depth=depth)
        )
        if cancel_holder is not None:
            cancel_holder.append(call)
        for batch in call:
            for u in batch.updates:
                yield (u.symbol, u.type, u.side, u.price, u.qty, u.seq)
            if batch.flags & 1:
                raise RuntimeError("market data subscriber dropped as too slow")

    def close(self) -> None:
        for chs in self._chans:
            for ch in chs:
                ch.close()


def _merge(
    client: ExchangeClient, shards, accts, cancel_holder, heartbeats: bool = False
) -> Iterator[Event | Heartbeat]:
    import queue

    q: queue.Queue = queue.Queue()

    def pump(s):
        call = client._stubs[s].SubscribeExecutions(pb.ExecutionRequest(accounts=accts))
        if cancel_holder is not None:
            cancel_holder.append(call)  # from this thread: the call exists only once created
        try:
            for batch in call:
                if heartbeats and not batch.events:
                    q.put(Heartbeat(s))
                for e in batch.events:
                    q.put(Event.from_proto(e))
        except grpc.RpcError:
            pass
        q.put(None)

    threads = [threading.Thread(target=pump, args=(s,), daemon=True) for s in shards]
    for t in threads:
        t.start()
    live = len(threads)
    while live:
        item = q.get()
        if item is None:
            live -= 1
            continue
        yield item
