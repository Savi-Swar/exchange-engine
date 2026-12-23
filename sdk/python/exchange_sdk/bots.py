"""Bot framework: subclass :class:`Bot`, implement ``on_tick``; the :class:`BotRunner`
keeps books from the feed, tracks your orders, positions and PnL from Submit responses
and the drop-copy stream, and calls your hooks on one thread per bot.

    class Mine(Bot):
        def on_tick(self, ctx: Context) -> None:
            book = ctx.book(0)
            if book.mid() and not ctx.open_orders:
                ctx.buy(0, qty=1, price=int(book.mid()) - 1)

    BotRunner(targets, symbols=4).add(Mine(account=7)).run(seconds=30)

Everything a bot does goes through :class:`Context`, so a bot can be unit-tested
against a fake context without a venue.
"""

from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass, field

import grpc

from exchange_sdk.book import L2Book
from exchange_sdk.client import (
    ACCEPTED,
    BUY,
    CANCELLED,
    GTC,
    IOC,
    REJECTED,
    REPLACED,
    SELL,
    TRADE,
    Event,
    ExchangeClient,
    Heartbeat,
)
from exchange_sdk.wire import R_DUPLICATE


@dataclass(slots=True)
class OpenOrder:
    order_id: int
    symbol: int
    side: int
    price: int
    qty: int
    filled: int = 0

    @property
    def remaining(self) -> int:
        return self.qty - self.filled


@dataclass
class Account:
    """Position and PnL bookkeeping from events (both aggressive and resting fills)."""

    account: int
    position: dict[int, int] = field(default_factory=dict)  # symbol -> signed lots
    cash: dict[int, int] = field(default_factory=dict)  # symbol -> integer ticks*lots
    open_orders: dict[int, OpenOrder] = field(default_factory=dict)  # order_id -> order
    # (symbol, seq): sequence numbers are per shard and a symbol lives on one shard,
    # so seq alone collides across shards.
    seen: set[tuple[int, int]] = field(default_factory=set)
    # Orders no longer open (filled, cancelled, replaced, rejected): order_id -> (symbol, side).
    _closed: dict[int, tuple[int, int]] = field(default_factory=dict, repr=False)
    _successor: dict[int, int] = field(default_factory=dict, repr=False)  # replaced -> new id
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)
    # New orders whose Submit failed with the outcome unknown (a deadline): order_id ->
    # when. They stay open; the drop copy's Accepted or Rejected settles them.
    _pending: dict[int, float] = field(default_factory=dict, repr=False)
    fills: int = 0
    volume: int = 0
    sent: int = 0
    rejects: int = 0
    accepted: int = 0  # New orders the venue accepted (a Replace is REPLACED, not this)
    unresolved: int = 0  # pending orders no drop-copy event settled in time

    def apply(self, e: Event) -> bool:
        """Apply one event; returns False if it was a duplicate (seen via both paths).

        Two threads feed this (the bot's own Submit responses and the drop copy), and
        the response path can run ahead: a REPLACED or CANCELLED from a response can be
        applied before the drop copy delivers a fill that hit the old order earlier.
        So fills count for any order this account ever had, open or not, and a late
        fill on a replaced order is carried to the order that replaced it."""
        with self._lock:
            key = (e.symbol, e.seq)
            if key in self.seen:
                return False
            self.seen.add(key)
            self._pending.pop(e.id1, None)
            if e.type == TRADE:
                self._pending.pop(e.id2, None)
            if e.type == ACCEPTED:
                self.accepted += 1
            elif e.type == REJECTED:
                self.rejects += 1
                # A reject names the message's order_id: a New's id, a cancel's target
                # (UnknownOrder: not resting, so closing it is right) or a replace's NEW
                # id, never the order it would replace, which stays open.
                # A DuplicateOrder for an id this account holds open rejects a retry,
                # not the order: the first attempt placed it and it is still resting.
                if not (e.aux == R_DUPLICATE and e.id1 in self.open_orders):
                    self._close(e.id1)
            elif e.type == TRADE:
                for oid in (e.id1, e.id2):
                    o = self.open_orders.get(oid)
                    info = (o.symbol, o.side) if o is not None else self._closed.get(oid)
                    if info is None:
                        continue
                    symbol, side = info
                    sign = 1 if side == BUY else -1
                    self.position[symbol] = self.position.get(symbol, 0) + sign * e.qty
                    self.cash[symbol] = self.cash.get(symbol, 0) - sign * e.qty * e.price
                    self.fills += 1
                    self.volume += e.qty
                    live = oid
                    while o is None and live in self._successor:  # late fill: replaced
                        live = self._successor[live]
                        o = self.open_orders.get(live)
                    if o is not None:
                        o.filled += e.qty
                        if o.remaining <= 0:
                            self._close(live)
            elif e.type == CANCELLED:
                self._close(e.id1)
            elif e.type == REPLACED:
                o = self.open_orders.get(e.id1)
                if o is not None:
                    self._close(e.id1)
                    self._successor[e.id1] = e.id2
                    self.open_orders[e.id2] = OpenOrder(
                        e.id2, o.symbol, o.side, e.price, e.qty, o.filled
                    )
            return True

    def adopt(self, orders: list[OpenOrder], position: dict, cash: dict) -> None:
        """A later part of the same day (compete-week --parts): the orders this account
        left resting and its position and cash, as the shard logs say. Fills on them
        then count as on any order this process placed."""
        with self._lock:
            for o in orders:
                self.open_orders[o.order_id] = o
            self.position.update(position)
            self.cash.update(cash)

    def mark_pending(self, oid: int, now: float) -> None:
        with self._lock:
            if oid in self.open_orders:
                self._pending[oid] = now

    def pending_ids(self) -> list[int]:
        with self._lock:
            return list(self._pending)

    def is_pending(self, oid: int) -> bool:
        with self._lock:
            return oid in self._pending

    def expire_pending(self, now: float, after: float) -> int:
        """Close pending orders that no event has settled within `after` seconds: the
        shard never saw them. Should one arrive after all, its fills still count (a
        closed order keeps its symbol and side). Returns how many expired."""
        with self._lock:
            old = [oid for oid, t in self._pending.items() if now - t > after]
            for oid in old:
                del self._pending[oid]
                self._close(oid)
            self.unresolved += len(old)
            return len(old)

    def _close(self, oid: int) -> None:
        o = self.open_orders.pop(oid, None)
        if o is not None:
            self._closed[oid] = (o.symbol, o.side)

    def pnl(self, marks: dict[int, float]) -> float:
        """Cash plus position marked at `marks[symbol]` (symbols without a mark count 0)."""
        total = 0.0
        for sym, cash in self.cash.items():
            total += cash + self.position.get(sym, 0) * marks.get(sym, 0.0)
        for sym, pos in self.position.items():
            if sym not in self.cash:
                total += pos * marks.get(sym, 0.0)
        return total


class Context:
    """What a bot sees and can do. Thread-confined to the bot's own thread."""

    def __init__(
        self,
        client: ExchangeClient,
        books: dict[int, L2Book],
        books_lock: threading.Lock,
        symbols: int,
        rate_limit: int,
    ):
        self.client = client
        self.state = Account(client.account)
        self._books = books
        self._books_lock = books_lock
        self.symbols = symbols
        self.now = time.monotonic()
        self._rate_limit = rate_limit
        self._window: list[float] = []
        self.log: list[str] = []
        # How long a New with an unknown outcome stays open waiting for the drop copy.
        self.pending_expiry_s = 3 * getattr(client, "timeout", 2.0)

    # -- market view -----------------------------------------------------
    def book(self, symbol: int) -> L2Book:
        with self._books_lock:
            b = self._books.get(symbol)
            if b is None:
                return L2Book(symbol)
            return L2Book(
                symbol, dict(b.bids), dict(b.asks), b.last_trade_px, b.last_seq, b.updates
            )

    def marks(self) -> dict[int, float]:
        out: dict[int, float] = {}
        with self._books_lock:
            for s, b in self._books.items():
                m = b.mid()
                if m is None and b.last_trade_px is not None:
                    m = float(b.last_trade_px)
                if m is not None:
                    out[s] = m
        return out

    @property
    def open_orders(self) -> dict[int, OpenOrder]:
        return self.state.open_orders

    def position(self, symbol: int) -> int:
        return self.state.position.get(symbol, 0)

    def pnl(self) -> float:
        return self.state.pnl(self.marks())

    # -- actions ---------------------------------------------------------
    def disable_rate_limit(self) -> None:
        """For adversarial bots that model a client ignoring the courtesy limit."""
        self._rate_limit = 0

    def _allow(self) -> bool:
        if not self._rate_limit:
            return True
        now = time.monotonic()
        self._window = [t for t in self._window if now - t < 1.0]
        if len(self._window) >= self._rate_limit:
            return False
        self._window.append(now)
        return True

    def send(self, symbol: int, side: int, qty: int, price: int = 0, tif: int = GTC) -> list[Event]:
        if not self._allow():
            return []
        self.state.sent += 1
        oid = self.client.next_id()
        self.state.open_orders[oid] = OpenOrder(oid, symbol, side, price, qty)
        try:
            events = self.client.new(symbol, side, qty, price, tif, order_id=oid)
        except grpc.RpcError as ex:
            # Outcome unknown: a deadline (or a replica-group retry that ended on one)
            # may have been applied. Keep the order; the drop copy settles it, and
            # expire_pending closes it if nothing does.
            self.state.mark_pending(oid, self.now)
            self.log.append(f"send outcome unknown ({ex.code().name}): pending {oid}")
            return []
        except Exception as ex:  # noqa: BLE001  never reached the venue
            self.state.open_orders.pop(oid, None)
            self.log.append(f"send failed: {ex}")
            return []
        for e in events:
            self.state.apply(e)
        return events

    def buy(self, symbol: int, qty: int, price: int = 0, tif: int = GTC) -> list[Event]:
        return self.send(symbol, BUY, qty, price, tif)

    def sell(self, symbol: int, qty: int, price: int = 0, tif: int = GTC) -> list[Event]:
        return self.send(symbol, SELL, qty, price, tif)

    def cancel(self, order_id: int) -> list[Event]:
        o = self.state.open_orders.get(order_id)
        # Not for a pending order: a cancel that beat the late New to the shard would
        # come back UnknownOrder and close an order the shard then accepts.
        if o is None or self.state.is_pending(order_id) or not self._allow():
            return []
        self.state.sent += 1
        try:
            events = self.client.cancel(o.symbol, order_id)
        except Exception as ex:  # noqa: BLE001
            self.log.append(f"cancel failed: {ex}")
            return []
        for e in events:
            self.state.apply(e)
        return events

    def replace(self, order_id: int, qty: int, price: int) -> list[Event]:
        o = self.state.open_orders.get(order_id)
        if o is None or self.state.is_pending(order_id) or not self._allow():  # as cancel
            return []
        self.state.sent += 1
        try:
            events = self.client.replace(o.symbol, order_id, qty, price)
        except Exception as ex:  # noqa: BLE001
            self.log.append(f"replace failed: {ex}")
            return []
        for e in events:
            self.state.apply(e)
        return events

    def cancel_all(self, symbol: int | None = None) -> None:
        for oid, o in list(self.state.open_orders.items()):
            if symbol is None or o.symbol == symbol:
                self.cancel(oid)


class Bot:
    """Base class. `account` must be unique per bot on the venue."""

    name = "bot"
    tick_ms = 100

    def __init__(self, account: int, seed: int | None = None):
        self.account = account
        self.rng = random.Random(seed if seed is not None else account)

    def on_start(self, ctx: Context) -> None:
        pass

    def on_tick(self, ctx: Context) -> None:
        raise NotImplementedError

    def on_fill(self, ctx: Context, e: Event) -> None:
        pass

    def on_stop(self, ctx: Context) -> None:
        ctx.cancel_all()


class MarketMaker(Bot):
    """Quotes `levels` on each side around the mid (or `anchor` on an empty book), skewing
    the quote by inventory. Re-quotes only when the mid moved or quotes are missing."""

    name = "mm"

    def __init__(
        self,
        account,
        symbols=(0,),
        size=5,
        half_spread=2,
        levels=2,
        anchor=10_000,
        max_pos=50,
        seed=None,
    ):
        super().__init__(account, seed)
        self.symbols, self.size, self.half, self.levels = list(symbols), size, half_spread, levels
        self.anchor, self.max_pos = anchor, max_pos
        self._last_mid: dict[int, float] = {}

    def on_tick(self, ctx: Context) -> None:
        for sym in self.symbols:
            book = ctx.book(sym)
            mid = book.mid()
            if mid is None:
                mid = float(book.last_trade_px or self.anchor)
            pos = ctx.position(sym)
            skew = -pos / max(1, self.max_pos) * self.half  # long -> quote lower
            center = mid + skew
            mine = [o for o in ctx.open_orders.values() if o.symbol == sym]
            moved = abs(self._last_mid.get(sym, -1e9) - center) >= 1
            if mine and not moved and len(mine) >= 2 * self.levels:
                continue
            for o in mine:
                ctx.cancel(o.order_id)
            self._last_mid[sym] = center
            for lv in range(self.levels):
                bid = int(center - self.half - lv)
                ask = int(center + self.half + lv)
                if ask <= bid:
                    ask = bid + 1
                if pos < self.max_pos and bid > 0:
                    ctx.buy(sym, self.size, bid)
                if pos > -self.max_pos:
                    ctx.sell(sym, self.size, ask)


class NoiseTrader(Bot):
    """Sends a marketable IOC order of random side/size with probability `p` per tick, plus
    an occasional resting limit a few ticks away. Provides the flow makers trade against."""

    name = "noise"

    def __init__(self, account, symbols=(0,), p=0.3, max_size=5, anchor=10_000, seed=None):
        super().__init__(account, seed)
        self.symbols, self.p, self.max_size, self.anchor = list(symbols), p, max_size, anchor

    def on_tick(self, ctx: Context) -> None:
        sym = self.rng.choice(self.symbols)
        if self.rng.random() >= self.p:
            return
        book = ctx.book(sym)
        side = self.rng.choice((BUY, SELL))
        qty = self.rng.randint(1, self.max_size)
        if self.rng.random() < 0.7:
            touch = book.best_ask() if side == BUY else book.best_bid()
            if touch is None:
                return
            ctx.send(sym, side, qty, touch, IOC)
        else:
            ref = book.mid() or float(book.last_trade_px or self.anchor)
            off = self.rng.randint(1, 5)
            price = int(ref) - off if side == BUY else int(ref) + off
            if price > 0:
                ctx.send(sym, side, qty, price, GTC)
                if len(ctx.open_orders) > 20:
                    oldest = next(iter(ctx.open_orders))
                    ctx.cancel(oldest)


class Momentum(Bot):
    """Buys after `k` consecutive up-ticks of the last trade price, sells after down-ticks;
    flattens when the streak breaks."""

    name = "momo"

    def __init__(self, account, symbols=(0,), k=3, size=3, seed=None):
        super().__init__(account, seed)
        self.symbols, self.k, self.size = list(symbols), k, size
        self._last: dict[int, int | None] = {}
        self._streak: dict[int, int] = {}

    def on_tick(self, ctx: Context) -> None:
        for sym in self.symbols:
            book = ctx.book(sym)
            px = book.last_trade_px
            if px is None:
                continue
            last = self._last.get(sym)
            self._last[sym] = px
            if last is None or px == last:
                continue
            s = self._streak.get(sym, 0)
            s = s + 1 if (px > last and s >= 0) else (s - 1 if (px < last and s <= 0) else 0)
            self._streak[sym] = s
            pos = ctx.position(sym)
            if s >= self.k and pos <= 0 and book.best_ask():
                ctx.buy(sym, self.size - pos, book.best_ask(), IOC)
            elif s <= -self.k and pos >= 0 and book.best_bid():
                ctx.sell(sym, self.size + pos, book.best_bid(), IOC)
            elif s == 0 and pos != 0:
                if pos > 0 and book.best_bid():
                    ctx.sell(sym, pos, book.best_bid(), IOC)
                elif pos < 0 and book.best_ask():
                    ctx.buy(sym, -pos, book.best_ask(), IOC)


class BotRunner:
    """Runs bots against a venue. One market data thread per shard feeds shared books; one
    drop-copy thread per bot delivers resting fills; one thread per bot runs its ticks."""

    def __init__(
        self,
        targets: list[str],
        symbols: int,
        rate_limit: int = 200,
        md_ws: str | None = None,
        id_base: int = 0,
        keep_orders: bool = False,
        sync=None,
        adopt: dict[int, dict] | None = None,
    ):
        """`md_ws` (ws://host:port/) takes market data from md_ws_gateway instead of
        each shard's gRPC stream. For a day in parts (compete_carry): `keep_orders`
        stops the bots without on_stop (their orders keep resting), `sync` is the part
        barrier, `adopt` (read_adopt) the orders, positions and cash each account
        carries in."""
        self.targets, self.symbols, self.rate_limit = list(targets), symbols, rate_limit
        self.md_ws = md_ws
        self.id_base = id_base
        self.keep_orders, self.sync, self.adopt = keep_orders, sync, adopt or {}
        self._signalled = False
        self._adopted: dict[int, dict] = {}  # account -> what it adopted, read back
        self.ws_stats: dict = {}
        self.bots: list[Bot] = []
        self.books: dict[int, L2Book] = {s: L2Book(s) for s in range(symbols)}
        self.books_lock = threading.Lock()
        self.contexts: dict[int, Context] = {}
        self._stop = threading.Event()
        self._beats: dict[int, dict] = {}  # account -> shard -> heartbeat receive times
        self._beats_cv = threading.Condition()
        self.drop_copy_ready = False
        self.drop_copy_drained = False
        self.md_updates = 0
        self.md_dropped = False

    def add(self, bot: Bot) -> BotRunner:
        self.bots.append(bot)
        return self

    # -- feeds -----------------------------------------------------------
    def _md_thread(self, shard: int, client: ExchangeClient, holder: list):
        try:
            for sym, mtype, side, price, qty, seq in client.market_data(
                shard=shard, cancel_holder=holder
            ):
                with self.books_lock:
                    self.books[sym].apply(mtype, side, price, qty, seq)
                self.md_updates += 1
        except Exception as ex:  # noqa: BLE001
            if not self._stop.is_set():
                self.md_dropped = True
                print(f"market data thread for shard {shard} ended: {ex}")

    def _exec_thread(self, bot: Bot, ctx: Context, holder: list, beats: dict):
        try:
            for e in ctx.client.executions(cancel_holder=holder, heartbeats=True):
                if isinstance(e, Heartbeat):
                    with self._beats_cv:
                        beats.setdefault(e.shard, []).append(time.monotonic())
                        self._beats_cv.notify_all()
                    continue
                if e.type == TRADE and ctx.state.apply(e):
                    bot.on_fill(ctx, e)
                else:
                    ctx.state.apply(e)
        except Exception as ex:  # noqa: BLE001
            ctx.log.append(f"drop copy ended: {ex!r}")

    def _wait_beats(self, n_after: int, since: float, timeout: float = 5.0) -> bool:
        """Until every bot's stream on every shard has received n_after heartbeats after
        `since`. One means subscribed; two after the last order means drained: the
        second was sent after the first was received, so after `since`."""
        shards = range(len(self.targets))
        end = time.monotonic() + timeout

        def done() -> bool:
            return all(
                sum(1 for t in beats.get(s, ()) if t > since) >= n_after
                for beats in self._beats.values()
                for s in shards
            )

        with self._beats_cv:
            while not done():
                left = end - time.monotonic()
                if left <= 0:
                    return False
                self._beats_cv.wait(left)
        return True

    def _bot_thread(self, bot: Bot, ctx: Context):
        bot.on_start(ctx)
        period = bot.tick_ms / 1000
        nxt = time.monotonic()
        while not self._stop.is_set():
            ctx.now = time.monotonic()
            ctx.state.expire_pending(ctx.now, ctx.pending_expiry_s)
            try:
                bot.on_tick(ctx)
            except Exception as ex:  # noqa: BLE001
                ctx.log.append(f"on_tick raised: {ex!r}")
            nxt += period
            delay = nxt - time.monotonic()
            if delay > 0:
                self._stop.wait(delay)
            else:
                nxt = time.monotonic()
        if self.keep_orders:  # a part that is not the day's last: the orders stay
            return
        try:
            bot.on_stop(ctx)
        except Exception as ex:  # noqa: BLE001
            ctx.log.append(f"on_stop raised: {ex!r}")

    def stop(self) -> None:
        """End `run` early (from a signal handler or another thread)."""
        self._signalled = True
        self._stop.set()

    def run(self, seconds: float) -> dict:
        holders: list = []
        threads = []
        if self.md_ws:
            from exchange_sdk import wsfeed

            t = threading.Thread(
                target=wsfeed.run,
                args=(self.md_ws, self.books, self.books_lock, self._stop, self.ws_stats),
                daemon=True,
            )
            t.start()
            threads.append(t)
        else:
            feed_client = ExchangeClient(self.targets, account=0xFEFF)
            for shard in range(len(self.targets)):
                h: list = []
                holders.append(h)
                t = threading.Thread(
                    target=self._md_thread, args=(shard, feed_client, h), daemon=True
                )
                t.start()
                threads.append(t)
        time.sleep(0.3)  # snapshots in
        bot_threads = []
        for bot in self.bots:
            client = ExchangeClient(self.targets, account=bot.account, id_base=self.id_base)
            ctx = Context(client, self.books, self.books_lock, self.symbols, self.rate_limit)
            carried = self.adopt.get(bot.account)
            if carried:  # before the drop copy starts: a fill on these must count
                ctx.state.adopt(
                    [OpenOrder(*o) for o in carried["open"]], carried["position"], carried["cash"]
                )
                # read back from the state (the harness compares it with the carry)
                self._adopted[bot.account] = {
                    "orders": len(ctx.state.open_orders),
                    "remaining": sum(o.remaining for o in ctx.state.open_orders.values()),
                    "position": dict(ctx.state.position),
                }
            self.contexts[bot.account] = ctx
            h = []
            holders.append(h)
            beats: dict = {}
            self._beats[bot.account] = beats
            threading.Thread(
                target=self._exec_thread, args=(bot, ctx, h, beats), daemon=True
            ).start()
        # Every drop-copy subscription registered before any order (a heartbeat proves it).
        self.drop_copy_ready = self._wait_beats(1, since=0.0)
        if self.sync is not None:  # nobody trades until every process is subscribed
            self.sync.ready_then_go()
        for bot in self.bots:
            t = threading.Thread(target=self._bot_thread, args=(bot, self.contexts[bot.account]))
            t.start()
            bot_threads.append(t)
        self._stop.wait(seconds)
        self._stop.set()
        for t in bot_threads:
            t.join(timeout=10)
        if self.sync is not None and self._signalled:
            # nobody drains until every process has stopped sending (a vanisher, out of
            # time and not signalled, leaves without waiting)
            self.sync.stopped_then_drain()
        # Every Submit has returned, so every event is queued server-side; wait until
        # each stream has drained it (two heartbeats after this point).
        self.drop_copy_drained = self._wait_beats(2, since=time.monotonic())
        for h in holders:
            for call in h:
                call.cancel()
        marks = next(iter(self.contexts.values())).marks() if self.contexts else {}
        rows = []
        for bot in self.bots:
            ctx = self.contexts[bot.account]
            st = ctx.state
            rows.append(
                {
                    "account": bot.account,
                    "name": bot.name,
                    "pnl": round(st.pnl(marks), 2),
                    "position": dict(st.position),
                    "fills": st.fills,
                    "volume": st.volume,
                    "sent": st.sent,
                    "rejects": st.rejects,
                    "accepted": st.accepted,
                    "pending_unresolved": st.unresolved + len(st.pending_ids()),
                    "open_orders": len(st.open_orders),
                    "adopted": self._adopted.get(bot.account),
                    "log": ctx.log[-5:],
                }
            )
        return {
            "drop_copy_ready": self.drop_copy_ready,
            "drop_copy_drained": self.drop_copy_drained,
            "bots": rows,
            "md_updates": self.ws_stats.get("ws_frames", 0) if self.md_ws else self.md_updates,
            "md_dropped": bool(self.ws_stats.get("ws_error")) if self.md_ws else self.md_dropped,
            "md_source": "ws" if self.md_ws else "grpc",
            "marks": marks,
            "sync": self.sync.record if self.sync is not None else None,
        }
