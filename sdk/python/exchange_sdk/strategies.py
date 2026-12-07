"""Strategies added for the simulated competition, next to the ones in :mod:`bots`.

MeanReversion and CrossSymbolArb are ordinary participants. Flooder is adversarial:
it models a client that ignores the venue's courtesy rate limit and sends bursts of
orders nobody will trade against, so the competition can show what such a client
costs everyone else and that the venue's correctness does not depend on clients
behaving. The other adversarial clients (malformed FIX, slow websocket consumers,
clients that vanish mid-session) are process-level behaviours in :mod:`botproc`.
"""

from __future__ import annotations

from exchange_sdk.bots import Bot, Context
from exchange_sdk.client import BUY, GTC, IOC, SELL


class MeanReversion(Bot):
    """Keeps an exponential average of each symbol's mid; sells when the mid is more
    than `band` ticks above it and buys when it is more than `band` below, up to
    `max_pos`; flattens once the mid is back within half the band."""

    name = "meanrev"

    def __init__(self, account, symbols=(0,), band=3, alpha=0.05, size=2, max_pos=20, seed=None):
        super().__init__(account, seed)
        self.symbols, self.band, self.alpha = list(symbols), band, alpha
        self.size, self.max_pos = size, max_pos
        self._avg: dict[int, float] = {}

    def on_tick(self, ctx: Context) -> None:
        for sym in self.symbols:
            book = ctx.book(sym)
            mid = book.mid()
            if mid is None:
                continue
            avg = self._avg.get(sym)
            if avg is None:
                self._avg[sym] = mid
                continue
            dev = mid - avg
            self._avg[sym] = avg + self.alpha * dev
            pos = ctx.position(sym)
            bid, ask = book.best_bid(), book.best_ask()
            if dev > self.band and pos > -self.max_pos and bid:
                ctx.sell(sym, min(self.size, self.max_pos + pos), bid, IOC)
            elif dev < -self.band and pos < self.max_pos and ask:
                ctx.buy(sym, min(self.size, self.max_pos - pos), ask, IOC)
            elif abs(dev) <= self.band / 2 and pos != 0:
                if pos > 0 and bid:
                    ctx.sell(sym, pos, bid, IOC)
                elif pos < 0 and ask:
                    ctx.buy(sym, -pos, ask, IOC)


class CrossSymbolArb(Bot):
    """Treats two symbols as the same asset (the competition anchors every symbol at
    the same price): when one's bid is at least `edge` above the other's ask, buys the
    cheap one and sells the rich one with IOC orders. A leg that fills alone leaves a
    net position, which the next tick flattens before looking for another trade."""

    name = "arb"

    def __init__(self, account, pair=(0, 1), edge=2, size=2, max_pos=30, seed=None):
        super().__init__(account, seed)
        self.a, self.b = pair
        self.edge, self.size, self.max_pos = edge, size, max_pos

    def on_tick(self, ctx: Context) -> None:
        pa, pb = ctx.position(self.a), ctx.position(self.b)
        net = pa + pb
        if net:
            self._flatten(ctx, net, pa, pb)
            return
        ba, bb = ctx.book(self.a), ctx.book(self.b)
        for cheap, rich, cb, rb in ((self.a, self.b, ba, bb), (self.b, self.a, bb, ba)):
            ask, bid = cb.best_ask(), rb.best_bid()
            if ask is None or bid is None or bid - ask < self.edge:
                continue
            if abs(ctx.position(cheap)) >= self.max_pos:
                continue
            qty = min(self.size, cb.asks.get(ask, 0), rb.bids.get(bid, 0))
            if qty <= 0:
                continue
            ctx.buy(cheap, qty, ask, IOC)
            ctx.sell(rich, qty, bid, IOC)
            return

    def _flatten(self, ctx: Context, net: int, pa: int, pb: int) -> None:
        if net > 0:  # long overall: sell on the leg that is long
            sym = self.a if pa >= pb else self.b
            bid = ctx.book(sym).best_bid()
            if bid:
                ctx.sell(sym, net, bid, IOC)
        else:
            sym = self.a if pa <= pb else self.b
            ask = ctx.book(sym).best_ask()
            if ask:
                ctx.buy(sym, -net, ask, IOC)


class Flooder(Bot):
    """Adversarial: each tick sends `burst` resting orders `distance` ticks or more
    away from the mid on alternating sides, ignoring the rate limit, and cancels the
    oldest once it has `keep` open. The venue's open-order risk limit rejects what
    goes past it; nothing it sends should ever trade."""

    name = "flood"
    tick_ms = 50

    def __init__(
        self, account, symbols=(0,), burst=200, distance=500, keep=1000, anchor=10_000, seed=None
    ):
        super().__init__(account, seed)
        self.symbols, self.burst, self.distance = list(symbols), burst, distance
        self.keep, self.anchor = keep, anchor

    def on_start(self, ctx: Context) -> None:
        ctx.disable_rate_limit()

    def on_tick(self, ctx: Context) -> None:
        ctx.disable_rate_limit()
        for j in range(self.burst):
            sym = self.symbols[j % len(self.symbols)]
            book = ctx.book(sym)
            ref = int(book.mid() or book.last_trade_px or self.anchor)
            off = self.distance + self.rng.randint(0, 50)
            if j % 2 == 0 and ref - off > 0:
                ctx.send(sym, BUY, 1, ref - off, GTC)
            else:
                ctx.send(sym, SELL, 1, ref + off, GTC)
        excess = len(ctx.open_orders) - self.keep
        for oid in list(ctx.open_orders)[: max(0, excess)]:
            ctx.cancel(oid)
