"""Level-2 book rebuilt from the market data feed (snapshot levels then deltas)."""

from __future__ import annotations

from dataclasses import dataclass, field

BUY, SELL = 0, 1
MD_LEVEL, MD_TRADE, MD_SNAPSHOT, MD_HEARTBEAT = 0, 1, 2, 3


@dataclass(slots=True)
class L2Book:
    symbol: int
    bids: dict[int, int] = field(default_factory=dict)  # price -> total qty
    asks: dict[int, int] = field(default_factory=dict)
    last_trade_px: int | None = None
    last_seq: int = 0
    updates: int = 0

    def apply(self, mtype: int, side: int, price: int, qty: int, seq: int = 0) -> None:
        """Apply one MarketDataUpdate for this symbol."""
        if mtype in (MD_LEVEL, MD_SNAPSHOT):
            levels = self.bids if side == BUY else self.asks
            if qty <= 0:
                levels.pop(price, None)
            else:
                levels[price] = qty
        elif mtype == MD_TRADE:
            self.last_trade_px = price
        if seq:
            self.last_seq = max(self.last_seq, seq)
        self.updates += 1

    def best_bid(self) -> int | None:
        return max(self.bids) if self.bids else None

    def best_ask(self) -> int | None:
        return min(self.asks) if self.asks else None

    def mid(self) -> float | None:
        b, a = self.best_bid(), self.best_ask()
        if b is None or a is None:
            return None
        return (a + b) / 2

    def spread(self) -> int | None:
        b, a = self.best_bid(), self.best_ask()
        if b is None or a is None:
            return None
        return a - b

    def depth(self, side: int, n: int = 5) -> list[tuple[int, int]]:
        levels = self.bids if side == BUY else self.asks
        prices = sorted(levels, reverse=side == BUY)[:n]
        return [(p, levels[p]) for p in prices]

    def crossed(self) -> bool:
        b, a = self.best_bid(), self.best_ask()
        return b is not None and a is not None and b >= a
