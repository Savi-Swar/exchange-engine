"""Reference order book: slow, plain Python, obviously correct.

Implements exactly the semantics in DESIGN.md section 3 / src/exchange/order_book.h
and emits the same 48-byte events in the same order, so its output must be
byte-identical to the C++ replay tool's. Used by the differential tests.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass

from exchange_tools import wire as w
from exchange_tools.wire import Message


@dataclass(slots=True)
class Order:
    id: int
    side: int
    price: int
    remaining: int
    filled: int
    account: int


class RefBook:
    def __init__(self, symbol: int, sink: RefEngine) -> None:
        self.symbol = symbol
        self.sink = sink
        self.orders: dict[int, Order] = {}
        # Id history (DESIGN.md 14.2): two generations of at most N ids each,
        # id -> (seq, fenced). When the current one is full, the older is dropped.
        self.older: dict[int, tuple[int, bool]] = {}
        self.current: dict[int, tuple[int, bool]] = {}
        self.dropped = False
        self.levels: tuple[dict[int, list[int]], dict[int, list[int]]] = ({}, {})

    # -- events --
    def _emit(self, etype: int, aux: int, id1: int, id2: int, price: int, qty: int) -> None:
        self.sink.emit(etype, aux, self.symbol, id1, id2, price, qty)

    def _reject(self, oid: int, reason: int) -> None:
        self._emit(w.REJECTED, reason, oid, 0, 0, 0)

    # -- id history --
    def _known(self, oid: int) -> tuple[int, bool] | None:
        return self.current.get(oid) or self.older.get(oid)

    def _duplicate(self, oid: int) -> bool:
        return oid == 0 or oid in self.orders or self._known(oid) is not None

    def _remember(self, oid: int, fenced: bool) -> None:
        if len(self.current) == self.sink.id_history:
            self.dropped = self.dropped or bool(self.older)
            self.older, self.current = self.current, {}
        self.current[oid] = (self.sink.seq + 1, fenced)  # the seq of the event about to go out

    def _oldest_retained(self) -> int:
        # 0 until a generation has been dropped, then the older generation's first seq.
        if not self.dropped:
            return 0
        return next(iter(self.older.values()))[0]

    # -- helpers --
    @staticmethod
    def in_band(p: int) -> bool:
        return w.MIN_PRICE <= p <= w.MAX_PRICE

    def _best(self, side: int) -> int | None:
        lv = self.levels[side]
        if not lv:
            return None
        return max(lv) if side == w.BUY else min(lv)

    def _remove(self, o: Order) -> None:
        lvl = self.levels[o.side][o.price]
        lvl.remove(o.id)
        if not lvl:
            del self.levels[o.side][o.price]
        del self.orders[o.id]

    def _rest(self, o: Order) -> None:
        self.levels[o.side].setdefault(o.price, []).append(o.id)
        self.orders[o.id] = o

    def _match(self, side: int, limit: int, qty: int, account: int, taker: int) -> int:
        opp = w.SELL if side == w.BUY else w.BUY
        while qty > 0:
            lp = self._best(opp)
            if lp is None:
                break
            if limit != 0 and not (limit >= lp if side == w.BUY else limit <= lp):
                break
            for oid in list(self.levels[opp][lp]):
                if qty == 0:
                    break
                o = self.orders[oid]
                if o.account == account:
                    self._emit(w.CANCELLED, w.C_SELF_TRADE, o.id, 0, 0, o.remaining)
                    self._remove(o)
                    continue
                fill = min(qty, o.remaining)
                self._emit(w.TRADE, side, o.id, taker, lp, fill)
                o.remaining -= fill
                o.filled += fill
                qty -= fill
                if o.remaining == 0:
                    self._remove(o)
        return qty

    # -- messages --
    def apply(self, m: Message) -> None:
        if m.kind == w.NEW:
            self._new(m)
        elif m.kind == w.CANCEL:
            self._cancel(m)
        elif m.kind == w.REPLACE:
            self._replace(m)
        elif m.kind == w.STATUS:
            self._status(m)

    def _status_event(self, oid: int, state: int, price: int = 0, qty: int = 0) -> None:
        self._emit(w.STATUS_EVENT, state, oid, self._oldest_retained(), price, qty)

    def _status(self, m: Message) -> None:
        oid = m.order_id
        if oid == 0:
            return self._status_event(oid, w.S_FENCED)
        o = self.orders.get(oid)
        if o is not None:
            return self._status_event(oid, w.S_RESTING, o.price, o.remaining)
        known = self._known(oid)
        if known is not None:
            return self._status_event(oid, w.S_FENCED if known[1] else w.S_DONE)
        self._remember(oid, True)
        return self._status_event(oid, w.S_FENCED)

    def _new(self, m: Message) -> None:
        if self._duplicate(m.order_id):
            return self._reject(m.order_id, w.R_DUPLICATE)
        if m.qty <= 0:
            return self._reject(m.order_id, w.R_BAD_QTY)
        if m.price < 0:
            return self._reject(m.order_id, w.R_BAD_PRICE)
        if m.price != 0 and not self.in_band(m.price):
            return self._reject(m.order_id, w.R_OUT_OF_BAND)
        self._remember(m.order_id, False)
        self._emit(w.ACCEPTED, 0, m.order_id, 0, m.price, m.qty)
        remaining = self._match(m.side, m.price, m.qty, m.account, m.order_id)
        if remaining == 0:
            return None
        if m.price == 0:
            self._emit(w.CANCELLED, w.C_MARKET, m.order_id, 0, 0, remaining)
        elif m.tif == w.IOC:
            self._emit(w.CANCELLED, w.C_IOC, m.order_id, 0, 0, remaining)
        else:
            self._rest(Order(m.order_id, m.side, m.price, remaining, m.qty - remaining, m.account))
        return None

    def _cancel(self, m: Message) -> None:
        o = self.orders.get(m.order_id)
        if o is None:
            return self._reject(m.order_id, w.R_UNKNOWN_ORDER)
        self._remove(o)
        self._emit(w.CANCELLED, w.C_USER, o.id, 0, 0, o.remaining)
        return None

    def _replace(self, m: Message) -> None:
        o = self.orders.get(m.orig_order_id)
        if o is None:
            return self._reject(m.order_id, w.R_UNKNOWN_ORDER)
        if self._duplicate(m.order_id):
            return self._reject(m.order_id, w.R_DUPLICATE)
        if m.price <= 0:
            return self._reject(m.order_id, w.R_BAD_PRICE)
        if not self.in_band(m.price):
            return self._reject(m.order_id, w.R_OUT_OF_BAND)
        if m.qty <= o.filled:
            return self._reject(m.order_id, w.R_BAD_REPLACE_QTY)
        new_remaining = m.qty - o.filled
        if m.price == o.price and new_remaining < o.remaining:
            lvl = self.levels[o.side][o.price]
            lvl[lvl.index(o.id)] = m.order_id
            del self.orders[o.id]
            o.id = m.order_id
            o.remaining = new_remaining
            self.orders[o.id] = o
            self._remember(m.order_id, False)
            self._emit(w.REPLACED, 0, m.orig_order_id, m.order_id, m.price, m.qty)
            return None
        self._remove(o)
        self._remember(m.order_id, False)
        self._emit(w.REPLACED, 0, m.orig_order_id, m.order_id, m.price, m.qty)
        remaining = self._match(o.side, m.price, new_remaining, o.account, m.order_id)
        if remaining == 0:
            return None
        self._rest(
            Order(
                m.order_id,
                o.side,
                m.price,
                remaining,
                o.filled + (new_remaining - remaining),
                o.account,
            )
        )
        return None


class RefEngine:
    def __init__(self, symbols: int, id_history: int = w.ID_HISTORY) -> None:
        self.id_history = id_history
        self.books = [RefBook(i, self) for i in range(symbols)]
        self.seq = 0
        self.out: list[bytes] = []

    def emit(
        self, etype: int, aux: int, symbol: int, id1: int, id2: int, price: int, qty: int
    ) -> None:
        self.seq += 1
        self.out.append(w.pack_event(etype, aux, symbol, self.seq, id1, id2, price, qty))

    def apply(self, m: Message) -> None:
        if m.symbol >= len(self.books):
            self.emit(w.REJECTED, w.R_UNKNOWN_SYMBOL, m.symbol, m.order_id, 0, 0, 0)
            return
        self.books[m.symbol].apply(m)


def run(msgs: list[Message], symbols: int = 0, id_history: int = w.ID_HISTORY) -> bytes:
    if symbols == 0:
        symbols = max((m.symbol for m in msgs), default=0) + 1
    eng = RefEngine(symbols, id_history)
    for m in msgs:
        eng.apply(m)
    return b"".join(eng.out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("input")
    ap.add_argument("--out", required=True)
    ap.add_argument("--symbols", type=int, default=0)
    ap.add_argument("--id-history", type=int, default=w.ID_HISTORY)
    a = ap.parse_args(argv)
    with open(a.input, "rb") as f:
        msgs = list(w.iter_messages(f.read()))
    out = run(msgs, a.symbols, a.id_history)
    with open(a.out, "wb") as f:
        f.write(out)
    print(f"{len(msgs)} messages -> {len(out) // w.EVT.size} events", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
