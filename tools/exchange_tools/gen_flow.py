"""Synthetic Poisson order flow.

Arrivals are a Poisson process per symbol with equal rates, so the interleaving
is a uniform symbol choice per message. The generator runs the Python reference
book as a shadow book, so cancels and replaces target orders that are actually
resting, and limit prices are placed relative to the live best bid/ask.

Default mix: 22% cancel, 5% replace (price +-1 tick or qty change), 2% market,
the rest new limit orders. Of the new limit orders, ~8% are aggressive (priced
through the spread) and 5% are IOC. Passive prices sit a geometric distance
(mean 5 ticks) behind the touch so the book has depth. The resulting fill rate
is 10 to 20% of orders, in the range seen in equity L3 data.

This is SYNTHETIC flow. It is flagged as such in every result that uses it.
Real flow (LOBSTER / crypto L3) is the February milestone; see DESIGN.md 5.2.
"""

from __future__ import annotations

import argparse
import random
import sys

from exchange_tools.refbook import RefEngine
from exchange_tools.wire import (
    BUY,
    CANCEL,
    GTC,
    IOC,
    MAX_PRICE,
    MIN_PRICE,
    NEW,
    REPLACE,
    SELL,
    Message,
)


def generate(
    n: int,
    symbols: int = 1,
    seed: int = 1,
    accounts: int = 64,
    mid: int = 10_000,
    p_cancel: float = 0.22,
    p_replace: float = 0.05,
    p_market: float = 0.02,
    p_aggressive: float = 0.08,
    p_ioc: float = 0.05,
    max_qty: int = 100,
    depth_mean: float = 5.0,
    depth_ticks: int = 40,
    flatten: bool = False,
) -> list[Message]:
    rng = random.Random(seed)
    shadow = RefEngine(symbols)
    mids = [mid] * symbols
    live: list[list[int]] = [[] for _ in range(symbols)]  # candidate ids; validated lazily
    next_id = 1
    out: list[Message] = []

    def pick_live(sym: int) -> int | None:
        lv = live[sym]
        orders = shadow.books[sym].orders
        for _ in range(8):
            if not lv:
                return None
            k = rng.randrange(len(lv))
            oid = lv[k]
            lv[k] = lv[-1]
            lv.pop()
            if oid in orders:
                return oid
        return None

    def emit(m: Message) -> None:
        out.append(m)
        shadow.apply(m)

    for _ in range(n):
        sym = rng.randrange(symbols) if symbols > 1 else 0
        book = shadow.books[sym]
        r = rng.random()
        if r < p_cancel:
            oid = pick_live(sym)
            if oid is not None:
                emit(Message(CANCEL, symbol=sym, order_id=oid))
                continue
        elif r < p_cancel + p_replace:
            oid = pick_live(sym)
            if oid is not None:
                o = book.orders[oid]
                new_px = max(MIN_PRICE, min(MAX_PRICE, o.price + rng.choice((-1, 0, 0, 1))))
                new_q = max(o.filled + 1, rng.randint(1, max_qty))
                emit(
                    Message(
                        REPLACE,
                        symbol=sym,
                        order_id=next_id,
                        orig_order_id=oid,
                        price=new_px,
                        qty=new_q,
                    )
                )
                live[sym].append(next_id)
                next_id += 1
                continue
        side = BUY if rng.random() < 0.5 else SELL
        acct = rng.randrange(1, accounts + 1)
        qty = rng.randint(1, max_qty)
        if r < p_cancel + p_replace + p_market:
            emit(Message(NEW, side, GTC, sym, next_id, 0, acct, 0, qty))
            next_id += 1
            continue
        # Reference price: the live touch when both sides exist, else a random walk.
        bb, ba = book._best(BUY), book._best(SELL)
        if bb is not None and ba is not None:
            m = (bb + ba) // 2
            mids[sym] = m
        else:
            if rng.random() < 0.05:
                mids[sym] += rng.choice((-1, 1))
            m = mids[sym]
        m = max(MIN_PRICE + depth_ticks + 2, min(MAX_PRICE - depth_ticks - 2, m))
        off = min(depth_ticks, int(rng.expovariate(1 / depth_mean)))
        if rng.random() < p_aggressive:
            # Price through the touch by a small amount so it trades.
            px = (
                (ba if ba is not None else m + 1) + rng.randint(0, 2)
                if side == BUY
                else (bb if bb is not None else m - 1) - rng.randint(0, 2)
            )
        else:
            px = m - 1 - off if side == BUY else m + 1 + off
        px = max(MIN_PRICE, min(MAX_PRICE, px))
        tif = IOC if rng.random() < p_ioc else GTC
        emit(Message(NEW, side, tif, sym, next_id, 0, acct, px, qty))
        if tif == GTC:
            live[sym].append(next_id)
        next_id += 1
    if flatten:
        # Cancel everything still resting, so the flow ends with every book empty.
        # Looped with fresh ids per pass (loadgen --loops), each pass then starts
        # from an empty book and the book stays bounded instead of keeping every
        # pass's leftovers.
        for sym in range(symbols):
            for oid in sorted(shadow.books[sym].orders):
                emit(Message(CANCEL, symbol=sym, order_id=oid))
    return out


def write(msgs: list[Message], path: str) -> None:
    with open(path, "wb") as f:
        f.write(b"".join(m.pack() for m in msgs))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("out")
    ap.add_argument("-n", "--messages", type=int, default=1_000_000)
    ap.add_argument("-k", "--symbols", type=int, default=1)
    ap.add_argument("-s", "--seed", type=int, default=1)
    ap.add_argument("--accounts", type=int, default=64)
    ap.add_argument(
        "--flatten",
        action="store_true",
        help="end with a cancel for every order still resting (bounded book when looped)",
    )
    a = ap.parse_args(argv)
    msgs = generate(a.messages, a.symbols, a.seed, a.accounts, flatten=a.flatten)
    write(msgs, a.out)
    print(
        f"wrote {len(msgs)} messages ({len(msgs) * Message.SIZE / 1e6:.1f} MB) to {a.out}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
