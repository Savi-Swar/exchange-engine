"""Synthetic Poisson order flow.

Arrivals are a Poisson process per symbol with equal rates, so the interleaving
is a uniform symbol choice per message. Each symbol's mid price random-walks.
Mix (defaults): 65% new limit (10% of those IOC), 22% cancel, 5% replace,
5% market, 3% aggressive limit that crosses the spread. Limit prices are drawn
geometrically away from the mid on the passive side so the book has depth.

This is SYNTHETIC flow. It is flagged as such in every result that uses it.
Real flow (LOBSTER / crypto L3) is the February milestone; see DESIGN.md 5.2.
"""

from __future__ import annotations

import argparse
import random
import sys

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
    spread: int = 2,
    p_cancel: float = 0.22,
    p_replace: float = 0.05,
    p_market: float = 0.05,
    p_aggressive: float = 0.03,
    p_ioc: float = 0.10,
    max_qty: int = 100,
    depth_ticks: int = 30,
) -> list[Message]:
    rng = random.Random(seed)
    mids = [mid] * symbols
    live: list[list[tuple[int, int, int]]] = [[] for _ in range(symbols)]  # (id, side, price)
    next_id = 1
    out: list[Message] = []
    for _ in range(n):
        sym = rng.randrange(symbols) if symbols > 1 else 0
        r = rng.random()
        lv = live[sym]
        if r < p_cancel and lv:
            k = rng.randrange(len(lv))
            oid, _, _ = lv[k]
            lv[k] = lv[-1]
            lv.pop()
            out.append(Message(CANCEL, symbol=sym, order_id=oid))
            continue
        if r < p_cancel + p_replace and lv:
            k = rng.randrange(len(lv))
            oid, side, px = lv[k]
            new_px = max(MIN_PRICE, min(MAX_PRICE, px + rng.choice((-1, 0, 0, 1))))
            new_q = rng.randint(1, max_qty)
            lv[k] = (next_id, side, new_px)
            out.append(
                Message(
                    REPLACE,
                    symbol=sym,
                    order_id=next_id,
                    orig_order_id=oid,
                    price=new_px,
                    qty=new_q,
                )
            )
            next_id += 1
            continue
        side = BUY if rng.random() < 0.5 else SELL
        acct = rng.randrange(1, accounts + 1)
        qty = rng.randint(1, max_qty)
        if r < p_cancel + p_replace + p_market:
            out.append(Message(NEW, side, GTC, sym, next_id, 0, acct, 0, qty))
            next_id += 1
            continue
        # Random-walk the mid occasionally.
        if rng.random() < 0.02:
            mids[sym] = max(
                MIN_PRICE + depth_ticks + 1,
                min(MAX_PRICE - depth_ticks - 1, mids[sym] + rng.choice((-1, 1))),
            )
        m = mids[sym]
        half = spread // 2 or 1
        off = min(depth_ticks, int(rng.expovariate(1 / 4.0)))
        aggressive = rng.random() < p_aggressive / max(1e-9, 1 - p_cancel - p_replace - p_market)
        if side == BUY:
            px = m + half + off if aggressive else m - half - off
        else:
            px = m - half - off if aggressive else m + half + off
        px = max(MIN_PRICE, min(MAX_PRICE, px))
        tif = IOC if rng.random() < p_ioc else GTC
        out.append(Message(NEW, side, tif, sym, next_id, 0, acct, px, qty))
        if tif == GTC:
            lv.append((next_id, side, px))
        next_id += 1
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
    a = ap.parse_args(argv)
    msgs = generate(a.messages, a.symbols, a.seed, a.accounts)
    write(msgs, a.out)
    print(
        f"wrote {len(msgs)} messages ({len(msgs) * Message.SIZE / 1e6:.1f} MB) to {a.out}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
