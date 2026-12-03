"""Convert a LOBSTER message file (NASDAQ ITCH reconstruction) to Message records.

    uv run lobster ../data/lobster/AMZN_2012-06-21_34200000_57600000_message_10.csv \
        --orderbook ../data/lobster/AMZN_2012-06-21_34200000_57600000_orderbook_10.csv \
        --out ../data/lobster/amzn_2012-06-21.bin

LOBSTER columns: time, type, order_id, size, price (dollars * 10000), direction
(1 buy, -1 sell). Types: 1 new limit, 2 partial cancel, 3 delete, 4 visible
execution, 5 hidden execution, 7 halt.

Mapping (documented in DESIGN.md 5.2):
  1 -> New GTC limit at price/tick, account = 1 + order_id % 1000
  2 -> Replace to the reduced remaining size (same price keeps queue position),
       with a synthetic new id; the id map follows the order
  3 -> Cancel of the order's current id
  4 -> a synthetic IOC order from the OPPOSITE side at the execution price for
       the executed size (account 0). Price-time priority then fills whichever
       order rests first at that price, which is the LOBSTER order when the
       book state matches.
  5, 7 -> skipped
The book is seeded from the first orderbook row (10 levels per side) with one
synthetic order per level, so executions and cancels of orders that were on the
book before 09:30 have something to hit. Cancels of unknown ids are skipped and
counted; the converter prints the counts.
"""

from __future__ import annotations

import argparse
import csv
import sys
from collections import Counter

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

SEED_BASE = 1 << 40  # synthetic ids for seed orders
REPLACE_BASE = 1 << 41  # synthetic ids for replaced orders
TAKER_BASE = 1 << 42  # synthetic ids for execution-driven takers


def convert(
    message_csv: str, orderbook_csv: str | None, tick: int = 100, symbol: int = 0
) -> tuple[list[Message], Counter]:
    out: list[Message] = []
    stats: Counter = Counter()
    current_id: dict[int, int] = {}  # LOBSTER id -> current engine id
    remaining: dict[int, int] = {}  # LOBSTER id -> remaining size
    side_of: dict[int, int] = {}
    price_of: dict[int, int] = {}
    next_replace = REPLACE_BASE
    next_taker = TAKER_BASE

    def px(p: int) -> int:
        return max(MIN_PRICE, min(MAX_PRICE, p // tick))

    if orderbook_csv:
        with open(orderbook_csv, newline="") as f:
            row = next(csv.reader(f))
        vals = [int(float(x)) for x in row]
        for i in range(0, len(vals), 4):
            ap, asz, bp, bsz = vals[i : i + 4]
            lvl = i // 4
            if asz > 0 and ap < 9_999_999_999:
                out.append(Message(NEW, SELL, GTC, symbol, SEED_BASE + 2 * lvl, 0, 1, px(ap), asz))
                stats["seed"] += 1
            if bsz > 0 and bp > 0:
                out.append(
                    Message(NEW, BUY, GTC, symbol, SEED_BASE + 2 * lvl + 1, 0, 2, px(bp), bsz)
                )
                stats["seed"] += 1

    with open(message_csv, newline="") as f:
        for row in csv.reader(f):
            _t, typ, oid, size, price, direction = row[:6]
            typ, oid, size, price, direction = (
                int(typ),
                int(oid),
                int(size),
                int(price),
                int(direction),
            )
            side = BUY if direction == 1 else SELL
            stats[f"type{typ}"] += 1
            if typ == 1:
                if oid == 0 or oid in current_id:
                    stats["dup_or_zero_id"] += 1
                    continue
                current_id[oid] = oid
                remaining[oid] = size
                side_of[oid] = side
                price_of[oid] = px(price)
                out.append(Message(NEW, side, GTC, symbol, oid, 0, 1 + oid % 1000, px(price), size))
            elif typ == 2:
                if oid not in current_id:
                    stats["unknown_partial_cancel"] += 1
                    continue
                remaining[oid] -= size
                if remaining[oid] <= 0:
                    out.append(Message(CANCEL, symbol=symbol, order_id=current_id[oid]))
                    del current_id[oid]
                    continue
                new_id = next_replace
                next_replace += 1
                # qty is the new TOTAL (filled + remaining); the engine tracks filled,
                # so pass remaining + executed-so-far. We track remaining only, and
                # executions reduce remaining too, so total = original - cancelled.
                out.append(
                    Message(
                        REPLACE,
                        symbol=symbol,
                        order_id=new_id,
                        orig_order_id=current_id[oid],
                        price=price_of[oid],
                        qty=remaining[oid] + executed.get(oid, 0),
                    )
                )
                current_id[oid] = new_id
            elif typ == 3:
                if oid not in current_id:
                    stats["unknown_delete"] += 1
                    continue
                out.append(Message(CANCEL, symbol=symbol, order_id=current_id[oid]))
                del current_id[oid]
            elif typ == 4:
                taker_side = SELL if side == BUY else BUY
                out.append(Message(NEW, taker_side, IOC, symbol, next_taker, 0, 0, px(price), size))
                next_taker += 1
                if oid in current_id:
                    remaining[oid] -= size
                    executed[oid] = executed.get(oid, 0) + size
                    if remaining[oid] <= 0:
                        del current_id[oid]
                else:
                    stats["exec_unknown_order"] += 1
            else:
                stats["skipped"] += 1
    return out, stats


executed: dict[int, int] = {}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("message_csv")
    ap.add_argument("--orderbook", help="matching LOBSTER orderbook file; first row seeds the book")
    ap.add_argument("--out", required=True)
    ap.add_argument(
        "--tick", type=int, default=100, help="LOBSTER price units per tick (100 = $0.01)"
    )
    a = ap.parse_args(argv)
    msgs, stats = convert(a.message_csv, a.orderbook, a.tick)
    with open(a.out, "wb") as f:
        f.write(b"".join(m.pack() for m in msgs))
    print(f"wrote {len(msgs)} messages to {a.out}", file=sys.stderr)
    for k, v in sorted(stats.items()):
        print(f"  {k}: {v}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
