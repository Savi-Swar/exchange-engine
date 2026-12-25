#!/usr/bin/env python3
"""The per-book sizing check behind bench/predictions/2026-12-25-tenshard-reserve.md.

  cd tools && uv run gen-flow /tmp/flow.bin -n 10000000 -k 8 -s 1
  cd tools && uv run python ../scripts/tenshard_reserve_sizing.py /tmp/flow.bin --out OUT.json

Runs the input through the Python reference book (tools/exchange_tools/refbook.py, the
differential tests' book: the same events as the C++ engine, byte for byte) outside the
server, and records each of the 8 books' resting orders and its peak (the most resting at
once so far) at 1M, 2M, 5M, 8M and 10M messages. The C++ book takes a pool slot only when
an order rests and frees it when the order leaves, reusing freed slots first, so its pool
size is this peak. Events are counted, not kept.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools"))
from exchange_tools import wire as w  # noqa: E402
from exchange_tools.refbook import RefEngine  # noqa: E402

SYMBOLS = 8
CHECKPOINTS = (1_000_000, 2_000_000, 5_000_000, 8_000_000, 10_000_000)
RESERVE = 524_288  # --initial-orders in the scored run


def sizing(data: bytes, symbols: int = SYMBOLS, checkpoints=CHECKPOINTS) -> dict:
    eng = RefEngine(symbols)
    events = 0

    def count(*_args) -> None:
        nonlocal events
        events += 1

    eng.emit = count  # the books call sink.emit; keep nothing
    books = [b.orders for b in eng.books]
    peak = [0] * symbols
    per_book_input = [0] * symbols
    marks = set(checkpoints)
    out = {}
    n = 0
    for m in w.iter_messages(data):
        eng.apply(m)
        n += 1
        if m.symbol < symbols:
            per_book_input[m.symbol] += 1
            k = len(books[m.symbol])
            if k > peak[m.symbol]:
                peak[m.symbol] = k
        if n in marks:
            resting = [len(b) for b in books]
            out[str(n)] = {
                "resting": resting,
                "peak": list(peak),
                "peak_minus_resting_max": max(p - r for p, r in zip(peak, resting, strict=True)),
            }
    last = out.get(str(max(checkpoints)))
    doc = {
        "messages": n,
        "events": events,
        "symbols": symbols,
        "input_per_book": per_book_input,
        "checkpoints": out,
    }
    if last:
        top = max(last["peak"])
        doc["largest_peak"] = top
        doc["reserve"] = RESERVE
        doc["largest_peak_share_of_reserve"] = round(top / RESERVE, 4)
        doc["headroom"] = RESERVE - top
        # straight-line reach of the reserve by the largest book (peaks grow about linearly)
        doc["reserve_reached_near_messages"] = int(RESERVE / top * n)
    return doc


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("input")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    data = Path(a.input).read_bytes()
    doc = {
        "kind": "tenshard-reserve-sizing",
        "input": {
            "gen_flow": "-n 10000000 -k 8 -s 1",
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        },
        **sizing(data),
    }
    Path(a.out).write_text(json.dumps(doc, indent=1) + "\n")
    print(json.dumps({k: doc[k] for k in ("messages", "largest_peak", "headroom")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
