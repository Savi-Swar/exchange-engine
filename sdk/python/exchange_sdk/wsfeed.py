"""Market data from md_ws_gateway (the external websocket leg) into L2Books.

The gateway sends one JSON object per text frame: for each symbol a snapshot
(snapshot_begin, one "snap" per resting level, snapshot_end), then every "l2"
delta and "trade" in engine sequence order, plus heartbeats. A bot that takes its
feed from here sees the same book as one on the gRPC stream; the competition uses
both so both front ends carry real traffic.
"""

from __future__ import annotations

import json
import threading

from exchange_sdk.book import BUY, MD_LEVEL, MD_SNAPSHOT, MD_TRADE, SELL, L2Book


def parse(frame: str | bytes) -> tuple[str, int, int, int, int, int, int] | None:
    """One frame -> ("begin", symbol, 0, 0, 0, 0, seq) for snapshot_begin,
    ("md", symbol, mtype, side, price, qty, seq) for snap/l2/trade, None otherwise."""
    o = json.loads(frame)
    t = o.get("t")
    if t == "snapshot_begin":
        return ("begin", o["s"], 0, 0, 0, 0, o.get("seq", 0))
    mtype = {"snap": MD_SNAPSHOT, "l2": MD_LEVEL, "trade": MD_TRADE}.get(t)
    if mtype is None:
        return None
    side = BUY if o["side"] == "b" else SELL
    return ("md", o["s"], mtype, side, o["px"], o["qty"], o.get("seq", 0))


def apply(books: dict[int, L2Book], parsed) -> None:
    kind, sym, mtype, side, px, qty, seq = parsed
    if kind == "begin":  # a fresh snapshot replaces whatever the book held
        books[sym] = L2Book(sym, last_seq=seq)
        return
    b = books.get(sym)
    if b is None:
        b = books[sym] = L2Book(sym)
    b.apply(mtype, side, px, qty, seq)


def run(
    url: str,
    books: dict[int, L2Book],
    lock: threading.Lock,
    stop: threading.Event,
    stats: dict,
) -> None:
    """Read frames until `stop` is set or the gateway closes; counts in `stats`."""
    from websockets.sync.client import connect

    stats.setdefault("ws_frames", 0)
    try:
        with connect(url, max_size=None, open_timeout=10) as ws:
            while not stop.is_set():
                try:
                    frame = ws.recv(timeout=0.5)
                except TimeoutError:
                    continue
                p = parse(frame)
                stats["ws_frames"] += 1
                if p is None:
                    continue
                with lock:
                    apply(books, p)
    except Exception as ex:  # noqa: BLE001
        if not stop.is_set():
            stats["ws_error"] = repr(ex)
