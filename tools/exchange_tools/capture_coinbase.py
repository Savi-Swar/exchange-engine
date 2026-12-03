"""Capture Coinbase Exchange level-3 order flow (the `full` channel) to JSONL.

    uv run python -m exchange_tools.capture_coinbase ../data/coinbase/btcusd.jsonl --minutes 10

Every message is written verbatim (one JSON object per line). The `full`
channel carries received/open/done/match/change events for every order on the
book, which is the crypto equivalent of NASDAQ ITCH level-3 data. Public feed,
no key needed. Source: https://docs.cdp.coinbase.com/exchange/docs/websocket-channels
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time

import websockets

URL = "wss://ws-feed.exchange.coinbase.com"


async def capture(out: str, product: str, minutes: float) -> int:
    n = 0
    deadline = time.time() + minutes * 60
    sub = {"type": "subscribe", "product_ids": [product], "channels": ["full"]}
    with open(out, "w") as f:
        while time.time() < deadline:
            try:
                async with websockets.connect(URL, max_size=2**22) as ws:
                    await ws.send(json.dumps(sub))
                    while time.time() < deadline:
                        msg = await asyncio.wait_for(ws.recv(), timeout=30)
                        f.write(msg if isinstance(msg, str) else msg.decode())
                        f.write("\n")
                        n += 1
                        if n % 20000 == 0:
                            print(f"{n} messages", file=sys.stderr)
            except (TimeoutError, OSError, websockets.WebSocketException) as e:
                print(f"reconnect after {e!r}", file=sys.stderr)
                await asyncio.sleep(1)
    return n


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("out")
    ap.add_argument("--product", default="BTC-USD")
    ap.add_argument("--minutes", type=float, default=10)
    a = ap.parse_args(argv)
    n = asyncio.run(capture(a.out, a.product, a.minutes))
    print(f"captured {n} messages to {a.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
