"""Subscribe to a shard's gRPC market data stream and print a summary.

uv run mdwatch --target 127.0.0.1:50051 --seconds 5 [--symbols 0,3]
"""

from __future__ import annotations

import argparse
import json
import sys
import time

import grpc

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

TYPE = {0: "level", 1: "trade", 2: "snapshot", 3: "heartbeat"}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--target", default="127.0.0.1:50051")
    ap.add_argument("--seconds", type=float, default=5)
    ap.add_argument("--symbols", default="")
    ap.add_argument("--depth", type=int, default=5)
    a = ap.parse_args(argv)
    syms = [int(x) for x in a.symbols.split(",") if x]
    chan = grpc.insecure_channel(a.target)
    stub = rpc.ExchangeStub(chan)
    counts = dict.fromkeys(TYPE.values(), 0)
    batches = 0
    dropped = False
    last_seq = 0
    seq_regress = 0
    top: dict[int, dict] = {}
    deadline = time.time() + a.seconds
    stream = stub.SubscribeMarketData(pb.MarketDataRequest(symbols=syms, depth=a.depth))
    try:
        for batch in stream:
            batches += 1
            for u in batch.updates:
                counts[TYPE.get(u.type, "?")] = counts.get(TYPE.get(u.type, "?"), 0) + 1
                if u.type in (0, 2):
                    t = top.setdefault(u.symbol, {"bids": {}, "asks": {}})
                    side = "bids" if u.side == 0 else "asks"
                    if u.qty == 0:
                        t[side].pop(u.price, None)
                    else:
                        t[side][u.price] = u.qty
                if u.type in (0, 1):
                    if u.seq < last_seq:
                        seq_regress += 1
                    last_seq = max(last_seq, u.seq)
            if batch.flags & 1:
                dropped = True
            if time.time() > deadline:
                stream.cancel()
                break
    except grpc.RpcError as e:
        if e.code() != grpc.StatusCode.CANCELLED:  # type: ignore[attr-defined]
            print(f"rpc error: {e}", file=sys.stderr)
            return 1
    summary = {
        "batches": batches,
        "updates": counts,
        "dropped": dropped,
        "seq_regressions": seq_regress,
        "symbols": len(top),
        "best": {
            s: {
                "bid": max(t["bids"]) if t["bids"] else None,
                "ask": min(t["asks"]) if t["asks"] else None,
            }
            for s, t in sorted(top.items())
        },
    }
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
