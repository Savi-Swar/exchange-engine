"""Measure SDK Submit latency the way test_no_sync_methods.py does (100/s, 500 per
round, no subscriber), on both kinds of shard, and write every Submit's time.

  cd tools && uv run python ../scripts/nosync_stall_measure.py OUT.json VARIANT ROUNDS [KIND...]

VARIANT: clean | inject90 | inject30. An inject variant starts the server with
EXCHANGE_TEST_SUBMIT_DELAY_MS=<ms> and _QTY=7, and gives every 100th order qty 7, so
one Submit a second waits that long: the shape of the gRPC 1.51 stall (about once a
second, 90 to 100 ms unreplicated; 20 to 75 ms replicated).
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path.cwd() / "tests"))
import test_no_sync_methods as t  # noqa: E402

DELAY_QTY = 7


def one_round(c, inject: bool) -> list[float]:
    took = []
    t0 = time.perf_counter()
    for i in range(t.ORDERS):
        due = t0 + i / t.RATE
        while (now := time.perf_counter()) < due:
            time.sleep(due - now)
        qty = DELAY_QTY if inject and i % 100 == 50 else 1
        a = time.perf_counter()
        c.new(symbol=0, side=t.BUY if i % 2 else t.SELL, qty=qty, price=100)
        took.append(round((time.perf_counter() - a) * 1e6, 1))
    return took


def main(argv: list[str]) -> int:
    out, variant, rounds = Path(argv[0]), argv[1], int(argv[2])
    kinds = argv[3:] or ["unreplicated", "replicated"]
    inject = variant != "clean"
    if inject:
        os.environ["EXCHANGE_TEST_SUBMIT_DELAY_MS"] = variant.removeprefix("inject")
        os.environ["EXCHANGE_TEST_SUBMIT_DELAY_QTY"] = str(DELAY_QTY)
    rows = []
    for kind in kinds:
        with tempfile.TemporaryDirectory() as d:
            s = t.Shard(Path(d), kind == "replicated")
            try:
                c = t.ready_client(s)
                for r in range(rounds):
                    load0 = os.getloadavg()[0]
                    took = one_round(c, inject)
                    rows.append(
                        {
                            "kind": kind,
                            "variant": variant,
                            "round": r,
                            "load_1m_before": round(load0, 2),
                            "load_1m_after": round(os.getloadavg()[0], 2),
                            "took_us": took,
                        }
                    )
                    over = sum(x > 20_000 for x in took)
                    print(
                        kind,
                        variant,
                        r,
                        "load",
                        round(load0, 2),
                        "over20",
                        over,
                        "max_ms",
                        round(max(took) / 1e3, 1),
                        flush=True,
                    )
                c.close()
            finally:
                s.close()
    out.write_text(json.dumps({"rate": t.RATE, "orders": t.ORDERS, "rows": rows}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
