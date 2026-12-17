"""Per-round summary of the no-sync stall measurements (scripts/nosync_stall_measure.py).

  python3 scripts/nosync_stall_summary.py build|check

Reads tools/tests/evidence/nosync_stall/spin<N>-<variant>.json (every Submit's time;
N = busy loops started beside the run) and writes, or compares with,
tools/tests/evidence/nosync_stall_rounds.json.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
RAW = REPO / "tools" / "tests" / "evidence" / "nosync_stall"
OUT = REPO / "tools" / "tests" / "evidence" / "nosync_stall_rounds.json"
VARIANTS = ("clean", "inject90", "inject30")
SPINNERS = (0, 8)
DOC = (
    "Per-round summary of scripts/nosync_stall_measure.py on one Mac, 2026-12-16, "
    "built by scripts/nosync_stall_summary.py from tools/tests/evidence/nosync_stall/: "
    "500 SDK Submits at 100/s per round, no subscriber, both kinds of shard, under "
    "~/Projects/bin/guarded (nice 10). clean = main a90685c; injectN = "
    "EXCHANGE_TEST_SUBMIT_DELAY_MS=N on every 100th order (one stall a second, the gRPC "
    "1.51 pattern). spinners = busy Python loops (nice 0) started beside the run."
)


def summary() -> dict:
    rows = []
    for spin in SPINNERS:
        for v in VARIANTS:
            d = json.loads((RAW / f"spin{spin}-{v}.json").read_text())
            for r in d["rows"]:
                t = sorted(r["took_us"])
                rows.append(
                    {
                        "kind": r["kind"],
                        "variant": v,
                        "spinners": spin,
                        "round": r["round"],
                        "load_1m_before": r["load_1m_before"],
                        "load_1m_after": r["load_1m_after"],
                        "p50_us": t[len(t) // 2],
                        "slowest_5_us": t[-5:][::-1],
                        "over_20ms": sum(x > 20_000 for x in t),
                        "over_20ms_us": [x for x in r["took_us"] if x > 20_000],
                        "over_45ms": sum(x > 45_000 for x in t),
                    }
                )
    return {
        "_doc": DOC,
        "cpu_model": "Apple M4",
        "commit": "a90685c4f5373859bb495039adba29828c2fc101",
        "rate": 100,
        "orders": 500,
        "rows": rows,
    }


def main(argv: list[str]) -> int:
    s = summary()
    if argv == ["build"]:
        OUT.write_text(json.dumps(s, indent=1) + "\n")
        return 0
    if argv == ["check"]:
        ok = json.loads(OUT.read_text()) == s
        print("nosync_stall_rounds.json:", "matches" if ok else "DIFFERS from the raw files")
        return 0 if ok else 1
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
