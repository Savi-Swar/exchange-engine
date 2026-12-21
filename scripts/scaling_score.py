#!/usr/bin/env python3
"""Score the shard-scaling run (bench/predictions/2026-12-21-scaling.md).

  scaling_score.py build OUT.json --cells 10 --run RUN --commit SHA CELL.json [...]
  scaling_score.py check OUT.json

The run is `ten-shards.yml` with ROUNDS below: one shard and its binary load generator per
runner, round k run by the cells numbered below its N, every shard offered more than it can
answer, so a cell's answered rate is its capacity. With one shard per machine nothing is
shared, so near-linear here means adding shards does not slow any shard: each cell's rate
with all 10 running is compared with its own rate in the smallest N it runs, on the same
machine (a mix of runner types cannot fake or hide it). `check` recomputes from the raw cells.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ten_shards_score as ts  # noqa: E402  (row_ok, answered_rate, round_aggregate, row_of)

PREDICTION = "bench/predictions/2026-12-21-scaling.md"
CELLS = 10
RATE = 2_500_000
SECONDS = 4.0
COUNTS = (1, 2, 4, 6, 8, 10)
ORDER = COUNTS + tuple(reversed(COUNTS))  # 12 rounds: up, then down
ROUNDS = ",".join(f"{n}@{RATE}x{int(SECONDS)}" for n in ORDER)
SATURATED = 0.99  # claim 2: a cell answering at least this share of offered was not saturated
KEEP = 0.95  # claim 3: a cell's mean rate at N = 10 over its mean rate at its smallest N
SKEW_NS = 50_000_000  # claim 4: every loadgen started within 50 ms of the common start


def first_n(c: int) -> int:
    """The smallest shard count whose rounds cell c runs."""
    return next(n for n in COUNTS if c < n)


def score(cells: dict[int, dict], n_cells: int, run: str, commit: str) -> dict:
    expected = [{"cells": n, "rate": RATE, "seconds": SECONDS} for n in ORDER]
    spec = [
        {k: r.get(k) for k in ("cells", "rate", "seconds")}
        for r in (cells.get(0) or {}).get("rounds_spec", [])
    ]
    as_predicted = n_cells == CELLS and spec == expected
    rounds = [ts.round_aggregate(cells, k) for k in range(len(ORDER))]
    rate = {}  # (cell, round) -> answered rate, for rows that ran
    for k in range(len(ORDER)):
        for c in range(CELLS):
            r = ts.row_of(cells, c, k)
            if r is not None and ts.answered_rate(r):
                rate[(c, k)] = ts.answered_rate(r)

    per_n = []
    for n in COUNTS:
        ks = [k for k, m in enumerate(ORDER) if m == n]
        sums = [sum(rate.get((c, k), 0.0) for c in range(n)) for k in ks]
        per_n.append(
            {
                "n": n,
                "rounds": ks,
                "sum_of_cell_rates": [round(s, 1) for s in sums],
                "aggregate_rate": [rounds[k].get("aggregate_rate") for k in ks],
                "cpu_models": [(cells.get(c) or {}).get("cpu_model") for c in range(n)],
            }
        )

    ratios = []
    exact = []  # unrounded ratios, judged against KEEP (the rounded ones are for display)
    for c in range(CELLS):
        n0 = first_n(c)
        if n0 == CELLS:
            continue  # cells 8 and 9 run only at N = 10: nothing to compare
        lo = [rate.get((c, k)) for k, m in enumerate(ORDER) if m == n0]
        hi = [rate.get((c, k)) for k, m in enumerate(ORDER) if m == CELLS]
        ok = all(x is not None for x in lo + hi)
        exact.append(statistics.mean(hi) / statistics.mean(lo) if ok else None)
        ratios.append(
            {
                "cell": c,
                "cpu_model": (cells.get(c) or {}).get("cpu_model"),
                "first_n": n0,
                "rate_first_n": [round(x, 1) if x else None for x in lo],
                "rate_n10": [round(x, 1) if x else None for x in hi],
                "ratio": round(statistics.mean(hi) / statistics.mean(lo), 4) if ok else None,
            }
        )

    complete = as_predicted and all(r.get("complete") and r.get("all_ok") for r in rounds)
    rows_ran = [(c, k) for k, n in enumerate(ORDER) for c in range(n)]
    saturated = complete and all(rate.get(ck, RATE) < SATURATED * RATE for ck in rows_ran)
    kept = complete and all(x is not None and x >= KEEP for x in exact)
    skews = [r.get("start_skew_ns_max") for r in rounds]
    together = complete and all(s is not None and s <= SKEW_NS for s in skews)
    held = {
        "1_every_round_complete": complete,
        "2_every_cell_saturated": saturated,
        "3_no_shard_slowed_by_more_shards": kept,
        "4_rounds_started_together": together,
    }
    return {
        "kind": "scaling-score",
        "prediction": PREDICTION,
        "run": run,
        "commit": commit,
        "cells_reported": sorted(cells),
        "rounds_as_predicted": as_predicted,
        "rounds": rounds,
        "per_n": per_n,
        "cell_ratios": [x for x in ratios],
        "min_ratio": min((x["ratio"] for x in ratios if x["ratio"] is not None), default=None),
        "start_skew_ns_max": max((s for s in skews if s is not None), default=None),
        "claims": {k: {"held": v} for k, v in held.items()},
        "row_met": all(held.values()),
    }


def load_cells(paths: list[str]) -> dict[int, dict]:
    cells = {}
    for p in paths:
        d = json.loads(Path(p).read_text())
        cells[int(d["cell"])] = d
    return cells


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        cells = {int(k): v for k, v in doc["raw"].items()}
        want = score(cells, doc["cells_expected"], doc["run"], doc["commit"])
        got = {k: v for k, v in doc.items() if k not in ("raw", "cells_expected")}
        if got != want:
            print("differs:", sorted(k for k in want if got.get(k) != want[k]))
            return 1
        print("ok")
        return 0
    if len(argv) >= 8 and argv[0] == "build":
        out = Path(argv[1])
        opts = dict(zip(argv[2:8:2], argv[3:8:2], strict=True))
        n, run, commit = int(opts["--cells"]), opts["--run"], opts["--commit"]
        cells = load_cells(argv[8:])
        doc = score(cells, n, run, commit)
        doc["cells_expected"] = n
        doc["raw"] = {str(c): d for c, d in sorted(cells.items())}
        out.write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({**doc["claims"], "row_met": doc["row_met"]}, indent=1))
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
