#!/usr/bin/env python3
"""Aggregates and scores the 10-shard run (bench/predictions/2026-12-18-ten-shards.md).

  ten_shards_score.py build OUT.json --cells N --run RUN --commit SHA CELL.json [...]
  ten_shards_score.py check OUT.json

`build` takes every cell's raw scripts/ten_shards_cell.py result, keeps it whole, and
adds per round the aggregate over the cells that ran it, then the claims' verdicts.
`check` recomputes every aggregate and verdict from the raw results kept in OUT and
exits 1 if any differs. A figure that is missing (a cell that never reported, a round
not run, a value not recorded) makes its claim false.

Aggregate rate of round k = messages answered by every cell that ran it / (the latest
cell's last answer - the round's common start), on the runners' wall clocks: one window,
never a sum of separately timed cells.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-18-ten-shards.md"
CELL_RATE = 1_000_000
CELL_KEEP = 990_000  # claim 1: answered/s at 1M offered
LADDER = (1_000_000, 1_250_000, 1_500_000, 2_000_000)
LADDER_KEEP = 0.99  # claim 2: a rung passes at this share of offered
CEILING_LO, CEILING_HI = 1_250_000, 2_000_000
P99_NS_MAX = 2_000_000
AGG_CELLS = 10
AGG_MIN = 9_900_000
SCALING_TOL = 0.02
# The prediction's round table (its Definitions): cells running it, per-cell rate, window.
EXPECTED_ROUNDS = [
    {"cells": 1, "rate": 1_000_000, "seconds": 10.0},
    {"cells": 2, "rate": 1_000_000, "seconds": 10.0},
    {"cells": 4, "rate": 1_000_000, "seconds": 10.0},
    {"cells": 10, "rate": 1_000_000, "seconds": 10.0},
    {"cells": 10, "rate": 1_250_000, "seconds": 5.0},
    {"cells": 10, "rate": 1_500_000, "seconds": 5.0},
    {"cells": 10, "rate": 2_000_000, "seconds": 5.0},
]
CLAIM1_ROUNDS = (0, 1, 2, 3)  # N = 1, 2, 4, 10 at 1M/s: claims 1, 3 and 5
LADDER_ROUNDS = {1_000_000: 3, 1_250_000: 4, 1_500_000: 5, 2_000_000: 6}  # claim 2's rungs
AGG_ROUND = 3  # claim 4


def row_ok(r: dict) -> bool:
    """A cell's round with every request answered, rc 0, and its log replayed identically."""
    lg = r.get("loadgen") or {}
    return (
        not r.get("idle")
        and r.get("loadgen_rc") == 0
        and lg.get("errors") == 0
        and lg.get("status_frames") == 0
        and lg.get("messages") == r.get("count")
        and (r.get("replay") or {}).get("identical") is True
    )


def answered_rate(r: dict) -> float | None:
    lg = r.get("loadgen") or {}
    s = lg.get("seconds")
    if not s:
        return None
    return (lg.get("messages", 0) - lg.get("errors", 0) - lg.get("status_frames", 0)) / s


def round_aggregate(cells: dict[int, dict], k: int) -> dict:
    """Round k over every cell numbered below its N; a cell with no row counts as missing."""
    spec = None
    rows, missing = [], []
    for c, doc in sorted(cells.items()):
        rd = next((r for r in doc.get("rounds", []) if r.get("round") == k), None)
        if rd is not None and spec is None:
            spec = {key: rd.get(key) for key in ("cells", "rate", "seconds", "start_unix_ms")}
        if rd is not None and not rd.get("idle"):
            rows.append((c, rd))
    if spec is None:
        return {"round": k, "complete": False}
    n = spec["cells"]
    have = {c for c, _ in rows}
    missing = [c for c in range(n) if c not in have]
    start_ns = (spec.get("start_unix_ms") or 0) * 1_000_000
    answered = sum(
        (r.get("loadgen") or {}).get("messages", 0)
        - (r.get("loadgen") or {}).get("errors", 0)
        - (r.get("loadgen") or {}).get("status_frames", 0)
        for _, r in rows
    )
    ends = [(r.get("loadgen") or {}).get("end_unix_ns") for _, r in rows]
    starts = [(r.get("loadgen") or {}).get("start_unix_ns") for _, r in rows]
    agg = None
    if rows and start_ns and all(ends):
        window = (max(ends) - start_ns) / 1e9
        agg = answered / window if window > 0 else None
    return {
        "round": k,
        **spec,
        "complete": not missing and len(rows) == n,
        "missing_cells": missing,
        "all_ok": bool(rows) and not missing and all(row_ok(r) for _, r in rows),
        "answered": answered,
        "aggregate_rate": round(agg, 1) if agg is not None else None,
        "per_cell_rate": round(agg / n, 1) if agg is not None else None,
        "window_s": round((max(ends) - start_ns) / 1e9, 6)
        if rows and start_ns and all(ends)
        else None,
        # each loadgen's own start minus the common start (it should be 0: the same instant)
        "start_skew_ns_max": max(abs(s - start_ns) for s in starts)
        if starts and all(starts) and start_ns
        else None,
        "cells_detail": [
            {
                "cell": c,
                "cpu_model": cells[c].get("cpu_model"),
                "ok": row_ok(r),
                "answered_rate": round(answered_rate(r), 1) if answered_rate(r) else None,
                "rtt_p99_ns": ((r.get("loadgen") or {}).get("rtt") or {}).get("p99_ns"),
                "server_cpu_us_per_msg": r.get("server_cpu_us_per_msg"),
                "loadgen_cpu_us_per_msg": r.get("loadgen_cpu_us_per_msg"),
                "busy_cores": r.get("busy_cores"),
            }
            for c, r in rows
        ],
    }


def row_of(cells: dict[int, dict], c: int, k: int) -> dict | None:
    """Cell c's row for round k if it ran it, else None (no file, no row, or idle)."""
    rows = (cells.get(c) or {}).get("rounds", [])
    return next((r for r in rows if r.get("round") == k and not r.get("idle")), None)


def rounds_as_predicted(cells: dict[int, dict], n_cells: int) -> bool:
    """The scored run is the prediction's: 10 cells, each running its round table."""
    return n_cells == AGG_CELLS and all(
        (cells.get(c) or {}).get("rounds_spec") == EXPECTED_ROUNDS for c in range(n_cells)
    )


def claims_for(cells: dict[int, dict], rounds: list[dict], n_cells: int) -> dict:
    as_predicted = rounds_as_predicted(cells, n_cells)
    # claim 1: every cell below N in rounds 0 to 3, 17 cell-rounds; a missing one fails it
    c1_rows = [(c, k, row_of(cells, c, k)) for k in CLAIM1_ROUNDS
               for c in range(EXPECTED_ROUNDS[k]["cells"])]  # fmt: skip
    c1 = as_predicted and all(
        r is not None and row_ok(r) and (answered_rate(r) or 0) >= CELL_KEEP for _, _, r in c1_rows
    )
    # claim 2: rung 1.0M is round 3, then rounds 4 to 6; every cell, every lower rung passed
    ceilings = {}
    for c in range(n_cells):
        best = None
        for rate in LADDER:
            r = row_of(cells, c, LADDER_ROUNDS[rate])
            if r is not None and row_ok(r) and (answered_rate(r) or 0) >= LADDER_KEEP * rate:
                best = rate
            else:
                break
        ceilings[c] = best
    c2 = as_predicted and all(
        ceilings[c] is not None and CEILING_LO <= ceilings[c] <= CEILING_HI for c in range(n_cells)
    )
    p99s = [((r or {}).get("loadgen") or {}).get("rtt", {}).get("p99_ns") for _, _, r in c1_rows]
    c3 = c1 and all(p is not None and p < P99_NS_MAX for p in p99s)
    agg10 = [rd for rd in rounds if rd.get("round") == AGG_ROUND]
    c4 = (
        as_predicted
        and len(agg10) == 1
        and all(
            rd.get("complete") and rd.get("all_ok") and (rd.get("aggregate_rate") or 0) >= AGG_MIN
            for rd in agg10
        )
    )
    scaling = {}
    c5 = as_predicted
    for k in CLAIM1_ROUNDS:
        rd = next((x for x in rounds if x.get("round") == k), {})
        scaling[str(EXPECTED_ROUNDS[k]["cells"])] = rd.get("per_cell_rate")
        c5 = c5 and bool(
            rd.get("complete")
            and rd.get("all_ok")
            and rd.get("per_cell_rate") is not None
            and abs(rd["per_cell_rate"] - CELL_RATE) <= SCALING_TOL * CELL_RATE
        )
    rates_1m = [answered_rate(r) for _, _, r in c1_rows if r is not None]
    return {
        "1_cell_sustains_1m": {
            "held": c1,
            "cell_rounds_expected": len(c1_rows),
            "cell_rounds_present": sum(r is not None for _, _, r in c1_rows),
            "min_answered_rate": min((x or 0) for x in rates_1m) if rates_1m else None,
            "all_ok": bool(c1_rows) and all(r is not None and row_ok(r) for _, _, r in c1_rows),
        },
        "2_ceiling_1_25_to_2m": {
            "held": c2,
            "ceilings": {str(c): v for c, v in ceilings.items()},
            "note": "the ladder tops out at 2.0M: a ceiling of 2,000,000 means at least that",
        },
        "3_rtt_p99_under_2ms_at_1m": {
            "held": c3,
            "max_p99_ns": max((p for p in p99s if p is not None), default=None),
        },
        "4_aggregate_10m": {
            "held": c4,
            "aggregate_rates": [rd.get("aggregate_rate") for rd in agg10],
        },
        "5_scaling_within_2pct": {"held": c5, "per_cell_rate_by_n": scaling},
    }


def score(cells: dict[int, dict], n_cells: int, run: str, commit: str) -> dict:
    nrounds = max(
        (max(len(d.get("rounds", [])), len(d.get("rounds_spec", []))) for d in cells.values()),
        default=0,
    )
    rounds = [round_aggregate(cells, k) for k in range(nrounds)]
    return {
        "kind": "ten-shards-score",
        "prediction": PREDICTION,
        "run": run,
        "commit": commit,
        "cells_expected": n_cells,
        "cells_reported": sorted(cells),
        "cpu_models": sorted({d.get("cpu_model") or "?" for d in cells.values()}),
        "rounds": rounds,
        "rounds_as_predicted": rounds_as_predicted(cells, n_cells),
        "claims": claims_for(cells, rounds, n_cells),
    }


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "build":
        out, rest = Path(argv[1]), argv[2:]
        opts, files = {}, []
        i = 0
        while i < len(rest):
            if rest[i] in ("--cells", "--run", "--commit"):
                opts[rest[i][2:]] = rest[i + 1]
                i += 2
            else:
                files.append(rest[i])
                i += 1
        cells = {}
        for f in files:
            d = json.loads(Path(f).read_text())
            cells[int(d["cell"])] = d
        doc = score(cells, int(opts["cells"]), opts.get("run", ""), opts.get("commit", ""))
        doc["raw"] = {str(c): d for c, d in sorted(cells.items())}
        out.write_text(json.dumps(doc, indent=1) + "\n")
        for name, cl in doc["claims"].items():
            print(f"{name}: {'held' if cl['held'] else 'MISSED'}")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        cells = {int(c): d for c, d in doc["raw"].items()}
        again = score(cells, doc["cells_expected"], doc["run"], doc["commit"])
        bad = [k for k in again if again[k] != doc.get(k)]
        if bad:
            print(f"differs: {bad}")
            return 1
        print("ok")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
