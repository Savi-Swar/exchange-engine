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
SCALING_N = (1, 2, 4, 10)
SCALING_TOL = 0.02
MIN_RUNNERS = 3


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


def claims_for(cells: dict[int, dict], rounds: list[dict], n_cells: int) -> dict:
    # every cell-round at 1M offered, whatever its round's N
    at_1m = [(c, r) for c, d in cells.items() for r in d.get("rounds", [])
             if not r.get("idle") and r.get("rate") == CELL_RATE]  # fmt: skip
    runners_1m = {c for c, _ in at_1m}
    c1 = (
        len(runners_1m) >= MIN_RUNNERS
        and len(cells) == n_cells
        and all(row_ok(r) and (answered_rate(r) or 0) >= CELL_KEEP for _, r in at_1m)
    )
    # claim 2: each cell's highest ladder rung kept at 0.99 of offered (and every lower rung)
    ceilings = {}
    for c, d in sorted(cells.items()):
        best = None
        for rate in LADDER:
            rs = [r for r in d.get("rounds", []) if not r.get("idle") and r.get("rate") == rate]
            if rs and all(row_ok(r) and (answered_rate(r) or 0) >= LADDER_KEEP * rate for r in rs):
                best = rate
            else:
                break
        ceilings[c] = best
    ladder_cells = [c for c, d in cells.items()
                    if any(r.get("rate") == LADDER[-1] and not r.get("idle")
                           for r in d.get("rounds", []))]  # fmt: skip
    c2 = (
        len(ladder_cells) >= MIN_RUNNERS
        and len(cells) == n_cells
        and all(
            ceilings[c] is not None and CEILING_LO <= ceilings[c] <= CEILING_HI
            for c in ladder_cells
        )  # fmt: skip
    )
    p99s = [((r.get("loadgen") or {}).get("rtt") or {}).get("p99_ns") for _, r in at_1m]
    c3 = c1 and bool(p99s) and all(p is not None and p < P99_NS_MAX for p in p99s)
    agg10 = [rd for rd in rounds if rd.get("cells") == AGG_CELLS and rd.get("rate") == CELL_RATE]
    c4 = bool(agg10) and all(
        rd["complete"] and rd["all_ok"] and (rd["aggregate_rate"] or 0) >= AGG_MIN for rd in agg10
    )
    scaling = {}
    for n in SCALING_N:
        rds = [rd for rd in rounds if rd.get("cells") == n and rd.get("rate") == CELL_RATE]
        scaling[str(n)] = [rd.get("per_cell_rate") for rd in rds]
    c5 = all(
        vals
        and all(
            rd["complete"] and rd["all_ok"] and rd["per_cell_rate"] is not None
            and abs(rd["per_cell_rate"] - CELL_RATE) <= SCALING_TOL * CELL_RATE
            for rd in rounds if rd.get("cells") == int(n) and rd.get("rate") == CELL_RATE
        )
        for n, vals in scaling.items()
    )  # fmt: skip
    return {
        "1_cell_sustains_1m": {
            "held": c1,
            "runners": len(runners_1m),
            "min_answered_rate": min((answered_rate(r) or 0) for _, r in at_1m) if at_1m else None,
            "all_ok": all(row_ok(r) for _, r in at_1m) if at_1m else False,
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
