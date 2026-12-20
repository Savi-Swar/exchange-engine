#!/usr/bin/env python3
"""Aggregates and scores the 3-shard gRPC run (bench/predictions/2026-12-20-grpc-shards.md).

  grpc_shards_score.py build OUT.json --cells N --run RUN --commit SHA CELL.json [...]
  grpc_shards_score.py check OUT.json

The cells are scripts/ten_shards_cell.py --client grpc: one shard and one gRPC stream
loadgen per hosted runner, every round started on one wall-clock instant. `build` keeps
every cell's raw result whole and adds per round the aggregate over the cells that ran
it (ten_shards_score.round_aggregate: messages answered by all cells / (latest last
answer - the common start)), then the claims. `check` recomputes everything from the
raw results kept in OUT and exits 1 if anything differs. A figure that is missing (a
cell that never reported, a round not run, a value not recorded) makes its claim false.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ten_shards_score as ts  # noqa: E402

PREDICTION = "bench/predictions/2026-12-20-grpc-shards.md"
CELLS = 3
TARGET_RATE = 50_000  # per shard, the roadmap's
RATE_KEEP = 0.99  # claim 1: answered/s per cell at this share of offered
P99_NS_MAX = 1_000_000  # claims 2 and 3: under 1 ms
WARMUP = 30_000
# The prediction's round table: cells running it, per-cell rate, window.
EXPECTED_ROUNDS = [{"cells": 3, "rate": TARGET_RATE, "seconds": 20.0}] * 5 + [
    {"cells": 3, "rate": 75_000, "seconds": 20.0},
    {"cells": 3, "rate": 100_000, "seconds": 20.0},
]
TARGET_ROUNDS = (
    0,
    1,
    2,
    3,
    4,
)  # claims 1 to 4; rounds 5 and 6 are reported, not scored
# Claim 5: RTT p99 bound per CPU model, from the exploration probes. A model with no
# cell in the run is not scored; a cell on a model not listed is not scored here.
MODEL_P99_NS_MAX = {
    "Intel(R) Xeon(R) 6975P-C": 350_000,
    "AMD EPYC 9V74 80-Core Processor": 800_000,
}


def row_ok(r: dict) -> bool:
    """A cell's round with every request answered over streams that all stayed up, rc 0,
    the prediction's client and warmup, and its log replayed identically."""
    lg = r.get("loadgen") or {}
    return (
        ts.row_ok(r)
        and lg.get("streams_failed") == 0
        and lg.get("mode") == "stream"
        and lg.get("stream_client") == "callback"
        and lg.get("stream_channels") == "per-target"
        and lg.get("wait") == "sleep"
        and lg.get("warmup") == WARMUP
    )


def quantile(r: dict | None, hist: str, key: str = "p99_ns") -> int | None:
    v = (((r or {}).get("loadgen") or {}).get(hist) or {}).get(key)
    return v if isinstance(v, int) else None


def rounds_as_predicted(cells: dict[int, dict], n_cells: int) -> bool:
    """The scored run is the prediction's: 3 cells, each running its round table over gRPC."""
    return n_cells == CELLS and all(
        (cells.get(c) or {}).get("rounds_spec") == EXPECTED_ROUNDS
        and (cells.get(c) or {}).get("client") == "grpc"
        and (cells.get(c) or {}).get("warmup") == WARMUP
        for c in range(n_cells)
    )


def target_rows(cells: dict[int, dict]) -> list[tuple[int, int, dict | None]]:
    """(cell, round, row or None) for every cell-round the target claims need: 15."""
    return [(c, k, ts.row_of(cells, c, k)) for k in TARGET_ROUNDS for c in range(CELLS)]


def claims_for(cells: dict[int, dict], rounds: list[dict], n_cells: int) -> dict:
    asp = rounds_as_predicted(cells, n_cells)
    rows = target_rows(cells)
    present = [r for _, _, r in rows if r is not None]
    complete = asp and len(present) == len(rows)

    rates = [ts.answered_rate(r) for r in present]
    c1 = (
        complete
        and all(row_ok(r) for r in present)
        and all(x is not None and x >= RATE_KEEP * TARGET_RATE for x in rates)
    )

    rtt = [quantile(r, "rtt") for r in present]
    resp = [quantile(r, "response_time") for r in present]
    c2 = complete and c1 and all(v is not None and v < P99_NS_MAX for v in rtt)
    c3 = complete and c1 and all(v is not None and v < P99_NS_MAX for v in resp)

    aggs = [rounds[k].get("aggregate_rate") if k < len(rounds) else None for k in TARGET_ROUNDS]
    c4 = (
        complete
        and c1
        and all(k < len(rounds) and rounds[k].get("all_ok") for k in TARGET_ROUNDS)
        and all(x is not None and x >= RATE_KEEP * CELLS * TARGET_RATE for x in aggs)
    )

    by_model: dict[str, list[int | None]] = {}
    for c, _, r in rows:
        m = (cells.get(c) or {}).get("cpu_model") or "?"
        if m in MODEL_P99_NS_MAX and r is not None:
            by_model.setdefault(m, []).append(quantile(r, "rtt"))
    c5_models = {
        m: {
            "bound_ns": MODEL_P99_NS_MAX[m],
            "max_ns": max((v for v in vs if v is not None), default=None),
            "held": all(v is not None and v <= MODEL_P99_NS_MAX[m] for v in vs),
        }
        for m, vs in sorted(by_model.items())
    }
    c5 = complete and c1 and bool(c5_models) and all(x["held"] for x in c5_models.values())

    def span(vs: list) -> list | None:
        vs = [v for v in vs if v is not None]
        return [min(vs), max(vs)] if vs else None

    return {
        "claim1_all_answered_at_50k": {
            "held": c1,
            "cell_rounds": len(present),
            "answered_rate_range": span([round(x, 1) if x else None for x in rates]),
        },
        "claim2_rtt_p99_under_1ms": {"held": c2, "rtt_p99_ns_range": span(rtt)},
        "claim3_response_p99_under_1ms": {
            "held": c3,
            "response_p99_ns_range": span(resp),
        },
        "claim4_aggregate_150k_in_one_window": {"held": c4, "aggregate_rates": aggs},
        "claim5_rtt_p99_per_model": {"held": c5, "models": c5_models},
    }


def score(cells: dict[int, dict], n_cells: int, run: str, commit: str) -> dict:
    nrounds = max(
        (max(len(d.get("rounds", [])), len(d.get("rounds_spec", []))) for d in cells.values()),
        default=0,
    )
    rounds = [ts.round_aggregate(cells, k) for k in range(nrounds)]
    return {
        "kind": "grpc-shards-score",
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
