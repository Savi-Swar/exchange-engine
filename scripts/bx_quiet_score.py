#!/usr/bin/env python3
"""Score: the BX day through 3 shards on a quiet M4 (gate 0.5 busy cores).

bench/predictions/2026-12-17-bx-quiet-gate.md

  bx_quiet_score.py build RESULT.json   add `scored` to scripts/m4_3shard.py's result
  bx_quiet_score.py check RESULT.json   recompute `scored`; exit 1 on any difference

RESULT has clients `bx` and `synthetic`, each with engine and echo rows, from
`m4_3shard.py --gate 0.5 --gate-cap-s 600`. The summary is bx_replay_score.py's
end-to-end one (RTT ranges and medians, per-block ratios, the synthetic engine
spread, the reading by the noise rule) plus each row's gate wait and both busy-core
readings. Claims, as the prediction words them:
  1 sound: every row 0 errors and achieved at least 99% of the offered rate; every
    engine row's shard logs replay to the same events
  2 every row's cool-down reading at most 0.5 busy cores (the gate met)
  3 every row's RTT p99 between 50 and 100 us
  4 each input and arm: the median RTT p99 of its rows within 57 to 82 us
  5 the synthetic engine rows' spread (max / min RTT p99) at most 1.5
  6 each block: BX engine RTT p99 / synthetic's within 0.67 to 1.5
  7 each block: the same for the echo rows
  8 every BX engine row: RTT p99.9 under 1 ms
A claim that needs a figure a row did not record is false. Standard library only.
"""

from __future__ import annotations

import importlib.util
import json
import statistics
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-17-bx-quiet-gate.md"
GATE = 0.5


def _replay_score():
    p = Path(__file__).resolve().parent / "bx_replay_score.py"
    spec = importlib.util.spec_from_file_location("bx_replay_score", p)
    mod = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("bx_replay_score", mod)
    spec.loader.exec_module(mod)
    return mod


brs = _replay_score()


def score(d: dict) -> dict:
    rows = d["rows"]
    summary, base = brs.e2e(d, None)
    cells = {(c, a): [r for r in rows if r["client"] == c and r["arm"] == a]
             for c in brs.CLIENTS for a in brs.ARMS}  # fmt: skip
    full = all(len(v) == len({r["block"] for r in rows}) and v for v in cells.values())
    p99 = {k: [r["loadgen"]["rtt"]["p99_ns"] for r in v] for k, v in cells.items()}
    gate = [(r.get("cool_down") or {}) for r in rows]
    summary["gate_rows"] = [
        {"client": r["client"], "arm": r["arm"], "block": r["block"],
         "waited_s": g.get("waited_s"), "cool_down_cpubusy": g.get("cpubusy"),
         "limit": g.get("limit"), "busy_before_launch": r["machine_before"].get("cpubusy")}
        for r, g in zip(rows, gate, strict=True)
    ]  # fmt: skip
    gr = summary["gate_rows"]
    summary["gate_span"] = {
        k: brs.known_span([g[k] for g in gr])
        for k in ("waited_s", "cool_down_cpubusy", "busy_before_launch")
    }
    summary["gate_span"]["busy_before_launch_by_client"] = {
        c: brs.known_span([g["busy_before_launch"] for g in gr if g["client"] == c])
        for c in brs.CLIENTS
    }
    summary["median_p99_ns"] = {f"{c}_{a}": statistics.median(v) if v else None
                                for (c, a), v in p99.items()}  # fmt: skip
    spread = summary["synthetic_engine_spread"]
    bx_eng = cells[("bx", "engine")]
    claims = {
        "1": base["B5"],
        "2": bool(rows)
        and all(
            g.get("limit") == GATE
            and g.get("quiet_gate_met") is True
            and g.get("cpubusy") is not None
            and g["cpubusy"] <= GATE
            for g in gate
        ),  # fmt: skip
        "3": bool(full) and all(50_000 <= x <= 100_000 for v in p99.values() for x in v),
        "4": bool(full) and all(57_000 <= statistics.median(v) <= 82_000 for v in p99.values()),
        "5": spread is not None and spread <= 1.5,
        "6": base["B7"],
        "7": base["B8"],
        "8": bool(bx_eng) and all(r["loadgen"]["rtt"]["p999_ns"] < 1_000_000 for r in bx_eng),
    }
    return {"prediction": PREDICTION, "summary": summary, "claims": claims}


def main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] in ("build", "check"):
        path = Path(argv[1])
        d = json.loads(path.read_text())
        fresh = json.loads(json.dumps(score(d)))
        if argv[0] == "build":
            d["scored"] = fresh
            path.write_text(json.dumps(d, indent=1) + "\n")
            print(json.dumps(fresh["claims"]))
            return 0
        if d.get("scored") != fresh:
            print(f"{path}: scored differs from a fresh score", file=sys.stderr)
            return 1
        print(f"{path}: matches; claims {json.dumps(fresh['claims'])}")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
