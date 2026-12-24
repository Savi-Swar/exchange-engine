#!/usr/bin/env python3
"""The fault-free timeout table of bench/predictions/2026-12-24-failover-fsync-loop-ab.md
(section "Considered and not taken", corrected in its addendum), from the committed
3d87352 runs:

  failover_timeout_table.py [FILE ...]

(default FILEs: bench/results/soaks-kills1000-50984031518-{0,1,2}.json)

A clean single-round kill: both survivors' traces present, neither dropped a tick nor
refused a pre-vote, neither started more than one pre-vote round, and at least one
started one. Its row is the smallest `fired_timeout_ticks` among the survivors that
started a round (a survivor that started none carries the timeout of its last fire,
from before the kill, so it is left out). Per row: kills, election and failover median
and max (ms), and the count of failovers of 95 ms or more and of 100 ms or more.
Not scored; printed as JSON.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DEFAULT = [
    REPO / f"bench/results/soaks-kills1000-50984031518-{i}.json" for i in range(3)
]


def clean_rows(files: list[Path]) -> dict[int, list[dict]]:
    rows: dict[int, list[dict]] = {}
    for p in files:
        d = json.loads(p.read_text())
        fos = {f["kill"]: f for f in d["failovers"]}
        for k in d["kill_detail"]:
            sv = list(k["survivors"].values())
            if len(sv) != 2 or any(s is None for s in sv):
                continue
            if any(s["dropped_ticks"] or s["refused_leader_alive"] for s in sv):
                continue
            if any(s["pre_vote_rounds"] > 1 for s in sv):
                continue
            ran = [s["fired_timeout_ticks"] for s in sv if s["pre_vote_rounds"] == 1]
            if not ran:
                continue
            rows.setdefault(min(ran), []).append(fos[k["kill"]])
    return rows


def table(files: list[Path]) -> dict:
    rows = clean_rows(files)
    out = {"clean_kills": sum(len(v) for v in rows.values()), "rows": {}}
    for t, fos in sorted(rows.items()):
        e = [f["election_ms"] for f in fos]
        o = [f["failover_ms"] for f in fos]
        out["rows"][str(t)] = {
            "kills": len(fos),
            "election_median_ms": round(statistics.median(e), 1),
            "election_max_ms": max(e),
            "failover_median_ms": round(statistics.median(o), 1),
            "failover_max_ms": max(o),
            "at_least_95ms": sum(x >= 95 for x in o),
            "at_least_100ms": sum(x >= 100 for x in o),
        }
    return out


if __name__ == "__main__":
    args = [Path(a) for a in sys.argv[1:]] or DEFAULT
    print(json.dumps(table(args), indent=1))
