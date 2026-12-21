#!/usr/bin/env python3
"""Why the failover row's run (50874261080) missed: the election, per kill, against the
last fsync-on run of 3 x 1,000 kills (48072445941, Raft code e40da1f, all 3,000 under
100 ms). Descriptive only; the row's score is scripts/failover_row_score.py.

  failover_prevote_report.py build OUT.json SET=RUN-0.json,RUN-1.json,RUN-2.json ...
  failover_prevote_report.py check OUT.json

Each kill's `kill_detail` entry (chaos.election_trace) gives, per surviving replica, the
pre-vote rounds it started between just before the kill and just after the new leader
appeared, the pre-votes it refused because the old leader still counted alive, and the
ticks its loop was fed late. A kill "took a second pre-vote round" when some survivor
started two or more: the first round won nothing, so the election waited out another
randomised timeout (50 to 85 ms). `check` recomputes from the files under bench/results.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
RESULTS = REPO / "bench" / "results"
BOUND_MS = 100.0


def equal_commit(fo: dict | None, survivors) -> bool | None:
    """Whether the two survivors reported the same commit index just before the kill
    (`positions_before` holds [commit_index, messages] per replica; runs recorded
    before that field give None)."""
    pos = (fo or {}).get("positions_before") or {}
    vals = [pos.get(s) for s in survivors]
    if len(vals) != 2 or any(v is None for v in vals):
        return None
    return vals[0][0] == vals[1][0]


def kill_rows(d: dict) -> list[dict]:
    fos = {f.get("kill"): f for f in d.get("failovers") or []}
    rows = []
    for k in d.get("kill_detail") or []:
        sv = (k.get("survivors") or {}).values()
        if k.get("failover_ms") is None or k.get("election_ms") is None or not sv:
            continue
        rows.append(
            {
                "failover_ms": k["failover_ms"],
                "election_ms": k["election_ms"],
                "rounds": max(s["pre_vote_rounds"] for s in sv),
                "refused": any(s["refused_leader_alive"] > 0 for s in sv),
                "dropped": any(s["dropped_ticks"] > 0 for s in sv),
                "equal_commit": equal_commit(
                    fos.get(k.get("kill")), list(k["survivors"])
                ),
            }
        )
    return rows


def med(xs: list[float]) -> float | None:
    return round(statistics.median(xs), 1) if xs else None


def file_summary(d: dict) -> dict:
    rows = kill_rows(d)
    over = [r for r in rows if r["failover_ms"] >= BOUND_MS]
    under = [r for r in rows if r["failover_ms"] < BOUND_MS]

    def eq(rs: list[dict]) -> int | None:
        known = [r["equal_commit"] for r in rs if r["equal_commit"] is not None]
        return sum(known) if known else None

    return {
        "cpu_model": d.get("cpu_model"),
        "commit": d.get("commit"),
        "fsync": d.get("fsync"),
        "kills_traced": len(rows),
        "election_median_ms": med([r["election_ms"] for r in rows]),
        "second_round": sum(r["rounds"] >= 2 for r in rows),
        "over_100ms": len(over),
        "over_100ms_second_round": sum(r["rounds"] >= 2 for r in over),
        "over_100ms_refused_leader_alive": sum(r["refused"] for r in over),
        "over_100ms_dropped_ticks": sum(r["dropped"] for r in over),
        "over_100ms_election_median_ms": med([r["election_ms"] for r in over]),
        "over_100ms_after_election_median_ms": med(
            [r["failover_ms"] - r["election_ms"] for r in over]
        ),
        # survivors at the same commit index just before the kill (None: not recorded)
        "over_100ms_equal_commit": eq(over),
        "under_100ms": len(under),
        "under_100ms_equal_commit": eq(under),
    }


TOTALS = ("kills_traced", "second_round", "over_100ms", "over_100ms_second_round")


def build(sets: dict[str, list[str]]) -> dict:
    out: dict = {"script": "scripts/failover_prevote_report.py", "sets": {}}
    for name, files in sets.items():
        runs = [file_summary(json.loads((RESULTS / f).read_text())) for f in files]
        s = {"files": files, "runs": runs}
        for key in TOTALS:
            s[f"{key}_total"] = sum(r[key] for r in runs)
        for key in (
            "under_100ms",
            "over_100ms_equal_commit",
            "under_100ms_equal_commit",
        ):
            vals = [r[key] for r in runs]
            s[f"{key}_total"] = None if None in vals else sum(vals)
        s["second_round_share"] = round(
            s["second_round_total"] / s["kills_traced_total"], 3
        )
        out["sets"][name] = s
    return out


def main(argv: list[str]) -> int:
    if len(argv) >= 3 and argv[0] == "build":
        sets = {}
        for arg in argv[2:]:
            name, _, files = arg.partition("=")
            sets[name] = files.split(",")
        Path(argv[1]).write_text(json.dumps(build(sets), indent=1) + "\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        have = json.loads(Path(argv[1]).read_text())
        want = build({n: s["files"] for n, s in have["sets"].items()})
        if have != want:
            print(f"{argv[1]}: differs from a rebuild", file=sys.stderr)
            return 1
        print("ok")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
