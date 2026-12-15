#!/usr/bin/env python3
"""Where the time of the Raft loop's log rewrite goes, part by part, from
Info.raft_stages (src/raft/rewrite_profile.h).

  rewrite_profile_report.py build OUT.json COMMIT DOC LOG [LOG...]   logs -> result
  rewrite_profile_report.py check RESULT.json                        recompute `profile`

Each log prints `MODEL: <cpu>`, the commit it built after BUILD_OK, and one
e2e_profile.py --replicas 3 result between ==AB_JSON_BEGIN tick50 and
==AB_JSON_END, both arms with the same flags (an A/A). Every run of a cell on a
runner is then one configuration.

A run's share of a part is raft_after minus raft_before. Per replica and run:
the rewrites (the loop's `rewrite` step), their mean wall time, each part's mean,
the thread's mean CPU time, what each rewrite wrote, and its context switches.
Wall minus CPU is the time the thread did not run: waiting for the disk or a
lock (voluntary switches), or for a CPU (involuntary). Summaries per cell are
over the runs, leader and followers apart.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import raft_stage_report as rs  # noqa: E402
import snapoff_score as ss  # noqa: E402

C25, C50 = ss.C25, ss.C50
PARTS = ("close", "create", "write", "flush", "aside", "rename", "open")
COUNTERS = (
    "rewrite_entries",
    "rewrite_bytes",
    "rewrite_voluntary_switches",
    "rewrite_involuntary_switches",
)


def replica_profile(before: dict | None, after: dict | None) -> dict | None:
    """One replica's rewrites in one run; None if it did not report the parts."""
    d = rs.delta(before, after)
    if "rewrite" not in d or "rewrite_cpu" not in d:
        return None
    if any(k not in (before or {}) or k not in (after or {}) for k in COUNTERS):
        return None
    n = d["rewrite"]["count"]
    if n == 0:
        return {"rewrites": 0}

    def mean_us(name: str) -> float:
        return round(d[name]["sum_ns"] / n / 1e3, 3)

    wall = mean_us("rewrite")
    cpu = mean_us("rewrite_cpu")
    c = {k: after[k] - before[k] for k in COUNTERS}
    return {
        "rewrites": n,
        "wall_us": wall,
        "wall_us_at_most_p99": rs.quantile_us(d["rewrite"]["hist"], 0.99),
        "at_least_1ms": rs.long_ones(d["rewrite"]["hist"]),
        "parts_us": {p: mean_us("rewrite_" + p) for p in PARTS},
        "cpu_us": cpu,
        "not_running_us": round(wall - cpu, 3),
        "entries": round(c["rewrite_entries"] / n, 1),
        "kib": round(c["rewrite_bytes"] / n / 1024, 1),
        "voluntary_switches": round(c["rewrite_voluntary_switches"] / n, 2),
        "involuntary_switches": round(c["rewrite_involuntary_switches"] / n, 2),
    }


def run_profile(r: dict) -> dict:
    lead = r["leader"]
    reps = [
        replica_profile(b, a)
        for b, a in zip(r["raft_before"], r["raft_after"], strict=True)
    ]
    return {
        "arm": r["arm"],
        "pair": r.get("pair"),
        "leader_changed": r["leader"] != r["leader_after"],
        "elections": r.get("elections_during_run"),
        "rtt_p99_ms": round(r["loadgen"]["rtt"]["p99_ns"] / 1e6, 3),
        "mem_available_min_kb": r.get("mem_available_min_kb"),
        "replicas_vmhwm_kb": r.get("replicas_vmhwm_kb"),
        "leader": reps[lead],
        "followers": [x for i, x in enumerate(reps) if i != lead],
    }


def med(xs: list) -> float | None:
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 3) if xs else None


def spread(xs: list) -> list | None:
    xs = [x for x in xs if x is not None]
    return [min(xs), max(xs)] if xs else None


def cell_profile(result: dict, cell: str) -> dict:
    runs = [run_profile(r) for r in result["rows"] if r["cell"] == cell]
    out: dict = {"runs": runs}
    for who in ("leader", "followers"):
        xs = [
            x
            for run in runs
            for x in (run[who] if who == "followers" else [run[who]])
            if x and x.get("rewrites")
        ]
        out[who] = {
            "replica_runs_with_rewrites": len(xs),
            "rewrites_per_run": spread([x["rewrites"] for x in xs]),
            "wall_us_median": med([x["wall_us"] for x in xs]),
            "wall_us_range": spread([x["wall_us"] for x in xs]),
            "parts_us_median": {p: med([x["parts_us"][p] for x in xs]) for p in PARTS},
            "cpu_us_median": med([x["cpu_us"] for x in xs]),
            "not_running_us_median": med([x["not_running_us"] for x in xs]),
            "entries_median": med([x["entries"] for x in xs]),
            "kib_median": med([x["kib"] for x in xs]),
            "voluntary_switches_median": med([x["voluntary_switches"] for x in xs]),
            "involuntary_switches_median": med([x["involuntary_switches"] for x in xs]),
            "at_least_1ms_total": sum(x["at_least_1ms"] for x in xs),
        }
    return out


def summarize(result: dict) -> dict:
    return {c: cell_profile(result, c) for c in (C25, C50)}


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text(errors="replace")
            cells = re.findall(
                r"==AB_JSON_BEGIN tick50\n(.*?)\n==AB_JSON_END", text, re.S
            )
            if len(cells) != 1:
                raise SystemExit(f"{log}: {len(cells)} tick50 results, want 1")
            result = json.loads(cells[0])
            if result["base_args"] != result["change_args"]:
                raise SystemExit(f"{log}: the arms differ, this is not an A/A")
            built = re.search(r"^BUILD_OK\n([0-9a-f]{40})$", text, re.M)
            x = {
                "run": p.parent.parent.name,
                "cpu_model": ss.model_of(text),
                "built_commit": built.group(1) if built else None,
                "result": result,
                "profile": summarize(result),
            }
            f = x["profile"][C25]["followers"]
            print(
                x["run"], x["cpu_model"], "followers 25k wall us", f["wall_us_median"]
            )
            runners.append(x)
        lines = [json.dumps(x, separators=(",", ":")) for x in runners]
        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(head + ',\n "runners": [\n' + ",\n".join(lines) + "\n ]\n}\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if summarize(x["result"]) != x["profile"]]
        print("profile blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
