#!/usr/bin/env python3
"""Score the UDP fan-out target run (bench/predictions/2026-12-21-udp-target.md).

Eight runners each ran `CONFIGS=target scripts/udp_cost_profile.sh BUILD OUT 20 3`: one
shard with its default UDP feed, 1,000 subscribers in one md_fanout process (3 reader
threads, epoll), 100 orders/s for 20 s, 3 repeats. Every dispatched runner counts; one
whose result never came back counts as a runner that missed.

    udp_target_score.py build OUT.json --commit SHA RUN=FILE ... (RUN=- when no file came back)
    udp_target_score.py check OUT.json

`check` recomputes everything from the raw runner files kept in OUT.json.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-21-udp-target.md"
RUNNERS = 8
REPEATS = 3
SUBSCRIBERS = 1000
TARGET_US = 2000.0  # p99 under 2 ms: the roadmap row
SHARE_MIN = 6  # claim 1: at least 6 of the 8 runners under the target
SLOWEST_UNDER_US = 3000.0  # claim 3


def runner(run: str, raw: dict | None, commit: str) -> dict:
    """One runner's figures. Under the target only if it returned REPEATS complete runs at
    1,000 subscribers on `commit`, each with an exact p99 under 2 ms."""
    if raw is None:
        return {
            "run": run,
            "returned": False,
            "under_target": False,
            "why": "no result",
        }
    runs = [r for r in raw.get("runs", []) if r.get("config") == "u1000"]
    p99s = [((r.get("fanout") or {}).get("latency_exact_us") or {}).get("p99") for r in runs]
    whole = [
        (r.get("fanout") or {}).get("complete") is True
        and (r.get("fanout") or {}).get("udp_gaps") == 0
        and (r.get("fanout") or {}).get("dropped_subscribers") == 0
        and (r.get("fanout") or {}).get("subscribers") == SUBSCRIBERS
        for r in runs
    ]
    valid = (
        raw.get("commit") == commit
        and raw.get("configs") == "target"
        and len(runs) == REPEATS
        and all(whole)
        and all(isinstance(p, (int, float)) for p in p99s)
    )
    worst = max(p99s) if valid else None
    why = None
    if not valid:
        why = "not REPEATS complete u1000 runs on the commit"
    return {
        "run": run,
        "returned": True,
        "cpu_model": raw.get("cpu_model"),
        "host": raw.get("host"),
        "kernel": raw.get("kernel"),
        "runner_name": raw.get("runner_name"),
        "valid": valid,
        "exact_p99_us": p99s,
        "hist_p99_us": [((r.get("fanout") or {}).get("latency_us") or {}).get("p99") for r in runs],
        "p99_us": worst,
        "under_target": bool(valid and worst < TARGET_US),
        "why": why,
    }


def score(raw: dict, commit: str) -> dict:
    rs = [runner(run, raw[run], commit) for run in sorted(raw)]
    under = sum(r["under_target"] for r in rs)
    p99 = [r["p99_us"] for r in rs if r.get("p99_us") is not None]
    complete = len(rs) == RUNNERS and all(r["returned"] and r["valid"] for r in rs)
    slowest = max(p99) if complete else None
    return {
        "kind": "udp-target-score",
        "prediction": PREDICTION,
        "commit": commit,
        "target": "1,000 subscribers, delivery p99 (exact, nearest rank) under 2 ms",
        "runners": rs,
        "under_target": under,
        "dispatched": len(rs),
        "complete": complete,
        "slowest_p99_us": slowest,
        "cpu_models": sorted({r["cpu_model"] for r in rs if r.get("cpu_model")}),
        "claims": {
            "1_at_least_6_of_8_under_2ms": {
                "under": under,
                "held": len(rs) == RUNNERS and under >= SHARE_MIN,
            },
            "2_all_8_under_2ms_row_met": {
                "under": under,
                "held": len(rs) == RUNNERS and under == RUNNERS,
            },
            "3_slowest_runner_under_3ms": {
                "slowest_p99_us": slowest,
                "held": complete and slowest < SLOWEST_UNDER_US,
            },
            "4_every_run_complete": {"held": complete},
        },
    }


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        want = score(doc["raw"], doc["commit"])
        got = {k: v for k, v in doc.items() if k != "raw"}
        if got != want:
            print("differs:", sorted(k for k in want if got.get(k) != want[k]))
            return 1
        print("ok")
        return 0
    if len(argv) >= 4 and argv[0] == "build" and argv[2] == "--commit":
        out, commit, pairs = Path(argv[1]), argv[3], argv[4:]
        raw = {}
        for p in pairs:
            run, _, f = p.partition("=")
            raw[run] = None if f in ("", "-") else json.loads(Path(f).read_text())
        doc = score(raw, commit)
        doc["raw"] = raw
        out.write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps({k: v for k, v in doc["claims"].items()}, indent=1))
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
