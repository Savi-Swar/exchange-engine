#!/usr/bin/env python3
"""Score the failover row (bench/predictions/2026-12-21-failover.md).

  failover_row_score.py build OUT.json --run RUN --commit SHA [--prediction P] RUN-0.json RUN-1.json RUN-2.json
  failover_row_score.py check OUT.json

The run is `soaks.yml` dispatched on main with suites=kills1000, kills_runs=3 and
kills_fsync=true: three jobs, each on its own runner, each starting a 3-replica group
with `--raft-fsync` and SIGKILLing its leader 1,000 times under the chaos harness's
gRPC client (one call in flight). The inputs are the jobs' `chaos-kills1000-N.json`,
committed beside the score as `soaks-kills1000-RUN-N.json`; `check` recomputes the score
from those files. The row is met only if every claim holds in every run: no best run.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
RESULTS = REPO / "bench" / "results"
PREDICTION = "bench/predictions/2026-12-21-failover.md"
RUNS = 3
KILLS = 1000
BOUND_MS = 100.0  # claim 2: every failover strictly under this


def run_summary(d: dict) -> dict:
    fos = [f.get("failover_ms") for f in d.get("failovers", [])]
    errors = [f for f in d.get("failovers", []) if f.get("error") or f.get("failover_ms") is None]
    timed = [x for x in fos if x is not None]
    c = d.get("check", {})
    return {
        "commit": d.get("commit"),
        "partial": bool(d.get("partial")),  # the harness's file from a run that stopped early
        "fsync": d.get("fsync"),
        "cpu_model": d.get("cpu_model"),
        "kills": len(d.get("kills") or []),  # the run's fault log: one (time, label) per kill
        "failovers_timed": len(timed),
        "kills_without_failover": len(errors) + max(0, len(d.get("kills") or []) - len(fos)),
        "failover_median_ms": round(statistics.median(timed), 1) if timed else None,
        "failover_p99_ms": (
            round(statistics.quantiles(timed, n=100)[98], 1) if len(timed) > 1 else None
        ),
        "failover_max_ms": max(timed) if timed else None,
        "under_bound": sum(x < BOUND_MS for x in timed),
        "over_bound_ms": sorted(x for x in timed if x >= BOUND_MS),
        "acknowledged": c.get("acknowledged"),
        "lost_acknowledged": c.get("lost_acknowledged"),
        "duplicate_accepts": c.get("duplicate_accepts"),
        "reordered_acknowledged": c.get("reordered_acknowledged"),
        "logs_ok": bool(
            c.get("inputs_identical_across_replicas")
            and c.get("events_identical_across_replicas")
            and c.get("logs_replay_identically") is True
            and not c.get("history_gaps", {}).get("inputs")
            and not c.get("history_gaps", {}).get("events")
        ),
        "extra_elections_within_failovers": d.get("extra_elections", {}).get("within_failovers"),
    }


def score(runs: list[dict], files: list[str], run: str, commit: str, prediction: str = PREDICTION) -> dict:
    s = [run_summary(d) for d in runs]
    complete = (
        len(s) == RUNS
        and all(len(d.get("failovers", [])) == KILLS for d in runs)
        and all(
            r["commit"] == commit
            and not r["partial"]
            and r["fsync"] is True
            and r["kills"] == KILLS
            and r["failovers_timed"] == KILLS  # so no kill is without a failover
            for r in s
        )
    )
    claims = {
        "1_three_runs_of_1000_complete": complete,
        "2_every_failover_under_100ms": complete and all(r["under_bound"] == KILLS for r in s),
        "3_none_lost_or_accepted_twice": len(s) == RUNS
        and all(r["lost_acknowledged"] == 0 and r["duplicate_accepts"] == 0 for r in s),
        "4_none_reordered": len(s) == RUNS and all(r["reordered_acknowledged"] == 0 for r in s),
        "5_logs_identical_and_replayed": len(s) == RUNS and all(r["logs_ok"] for r in s),
    }
    timed = [x for d in runs for f in d.get("failovers", []) if (x := f.get("failover_ms"))]
    return {
        "prediction": prediction,
        "run": run,
        "commit": commit,
        "files": files,
        "runs": s,
        "claims": {k: {"held": v} for k, v in claims.items()},
        "row_met": all(claims.values()),
        "failovers_total": len(timed),
        "under_100ms_total": sum(x < BOUND_MS for x in timed),
        "failover_max_ms": max(timed) if timed else None,
        "acknowledged_total": sum(r["acknowledged"] or 0 for r in s),
        "cpu_models": [r["cpu_model"] for r in s],
    }


def load(paths: list[str]) -> list[dict]:
    return [json.loads(Path(p).read_text()) for p in paths]


def main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] == "check":
        out = json.loads(Path(argv[1]).read_text())
        runs = load([str(RESULTS / f) for f in out["files"]])
        again = score(runs, out["files"], out["run"], out["commit"], out["prediction"])
        if again != out:
            print("MISMATCH: the score does not recompute from its run files")
            return 1
        print("ok")
        return 0
    if len(argv) >= 6 and argv[0] == "build" and argv[2] == "--run" and argv[4] == "--commit":
        out_path, run, commit, paths = argv[1], argv[3], argv[5], argv[6:]
        prediction = PREDICTION
        if paths[:1] == ["--prediction"]:
            prediction, paths = paths[1], paths[2:]
        res = score(load(paths), [Path(p).name for p in paths], run, commit, prediction)
        Path(out_path).write_text(json.dumps(res, indent=1) + "\n")
        print(json.dumps({k: res[k] for k in ("row_met", "claims", "under_100ms_total")}))
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
