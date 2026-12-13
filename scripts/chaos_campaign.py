#!/usr/bin/env python3
"""A failover campaign on one runner: chaos runs over a list of seeds, each JSON
printed between ==CHAOS_JSON_BEGIN <seed> and ==CHAOS_JSON_END so the offload log
carries it (scripts/binrepl_score.py campaign-build reads them back).

    cd sdk/python && uv run python ../../scripts/chaos_campaign.py --build ../../build \\
        --seeds 1,2,3,4,5 --kills 50 -- --client binary --faults mixed

Arguments after `--` go to every chaos run. A seed whose number is even also gets
--binary-commit-timeout-ms EVEN_TIMEOUT_MS (100 by default): half the runs answer
Timeout during failovers, so the client's timeout path is exercised. Exits 1 if any
run reports a lost acknowledged order, a duplicate accept, divergent logs, a history
gap or a log that does not replay; 2 if a run did not produce its JSON.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path


def bad(res: dict) -> list[str]:
    c = res["check"]
    out = []
    if c["lost_acknowledged"]:
        out.append(f"{c['lost_acknowledged']} lost acknowledged")
    if c["duplicate_accepts"]:
        out.append(f"{c['duplicate_accepts']} duplicate accepts")
    if not c["inputs_identical_across_replicas"]:
        out.append("inputs differ")
    if not c["events_identical_across_replicas"]:
        out.append("events differ")
    if c["logs_replay_identically"] is not True:
        out.append("log does not replay")
    if c["history_gaps"]["inputs"] or c["history_gaps"]["events"]:
        out.append("history gap")
    return out


def main() -> int:
    argv = sys.argv[1:]
    extra: list[str] = []
    if "--" in argv:
        i = argv.index("--")
        argv, extra = argv[:i], argv[i + 1 :]
    ap = argparse.ArgumentParser()
    ap.add_argument("--build", required=True)
    ap.add_argument("--seeds", required=True, help="comma-separated")
    ap.add_argument("--kills", type=int, default=50)
    ap.add_argument("--even-timeout-ms", type=int, default=100)
    a = ap.parse_args(argv)
    worst = 0
    for s in [int(x) for x in a.seeds.split(",") if x]:
        with tempfile.TemporaryDirectory() as d:
            out = Path(d) / "chaos.json"
            cmd = [
                "uv",
                "run",
                "chaos",
                "--build",
                a.build,
                "--kills",
                str(a.kills),
                "--seed",
                str(s),
                "--logs",
                str(Path(d) / "logs"),
                "--out",
                str(out),
                *extra,
            ]
            if s % 2 == 0:
                cmd += ["--binary-commit-timeout-ms", str(a.even_timeout_ms)]
            r = subprocess.run(cmd, capture_output=True, text=True)
            if not out.is_file():
                print(
                    f"seed {s}: no result (rc {r.returncode})\n{r.stderr[-3000:]}",
                    flush=True,
                )
                worst = 2
                continue
            res = json.loads(out.read_text())
            res["campaign_command"] = cmd[2:]
            problems = bad(res)
            print(
                f"seed {s}: rc {r.returncode}, {res['check']['acknowledged']} acked, "
                f"{len(res['failovers'])} failures, problems {problems or 'none'}",
                flush=True,
            )
            print(f"==CHAOS_JSON_BEGIN {s}")
            print(json.dumps(res))
            print("==CHAOS_JSON_END", flush=True)
            if problems:
                worst = max(worst, 1)
    return worst


if __name__ == "__main__":
    sys.exit(main())
