#!/usr/bin/env python3
"""The shared-disk floor run's gate (bench/predictions/2026-12-25-failover-shared-disk-floor.md).

    scripts/kills_floor_gate.py GATE_KILLS_JSON PROBE_JSONL OUT_JSON

The gate block is an unscored sync chaos run (100 kills: see the prediction's 2026-12-25 addendum)
with the disk probe running.
It counts the probe's syncs of 20 ms or more that start from t0 + 45 s to t0 + 180 s, t0
being the group's start (kill 0's t_kill_ns minus its t_kill_s). At least GATE_N: the job
goes on ("pass": true). Prints "pass=true" or "pass=false" for $GITHUB_OUTPUT. A filter only:
nothing here is scored. A gate block whose load did not span the window (its last kill plus that
kill's failover ends before the window does), or that has no kill, fails the gate.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

GATE_N = 7
STALL_NS = 20_000_000
WINDOW_NS = (45_000_000_000, 180_000_000_000)


def group_start_ns(failovers: list[dict]) -> int | None:
    for f in failovers:
        if f.get("t_kill_ns") is not None and f.get("t_kill_s") is not None:
            return int(f["t_kill_ns"] - round(f["t_kill_s"] * 1e9))
    return None


def count_stalls(probe_lines, a: int, b: int) -> int:
    """probe_lines: the probe file's text lines, or its records already parsed (the scorer's)."""
    n = 0
    for line in probe_lines:
        if isinstance(line, dict):
            r = line
        else:
            line = line.strip()
            if not line:
                continue
            r = json.loads(line)
        if r.get("type") == "sync" and r["d_ns"] >= STALL_NS and a <= r["t_ns"] < b:
            n += 1
    return n


def judge(gate: dict, probe_lines) -> dict:
    fos = [f for f in gate.get("failovers") or [] if f.get("t_kill_ns") is not None]
    t0 = group_start_ns(fos)
    if t0 is None:
        return {"pass": False, "reason": "no kill recorded", "stalls20": None}
    a, b = t0 + WINDOW_NS[0], t0 + WINDOW_NS[1]
    covered = max(f["t_kill_ns"] + int((f.get("failover_ms") or 0) * 1e6) for f in fos) >= b
    n = count_stalls(probe_lines, a, b)
    out = {
        "t0_ns": t0,
        "window_ns": [a, b],
        "kills": len(fos),
        "covered": covered,
        "stalls20": n,
        "gate_n": GATE_N,
    }
    if not covered:
        out.update({"pass": False, "reason": "the gate block ended before its window"})
    else:
        out.update(
            {
                "pass": n >= GATE_N,
                "reason": f"{n} stalls of 20 ms or more in the window (gate {GATE_N})",
            }
        )
    return out


def main(argv: list[str]) -> int:
    gate_p, probe_p, out_p = (Path(x) for x in argv[1:4])
    try:
        gate = json.loads(gate_p.read_text())
    except (OSError, ValueError) as e:
        res = {"pass": False, "reason": f"no gate result: {e}", "stalls20": None}
    else:
        with probe_p.open() as fh:
            res = judge(gate, fh)
    out_p.write_text(json.dumps(res, indent=1))
    print(f"pass={'true' if res['pass'] else 'false'}")
    print(res["reason"], file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
