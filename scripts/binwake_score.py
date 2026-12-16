#!/usr/bin/env python3
"""Scores bench/predictions/2026-12-16-binary-wake-per-pass.md from its runs.

  binwake_score.py build RESULT.json   writes RESULT's summary beside it (-summary.json)
  binwake_score.py check RESULT.json   recomputes it and fails if the committed one differs

RESULT holds one entry per runner: {"run", "rc", "cpu_model", "commit", "untraced":
e2e_profile result (--repeat 4), "syscalls": e2e_profile result (--repeat 2
--syscalls)}. Both arms run one binary: base --binary-wake each, change
--binary-wake pass.

A ratio claim holds on a runner when, for each first arm separately, the median over
that order's pairs of change / base holds (the prediction's "Run" section). Calls per
order are the window's count divided by the loadgen's achieved rate times the window.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

M7763 = "AMD EPYC 7763"
FIRSTS = ("base", "change")
WAKE = {"base": "each", "change": "pass"}
SENDTO_PASS, SENDTO_EACH = 0.60, 0.94
WRITE_RATIO, CPU_RATIO, P99_7763 = 0.80, 0.97, 0.95
P50_HARM, P99_HARM = 1.05, 1.10


def calls_per_order(row: dict, role: str, group: str, call: str) -> float | None:
    s = row.get("syscalls") or {}
    n = (s.get("counts") or {}).get(role, {}).get(group, {}).get(call)
    rate = row["loadgen"]["achieved_rate"]
    if n is None or not s.get("window_s") or not rate:
        return None
    return n / (rate * s["window_s"])


def bin_sendto(row: dict) -> float | None:
    return calls_per_order(row, "leader", "bin-work", "sendto")


def loop_write(row: dict) -> float | None:
    return calls_per_order(row, "leader", "raft-loop", "write")


def replicas_cpu(row: dict) -> float:
    """Replica CPU per order, in us."""
    return row["replicas_total"]["cpu"] / row["loadgen"]["achieved_rate"] * 1e6


def p50(row: dict) -> float:
    return row["loadgen"]["rtt"]["p50_ns"] / 1e3


def p99(row: dict) -> float:
    return row["loadgen"]["rtt"]["p99_ns"] / 1e3


def on_arm(row: dict) -> bool:
    """The run's server flags name its arm's wake mode, and only that one."""
    args = list(row.get("server_args") or [])
    flags = [args[i + 1] for i, x in enumerate(args[:-1]) if x == "--binary-wake"]
    return flags == [WAKE[row["arm"]]]


def sound(row: dict) -> bool:
    lg = row["loadgen"]
    return (
        lg.get("errors") == 0
        and lg.get("status_frames") == 0
        and row.get("elections_during_run") == 0
        and row.get("log_reproduced") is True
        and on_arm(row)
    )


def rows_of(result: dict, arm: str, first: str) -> list[dict]:
    return [r for r in result["rows"] if r["arm"] == arm and r["first"] == first]


def medians(result: dict, f, first: str) -> tuple[float | None, float | None]:
    b = [f(r) for r in rows_of(result, "base", first)]
    c = [f(r) for r in rows_of(result, "change", first)]
    if not b or len(b) != len(c) or any(v is None for v in b + c):
        return None, None
    return statistics.median(b), statistics.median(c)


def ratio(result: dict, f, first: str) -> float | None:
    b, c = medians(result, f, first)
    return None if b is None or not b else c / b


def r3(v: float | None) -> float | None:
    return None if v is None else round(v, 3)


def score_runner(r: dict) -> dict:
    un, sc = r["untraced"], r["syscalls"]
    is_7763 = r["cpu_model"].startswith(M7763)
    by = {}
    for first in FIRSTS:
        sb, scc = medians(sc, bin_sendto, first)
        by[first] = {
            "bin_sendto_per_order": {"base": r3(sb), "change": r3(scc)},
            "loop_write_ratio": r3(ratio(sc, loop_write, first)),
            "replicas_cpu_us": [r3(v) for v in medians(un, replicas_cpu, first)],
            "replicas_cpu_ratio": r3(ratio(un, replicas_cpu, first)),
            "p50_ratio": r3(ratio(un, p50, first)),
            "p99_us": [r3(v) for v in medians(un, p99, first)],
            "p99_ratio": r3(ratio(un, p99, first)),
        }

    def each(key: str, test) -> bool:
        return all(by[f][key] is not None and test(by[f][key]) for f in FIRSTS)

    rows = un["rows"] + sc["rows"]
    held = {
        "1": each(
            "bin_sendto_per_order",
            lambda v: (
                v["change"] is not None
                and v["change"] <= SENDTO_PASS
                and v["base"] >= SENDTO_EACH
            ),
        ),
        "2": each("loop_write_ratio", lambda v: v <= WRITE_RATIO),
        "3": each("replicas_cpu_ratio", lambda v: v <= CPU_RATIO),
        "4": each("p99_ratio", lambda v: v <= P99_7763) if is_7763 else None,
        "5": each("p50_ratio", lambda v: v <= P50_HARM)
        and each("p99_ratio", lambda v: v <= P99_HARM),
        "6": r["rc"] == 0 and len(rows) == 12 and all(sound(x) for x in rows),
    }
    return {
        "run": r["run"],
        "cpu_model": r["cpu_model"],
        "by_first_arm": by,
        "machine_busy_cores": sorted(
            round(x["machine_busy_cores"], 3) for x in un["rows"]
        ),
        "held": held,
    }


def build(doc: dict) -> dict:
    runners = [score_runner(r) for r in doc["runners"]]
    claims = {}
    for c in ("1", "2", "3", "4", "5", "6"):
        on = [x for x in runners if x["held"][c] is not None]
        n = sum(x["held"][c] for x in on)
        claims[c] = {
            "runners": len(on),
            "held_on": n,
            "holds": bool(on) and n == len(on),
        }
    keep = all(claims[c]["holds"] for c in ("1", "3", "5", "6"))
    return {
        "commit": doc["commit"],
        "runners": runners,
        "claims": claims,
        "pass_becomes_default": keep,
    }


def main(argv: list[str]) -> int:
    if len(argv) != 3 or argv[1] not in ("build", "check"):
        print(__doc__)
        return 2
    src = Path(argv[2])
    out = src.with_name(src.stem + "-summary.json")
    s = build(json.loads(src.read_text()))
    if argv[1] == "build":
        out.write_text(json.dumps(s, indent=1) + "\n")
        print(f"wrote {out}")
        return 0
    if json.loads(out.read_text()) != json.loads(json.dumps(s)):
        print(f"{out.name} differs from what {src.name} gives; run build")
        return 1
    print(f"{out.name} matches {src.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
