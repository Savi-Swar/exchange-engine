#!/usr/bin/env python3
"""Scores bench/predictions/2026-12-16-raft-log-growth.md from its runs.

  loggrow_score.py build RESULT.json   writes RESULT's summary beside it (-summary.json)
  loggrow_score.py check RESULT.json   recomputes it and fails if the committed one differs

RESULT holds one entry per runner: {"run", "rc", "cpu_model", "kind": "R"|"D",
"reserve": e2e_profile result (kind R), "deque" and "deque_images_off" (kind D)}.
Arm R is --raft-log-reserve 200000 against today's vector log; arm D is the
-DEXCHANGE_RAFT_LOG_DEQUE=ON build's server against the default build's.

A ratio claim holds on a runner when, for each first arm separately, the median
over that order's pairs of change / base holds (the prediction's "Run" section).
Step passes are the Step histogram's passes at or above a bucket bound, summed over
the 3 replicas between the Info reads around the run: bucket 11 starts at 1,024 us,
bucket 13 at 4,096 us (src/raft/stage_stats.h).
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

V45 = "AMD EPYC 9V45"
B_1MS, B_4MS = 11, 13
STALL_US = 1000
SEQ_2_17 = 16383  # the 16,384th order of a symbol: about log entry 2^17 with 8 symbols


def step_passes(row: dict, lo: int) -> list[int]:
    """Per replica: Step passes in buckets lo and up during the run."""
    out = []
    before = row.get("raft_before") or [None] * len(row["raft_after"])
    for a, b in zip(row["raft_after"], before, strict=True):
        h = a["raft_stages"]["step"]["hist"]
        hb = b["raft_stages"]["step"]["hist"] if b else [0] * len(h)
        out.append(sum(x - y for x, y in zip(h[lo:], hb[lo:], strict=True)))
    return out


def stall_intervals(row: dict) -> int:
    return sum(1 for x in row["cpu_timeline"]["intervals"] if (x["max_us"] or 0) >= STALL_US)


def p99_us(row: dict) -> float:
    return row["loadgen"]["rtt"]["p99_ns"] / 1e3


def cpu_us_per_order(row: dict) -> float:
    return row["replicas_total"]["cpu"] / row["loadgen"]["achieved_rate"] * 1e6


def sound(row: dict) -> bool:
    lg = row["loadgen"]
    return (
        lg["errors"] == 0
        and lg.get("status_frames", 0) == 0
        and lg.get("streams_failed", 0) == 0
        and row.get("elections_during_run") == 0
        and row.get("converged") is True
        and row.get("log_reproduced") is True
    )


def has_2_17_stall(row: dict) -> bool:
    """A stall interval whose slowest order is the 16,384th of a symbol."""
    return any(
        x.get("slowest") and x["slowest"][0]["seq"] == SEQ_2_17
        for x in row["cpu_timeline"]["intervals"]
        if (x["max_us"] or 0) >= STALL_US
    )


def pair_ratios(result: dict, f) -> dict[str, float | None]:
    """For each first arm: the median over its pairs of change / base."""
    out: dict[str, float | None] = {}
    for first in ("base", "change"):
        by: dict[int, dict[str, dict]] = {}
        for r in result["rows"]:
            if r.get("first") == first:
                by.setdefault(r["pair"], {})[r["arm"]] = r
        rs = []
        for p in by.values():
            if "base" in p and "change" in p:
                b = f(p["base"])
                rs.append(None if not b else f(p["change"]) / b)
        rs = [x for x in rs if x is not None]
        out[first] = round(statistics.median(rs), 3) if rs else None
    return out


def holds(ratios: dict[str, float | None], bound: float) -> bool:
    return all(v is not None and v <= bound for v in ratios.values())


def arm_rows(result: dict, arm: str) -> list[dict]:
    return [r for r in result["rows"] if r["arm"] == arm]


def score_ab(result: dict, v45: bool) -> dict:
    s1 = pair_ratios(result, lambda r: sum(step_passes(r, B_1MS)))
    st = pair_ratios(result, stall_intervals)
    p99 = pair_ratios(result, p99_us)
    cpu = pair_ratios(result, cpu_us_per_order)
    change_p99 = sorted(round(p99_us(r), 1) for r in arm_rows(result, "change"))
    out = {
        "pairs": len(arm_rows(result, "base")),
        "step_1ms_per_run": {
            arm: sorted(sum(step_passes(r, B_1MS)) for r in arm_rows(result, arm))
            for arm in ("base", "change")
        },
        "stall_intervals": {
            arm: sorted(stall_intervals(r) for r in arm_rows(result, arm))
            for arm in ("base", "change")
        },
        "rtt_p99_us": {
            arm: sorted(round(p99_us(r), 1) for r in arm_rows(result, arm))
            for arm in ("base", "change")
        },
        "ratio_step_1ms": s1,
        "ratio_stall_intervals": st,
        "ratio_rtt_p99": p99,
        "ratio_cpu_per_order": cpu,
        "claim_1_step_1ms_at_most_0.50": holds(s1, 0.50),
        "claim_4_no_harm_cpu_1.03_p99_1.10": holds(cpu, 1.03) and holds(p99, 1.10),
        "claim_6_sound": all(sound(r) for r in result["rows"]),
    }
    if v45:
        out["claim_2_stall_intervals_at_most_0.85"] = holds(st, 0.85)
        out["claim_3_p99_ratio_1.00_and_every_change_run_500us"] = holds(p99, 1.00) and all(
            x <= 500 for x in change_p99
        )
    return out


def score_images_off(result: dict) -> dict:
    per = {
        arm: [step_passes(r, B_4MS) for r in arm_rows(result, arm)] for arm in ("base", "change")
    }
    s217 = {arm: sum(has_2_17_stall(r) for r in arm_rows(result, arm)) for arm in per}
    return {
        "pairs": len(arm_rows(result, "base")),
        "step_4ms_per_replica": per,
        "rows_with_2_17_stall": s217,
        "claim_5_doublings_vanish": all(x <= 1 for run in per["change"] for x in run)
        and all(x >= 2 for run in per["base"] for x in run)
        and s217["change"] == 0,
        "claim_6_sound": all(sound(r) for r in result["rows"]),
    }


def build(data: dict) -> dict:
    runners = []
    for ru in data["runners"]:
        v45 = ru["cpu_model"].startswith(V45)
        e = {
            "run": ru["run"],
            "rc": ru["rc"],
            "cpu_model": ru["cpu_model"],
            "kind": ru["kind"],
        }
        if ru["kind"] == "R":
            e["reserve"] = score_ab(ru["reserve"], v45)
        else:
            e["deque"] = score_ab(ru["deque"], v45)
            e["deque_images_off"] = score_images_off(ru["deque_images_off"])
        runners.append(e)

    def every(kind: str, part: str, claim: str, only_v45: bool = False) -> dict:
        rs = [
            r
            for r in runners
            if r["kind"] == kind and (not only_v45 or r["cpu_model"].startswith(V45))
        ]
        return {"runners": len(rs), "holds_on": sum(bool(r[part][claim]) for r in rs)}

    claims = {}
    for kind, part in (("R", "reserve"), ("D", "deque")):
        claims[kind] = {
            "1": every(kind, part, "claim_1_step_1ms_at_most_0.50"),
            "2": every(kind, part, "claim_2_stall_intervals_at_most_0.85", True)
            if any(r["kind"] == kind and r["cpu_model"].startswith(V45) for r in runners)
            else {"runners": 0, "holds_on": 0},
            "3": every(kind, part, "claim_3_p99_ratio_1.00_and_every_change_run_500us", True)
            if any(r["kind"] == kind and r["cpu_model"].startswith(V45) for r in runners)
            else {"runners": 0, "holds_on": 0},
            "4": every(kind, part, "claim_4_no_harm_cpu_1.03_p99_1.10"),
            "6": every(kind, part, "claim_6_sound"),
        }
    claims["D"]["5"] = every("D", "deque_images_off", "claim_5_doublings_vanish")
    claims["D"]["6_images_off"] = every("D", "deque_images_off", "claim_6_sound")
    return {
        "_doc": "Scores of bench/predictions/2026-12-16-raft-log-growth.md, computed by "
        "scripts/loggrow_score.py from the result file beside this one. 'claims' counts, per "
        "arm and claim, the runners it applies to and those it holds on.",
        "claims": claims,
        "runners": runners,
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
