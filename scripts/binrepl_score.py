#!/usr/bin/env python3
"""Score replicated binary order entry (bench/predictions/2026-12-12-binary-replicated.md).

  binrepl_score.py ab-build OUT.json COMMIT DOC LOG [LOG...]        A/B offload logs -> result
  binrepl_score.py campaign-build OUT.json COMMIT DOC LOG [LOG...]  campaign logs -> result
  binrepl_score.py check RESULT.json                                recompute `scored` blocks

A/B: each log prints `MODEL: <cpu>` and two e2e_profile.py --replicas 3 results, each
between ==AB_JSON_BEGIN <tick> and ==AB_JSON_END: `tick5` (the default Raft tick,
elections after 50-85 ms) and `tick50` (--raft-tick-ms 50, elections after 500-850
ms). Arm `base` is gRPC SubmitStream (8 streams, one order in flight each), arm
`change` binary order entry (shared client), both against 3 replicas on one runner,
loadgen at the leader. Cells: sleep-engine-25000 and sleep-engine-50000 (unpinned).
tick50 is scored on predictions 1-8; tick5 on E1-E3 (elections under load and their
cause). A ratio holds on a runner only if it holds in each first-arm group, on that
group's medians. Every row keeps CPU and run-queue wait per replica and for the
client, the machine's busy cores, and each replica's Raft counters before and after.

Campaign: each log prints `MODEL:` and chaos JSON between ==CHAOS_JSON_BEGIN <seed>
and ==CHAOS_JSON_END (scripts/chaos_campaign.py). Scored over every run of every
runner. Written before any measured run.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

C25, C50 = "sleep-engine-25000", "sleep-engine-50000"
TARGET_NS = 1_000_000
ROADMAP_NS = 500_000  # replicated end-to-end p99 target (roadmap, Jun-Aug row)
STARVED_CORES = 3.6  # median busy cores at or above this (of 4) marks a cell CPU-starved
TICKS = {"tick5": 5, "tick50": 50}
ELECTION_MIN_US = 50_000  # the default tick's shortest election timeout (10 x 5 ms)
CAMPAIGN_FAILURES = 1000
CAMPAIGN_RUNS = 20


# ---- A/B ------------------------------------------------------------------
def rows_of(result: dict, cell: str, arm: str, first: str | None = None) -> list[dict]:
    return [
        r
        for r in result["rows"]
        if r["cell"] == cell and r["arm"] == arm and (first is None or r.get("first") == first)
    ]


def rtt_p99(r: dict) -> float:
    return r["loadgen"]["rtt"]["p99_ns"]


def replicas_us(r: dict) -> float:
    return r["replicas_total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6


def leader_us(r: dict) -> float:
    return r["server_threads"]["total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6


def achieved(r: dict) -> float:
    return r["loadgen"]["achieved_rate"] / r["loadgen"]["offered_rate"]


def tick_of(r: dict) -> int:
    a = r.get("server_args", [])
    return int(a[a.index("--raft-tick-ms") + 1]) if "--raft-tick-ms" in a else 5


def max_gap_us(r: dict) -> int:
    return max((x or {}).get("append_gap_max_us", 0) for x in r["raft_after"])


def sound(r: dict, tick: int = 50) -> bool:
    lg = r["loadgen"]
    ok = (
        r.get("replicas") == 3
        and tick_of(r) == tick
        and lg["errors"] == 0
        and lg.get("status_frames", 0) == 0
        and lg.get("streams_failed", 0) == 0
        and r["leader"] == r["leader_after"]
        and r.get("elections_during_run") == 0
        and r["converged"] is True
        and r.get("log_reproduced") is True
    )
    if r["arm"] == "change":
        ok = ok and lg.get("mode") == "binary" and lg.get("binary_client") == "shared"
        ok = ok and achieved(r) >= 0.99
    else:
        ok = ok and lg.get("mode") == "stream"
    return ok


def ratio(result: dict, cell: str, f, first: str) -> float | None:
    b, c = rows_of(result, cell, "base", first), rows_of(result, cell, "change", first)
    if not b or not c or len(b) != len(c):
        return None
    y = statistics.median(f(r) for r in b)
    return None if not y else statistics.median(f(r) for r in c) / y


def cell_summary(result: dict, cell: str, tick: int = 50) -> dict:
    out = {}
    for arm in ("base", "change"):
        rs = rows_of(result, cell, arm)
        out[arm] = {
            "runs": len(rs),
            "rtt_p99_us": sorted(round(rtt_p99(r) / 1e3, 1) for r in rs),
            "rtt_p50_us": sorted(round(r["loadgen"]["rtt"]["p50_ns"] / 1e3, 1) for r in rs),
            "rtt_p999_us": sorted(round(r["loadgen"]["rtt"]["p999_ns"] / 1e3, 1) for r in rs),
            "response_p99_us": sorted(
                round(r["loadgen"]["response_time"]["p99_ns"] / 1e3, 1) for r in rs
            ),
            "achieved_over_offered": sorted(round(achieved(r), 5) for r in rs),
            "replicas_cpu_us_per_order": sorted(round(replicas_us(r), 2) for r in rs),
            "leader_cpu_us_per_order": sorted(round(leader_us(r), 2) for r in rs),
            "replicas_cpu_cores": sorted(r["replicas_total"]["cpu"] for r in rs),
            "replicas_runq_cores": sorted(r["replicas_total"]["runq_wait"] for r in rs),
            "leader_runq_cores": sorted(r["server_threads"]["total"]["runq_wait"] for r in rs),
            "client_cpu_cores": sorted(r["loadgen_threads"]["total"]["cpu"] for r in rs),
            "client_runq_cores": sorted(r["loadgen_threads"]["total"]["runq_wait"] for r in rs),
            "machine_busy_cores": sorted(r["machine_busy_cores"] for r in rs),
            "sound_runs": sum(sound(r, tick) for r in rs),
            "elections_during_run": [r.get("elections_during_run") for r in rs],
            "append_gap_max_ms": sorted(round(max_gap_us(r) / 1e3, 1) for r in rs),
            "append_delay_max_ms": sorted(
                round(
                    max((x or {}).get("append_delay_max_us", 0) for x in r["raft_after"]) / 1e3, 1
                )
                for r in rs
            ),
            "status_frames": sorted(r["loadgen"].get("status_frames", 0) for r in rs),
            "errors": sorted(r["loadgen"]["errors"] for r in rs),
        }
    return out


def score_ab(result: dict) -> dict:
    firsts = ("base", "change")
    ratios = {
        f: {
            "replicas_cpu_25": ratio(result, C25, replicas_us, f),
            "leader_cpu_25": ratio(result, C25, leader_us, f),
            "rtt_p99_25": ratio(result, C25, rtt_p99, f),
            "replicas_cpu_50": ratio(result, C50, replicas_us, f),
            "rtt_p99_50": ratio(result, C50, rtt_p99, f),
        }
        for f in firsts
    }

    def each(key, test) -> bool:
        return all(ratios[f][key] is not None and test(ratios[f][key]) for f in firsts)

    bin25, bin50 = rows_of(result, C25, "change"), rows_of(result, C50, "change")
    every = [r for c in (C25, C50) for arm in firsts for r in rows_of(result, c, arm)]
    busy25 = [r["machine_busy_cores"] for r in bin25]
    held = {
        "1_replicas_cpu_per_order_25k_at_most_0.8x": each("replicas_cpu_25", lambda x: x <= 0.8),
        "2_leader_cpu_per_order_25k_at_most_0.6x": each("leader_cpu_25", lambda x: x <= 0.6),
        "3_binary_achieves_99pct_every_run": len(bin25) + len(bin50) >= 12
        and all(achieved(r) >= 0.99 for r in bin25 + bin50),
        "4_rtt_p99_25k_at_most_0.5x": each("rtt_p99_25", lambda x: x <= 0.5),
        "5_binary_rtt_p99_25k_under_1ms_every_run": len(bin25) >= 6
        and all(rtt_p99(r) < TARGET_NS for r in bin25),
        "6_binary_rtt_p99_25k_under_500us_every_run": len(bin25) >= 6
        and all(rtt_p99(r) < ROADMAP_NS for r in bin25),
        "7_every_run_sound": len(every) == 24 and all(sound(r) for r in every),
        "8_binary_rtt_p99_50k_under_1ms_every_run": len(bin50) >= 6
        and all(rtt_p99(r) < TARGET_NS for r in bin50),
    }
    return {
        "cells": {c: cell_summary(result, c) for c in (C25, C50)},
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
        "binary_25k_median_busy_cores": statistics.median(busy25) if busy25 else None,
        "binary_25k_cpu_starved": bool(busy25) and statistics.median(busy25) >= STARVED_CORES,
        "held": held,
        "held_count": sum(held.values()),
    }


def score_churn(result: dict) -> dict:
    """The default-tick cell (elections after 50-85 ms): E1-E3. Ratios and latency
    are data here, from the runs that saw no election."""
    every = [r for c in (C25, C50) for arm in ("base", "change") for r in rows_of(result, c, arm)]
    bin25 = rows_of(result, C25, "change")
    churned = [r for r in every if (r.get("elections_during_run") or 0) > 0]
    held = {
        "E1_an_election_in_some_binary_25k_run": any(
            (r.get("elections_during_run") or 0) > 0 for r in bin25
        ),
        "E2_every_run_with_an_election_had_an_append_gap_of_50ms": bool(churned)
        and all(max_gap_us(r) >= ELECTION_MIN_US for r in churned),
        "E3_every_run_converged_and_replayed": len(every) == 24
        and all(r["converged"] is True and r.get("log_reproduced") is True for r in every),
    }
    return {
        "cells": {c: cell_summary(result, c, tick=5) for c in (C25, C50)},
        "runs_with_an_election": {
            f"{c}/{arm}": sum(
                (r.get("elections_during_run") or 0) > 0 for r in rows_of(result, c, arm)
            )
            for c in (C25, C50)
            for arm in ("base", "change")
        },
        "held": held,
        "held_count": sum(held.values()),
    }


def score_cell(label: str, result: dict) -> dict:
    return score_churn(result) if label == "tick5" else score_ab(result)


# ---- campaign ---------------------------------------------------------------
def run_problems(res: dict) -> list[str]:
    c = res["check"]
    out = []
    if c["lost_acknowledged"]:
        out.append("lost_acknowledged")
    if c["duplicate_accepts"]:
        out.append("duplicate_accepts")
    if not (c["inputs_identical_across_replicas"] and c["events_identical_across_replicas"]):
        out.append("logs_differ")
    if c["history_gaps"]["inputs"] or c["history_gaps"]["events"]:
        out.append("history_gap")
    if c["logs_replay_identically"] is not True:
        out.append("no_replay")
    return out


def run_summary(res: dict) -> dict:
    b = res["binary_client"]
    fos = res["failovers"]
    by_fault: dict[str, list[float]] = {}
    for f in fos:
        if f.get("failover_ms") is not None:
            by_fault.setdefault(f.get("fault", "kill"), []).append(f["failover_ms"])
    return {
        "seed": res["seed"],
        "commit_timeout_ms": b["commit_timeout_ms"],
        "failures": len([f for f in fos if "t_kill_s" in f]),
        "failure_errors": len([f for f in fos if "error" in f]),
        "failover_recorded": len([f for f in fos if f.get("failover_ms") is not None]),
        "isolate_kills": len([f for f in fos if f.get("fault") == "isolate-kill"]),
        "acknowledged": res["check"]["acknowledged"],
        "lost_acknowledged": res["check"]["lost_acknowledged"],
        "duplicate_accepts": res["check"]["duplicate_accepts"],
        "problems": run_problems(res),
        **{
            k: b[k]
            for k in (
                "acked_new",
                "acked_as_duplicate",
                "rejected_new_other",
                "timeout",
                "not_leader",
                "dropped_in_flight",
                "abandoned",
            )
        },
        "failover_ms_median_by_fault": {
            k: round(statistics.median(v), 1) for k, v in sorted(by_fault.items())
        },
        "failover_ms_max_by_fault": {k: round(max(v), 1) for k, v in sorted(by_fault.items())},
    }


def score_campaign(runners: list[dict]) -> dict:
    runs = [run_summary(r) for x in runners for r in x["runs"]]

    def tot(k: str) -> int:
        return sum(r[k] for r in runs)

    held = {
        "C1_no_lost_acknowledged_order": len(runs) == CAMPAIGN_RUNS
        and tot("lost_acknowledged") == 0,
        "C2_no_duplicate_accept": len(runs) == CAMPAIGN_RUNS and tot("duplicate_accepts") == 0,
        "C3_every_run_logs_identical_gapless_and_replay": len(runs) == CAMPAIGN_RUNS
        and all(not r["problems"] for r in runs),
        "C4_every_failure_elects_and_the_client_recovers": tot("failures") == CAMPAIGN_FAILURES
        and tot("failure_errors") == 0
        and tot("failover_recorded") == CAMPAIGN_FAILURES,
        "C5_timeout_and_duplicate_paths_exercised": sum(
            r["timeout"] for r in runs if r["commit_timeout_ms"] == 100
        )
        > 0
        and tot("acked_as_duplicate") > 0,
        "C6_nothing_abandoned": len(runs) == CAMPAIGN_RUNS and tot("abandoned") == 0,
        "C7_no_new_answered_otherwise": len(runs) == CAMPAIGN_RUNS
        and tot("rejected_new_other") == 0,
    }
    return {
        "runs": runs,
        "totals": {
            k: tot(k)
            for k in (
                "failures",
                "isolate_kills",
                "acknowledged",
                "lost_acknowledged",
                "duplicate_accepts",
                "acked_as_duplicate",
                "timeout",
                "not_leader",
                "dropped_in_flight",
                "abandoned",
                "rejected_new_other",
            )
        },
        "held": held,
        "held_count": sum(held.values()),
    }


# ---- logs -------------------------------------------------------------------
def model_of(text: str) -> str:
    m = re.search(r"^MODEL: (.+)$", text, re.M)
    if not m:
        raise SystemExit("log has no MODEL line")
    return m.group(1).strip()


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] in ("ab-build", "campaign-build"):
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text()
            x = {"run": p.parent.parent.name, "cpu_model": model_of(text)}
            if argv[0] == "ab-build":
                cells = {
                    m.group(1): json.loads(m.group(2))
                    for m in re.finditer(r"==AB_JSON_BEGIN (\w+)\n(.*?)\n==AB_JSON_END", text, re.S)
                }
                if sorted(cells) != sorted(TICKS):
                    raise SystemExit(f"{log}: tick cells {sorted(cells)}, want {sorted(TICKS)}")
                x["cells"] = {
                    k: {"result": v, "scored": score_cell(k, v)} for k, v in sorted(cells.items())
                }
            else:
                x["runs"] = [
                    json.loads(m.group(2))
                    for m in re.finditer(
                        r"==CHAOS_JSON_BEGIN (\d+)\n(.*?)\n==CHAOS_JSON_END", text, re.S
                    )
                ]
            runners.append(x)
        d = {"_doc": doc, "commit": commit, "kind": argv[0][:-6], "runners": runners}
        if argv[0] == "campaign-build":
            d["scored"] = score_campaign(runners)
            s = d["scored"]
            print(f"campaign: {s['held_count']} of 7", s["held"], s["totals"])
        else:
            for x in runners:
                for k, c in x["cells"].items():
                    s = c["scored"]
                    n = len(s["held"])
                    print(x["run"], x["cpu_model"], k, f"{s['held_count']} of {n}", s["held"])
        out.write_text(json.dumps(d, indent=1) + "\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        if d["kind"] == "campaign":
            bad = [] if score_campaign(d["runners"]) == d["scored"] else ["campaign"]
        else:
            bad = [
                f"{x['run']}/{k}"
                for x in d["runners"]
                for k, c in x["cells"].items()
                if score_cell(k, c["result"]) != c["scored"]
            ]
        print("scored blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
