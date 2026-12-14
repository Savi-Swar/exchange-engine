#!/usr/bin/env python3
"""Score: AppendEntries sent without waiting for the last one's answer.

bench/predictions/2026-12-14-pipelined-appends.md

  pipeline_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result
  pipeline_score.py check RESULT.json                         recompute `scored`

Each log prints `MODEL: <cpu>` and one e2e_profile.py --replicas 3 result between
==AB_JSON_BEGIN tick50 and ==AB_JSON_END. Both arms are binary order entry (shared
client) against 3 replicas on one runner at --raft-tick-ms 50: arm `base` runs
--raft-stop-and-wait (one unary Step call at a time per peer, the unacknowledged
window copied for every proposal, as at 3778f74), arm `change` the default. Cells:
sleep-engine-25000 (scored) and sleep-engine-50000 (data). The steps come from
Info.raft_stages through raft_stage_report.py. A ratio holds on a runner only if it
holds in each first-arm group, on that group's medians; a group with a run that has
no value for the metric (its leader changed, say) has no ratio and does not hold.
Written before any measured run.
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

C25, C50, PAIRS = ss.C25, ss.C50, ss.PAIRS
ENTRIES = 2.2  # per order the leader answered: 2.0 is each order once to each follower
STEP_RATIO, HOLD_RATIO, COMMIT_RATIO = 0.75, 0.50, 0.75
P50_RATIO, P99_RATIO, CPU_RATIO = 0.85, 0.90, 1.05


def on_path(r: dict) -> bool:
    """Every replica reports the path its arm asked for."""
    pipe = ss.after(r, "raft_pipeline")
    return len(pipe) == 3 and all(v is (r["arm"] == "change") for v in pipe)


def sound(r: dict) -> bool:
    lg = r["loadgen"]
    return (
        r.get("replicas") == 3
        and ss.tick_of(r) == 50
        and lg.get("mode") == "binary"
        and lg.get("binary_client") == "shared"
        and ss.achieved(r) >= 0.99
        and lg["errors"] == 0
        and lg.get("status_frames", 0) == 0
        and lg.get("streams_failed", 0) == 0
        and r["leader"] == r["leader_after"]
        and r.get("elections_during_run") == 0
        and r["converged"] is True
        and r.get("log_reproduced") is True
        and on_path(r)
    )


def no_failed_send(r: dict) -> bool:
    """No replica's sender had a call or a write fail during the run."""
    pairs = list(zip(r["raft_before"], r["raft_after"], strict=True))
    return len(pairs) == 3 and all(
        b is not None
        and a is not None
        and "step_failures" in b
        and a.get("step_failures") == b["step_failures"]
        for b, a in pairs
    )


def metrics(r: dict) -> dict:
    """The run's values the claims read; None where the run has none."""
    s = rs.run_summary(r)
    if s is None:
        return dict.fromkeys(
            ("entries_built", "entries_sent", "step", "hold", "commit")
        )
    per = s["leader_entries_per_order"] or {}
    holds = [f["mean_us"]["hold"] for f in s["followers"]]
    return {
        "entries_built": per.get("entries_built"),
        "entries_sent": per.get("entries_sent"),
        "step": s["leader"]["us_per_order"]["step"],
        "hold": None if any(h is None for h in holds) else statistics.mean(holds),
        "commit": s["leader"]["mean_us"]["commit"],
    }


def ratio(result: dict, cell: str, f, first: str) -> float | None:
    b = [f(r) for r in ss.rows_of(result, cell, "base", first)]
    c = [f(r) for r in ss.rows_of(result, cell, "change", first)]
    if not b or len(b) != len(c) or any(v is None for v in b + c):
        return None
    y = statistics.median(b)
    return None if not y else statistics.median(c) / y


def arm_summary(result: dict, cell: str, arm: str) -> dict:
    rows = ss.rows_of(result, cell, arm)
    out = rs.cell_summary({"rows": rows}, cell)
    del out["runs"], out["sound_rows"]  # this A/B has its own rule for a sound run
    out["sound_runs"] = sum(sound(r) for r in rows)
    out["runs_with_a_failed_send"] = sum(not no_failed_send(r) for r in rows)
    out["elections"] = [r.get("elections_during_run") for r in rows]
    out["achieved_over_offered"] = [round(ss.achieved(r), 4) for r in rows]
    out["replicas_cpu_us_per_order"] = [round(ss.replicas_us(r), 2) for r in rows]
    out["machine_busy_cores"] = [r["machine_busy_cores"] for r in rows]
    out["metrics_by_run"] = [
        {k: None if v is None else round(v, 3) for k, v in metrics(r).items()}
        for r in rows
    ]
    return out


def score(result: dict) -> dict:
    firsts = ("base", "change")

    def of(key):
        return lambda r: metrics(r)[key]

    def p999(r):
        return r["loadgen"]["rtt"]["p999_ns"]

    measures = {
        "step_25": (C25, of("step")),
        "follower_hold_25": (C25, of("hold")),
        "commit_25": (C25, of("commit")),
        "rtt_p50_25": (C25, ss.rtt_p50),
        "rtt_p99_25": (C25, ss.rtt_p99),
        "replicas_cpu_25": (C25, ss.replicas_us),
        "rtt_p999_25": (C25, p999),
        "rtt_p99_50": (C50, ss.rtt_p99),
        "replicas_cpu_50": (C50, ss.replicas_us),
    }
    ratios = {
        f: {k: ratio(result, cell, fn, f) for k, (cell, fn) in measures.items()}
        for f in firsts
    }

    def each(key: str, bound: float) -> bool:
        return all(
            ratios[f][key] is not None and ratios[f][key] <= bound for f in firsts
        )

    ch = ss.rows_of(result, C25, "change")
    full = len(ch) == PAIRS

    def every(test) -> bool:
        return full and all(test(r) for r in ch)

    def at_most(key: str, bound: float):
        return lambda r: metrics(r)[key] is not None and metrics(r)[key] <= bound

    held = {
        "A1_leader_entries_copied_per_order_at_most_2.2_every_run": every(
            at_most("entries_built", ENTRIES)
        ),
        "A2_leader_entries_sent_per_order_at_most_2.2_every_run": every(
            at_most("entries_sent", ENTRIES)
        ),
        "A3_leader_step_per_order_at_most_0.75x": each("step_25", STEP_RATIO),
        "A4_follower_wait_for_sender_at_most_0.50x": each(
            "follower_hold_25", HOLD_RATIO
        ),
        "A5_leader_commit_mean_at_most_0.75x": each("commit_25", COMMIT_RATIO),
        "A6_rtt_p50_at_most_0.85x": each("rtt_p50_25", P50_RATIO),
        "A7_rtt_p99_at_most_0.90x": each("rtt_p99_25", P99_RATIO),
        "A8_replicas_cpu_per_order_at_most_1.05x": each("replicas_cpu_25", CPU_RATIO),
        "A9_every_change_run_sound_pipelined_no_failed_send": every(
            lambda r: sound(r) and no_failed_send(r)
        ),
    }
    return {
        "cells": {
            c: {arm: arm_summary(result, c, arm) for arm in ("base", "change")}
            for c in (C25, C50)
        },
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
        "base_runs_on_their_path": sum(
            on_path(r) for r in ss.rows_of(result, C25, "base")
        ),
        "held": held,
        "held_count": sum(held.values()),
        "claims": len(held),
    }


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text()
            cells = re.findall(
                r"==AB_JSON_BEGIN tick50\n(.*?)\n==AB_JSON_END", text, re.S
            )
            if len(cells) != 1:
                raise SystemExit(f"{log}: {len(cells)} tick50 results, want 1")
            result = json.loads(cells[0])
            built = re.search(r"^BUILD_OK\n([0-9a-f]{40})$", text, re.M)
            x = {
                "run": p.parent.parent.name,
                "cpu_model": ss.model_of(text),
                "built_commit": built.group(1) if built else None,
                "result": result,
                "scored": score(result),
            }
            s = x["scored"]
            print(
                x["run"],
                x["cpu_model"],
                f"{s['held_count']} of {s['claims']}",
                s["held"],
            )
            runners.append(x)
        lines = [json.dumps(x, separators=(",", ":")) for x in runners]
        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(head + ',\n "runners": [\n' + ",\n".join(lines) + "\n ]\n}\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if score(x["result"]) != x["scored"]]
        print("scored blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
