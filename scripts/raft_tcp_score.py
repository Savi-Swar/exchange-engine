#!/usr/bin/env python3
"""Score: Raft messages between replicas over plain TCP instead of gRPC.

bench/predictions/2026-12-16-raft-over-tcp.md

  raft_tcp_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result
  raft_tcp_score.py check RESULT.json                         recompute `scored`

Each log prints `MODEL: <cpu>` and one e2e_profile.py --replicas 3 result between
==AB_JSON_BEGIN tcp25 and ==AB_JSON_END: cell sleep-engine-25000, 6 pairs, binary
order entry (shared client) at --raft-tick-ms 50; arm `base` the gRPC Raft.Pipe
stream, arm `change` --raft-tcp {RTCP}. A ratio holds on a runner only if it holds
in each first-arm group, on that group's medians (change over base); a group with
a run that has no value has no ratio and does not hold. Claims 2, 3 and 6 are
scored on runners other than the Xeon 6975P-C, claim 4 on the 6975P-C, claims 1
and 5 on every runner; `applies` says which apply. Written before any measured run.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import snapoff_score as ss  # noqa: E402

CELL = "sleep-engine-25000"
PAIRS = 6
CPU_RATIO, P99_RATIO, P50_RATIO, NO_HARM = 0.80, 0.80, 0.85, 1.00
TARGET_NS = 500_000
MET_MODEL = "6975P-C"  # the model on which the target was met before this change


def on_path(r: dict) -> bool:
    """Every replica ran its arm's transport over the run: change opened TCP
    connections and no stream, base the reverse."""
    tcp = [(x or {}).get("raft_tcp_connects") for x in r["raft_after"]]
    pipes = ss.after(r, "pipe_opens")
    if len(tcp) != 3 or any(v is None for v in tcp + pipes):
        return False
    if r["arm"] == "change":
        return all(v >= 1 for v in tcp) and all(v == 0 for v in pipes)
    return all(v == 0 for v in tcp) and all(v >= 1 for v in pipes)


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


def ratio(result: dict, f, first: str) -> float | None:
    b = [f(r) for r in ss.rows_of(result, CELL, "base", first)]
    c = [f(r) for r in ss.rows_of(result, CELL, "change", first)]
    if not b or len(b) != len(c) or any(v is None for v in b + c):
        return None
    y = statistics.median(b)
    return None if not y else statistics.median(c) / y


def arm_summary(result: dict, arm: str) -> dict:
    rows = ss.rows_of(result, CELL, arm)
    return {
        "runs": len(rows),
        "sound_runs": sum(sound(r) for r in rows),
        "on_path_runs": sum(on_path(r) for r in rows),
        "rtt_p50_us": [round(ss.rtt_p50(r) / 1e3, 1) for r in rows],
        "rtt_p99_us": [round(ss.rtt_p99(r) / 1e3, 1) for r in rows],
        "rtt_p999_us": [round(r["loadgen"]["rtt"]["p999_ns"] / 1e3, 1) for r in rows],
        "replicas_cpu_us_per_order": [round(ss.replicas_us(r), 2) for r in rows],
        "machine_busy_cores": [r["machine_busy_cores"] for r in rows],
        "elections": [r.get("elections_during_run") for r in rows],
        "first": [r.get("first") for r in rows],
    }


def score(result: dict, model: str) -> dict:
    firsts = ("base", "change")
    measures = {"replicas_cpu": ss.replicas_us, "rtt_p99": ss.rtt_p99, "rtt_p50": ss.rtt_p50}
    ratios = {f: {k: ratio(result, fn, f) for k, fn in measures.items()} for f in firsts}

    def each(key: str, bound: float) -> bool:
        return all(ratios[f][key] is not None and ratios[f][key] <= bound for f in firsts)

    ch = ss.rows_of(result, CELL, "change")
    full = len(ch) == PAIRS and len(ss.rows_of(result, CELL, "base")) == PAIRS
    under = full and all(ss.rtt_p99(r) < TARGET_NS for r in ch)
    met_model = MET_MODEL in model
    held = {
        "C1_replicas_cpu_per_order_at_most_0.80x": each("replicas_cpu", CPU_RATIO),
        "C2_rtt_p99_at_most_0.80x": None if met_model else each("rtt_p99", P99_RATIO),
        "C3_rtt_p50_at_most_0.85x": None if met_model else each("rtt_p50", P50_RATIO),
        "C4_6975P-C_no_harm_p99_at_most_1.00x_and_every_change_run_under_500us": (
            each("rtt_p99", NO_HARM) and under if met_model else None
        ),
        "C5_every_change_run_sound_on_tcp": full and all(sound(r) for r in ch),
        "C6_target_not_met_by_this_change_alone": None if met_model else not under,
    }
    applies = [k for k, v in held.items() if v is not None]
    return {
        "arms": {arm: arm_summary(result, arm) for arm in firsts},
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
        "base_runs_sound": sum(sound(r) for r in ss.rows_of(result, CELL, "base")),
        "change_p99_all_under_500us": under,
        "held": held,
        "applies": applies,
        "held_count": sum(bool(held[k]) for k in applies),
        "claims": len(applies),
    }


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text()
            cells = re.findall(r"==AB_JSON_BEGIN tcp25\n(.*?)\n==AB_JSON_END", text, re.S)
            if len(cells) != 1 or "--- rc=0" not in text:
                raise SystemExit(f"{log}: want one tcp25 result and rc=0")
            result = json.loads(cells[0])
            built = re.search(r"^BUILD_OK\n([0-9a-f]{40})$", text, re.M)
            model = ss.model_of(text)
            x = {
                "run": p.parent.parent.name,
                "cpu_model": model,
                "built_commit": built.group(1) if built else None,
                "result": result,
                "scored": score(result, model),
            }
            s = x["scored"]
            print(x["run"], model, f"{s['held_count']} of {s['claims']}", s["held"])
            runners.append(x)
        lines = [json.dumps(x, separators=(",", ":")) for x in runners]
        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(head + ',\n "runners": [\n' + ",\n".join(lines) + "\n ]\n}\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if score(x["result"], x["cpu_model"]) != x["scored"]]
        print("scored blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
