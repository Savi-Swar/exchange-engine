#!/usr/bin/env python3
"""The replicated order-trace profile: offload logs -> one result file, and its check.

  order_trace_profile.py build OUT.json COMMIT DOC LOG [LOG...]
  order_trace_profile.py check OUT.json

Each LOG is an offload.log of the profile command (bench/predictions or DESIGN.md
17.6): e2e_profile.py --replicas 3, cell sleep-engine-25000, 6 pairs, arm 'base'
without the trace and arm 'change' with it (exchange_server --order-trace, loadgen
--trace {TRACE}); its JSON sits between ==AB_JSON_BEGIN trace25 and ==AB_JSON_END.
Each runner's 'summary' is computed from its 'result' only, and `check` recomputes
it:

  hops      per hop, the median over the traced runs of the hop's mean (us) and
            share of RTT in three groups: all orders, the fast half (RTT below
            the run's p50) and the tail (at or above its p99)
  rtt_us    p50 and p99 per traced run, from the trace (exact, not histogram)
  overhead  loadgen's RTT p50 and p99 per run in each arm (its histogram, as every
            other replicated result): whether tracing moved the latency
  cpu_us_per_order  untraced runs: per thread group, the median CPU and run-queue
            wait (us per order) on the leader and on a follower, the client's, and
            the machine's busy cores
"""

from __future__ import annotations

import json
import re
import statistics as st
import sys
from pathlib import Path

HOPS = [
    "to_leader",
    "queue",
    "leader_hold",
    "leader_write",
    "to_follower",
    "follower_wake",
    "follower_hold",
    "follower_write",
    "to_leader_ack",
    "leader_wake",
    "apply",
    "to_worker",
    "send",
    "to_client",
]
GROUPS = ["all", "fast_half", "tail"]


def med(xs):
    xs = list(xs)
    return round(st.median(xs), 2) if xs else None


def summarize(result: dict) -> dict:
    traced = [r for r in result["rows"] if r["arm"] == "change" and "order_trace" in r]
    plain = [r for r in result["rows"] if r["arm"] == "base"]
    hops = {
        g: {
            h: {
                "mean_us": med(
                    r["order_trace"][g]["hops"][h]["mean_us"] for r in traced
                ),
                "share_of_rtt": med(
                    r["order_trace"][g]["hops"][h]["share_of_rtt"] for r in traced
                ),
            }
            for h in HOPS
        }
        for g in GROUPS
    }
    cpu: dict = {}
    for role in ("leader", "follower"):
        groups: dict[str, list[tuple[float, float]]] = {}
        for r in plain:
            rate = r["loadgen"]["achieved_rate"]
            reps = [x for x in r["replica_threads"] if x["role"] == role]
            for x in reps:
                for g, v in x["groups"].items():
                    groups.setdefault(g, []).append(
                        (v["cpu"] / rate * 1e6, v["runq_wait"] / rate * 1e6)
                    )
        cpu[role] = {
            g: {"cpu": med(a for a, _ in v), "runq_wait": med(b for _, b in v)}
            for g, v in sorted(groups.items())
            if med(a for a, _ in v) >= 0.5
        }
    cpu["client"] = {
        "cpu": med(
            r["loadgen_threads"]["total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6
            for r in plain
        ),
        "runq_wait": med(
            r["loadgen_threads"]["total"]["runq_wait"]
            / r["loadgen"]["achieved_rate"]
            * 1e6
            for r in plain
        ),
    }
    cpu["machine_busy_cores"] = med(r["machine_busy_cores"] for r in plain)

    def lg(rows, q):
        return [round(r["loadgen"]["rtt"][q] / 1e3, 1) for r in rows]

    return {
        "traced_runs": len(traced),
        "untraced_runs": len(plain),
        "attributed": [r["order_trace"]["attributed"] for r in traced],
        "orders": [r["order_trace"]["orders"] for r in traced],
        "hops_sum_to_rtt": all(r["order_trace"]["hops_sum_to_rtt"] for r in traced),
        "rtt_us": {
            "p50": [r["order_trace"]["rtt_us"]["p50"] for r in traced],
            "p99": [r["order_trace"]["rtt_us"]["p99"] for r in traced],
        },
        "overhead": {
            "untraced": {"p50_us": lg(plain, "p50_ns"), "p99_us": lg(plain, "p99_ns")},
            "traced": {"p50_us": lg(traced, "p50_ns"), "p99_us": lg(traced, "p99_ns")},
        },
        "hops": hops,
        "cpu_us_per_order": cpu,
    }


def model_of(text: str) -> str | None:
    m = re.search(r"^MODEL: (.+)$", text, re.M)
    return m.group(1).strip() if m else None


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            text = p.read_text()
            found = re.findall(
                r"==AB_JSON_BEGIN trace25\n(.*?)\n==AB_JSON_END", text, re.S
            )
            if len(found) != 1:
                raise SystemExit(f"{log}: {len(found)} trace25 results, want 1")
            if "--- rc=0" not in text:
                raise SystemExit(f"{log}: the command did not exit 0")
            built = re.search(r"^BUILD_OK\n([0-9a-f]{40})$", text, re.M)
            result = json.loads(found[0])
            x = {
                "run": p.parent.parent.name,
                "cpu_model": model_of(text),
                "built_commit": built.group(1) if built else None,
                "result": result,
                "summary": summarize(result),
            }
            s = x["summary"]
            print(x["run"], x["cpu_model"], "trace p99", s["rtt_us"]["p99"])
            runners.append(x)
        lines = [json.dumps(x, separators=(",", ":")) for x in runners]
        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(head + ',\n "runners": [\n' + ",\n".join(lines) + "\n ]\n}\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if summarize(x["result"]) != x["summary"]]
        print("summaries match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
