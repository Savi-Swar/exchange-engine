#!/usr/bin/env python3
"""Scores bench/predictions/2026-12-15-auction-callback.md from offload logs.

  auction_callback_ab_report.py build OUT.json COMMIT DOC LOG...   logs -> result
  auction_callback_ab_report.py check RESULT.json      recompute the summaries

Each log prints the change commit after BUILD_OK, `BASE: <sha>`, `MODEL: <cpu>`,
and one auction_ceiling.py result per arm between `==CB_JSON_BEGIN <pair> <arm>`
and `==CB_JSON_END`. Pair 0 and 2 ran base first, pair 1 change first.

Per arm: CPU per auction and RTT p99 at 20,000/s offered, the ceiling (best of
the 40,000 and 80,000 rounds), the server's cores in that round, the most
process and thread creations per auction over its rounds, errors, and the log
replay. Per runner, each prediction is scored as written: ratios per pair,
grouped by which arm ran first.

A log whose arms are all pair 9 is the unscored load-generator thread cell: each
arm ran 80,000 and 160,000/s offered at 64, 128 and 256 threads. Its rows go to
`unscored_threads`, with the rate against threads / RTT p50 (Little's law: equal
when every load-generator call is in flight).
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

FIXED = 20_000  # offered/s where both arms keep the rate
TOP = (40_000, 80_000)


def arm_summary(result: dict) -> dict:
    g = [r for r in result["rounds"] if r["layer"] == "grpc"]
    fixed = next(r for r in g if r["offered_per_s"] == FIXED)
    top = max(
        (r for r in g if r["offered_per_s"] in TOP), key=lambda r: r["achieved_per_s"]
    )
    replay = result.get("log_replay") or {}
    return {
        "fixed_achieved_per_s": fixed["achieved_per_s"],
        "fixed_server_cpu_us_per_auction": fixed["server_cpu_us_per_auction"],
        "fixed_rtt_p99_us": fixed["rtt_us"]["p99"],
        "ceiling_per_s": top["achieved_per_s"],
        "ceiling_offered_per_s": top["offered_per_s"],
        "ceiling_server_cores": top["server_cpu_cores"],
        "forks_per_auction_max": max(r["forks_per_auction"] for r in g),
        "forks_per_auction_min": min(r["forks_per_auction"] for r in g),
        "errors": sum(r["errors"] or 0 for r in g) + sum(1 for r in g if r["rc"] != 0),
        "replay_identical": replay.get("identical") is True,
    }


def score(arms: dict) -> dict:
    """arms: {(pair, arm): summary}. Every pinned prediction, as written."""
    pairs = sorted({p for p, _ in arms})
    first = {p: ("base" if p % 2 == 0 else "change") for p in pairs}
    ratio = {
        k: {p: arms[(p, "change")][k] / arms[(p, "base")][k] for p in pairs}
        for k in ("fixed_server_cpu_us_per_auction", "ceiling_per_s")
    }
    groups = {g: [p for p in pairs if first[p] == g] for g in ("base", "change")}
    cpu = {
        g: max(ratio["fixed_server_cpu_us_per_auction"][p] for p in ps)
        for g, ps in groups.items()
    }
    ceil = {g: min(ratio["ceiling_per_s"][p] for p in ps) for g, ps in groups.items()}
    ch = [arms[(p, "change")] for p in pairs]
    ba = [arms[(p, "base")] for p in pairs]
    rtt = statistics.median(a["fixed_rtt_p99_us"] for a in ch) / statistics.median(
        a["fixed_rtt_p99_us"] for a in ba
    )
    return {
        "pairs": len(pairs),
        "cpu_ratio_per_pair": {
            str(p): round(v, 4)
            for p, v in ratio["fixed_server_cpu_us_per_auction"].items()
        },
        "ceiling_ratio_per_pair": {
            str(p): round(v, 4) for p, v in ratio["ceiling_per_s"].items()
        },
        "p1_churn_gone": all(a["forks_per_auction_max"] <= 0.01 for a in ch)
        and all(a["forks_per_auction_min"] >= 0.2 for a in ba),
        "p2_cpu_worst_ratio_by_first_arm": {g: round(v, 4) for g, v in cpu.items()},
        "p2_cpu_falls": all(v <= 0.85 for v in cpu.values()),
        "p3_ceiling_worst_ratio_by_first_arm": {
            g: round(v, 4) for g, v in ceil.items()
        },
        "p3_ceiling_rises": all(v >= 1.15 for v in ceil.values()),
        "p4_change_ceiling_max": max(a["ceiling_per_s"] for a in ch),
        "p4_transport_bound": all(a["ceiling_per_s"] < 50_000 for a in ch),
        "p5_change_server_cores_min": min(a["ceiling_server_cores"] for a in ch),
        "p5_two_core_stop_lifts": all(a["ceiling_server_cores"] > 2.10 for a in ch),
        "p6_rtt_ratio_of_medians": round(rtt, 4),
        "p6_no_latency_cost": rtt <= 1.10,
        "p7_same_answers": all(
            a["errors"] == 0 and a["replay_identical"] for a in ch + ba
        ),
        "fixed_rate_kept": all(
            a["fixed_achieved_per_s"] >= 0.98 * FIXED for a in ch + ba
        ),
    }


def summarize(arm_results: list[dict]) -> dict:
    arms = {(x["pair"], x["arm"]): arm_summary(x["result"]) for x in arm_results}
    return {
        "arms": {f"{p}-{a}": v for (p, a), v in sorted(arms.items())},
        "score": score(arms),
    }


def thread_rows(arm_results: list[dict]) -> list[dict]:
    rows = []
    for x in arm_results:
        replay = x["result"].get("log_replay") or {}
        for r in x["result"]["rounds"]:
            if r["layer"] != "grpc":
                continue
            p50 = r["rtt_us"]["p50"]
            rows.append(
                {
                    "arm": x["arm"],
                    "threads": r["threads"],
                    "offered_per_s": r["offered_per_s"],
                    "achieved_per_s": r["achieved_per_s"],
                    "threads_over_p50_per_s": round(r["threads"] / (p50 / 1e6), 1),
                    "rtt_p50_us": p50,
                    "rtt_p99_us": r["rtt_us"]["p99"],
                    "server_cpu_cores": r["server_cpu_cores"],
                    "loadgen_cpu_cores": r["loadgen_cpu_cores"],
                    "machine_busy_cores": r["machine_busy_cores"],
                    "server_cpu_us_per_auction": r["server_cpu_us_per_auction"],
                    "errors": (r["errors"] or 0) + (1 if r["rc"] != 0 else 0),
                    "replay_identical": replay.get("identical") is True,
                }
            )
    return rows


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners, cells = [], []
        for log in logs:
            p = Path(log)
            text = p.read_text(errors="replace")
            blocks = re.findall(
                r"==CB_JSON_BEGIN (\d+) (base|change)\n(.*?)\n==CB_JSON_END", text, re.S
            )
            arm_results = [
                {"pair": int(k), "arm": a, "result": json.loads(b)}
                for k, a, b in blocks
            ]
            arms_seen = sorted((x["pair"], x["arm"]) for x in arm_results)
            cell = arms_seen == [(9, "base"), (9, "change")]
            if not cell and arms_seen != [
                (k, a) for k in range(3) for a in ("base", "change")
            ]:
                raise SystemExit(f"{log}: want 3 pairs of base and change")
            if any(x["result"].get("partial") for x in arm_results):
                raise SystemExit(f"{log}: a partial result")
            built = re.search(r"^BUILD_OK\n([0-9a-f]{40})$", text, re.M)
            base = re.search(r"^BASE: ([0-9a-f]{40})$", text, re.M)
            model = re.search(r"^MODEL: (.*)$", text, re.M)
            rc = re.findall(r"^--- rc=(\d+)", text, re.M)
            x = {
                "run": p.parent.parent.name,
                "cpu_model": model.group(1).strip() if model else None,
                "built_commit": built.group(1) if built else None,
                "base_commit": base.group(1) if base else None,
                "command_rc": int(rc[-1]) if rc else None,
                "arm_results": arm_results,
            }
            if cell:
                x["rows"] = thread_rows(arm_results)
                cells.append(x)
                continue
            x["summary"] = summarize(arm_results)
            print(x["run"], x["cpu_model"], json.dumps(x["summary"]["score"]))
            runners.append(x)

        def block(xs):
            return ",\n".join(json.dumps(x, separators=(",", ":")) for x in xs)

        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(
            head
            + f',\n "runners": [\n{block(runners)}\n ],'
            + f'\n "unscored_threads": [\n{block(cells)}\n ]\n}}\n'
        )
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [
            x["run"]
            for x in d["runners"]
            if summarize(x["arm_results"]) != x["summary"]
        ] + [
            x["run"]
            for x in d.get("unscored_threads", [])
            if thread_rows(x["arm_results"]) != x["rows"]
        ]
        print("summaries match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
