#!/usr/bin/env python3
"""Score the binary order-entry A/B (bench/predictions/2026-12-12-binary-entry.md).

  binentry_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result file
  binentry_score.py check RESULT.json                        recompute every runner's
                                                             `scored` and compare

Each offload log prints `MODEL: <cpu>` and e2e_profile.py's --out JSON between
==AB_JSON_BEGIN and ==AB_JSON_END. Arm `base` is loadgen --mode stream (gRPC
SubmitStream), arm `change` is loadgen --mode binary, against the same server
binary. A comparison holds on a runner only if it holds in each first-arm group
(the pairs that ran base first, and those that ran change first), on the median
of that group's runs. `scored` comes from the rows only. Written before any run.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

TARGET_NS = 1_000_000  # p99 under 1 ms at 50,000 orders/s per shard
CELLS = ("sleep-engine-50000-pinned", "sleep-engine-25000-pinned")


def rows_of(result: dict, cell: str, arm: str, first: str | None = None) -> list[dict]:
    return [
        r
        for r in result["rows"]
        if r["cell"] == cell
        and r["arm"] == arm
        and not r["perf"]
        and (first is None or r.get("first") == first)
    ]


def server_us(r: dict) -> float:
    return r["server_threads"]["total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6


def client_us(r: dict) -> float:
    return r["loadgen_threads"]["total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6


def rtt_p99(r: dict) -> float:
    return r["loadgen"]["rtt"]["p99_ns"]


def sound(r: dict) -> bool:
    lg = r["loadgen"]
    return (
        lg["errors"] == 0
        and lg["achieved_rate"] >= 0.99 * lg["offered_rate"]
        and r.get("log_reproduced") is True
    )


def ratio(result: dict, cell: str, f, first: str) -> float | None:
    b, c = rows_of(result, cell, "base", first), rows_of(result, cell, "change", first)
    if not b or not c or len(b) != len(c):
        return None
    y = statistics.median(f(r) for r in b)
    return None if not y else statistics.median(f(r) for r in c) / y


def cell_summary(result: dict, cell: str) -> dict:
    out = {}
    for arm in ("base", "change"):
        rs = rows_of(result, cell, arm)
        out[arm] = {
            "runs": len(rs),
            "server_cpu_us_per_order": sorted(round(server_us(r), 2) for r in rs),
            "loadgen_cpu_us_per_order": sorted(round(client_us(r), 2) for r in rs),
            "rtt_p99_us": sorted(round(rtt_p99(r) / 1e3, 1) for r in rs),
            "rtt_p50_us": sorted(
                round(r["loadgen"]["rtt"]["p50_ns"] / 1e3, 1) for r in rs
            ),
            "response_p99_us": sorted(
                round(r["loadgen"]["response_time"]["p99_ns"] / 1e3, 1) for r in rs
            ),
            "machine_busy_cores": sorted(r["machine_busy_cores"] for r in rs),
            "sound_runs": sum(sound(r) for r in rs),
        }
    return out


def score(result: dict) -> dict:
    hi, lo = CELLS
    firsts = ("base", "change")
    ratios = {
        f: {
            "server_cpu_50k": ratio(result, hi, server_us, f),
            "server_cpu_25k": ratio(result, lo, server_us, f),
            "rtt_p99_50k": ratio(result, hi, rtt_p99, f),
            "loadgen_cpu_50k": ratio(result, hi, client_us, f),
        }
        for f in firsts
    }

    def each(key, test) -> bool:
        return all(ratios[f][key] is not None and test(ratios[f][key]) for f in firsts)

    change_hi = rows_of(result, hi, "change")
    every = [r for c in CELLS for arm in firsts for r in rows_of(result, c, arm)]
    held = {
        "1_server_cpu_per_order_50k_at_most_0.5x": each(
            "server_cpu_50k", lambda x: x <= 0.5
        ),
        "2_server_cpu_per_order_25k_at_most_0.5x": each(
            "server_cpu_25k", lambda x: x <= 0.5
        ),
        "3_rtt_p99_50k_at_most_0.5x": each("rtt_p99_50k", lambda x: x <= 0.5),
        "4_binary_rtt_p99_under_1ms_at_50k_every_run": len(change_hi) >= 6
        and all(rtt_p99(r) < TARGET_NS for r in change_hi),
        "5_loadgen_cpu_per_order_50k_at_most_0.5x": each(
            "loadgen_cpu_50k", lambda x: x <= 0.5
        ),
        "6_every_run_sound": len(every) == 24 and all(sound(r) for r in every),
    }
    return {
        "cells": {c: cell_summary(result, c) for c in CELLS},
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
        "held": held,
        "held_count": sum(held.values()),
    }


def parse_log(text: str) -> tuple[str, dict]:
    m = re.search(r"^MODEL: (.+)$", text, re.M)
    j = re.search(r"==AB_JSON_BEGIN\n(.*?)\n==AB_JSON_END", text, re.S)
    if not m or not j:
        raise SystemExit("log has no MODEL line or no e2e_profile JSON")
    return m.group(1).strip(), json.loads(j.group(1))


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            model, result = parse_log(p.read_text())
            run = p.parent.parent.name
            runners.append(
                {
                    "run": run,
                    "cpu_model": model,
                    "scored": score(result),
                    "result": result,
                }
            )
        out.write_text(
            json.dumps({"_doc": doc, "commit": commit, "runners": runners}, indent=1)
            + "\n"
        )
        for x in runners:
            s = x["scored"]
            print(x["run"], x["cpu_model"], f"{s['held_count']} of 6", s["held"])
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
