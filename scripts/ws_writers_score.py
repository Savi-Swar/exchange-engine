#!/usr/bin/env python3
"""Score the gateway writer sweep (bench/predictions/2026-12-12-ws-writers.md).

  ws_writers_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result file
  ws_writers_score.py check RESULT.json                        recompute every runner's
                                                               `scored` and compare

Each offload log prints `MODEL: <cpu>` and mdfanout's --out JSON between
==MDW_JSON_BEGIN and ==MDW_JSON_END. `scored` comes from `result.runs` only.

Variants are `w<K>c<T>`: md_ws_gateway --writers K, md_fanout --ws-threads T.
Run order: mdfanout reverses the variant order on odd repeats, so repeats 0 and
2 are the forward order and 1 and 3 the reverse. A comparison holds on a runner
only if it holds in each order, on the median of that order's repeats.
Written before any run of the sweep.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

TARGET_US = 2000.0
N = 1000
LO, HI = 100, 1000  # orders/s
ORDERS = {"forward": (0, 2), "reverse": (1, 3)}


def runs_of(result: dict, variant: str, rate: int, repeats=None) -> list[dict]:
    rs = [
        r
        for r in result["runs"]
        if r["variant"] == variant
        and r["subscribers"] == N
        and int(r["offered_rate"]) == rate
        and (repeats is None or r["repeat"] in repeats)
    ]
    return sorted(rs, key=lambda r: r["repeat"])


def med(rs: list[dict], f) -> float | None:
    return statistics.median(f(r) for r in rs) if rs else None


def p99(r: dict) -> float:
    return r["latency_us"]["p99"]


def skew(r: dict) -> float:
    return r["skew_us"]["p50"]


def gw_cores(r: dict) -> float:
    return (r.get("cpu") or {}).get("gateway_cores") or 0.0


def meets(r: dict) -> bool:
    return (
        p99(r) < TARGET_US
        and r["complete"]
        and r["dropped_subscribers"] == 0
        and not r["sender_saturated"]
    )


def ratio(result: dict, a: str, b: str, f, order: str) -> float | None:
    """median f(a) / median f(b) over one order's repeats at 100 orders/s."""
    ra = runs_of(result, a, LO, ORDERS[order])
    rb = runs_of(result, b, LO, ORDERS[order])
    if len(ra) != 2 or len(rb) != 2:
        return None
    x, y = med(ra, f), med(rb, f)
    return None if not y else x / y


def cell(result: dict, variant: str, rate: int) -> dict:
    rs = runs_of(result, variant, rate)
    return {
        "repeats": len(rs),
        "p99_ms": [round(p99(r) / 1000, 2) for r in rs],
        "skew_p50_ms": [round(skew(r) / 1000, 3) for r in rs],
        "gateway_cores": [round(gw_cores(r), 3) for r in rs],
        "machine_cores": [(r.get("cpu") or {}).get("machine_cores") for r in rs],
        "complete_runs": sum(bool(r["complete"]) for r in rs),
        "dropped_subscribers": sum(r["dropped_subscribers"] for r in rs),
        "meets_target_each_repeat": len(rs) == 4 and all(meets(r) for r in rs),
    }


def score(result: dict) -> dict:
    variants = [f"w{k}c{t}" for t in (1, 3) for k in (1, 2, 4)]
    cells = {f"{v}_{q}": cell(result, v, q) for v in variants for q in (LO, HI)}
    r = {}  # ratios per order
    for o in ORDERS:
        r[o] = {
            "p99_w2_over_w1_c3": ratio(result, "w2c3", "w1c3", p99, o),
            "p99_w4_over_w2_c3": ratio(result, "w4c3", "w2c3", p99, o),
            "skew_w2_over_w1_c3": ratio(result, "w2c3", "w1c3", skew, o),
            "gw_cores_w4_over_w1_c3": ratio(result, "w4c3", "w1c3", gw_cores, o),
        }

    def each_order(key, test) -> bool:
        return all(r[o][key] is not None and test(r[o][key]) for o in ORDERS)

    lo_runs = [x for v in variants for x in runs_of(result, v, LO)]
    hi = runs_of(result, "w4c3", HI)
    held = {
        "1_w2_p99_at_most_0.7x_w1": each_order("p99_w2_over_w1_c3", lambda x: x <= 0.7),
        "2_w4_p99_at_least_0.85x_w2": each_order(
            "p99_w4_over_w2_c3", lambda x: x >= 0.85
        ),
        "3_no_writer_count_meets_target_c3": all(
            len(runs_of(result, f"w{k}c3", LO)) == 4
            and not cells[f"w{k}c3_{LO}"]["meets_target_each_repeat"]
            for k in (1, 2, 4)
        ),
        "4_w2_skew_at_most_0.7x_w1": each_order(
            "skew_w2_over_w1_c3", lambda x: x <= 0.7
        ),
        "5_w4_gateway_cpu_at_least_0.8x_w1": each_order(
            "gw_cores_w4_over_w1_c3", lambda x: x >= 0.8
        ),
        "6_w4c3_misses_at_1000_per_s": len(hi) == 4
        and any(p99(x) >= TARGET_US or not x["complete"] for x in hi),
        "7_complete_at_100_per_s": len(lo_runs) == 24
        and all(x["complete"] and x["dropped_subscribers"] == 0 for x in lo_runs),
    }
    rounded = {
        o: {k: None if v is None else round(v, 3) for k, v in d.items()}
        for o, d in r.items()
    }
    return {
        "cells": cells,
        "ratios_by_order": rounded,
        "held": held,
        "held_count": sum(held.values()),
    }


def parse_log(text: str) -> tuple[str, dict]:
    m = re.search(r"^MODEL: (.+)$", text, re.M)
    j = re.search(r"==MDW_JSON_BEGIN\n(.*?)\n==MDW_JSON_END", text, re.S)
    if not m or not j:
        raise SystemExit("log has no MODEL line or no mdfanout JSON")
    return m.group(1).strip(), json.loads(j.group(1))


def main(argv: list[str]) -> int:
    if len(argv) >= 5 and argv[0] == "build":
        out, commit, doc, logs = Path(argv[1]), argv[2], argv[3], argv[4:]
        runners = []
        for log in logs:
            p = Path(log)
            model, result = parse_log(p.read_text())
            run = (result.get("ci") or {}).get("github_run_id") or p.parent.parent.name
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
            print(
                x["run"],
                x["cpu_model"],
                f"{x['scored']['held_count']} of 7",
                x["scored"]["held"],
            )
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
