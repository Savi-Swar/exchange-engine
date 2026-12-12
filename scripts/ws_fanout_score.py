#!/usr/bin/env python3
"""Score the websocket fan-out study (bench/predictions/2026-12-11-ws-fanout.md).

  ws_fanout_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result file
  ws_fanout_score.py check RESULT.json                        recompute every runner's
                                                              `scored` and compare

Each offload log prints `MODEL: <cpu>` and mdfanout's --out JSON between
==MDW_JSON_BEGIN and ==MDW_JSON_END. `scored` comes from `result.runs` only.
Written before any run of the study.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

TARGET_US = 2000.0
CELL_A = (1000, 100)  # subscribers, orders/s


def runs_of(result: dict, variant: str, n: int, rate: int) -> list[dict]:
    rs = [
        r
        for r in result["runs"]
        if r["variant"] == variant
        and r["subscribers"] == n
        and int(r["offered_rate"]) == rate
    ]
    return sorted(rs, key=lambda r: r["repeat"])


def meets(r: dict) -> bool:
    return (
        r["latency_us"]["p99"] < TARGET_US
        and r["complete"]
        and r["dropped_subscribers"] == 0
        and not r["sender_saturated"]
    )


def cell(result: dict, variant: str, n: int, rate: int) -> dict:
    rs = runs_of(result, variant, n, rate)
    out = {
        "repeats": len(rs),
        "p99_ms": [round(r["latency_us"]["p99"] / 1000, 2) for r in rs],
        "skew_p50_ms": [round(r["skew_us"]["p50"] / 1000, 3) for r in rs],
        "order_rtt_p50_ms": [round(r["order_rtt_us"]["p50"] / 1000, 3) for r in rs],
        "complete_runs": sum(bool(r["complete"]) for r in rs),
        "dropped_subscribers": sum(r["dropped_subscribers"] for r in rs),
        "sender_saturated_runs": sum(bool(r["sender_saturated"]) for r in rs),
        "meets_target_each_repeat": len(rs) == 3 and all(meets(r) for r in rs),
    }
    gw = [
        r["cpu"]["gateway_cores"]
        for r in rs
        if (r.get("cpu") or {}).get("gateway_cores")
    ]
    if gw:
        out["gateway_cores"] = gw
    if any(r.get("ws_gateway") for r in rs):
        out["gateway_dropped_slow"] = sum(
            (r.get("ws_gateway") or {}).get("dropped_slow", 0) for r in rs
        )
    return out


def paired(result: dict, a: str, b: str, n: int, rate: int, op) -> bool:
    ra, rb = runs_of(result, a, n, rate), runs_of(result, b, n, rate)
    if len(ra) != 3 or len(rb) != 3:
        return False
    return all(
        x["repeat"] == y["repeat"]
        and op(x["latency_us"]["p99"], y["latency_us"]["p99"])
        for x, y in zip(ra, rb, strict=True)
    )


def median_of(rs: list[dict], f) -> float | None:
    return statistics.median(f(r) for r in rs) if rs else None


def score(result: dict) -> dict:
    n, rate = CELL_A
    cells = {
        f"{v}_{s}x{q}": cell(result, v, s, q)
        for v in ("cq1", "udp3", "ws1", "ws3")
        for s in (100, 1000)
        for q in (100, 1000)
    }
    ws_100 = [
        r
        for v in ("ws1", "ws3")
        for s in (100, 1000)
        for r in runs_of(result, v, s, 100)
    ]
    skew_a = median_of(runs_of(result, "ws3", n, rate), lambda r: r["skew_us"]["p50"])
    skew_100 = median_of(
        runs_of(result, "ws3", 100, rate), lambda r: r["skew_us"]["p50"]
    )
    rtt_ws = median_of(
        runs_of(result, "ws3", n, rate), lambda r: r["order_rtt_us"]["p50"]
    )
    rtt_udp = median_of(
        runs_of(result, "udp3", n, rate), lambda r: r["order_rtt_us"]["p50"]
    )
    hi = runs_of(result, "ws3", 1000, 1000)
    held = {
        "1_ws3_misses_target_in_A": len(runs_of(result, "ws3", n, rate)) == 3
        and not cells["ws3_1000x100"]["meets_target_each_repeat"],
        "2_ws3_p99_below_cq1_each_repeat_in_A": paired(
            result, "ws3", "cq1", n, rate, lambda x, y: x < y
        ),
        "3_ws3_p99_above_udp3_each_repeat_in_A": paired(
            result, "ws3", "udp3", n, rate, lambda x, y: x > y
        ),
        "4_ws_complete_at_100_per_s": len(ws_100) == 12
        and all(r["complete"] and r["dropped_subscribers"] == 0 for r in ws_100),
        "5_ws3_skew_p50_A_at_least_5x_100_subs": skew_a is not None
        and skew_100 is not None
        and skew_a >= 5 * skew_100,
        "6_ws3_order_rtt_p50_below_udp3_in_A": rtt_ws is not None
        and rtt_udp is not None
        and rtt_ws < rtt_udp,
        "7_ws3_misses_at_1000x1000": len(hi) == 3
        and any(r["latency_us"]["p99"] >= TARGET_US or not r["complete"] for r in hi),
    }
    return {
        "cells": cells,
        "ws3_skew_p50_ms_median": {
            "1000x100": None if skew_a is None else round(skew_a / 1000, 3),
            "100x100": None if skew_100 is None else round(skew_100 / 1000, 3),
        },
        "order_rtt_p50_ms_median_A": {
            "ws3": None if rtt_ws is None else round(rtt_ws / 1000, 3),
            "udp3": None if rtt_udp is None else round(rtt_udp / 1000, 3),
        },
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
        d = {"_doc": doc, "commit": commit, "runners": runners}
        out.write_text(json.dumps(d, indent=1) + "\n")
        for r in runners:
            print(
                r["run"],
                r["cpu_model"],
                f"{r['scored']['held_count']} of 7",
                r["scored"]["held"],
            )
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [r["run"] for r in d["runners"] if score(r["result"]) != r["scored"]]
        print("scored blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
