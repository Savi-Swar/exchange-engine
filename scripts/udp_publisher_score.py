#!/usr/bin/env python3
"""Recompute the scored cells of bench/predictions/2026-12-11-udp-publisher.md.

Reads the result file's raw runner blocks (the JSON each runner's
scripts/udp_cost_profile.sh CONFIGS=pub printed), applies the prediction's six
rules per runner, prints how many runners each held on per round, and checks
every recomputed cell against the committed `scored` entries. Exit 1 on any
mismatch. Standard library only.

  udp_publisher_score.py bench/results/udppub-gha-48824014187-20261211.json

Rules, "pair" = the inline and thread runs of one repeat on one runner:
  1 thread rtt p50 <= 0.5 x inline's in every pair
  2 thread rtt p50 < 400 us in every run
  3 thread rtt p99 <= 0.7 x inline's in every pair
  4 median over repeats of thread latency_us.p99 within 0.8-1.25 x inline's
  5 thread queue p50 <= 100 us in every run
  6 median over repeats of thread sendto p50 within 0.75-1.33 x inline's
"""

from __future__ import annotations

import json
import statistics
import sys


def score(runner: dict) -> dict:
    by = {(x["config"], x["repeat"]): x for x in runner["runs"]}
    pairs = []
    for k in sorted({x["repeat"] for x in runner["runs"]}):
        i, t = by[("inline", k)], by[("thread", k)]
        pairs.append(
            {
                "rtt50": (i["report"]["rtt"]["p50"], t["report"]["rtt"]["p50"]),
                "rtt99": (i["report"]["rtt"]["p99"], t["report"]["rtt"]["p99"]),
                "deliv99": (i["fanout"]["latency_us"]["p99"], t["fanout"]["latency_us"]["p99"]),
                "sendto": (i["report"]["sendto"]["p50"], t["report"]["sendto"]["p50"]),
                "queue": t["report"]["queue"]["p50"],
            }
        )

    def med(key: str, side: int) -> float:
        return statistics.median(p[key][side] for p in pairs)

    d4 = med("deliv99", 1) / med("deliv99", 0)
    s6 = med("sendto", 1) / med("sendto", 0)
    return {
        "p1_rtt_p50_halves": all(t <= 0.5 * i for i, t in (p["rtt50"] for p in pairs)),
        "p2_thread_rtt_p50_under_400us": all(p["rtt50"][1] < 400 for p in pairs),
        "p3_rtt_p99_ratio_le_0_7": all(t <= 0.7 * i for i, t in (p["rtt99"] for p in pairs)),
        "p4_delivery_p99_within_0_8_1_25": 0.8 <= d4 <= 1.25,
        "p5_thread_queue_p50_le_100us": all(p["queue"] <= 100 for p in pairs),
        "p6_sendto_within_0_75_1_33": 0.75 <= s6 <= 1.33,
    }


def main(argv: list[str]) -> int:
    with open(argv[1]) as f:
        d = json.load(f)
    bad = 0
    for name, rnd in d["rounds"].items():
        committed = {s["run"]: s for s in rnd["scored"]}
        held: dict[str, int] = {}
        for runner in rnd["runners"]:
            cells = score(runner)
            for k, v in cells.items():
                held[k] = held.get(k, 0) + v
                if committed[runner["run"]][k] != v:
                    print(f"MISMATCH {name} {runner['run']} {k}: recomputed {v}")
                    bad += 1
        print(f"{name} ({rnd['commit'][:7]}, {len(rnd['runners'])} runners): {held}")
    print("scored cells match" if not bad else f"{bad} mismatches")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
