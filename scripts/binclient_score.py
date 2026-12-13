#!/usr/bin/env python3
"""Score the binary client A/B (bench/predictions/2026-12-12-binary-client.md).

  binclient_score.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result file
  binclient_score.py check RESULT.json                        recompute every runner's
                                                              `scored` and compare

Each offload log prints `MODEL: <cpu>` and e2e_profile.py's --out JSON between
==AB_JSON_BEGIN and ==AB_JSON_END. Both arms are loadgen --mode binary against the
same server: arm `base` with --binary-client per-symbol (16 client threads),
arm `change` with --binary-client shared (2). Cells: P = sleep-engine-50000-pinned,
U = sleep-engine-50000 (unpinned), E = sleep-echo-50000-pinned (client-alone
baseline). A ratio holds on a runner only if it holds in each first-arm group, on
that group's medians. Every row keeps achieved rate and the client's run-queue
wait. `scored` comes from the rows only. Written before any run.
"""

from __future__ import annotations

import json
import re
import statistics
import sys
from pathlib import Path

TARGET_NS = 1_000_000  # p99 under 1 ms at 50,000 orders/s per shard
P, U, E = "sleep-engine-50000-pinned", "sleep-engine-50000", "sleep-echo-50000-pinned"
CELLS = (P, U, E)
CONTENDED_CORES = (
    1.5  # per-symbol client run-queue wait (median, P) that marks a contended runner
)


def rows_of(result: dict, cell: str, arm: str, first: str | None = None) -> list[dict]:
    return [
        r
        for r in result["rows"]
        if r["cell"] == cell
        and r["arm"] == arm
        and not r["perf"]
        and (first is None or r.get("first") == first)
    ]


def rtt_p99(r: dict) -> float:
    return r["loadgen"]["rtt"]["p99_ns"]


def resp_p99(r: dict) -> float:
    return r["loadgen"]["response_time"]["p99_ns"]


def client_runq(r: dict) -> float:
    return r["loadgen_threads"]["total"]["runq_wait"]


def client_us(r: dict) -> float:
    return r["loadgen_threads"]["total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6


def server_us(r: dict) -> float:
    return r["server_threads"]["total"]["cpu"] / r["loadgen"]["achieved_rate"] * 1e6


def sound(r: dict) -> bool:
    lg = r["loadgen"]
    ok = (
        lg["errors"] == 0
        and lg["achieved_rate"] >= 0.99 * lg["offered_rate"]
        and lg.get("mode") == "binary"
        and lg.get("binary_client")
        == ("per-symbol" if r["arm"] == "base" else "shared")
    )
    if r["server"] == "engine":
        ok = ok and r.get("log_reproduced") is True
    return ok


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
            "rtt_p99_us": sorted(round(rtt_p99(r) / 1e3, 1) for r in rs),
            "rtt_p50_us": sorted(
                round(r["loadgen"]["rtt"]["p50_ns"] / 1e3, 1) for r in rs
            ),
            "rtt_p999_us": sorted(
                round(r["loadgen"]["rtt"]["p999_ns"] / 1e3, 1) for r in rs
            ),
            "response_p99_us": sorted(round(resp_p99(r) / 1e3, 1) for r in rs),
            "client_runq_cores": sorted(round(client_runq(r), 3) for r in rs),
            "client_cpu_us_per_order": sorted(round(client_us(r), 2) for r in rs),
            "server_cpu_us_per_order": sorted(round(server_us(r), 2) for r in rs),
            "achieved_over_offered": sorted(
                round(r["loadgen"]["achieved_rate"] / r["loadgen"]["offered_rate"], 5)
                for r in rs
            ),
            "machine_busy_cores": sorted(r["machine_busy_cores"] for r in rs),
            "sound_runs": sum(sound(r) for r in rs),
        }
    return out


def score(result: dict) -> dict:
    firsts = ("base", "change")
    ratios = {
        f: {
            "client_runq_P": ratio(result, P, client_runq, f),
            "rtt_p99_P": ratio(result, P, rtt_p99, f),
            "response_p99_P": ratio(result, P, resp_p99, f),
            "rtt_p99_U": ratio(result, U, rtt_p99, f),
            "rtt_p99_E": ratio(result, E, rtt_p99, f),
        }
        for f in firsts
    }

    def each(key, test) -> bool:
        return all(ratios[f][key] is not None and test(ratios[f][key]) for f in firsts)

    base_p = rows_of(result, P, "base")
    contended = (
        bool(base_p)
        and statistics.median(client_runq(r) for r in base_p) >= CONTENDED_CORES
    )
    bound = 0.8 if contended else 1.0
    shared_p = rows_of(result, P, "change")
    shared_u = rows_of(result, U, "change")
    echo = rows_of(result, E, "base") + rows_of(result, E, "change")
    every = [r for c in CELLS for arm in firsts for r in rows_of(result, c, arm)]
    held = {
        "1_client_runq_P_at_most_0.25x": each("client_runq_P", lambda x: x <= 0.25),
        "2_response_p99_P_at_most_1.0x": each("response_p99_P", lambda x: x <= 1.0),
        "3_shared_rtt_p99_under_1ms_every_P_run": len(shared_p) >= 6
        and all(rtt_p99(r) < TARGET_NS for r in shared_p),
        "4_rtt_p99_P_at_most_bound": each("rtt_p99_P", lambda x: x <= bound),
        "5_echo_rtt_p99_under_1ms_every_run_both_clients": len(echo) >= 12
        and all(rtt_p99(r) < TARGET_NS for r in echo),
        "6_shared_unpinned_p99_median_at_least_pinned": bool(shared_u)
        and bool(shared_p)
        and statistics.median(rtt_p99(r) for r in shared_u)
        >= statistics.median(rtt_p99(r) for r in shared_p),
        "7_every_run_sound": len(every) == 36 and all(sound(r) for r in every),
    }
    return {
        "cells": {c: cell_summary(result, c) for c in CELLS},
        "ratios_by_first_arm": {
            f: {k: None if v is None else round(v, 3) for k, v in d.items()}
            for f, d in ratios.items()
        },
        "contended": contended,
        "rtt_bound_P": bound,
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
            runners.append(
                {
                    "run": p.parent.parent.name,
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
            print(x["run"], x["cpu_model"], f"{s['held_count']} of 7", s["held"])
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
