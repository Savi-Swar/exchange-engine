#!/usr/bin/env python3
"""Where the Raft loop's time goes, from Info.raft_stages (src/raft/stage_stats.h).

  raft_stage_report.py build OUT.json COMMIT DOC LOG [LOG...]   offload logs -> result
  raft_stage_report.py check RESULT.json                         recompute `stages`

Each log prints `MODEL: <cpu>` and one e2e_profile.py --replicas 3 result between
==AB_JSON_BEGIN tick50 and ==AB_JSON_END. Both arms run the same server with the same
flags (an A/A), so a runner's 12 runs of a cell are one configuration and the two
arms' ratio is its noise.

A run's share of a step is raft_after minus raft_before (Info is read before the
load generator starts and after it ends, so the warm-up is in it). Steps: pass (one
loop pass, wake to wait), step, append, rewrite, send, apply, and per proposal on
the leader queue (submit to proposed) and commit (proposed to the pass that applied
it), and from the peer senders hold (a sent message's wait since the pass that
produced it) and call (one Step call), added up over a replica's peers. A histogram
bucket b holds durations in [2^(b-1), 2^b) us, so a quantile here is the upper edge
of its bucket: the true value is at most that and more than half of it.

`entries` counts what the node copied into AppendEntries (built) and what the
senders put on the wire (sent), per order the leader answered: 2.0 sent is each
order once to each of two followers.
"""

from __future__ import annotations

import json
import math
import re
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import snapoff_score as ss  # noqa: E402

C25, C50 = ss.C25, ss.C50
LOOP_STAGES = ("pass", "step", "append", "rewrite", "send", "apply")
ORDER_STAGES = ("queue", "commit")
SENDER_STAGES = ("hold", "call")  # absent in runs of builds before they were timed
TIMED = (*LOOP_STAGES, *ORDER_STAGES, *SENDER_STAGES)
COUNTERS = (
    "appends_built",
    "entries_built",
    "appends_sent",
    "entries_sent",
    "appends_coalesced",
)
EMPTY = {"count": 0, "sum_ns": 0, "hist": []}
MS_BUCKET = 11  # the first bucket whose durations are all 1.024 ms or longer


def stages_of(x: dict | None) -> dict:
    return (x or {}).get("raft_stages") or {}


def delta(before: dict | None, after: dict | None) -> dict:
    """Per step: what the run added to the count, the total and each bucket."""
    b, a = stages_of(before), stages_of(after)
    out = {}
    for name, s in a.items():
        p = b.get(name) or {"count": 0, "sum_ns": 0, "hist": [0] * len(s["hist"])}
        out[name] = {
            "count": s["count"] - p["count"],
            "sum_ns": s["sum_ns"] - p["sum_ns"],
            "hist": [x - y for x, y in zip(s["hist"], p["hist"], strict=True)],
        }
    return out


def quantile_us(hist: list[int], q: float) -> int | None:
    """The upper edge (us) of the bucket that holds the q-quantile."""
    n = sum(hist)
    if n == 0:
        return None
    need, seen = math.ceil(q * n), 0
    for b, c in enumerate(hist):
        seen += c
        if seen >= need:
            return 1 << b
    raise AssertionError("unreachable")


def long_ones(hist: list[int]) -> int:
    """How many took 1.024 ms or longer."""
    return sum(hist[MS_BUCKET:])


def counters(before: dict | None, after: dict | None, orders: int) -> dict | None:
    """Per order the leader answered; None for a build that did not count them."""
    b, a = before or {}, after or {}
    if any(k not in a or k not in b for k in COUNTERS) or not orders:
        return None
    return {k: round((a[k] - b[k]) / orders, 3) for k in COUNTERS}


def replica_summary(d: dict, orders: int, seconds: float) -> dict:
    d = {**{k: EMPTY for k in SENDER_STAGES}, **d}
    out = {
        "passes": d["pass"]["count"],
        "busy_share": round(d["pass"]["sum_ns"] / (seconds * 1e9), 4),
        "us_per_order": {
            k: round(d[k]["sum_ns"] / orders / 1e3, 3) if orders else None
            for k in LOOP_STAGES
        },
        "mean_us": {
            k: round(d[k]["sum_ns"] / d[k]["count"] / 1e3, 3) if d[k]["count"] else None
            for k in TIMED
        },
        "count": {k: d[k]["count"] for k in TIMED},
        "at_least_1ms": {k: long_ones(d[k]["hist"]) for k in TIMED},
    }
    for k in (*ORDER_STAGES, *SENDER_STAGES):
        out[k + "_us_at_most"] = {
            name: quantile_us(d[k]["hist"], q)
            for name, q in (("p50", 0.5), ("p99", 0.99), ("p999", 0.999))
        }
    return out


def run_summary(r: dict) -> dict | None:
    """One run: the leader's and each follower's steps. None if a replica did not
    report its steps at both ends, or the leader changed."""
    n = r["replicas"]
    ds = [delta(b, a) for b, a in zip(r["raft_before"], r["raft_after"], strict=True)]
    if (
        len(ds) != n
        or any("pass" not in d for d in ds)
        or r["leader"] != r["leader_after"]
    ):
        return None
    lead = r["leader"]
    orders = ds[lead]["commit"]["count"]
    secs = r["loadgen"]["seconds"]
    rtt = r["loadgen"]["rtt"]
    return {
        "arm": r["arm"],
        "pair": r["pair"],
        "orders": orders,
        "rtt_ms": {k: round(rtt[k + "_ns"] / 1e6, 3) for k in ("p50", "p99", "p999")},
        "leader": replica_summary(ds[lead], orders, secs),
        "followers": [
            replica_summary(ds[i], orders, secs) for i in range(n) if i != lead
        ],
        "leader_entries_per_order": counters(
            r["raft_before"][lead], r["raft_after"][lead], orders
        ),
    }


def med(xs: list) -> float | None:
    xs = [x for x in xs if x is not None]
    return round(statistics.median(xs), 3) if xs else None


def spread(xs: list) -> list | None:
    xs = [x for x in xs if x is not None]
    return [min(xs), max(xs)] if xs else None


def cell_summary(result: dict, cell: str) -> dict:
    rows = [r for r in result["rows"] if r["cell"] == cell]
    runs = [s for s in (run_summary(r) for r in rows) if s is not None]
    lead = [s["leader"] for s in runs]
    foll = [f for s in runs for f in s["followers"]]
    out = {
        "rows": len(rows),
        "runs_with_stages": len(runs),
        "sound_rows": sum(
            r["loadgen"]["errors"] == 0
            and r.get("elections_during_run") == 0
            and ss.achieved(r) >= 0.99
            and r.get("log_reproduced") is True
            for r in rows
        ),
        "runs": runs,
    }
    for who, xs in (("leader", lead), ("follower", foll)):
        out[who] = {
            "busy_share": spread([x["busy_share"] for x in xs]),
            "us_per_order_median": {
                k: med([x["us_per_order"][k] for x in xs]) for k in LOOP_STAGES
            },
            "mean_us_median": {k: med([x["mean_us"][k] for x in xs]) for k in TIMED},
            "at_least_1ms_per_run": {
                k: spread([x["at_least_1ms"][k] for x in xs]) for k in TIMED
            },
        }
        for k in SENDER_STAGES:
            out[who][k + "_us_at_most"] = {
                q: spread([x[k + "_us_at_most"][q] for x in xs])
                for q in ("p50", "p99", "p999")
            }
    for k in ORDER_STAGES:
        out["leader"][k + "_us_at_most"] = {
            q: spread([x[k + "_us_at_most"][q] for x in lead])
            for q in ("p50", "p99", "p999")
        }
    per_order = [s["leader_entries_per_order"] for s in runs]
    out["leader_entries_per_order_median"] = (
        None
        if not per_order or any(x is None for x in per_order)
        else {k: med([x[k] for x in per_order]) for k in COUNTERS}
    )
    out["rtt_ms"] = {
        q: spread([s["rtt_ms"][q] for s in runs]) for q in ("p50", "p99", "p999")
    }
    return out


def summarize(result: dict) -> dict:
    firsts = ("base", "change")
    return {
        "cells": {c: cell_summary(result, c) for c in (C25, C50)},
        # Both arms are one configuration: these ratios are its noise.
        "aa_ratio_by_first_arm": {
            f: {
                name: None if v is None else round(v, 3)
                for name, v in (
                    ("rtt_p99_25", ss.ratio(result, C25, ss.rtt_p99, f)),
                    ("rtt_p50_25", ss.ratio(result, C25, ss.rtt_p50, f)),
                    ("replicas_cpu_25", ss.ratio(result, C25, ss.replicas_us, f)),
                )
            }
            for f in firsts
        },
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
            if result["base_args"] != result["change_args"]:
                raise SystemExit(f"{log}: the arms differ, this is not an A/A")
            built = re.search(r"^BUILD_OK\n([0-9a-f]{40})$", text, re.M)
            x = {
                "run": p.parent.parent.name,
                "cpu_model": ss.model_of(text),
                # the commit the runner built (printed after its build), if it said
                "built_commit": built.group(1) if built else None,
                "result": result,
                "stages": summarize(result),
            }
            c = x["stages"]["cells"][C25]
            print(
                x["run"],
                x["cpu_model"],
                f"{c['runs_with_stages']} of {c['rows']} runs",
                "leader us/order",
                c["leader"]["us_per_order_median"],
            )
            runners.append(x)
        # One line per runner: the histograms make an indented file five times larger.
        lines = [json.dumps(x, separators=(",", ":")) for x in runners]
        head = json.dumps({"_doc": doc, "commit": commit}, indent=1)[:-2]
        out.write_text(head + ',\n "runners": [\n' + ",\n".join(lines) + "\n ]\n}\n")
        return 0
    if len(argv) == 2 and argv[0] == "check":
        d = json.loads(Path(argv[1]).read_text())
        bad = [x["run"] for x in d["runners"] if summarize(x["result"]) != x["stages"]]
        print("stages blocks match" if not bad else f"MISMATCH in {bad}")
        return 1 if bad else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
