#!/usr/bin/env python3
"""Score the websocket fan-out target run (bench/predictions/2026-12-25-ws-target.md).

Eight runners each ran `scripts/ws_target_run.sh BUILD OUT.json`: one shard, md_ws_gateway
with 4 writers, 1,000 subscribers in one md_fanout process (3 reader threads), 100 orders/s
for 20 s, 3 repeats of two variants, `old_w4c3` (poll, a copy per connection) and `new_w4c3`
(epoll, shared frames). Every dispatched runner counts; one whose result never came back, or
came back short, counts as a runner that missed.

    ws_target_score.py build OUT.json --commit SHA RUN=FILE ... (RUN=- when no file came back)
    ws_target_score.py check OUT.json

`check` recomputes everything from the raw runner files kept in OUT.json.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-25-ws-target.md"
RUNNERS = 8
REPEATS = 3
SUBSCRIBERS = 1000
RATE = 100
TARGET_US = 2000.0  # p99 under 2 ms: the roadmap row
CPU_RATIO_MIN = 0.90  # claim 4: the new path removes less than a tenth of the gateway's CPU
OLD, NEW = "old_w4c3", "new_w4c3"
WS = [
    "--client",
    "ws",
    "--ws",
    "127.0.0.1:30300",
    "--ws-threads",
    "3",
    "--gateway-writers",
    "4",
]
VARIANTS = {
    OLD: WS + ["--gateway-wait", "poll", "--gateway-write", "copy"],
    NEW: WS + ["--gateway-wait", "epoll", "--gateway-write", "shared"],
}
PATH = {OLD: ("poll", "copy"), NEW: ("epoll", "shared")}
ORDERS = ("old_first", "new_first")


def num(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def p99(r: dict):
    return (r.get("latency_exact_us") or {}).get("p99")


def gw_us_per_delivery(r: dict) -> float | None:
    """Gateway CPU per delivery in µs: mean gateway cores over the drive × drive seconds
    ÷ deliveries."""
    cores = (r.get("cpu") or {}).get("gateway_cores")
    if not (num(cores) and num(r.get("drive_s")) and num(r.get("deliveries"))):
        return None
    if r["deliveries"] <= 0:
        return None
    return cores * r["drive_s"] / r["deliveries"] * 1e6


def run_ok(r: dict, name: str) -> bool:
    """A run counts only if it is whole, paced, on the variant's gateway path, and measured."""
    gw = r.get("ws_gateway") or {}
    return (
        r.get("exit_code") == 0
        and r.get("complete") is True
        and r.get("dropped_subscribers") == 0
        and r.get("errors") == 0
        and r.get("subscribers") == SUBSCRIBERS
        and r.get("offered_rate") == RATE
        and r.get("sender_saturated") is False
        and r.get("ws_threads") == 3
        and gw.get("writers") == 4
        and (gw.get("wait"), gw.get("write")) == PATH[name]
        and num(r.get("position"))
        and num(p99(r))
        and gw_us_per_delivery(r) is not None
    )


def commit_ok(raw: dict, commit: str) -> bool:
    c = raw.get("commit")
    return isinstance(c, str) and len(c) >= 7 and commit.startswith(c)


def runner(run: str, raw: dict | None, commit: str) -> dict:
    """One runner's figures. Under the target only if it returned REPEATS whole runs of each
    variant on `commit` and the new path's worst exact p99 is under 2 ms."""
    if raw is None:
        return {
            "run": run,
            "returned": False,
            "valid": False,
            "under_target": False,
            "old_under_target": False,
            "why": "no result",
        }
    runs = raw.get("runs") or []
    by = {
        name: sorted((r for r in runs if r.get("variant") == name), key=lambda r: r.get("repeat"))
        for name in VARIANTS
    }
    declared = {v.get("name"): v.get("client_args") for v in raw.get("variants") or []}
    why = None
    if not commit_ok(raw, commit):
        why = "not on the scored commit"
    elif declared != VARIANTS:
        why = "variants are not old_w4c3 and new_w4c3 as written"
    elif len(runs) != 2 * REPEATS or any(
        [r.get("repeat") for r in by[n]] != list(range(REPEATS)) for n in VARIANTS
    ):
        why = "not REPEATS runs of each variant"
    elif not all(run_ok(r, n) for n in VARIANTS for r in by[n]):
        why = "a run is not whole, paced, on its path, or measured"
    valid = why is None
    out = {
        "run": run,
        "returned": True,
        "valid": valid,
        "why": why,
        "cpu_model": (raw.get("machine") or {}).get("cpu"),
        "runner_name": (raw.get("ci") or {}).get("runner_name"),
        "exact_p99_us": {n: [p99(r) for r in by[n]] for n in VARIANTS},
        "gw_us_per_delivery": {n: [gw_us_per_delivery(r) for r in by[n]] for n in VARIANTS},
    }
    if not valid:
        out.update({"under_target": False, "old_under_target": False})
        return out
    worst = {n: max(out["exact_p99_us"][n]) for n in VARIANTS}
    pairs = []
    for rep in range(REPEATS):
        o, w = by[OLD][rep], by[NEW][rep]
        pairs.append(
            {
                "repeat": rep,
                "order": "old_first" if o.get("position") < w.get("position") else "new_first",
                "p99_ratio": p99(w) / p99(o),
                "cpu_ratio": gw_us_per_delivery(w) / gw_us_per_delivery(o),
            }
        )
    out.update(
        {
            "p99_us": worst[NEW],
            "old_p99_us": worst[OLD],
            "under_target": worst[NEW] < TARGET_US,
            "old_under_target": worst[OLD] < TARGET_US,
            "pairs": pairs,
        }
    )
    return out


def order_medians(rs: list[dict], key: str) -> dict:
    """Median of a paired ratio over every runner's pairs, per run order."""
    out = {}
    for order in ORDERS:
        xs = [p[key] for r in rs for p in r.get("pairs", []) if p["order"] == order]
        out[order] = statistics.median(xs) if xs else None
    return out


def score(raw: dict, commit: str) -> dict:
    rs = [runner(run, raw[run], commit) for run in sorted(raw)]
    complete = len(rs) == RUNNERS and all(r["valid"] for r in rs)
    under = sum(r["under_target"] for r in rs)
    p99_med = order_medians(rs, "p99_ratio") if complete else {o: None for o in ORDERS}
    cpu_med = order_medians(rs, "cpu_ratio") if complete else {o: None for o in ORDERS}
    worst = max((r for r in rs if r["valid"]), key=lambda r: r["p99_us"], default=None)
    return {
        "kind": "ws-target-score",
        "prediction": PREDICTION,
        "commit": commit,
        "target": "1,000 subscribers over the websocket gateway (new_w4c3), delivery p99 "
        "(exact, nearest rank, worst of 3 repeats) under 2 ms on every runner",
        "runners": rs,
        "dispatched": len(rs),
        "complete": complete,
        "under_target": under,
        "old_under_target": sum(r["old_under_target"] for r in rs),
        "worst_runner": None
        if worst is None
        else {
            "run": worst["run"],
            "cpu_model": worst["cpu_model"],
            "p99_us": worst["p99_us"],
        },
        "cpu_models": sorted({r["cpu_model"] for r in rs if r.get("cpu_model")}),
        "claims": {
            "1_all_8_under_2ms_row_met": {
                "under": under,
                "held": len(rs) == RUNNERS and under == RUNNERS,
            },
            "2_no_runner_under_2ms": {
                "under": under,
                "held": complete and under == 0,
            },
            "3_new_p99_no_worse_in_each_order": {
                "median_ratio": p99_med,
                "held": complete and all(p99_med[o] <= 1.0 for o in ORDERS),
            },
            "4_new_cpu_per_delivery_at_least_0_90x_in_each_order": {
                "median_ratio": cpu_med,
                "held": complete and all(cpu_med[o] >= CPU_RATIO_MIN for o in ORDERS),
            },
            "5_every_run_complete": {"held": complete},
        },
    }


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "check":
        doc = json.loads(Path(argv[1]).read_text())
        want = score(doc["raw"], doc["commit"])
        got = {k: v for k, v in doc.items() if k != "raw"}
        if got != want:
            print("differs:", sorted(k for k in want if got.get(k) != want[k]))
            return 1
        print("ok")
        return 0
    if len(argv) >= 4 and argv[0] == "build" and argv[2] == "--commit":
        out, commit, pairs = Path(argv[1]), argv[3], argv[4:]
        if len(commit) != 40:
            print("--commit must be the full 40-character SHA", file=sys.stderr)
            return 2
        raw = {}
        for p in pairs:
            run, _, f = p.partition("=")
            raw[run] = None if f in ("", "-") else json.loads(Path(f).read_text())
        doc = score(raw, commit)
        doc["raw"] = raw
        out.write_text(json.dumps(doc, indent=1) + "\n")
        print(json.dumps(doc["claims"], indent=1))
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
