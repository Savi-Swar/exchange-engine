#!/usr/bin/env python3
"""Score: 3 shards on one runner, the client on another.

bench/predictions/2026-12-17-multihost-cell.md

  multihost_score.py build RESULT.json   add `scored` to scripts/multihost_cell.py's result
  multihost_score.py check RESULT.json   recompute `scored`; exit 1 on any difference

Claims, as the prediction words them:
  1 remote sound: every remote row 0 errors, at least 99% of the offered rate; every
    remote engine row's 3 shard logs replay identically
  2 local sound: the same for every local row
  3 every remote row: RTT p50 - the tunnel's ping-pong p50 (mean of before and after)
    within 0 to 1 ms
  4 every remote row: RTT p99 - the tunnel's ping-pong p99 (larger of before and after)
    at most 5 ms
  5 each block: |remote engine p50 - remote echo p50| at most the block's tunnel drift
    (largest |before - after| ping-pong p50 of its two remote rows) + 0.5 ms
  6 every local row: RTT p99 under 1 ms
A claim that needs a figure a row did not record is false. Standard library only.
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

PREDICTION = "bench/predictions/2026-12-17-multihost-cell.md"
WHERE, ARMS = ("remote", "local"), ("engine", "echo")


def ms(ns) -> float | None:
    return None if ns is None else ns / 1e6


def rtt(r: dict, q: str) -> float | None:
    return ms(((r.get("loadgen") or {}).get("rtt") or {}).get(f"{q}_ns"))


def sound(r: dict, rate: float) -> bool:
    lg = r.get("loadgen") or {}
    ok = (
        r.get("rc") == 0 and lg.get("errors") == 0 and (lg.get("achieved_rate") or 0) >= 0.99 * rate
    )
    if r["arm"] == "engine":
        rep = r.get("logs_replay_identical")
        ok = ok and bool(rep) and len(rep) == 3 and all(rep)
    return ok


def added(r: dict) -> dict:
    """RTT minus the tunnel's own ping-pong, in ms (remote rows)."""
    b, a = r.get("tunnel_before") or {}, r.get("tunnel_after") or {}
    out = {"p50": None, "p99": None, "drift_p50": None, "tunnel_p50": None}
    if None not in (b.get("p50_ms"), a.get("p50_ms")):
        out["tunnel_p50"] = (b["p50_ms"] + a["p50_ms"]) / 2
        out["drift_p50"] = abs(b["p50_ms"] - a["p50_ms"])
        if rtt(r, "p50") is not None:
            out["p50"] = rtt(r, "p50") - out["tunnel_p50"]
    if None not in (b.get("p99_ms"), a.get("p99_ms"), rtt(r, "p99")):
        out["p99"] = rtt(r, "p99") - max(b["p99_ms"], a["p99_ms"])
    return out


def score(d: dict) -> dict:
    rows, rate = d["rows"], d["rate"]
    blocks = sorted({r["block"] for r in rows})
    want = max(d.get("blocks") or 0, len(blocks))
    cell = {
        (w, a): [r for r in rows if r["where"] == w and r["arm"] == a] for w in WHERE for a in ARMS
    }
    full = want > 0 and all(len(v) == want for v in cell.values())
    remote = [r for r in rows if r["where"] == "remote"]
    local = [r for r in rows if r["where"] == "local"]
    add = {id(r): added(r) for r in remote}

    def block_ok(k: int) -> bool:
        e = [r for r in cell[("remote", "engine")] if r["block"] == k]
        h = [r for r in cell[("remote", "echo")] if r["block"] == k]
        if len(e) != 1 or len(h) != 1 or None in (rtt(e[0], "p50"), rtt(h[0], "p50")):
            return False
        drifts = [add[id(x)]["drift_p50"] for x in (e[0], h[0])]
        if None in drifts:
            return False
        return abs(rtt(e[0], "p50") - rtt(h[0], "p50")) <= max(drifts) + 0.5

    claims = {
        "1": full and all(sound(r, rate) for r in remote),
        "2": full and all(sound(r, rate) for r in local),
        "3": full
        and all(add[id(r)]["p50"] is not None and 0 <= add[id(r)]["p50"] <= 1 for r in remote),
        "4": full and all(add[id(r)]["p99"] is not None and add[id(r)]["p99"] <= 5 for r in remote),
        "5": full and all(block_ok(k) for k in range(want)),
        "6": full and all(rtt(r, "p99") is not None and rtt(r, "p99") < 1 for r in local),
    }

    def span(xs):
        xs = [x for x in xs if x is not None]
        return [round(min(xs), 3), round(max(xs), 3)] if xs else None

    summary = {
        "regions": {
            "client": (d.get("client_machine") or {}).get("region"),
            "shards": (d.get("shard_machine") or {}).get("region"),
        },
        "cpu_models": {
            "client": (d.get("client_machine") or {}).get("cpu_model"),
            "shards": (d.get("shard_machine") or {}).get("cpu_model"),
        },
        "rows": [
            {
                "where": r["where"],
                "arm": r["arm"],
                "block": r["block"],
                "achieved_rate": (r.get("loadgen") or {}).get("achieved_rate"),
                "errors": (r.get("loadgen") or {}).get("errors"),
                "rtt_ms": {q: rtt(r, q) for q in ("p50", "p99", "p999")},
                **(
                    {
                        "tunnel_p50_ms": add[id(r)]["tunnel_p50"],
                        "added_p50_ms": add[id(r)]["p50"],
                        "added_p99_ms": add[id(r)]["p99"],
                        "tunnel_drift_p50_ms": add[id(r)]["drift_p50"],
                    }
                    if r["where"] == "remote"
                    else {}
                ),
            }
            for r in rows
        ],
        "ranges_ms": {
            f"{w}_{a}": {q: span([rtt(r, q) for r in v]) for q in ("p50", "p99", "p999")}
            for (w, a), v in cell.items()
        },
        "added_ms": {q: span([add[id(r)][q] for r in remote]) for q in ("p50", "p99")},
        "tunnel_p50_ms": span([add[id(r)]["tunnel_p50"] for r in remote]),
        "tunnel_drift_p50_ms": span([add[id(r)]["drift_p50"] for r in remote]),
        "achieved_rate": span([(r.get("loadgen") or {}).get("achieved_rate") for r in rows]),
        "local_p99_median_ms": statistics.median(
            [rtt(r, "p99") for r in local if rtt(r, "p99") is not None] or [0]
        ),
    }
    return {"prediction": PREDICTION, "summary": summary, "claims": claims}


def main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] in ("build", "check"):
        path = Path(argv[1])
        d = json.loads(path.read_text())
        fresh = json.loads(json.dumps(score(d)))
        if argv[0] == "build":
            d["scored"] = fresh
            path.write_text(json.dumps(d, indent=1) + "\n")
            print(json.dumps(fresh["claims"]))
            return 0
        if d.get("scored") != fresh:
            print(f"{path}: scored differs from a fresh score", file=sys.stderr)
            return 1
        print(f"{path}: matches; claims {json.dumps(fresh['claims'])}")
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
