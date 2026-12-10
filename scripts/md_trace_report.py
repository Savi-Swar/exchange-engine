#!/usr/bin/env python3
"""Where an update's time goes on its way to 1,000 gRPC subscribers.

Joins the server's fan-out trace (EXCHANGE_MD_TRACE_FILE, src/server/md_publisher.h)
with md_fanout's per-update trace (--trace) on the shared steady clock, and splits
the time from an order's intended send to its update reaching subscribers into
stages, one row per order (its first update):

  order      intended send -> MdLog append (sleep jitter, Submit, engine, md build)
  wake       append -> the sender with that entry woke (latest of the senders)
  encode     wake -> write pass starts (encode, ring push)
  issue      write pass: start -> the last StartWrite returned
  pass_wall  the same sender's own pass (the sender whose pass ended last), wall time
  pass_cpu   that sender thread's CPU time over its pass (servers that record
             cpu_pass_ns); pass_wall - pass_cpu is time it was off a CPU:
             runnable but not running, or blocked (ring_mu_, gRPC's locks)
  pass_cpu_all  every sender's pass CPU, summed
  complete   last StartWrite -> latest OnWriteDone (gRPC done with the writes)
  first      intended send -> first subscriber received it
  p50, p99   intended send -> the 50th / 99th percentile subscriber
  last       intended send -> the last subscriber
  client     latest OnWriteDone -> last subscriber (what is left after the server)

Usage: md_trace_report.py SERVER.csv CLIENT.csv [--label L] [--json out.json]
Standard library only; times in microseconds.
"""

from __future__ import annotations

import argparse
import bisect
import csv
import json
import sys
from collections import defaultdict


def pct(xs: list[float], q: float) -> float:
    s = sorted(xs)
    return s[min(len(s) - 1, int(q / 100 * (len(s) - 1) + 0.5))]


def summary(xs: list[float]) -> dict:
    return {
        "n": len(xs),
        "p50": round(pct(xs, 50), 1),
        "p90": round(pct(xs, 90), 1),
        "p99": round(pct(xs, 99), 1),
        "max": round(max(xs), 1),
    }


def report(server_csv: str, client_csv: str) -> dict:
    # Server: one row per (sender, entry); an entry is keyed by its first update's seq.
    by_seq: dict[int, list[dict]] = defaultdict(list)
    with open(server_csv) as f:
        for r in csv.DictReader(f):
            by_seq[int(r["seq"])].append({k: int(v) for k, v in r.items()})
    starts = sorted(by_seq)
    # Client: one row per update seq; keep each order's first update (one t_intended).
    first_of_order: dict[int, dict] = {}
    with open(client_csv) as f:
        for r in csv.DictReader(f):
            row = {k: int(v) for k, v in r.items()}
            t = row["t_intended_ns"]
            if t not in first_of_order or row["seq"] < first_of_order[t]["seq"]:
                first_of_order[t] = row
    stages: dict[str, list[float]] = defaultdict(list)
    unmatched = 0
    for t_int, c in sorted(first_of_order.items()):
        i = bisect.bisect_right(starts, c["seq"]) - 1
        if i < 0:
            unmatched += 1
            continue
        rows = by_seq[starts[i]]
        t_app = rows[0]["t_append_ns"]
        wake = max(r["t_wake_ns"] for r in rows)
        p0 = max(r["t_pass0_ns"] for r in rows)
        p1 = max(r["t_pass1_ns"] for r in rows)
        done = max(r["t_done_ns"] for r in rows)
        us = 1e-3
        stages["order"].append((t_app - t_int) * us)
        stages["wake"].append((wake - t_app) * us)
        stages["encode"].append(max(0, p0 - wake) * us)
        stages["issue"].append((p1 - p0) * us)
        last = max(rows, key=lambda r: r["t_pass1_ns"])
        stages["pass_wall"].append((last["t_pass1_ns"] - last["t_pass0_ns"]) * us)
        if "cpu_pass_ns" in last:
            stages["pass_cpu"].append(last["cpu_pass_ns"] * us)
            stages["pass_cpu_all"].append(sum(r["cpu_pass_ns"] for r in rows) * us)
        if done >= p1:
            stages["complete"].append((done - p1) * us)
            stages["client"].append((c["t_last_ns"] - done) * us)
        for k in ("first", "p50", "p99", "last"):
            stages[k].append((c[f"t_{k}_ns"] - t_int) * us)
        stages["writes_started"].append(float(max(r["writes_started"] for r in rows)))
    out = {k: summary(v) for k, v in stages.items() if v}
    out["orders"] = len(first_of_order)
    out["unmatched"] = unmatched
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("server_csv")
    ap.add_argument("client_csv")
    ap.add_argument("--label", default="")
    ap.add_argument("--json")
    a = ap.parse_args(argv)
    r = report(a.server_csv, a.client_csv)
    r["label"] = a.label
    order = [
        "order",
        "wake",
        "encode",
        "issue",
        "pass_wall",
        "pass_cpu",
        "pass_cpu_all",
        "complete",
        "client",
        "first",
        "p50",
        "p99",
        "last",
    ]
    print(
        f"{a.label}: {r['orders']} orders, {r['unmatched']} unmatched (us: p50 / p90 / p99 / max)"
    )
    for k in order:
        if k in r:
            s = r[k]
            print(f"  {k:9s} {s['p50']:9.1f} {s['p90']:9.1f} {s['p99']:9.1f} {s['max']:9.1f}")
    if a.json:
        with open(a.json, "w") as f:
            json.dump(r, f, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
