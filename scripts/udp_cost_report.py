#!/usr/bin/env python3
"""Where an update's time goes on its way to N UDP multicast subscribers.

Joins three traces on the shared monotonic clock (Linux):
  SERVER.csv  exchange_server with EXCHANGE_MD_UDP_TRACE_FILE: one row per
              publish (first_seq, last_seq, t_send0_ns, t_send1_ns, packets,
              cpu_send_ns, t_enq_ns): the sendto calls of one order's updates,
              made by the publisher thread (default) or inline on the order path
              under the engine lock (--md-udp-publisher inline); t_enq_ns is when
              the order path handed them over (traces from before 2026-12-11 lack it)
  CLIENT.csv  md_fanout --trace: one row per update seq (intended send, Submit
              call and return, first/p50/p99/last receipt over the subscribers)
  PASSES.csv  md_fanout --udp-passes: one row per reader wait that returned
              ready sockets (thread, t_wake_ns, t_end_ns, ready); optional

One row per order (its first update), in microseconds:

  order        intended send -> first sendto starts (sleep jitter, Submit, engine,
               and with the publisher thread its queue wait)
  queue        hand-over -> first sendto starts (with t_enq_ns: the publisher
               thread's queue wait and wake; inline, the packet encoding)
  sendto       first sendto starts -> last returns (wall); on loopback multicast
               the kernel copies the packet to every joined socket in here
  sendto_cpu   the shard thread's CPU over those calls
  first_after  last sendto returned -> first subscriber's receipt (negative: a
               reader had it before sendto returned)
  readers      last sendto returned -> last subscriber's receipt
  wake         first sendto starts -> the latest reader thread's first wake after
               it (with PASSES.csv; a thread that drained the update in a pass it
               began before the sendto counts its next wake, so this can run long;
               orders with a thread that never woke after are left out)
  drain        that wake -> last subscriber's receipt (with PASSES.csv)
  rtt          Submit call -> Submit return (the order path)
  reply        last sendto returned -> Submit return
  p99, last    intended send -> the 99th percentile / last subscriber's receipt

Also: `sendto_share` (sendto / last, median of per-order ratios) and
`first_before_send_end` (fraction of orders whose first receipt came before the
last sendto returned). Usage:
  udp_cost_report.py SERVER.csv CLIENT.csv [--passes PASSES.csv] [--label L] [--json out]
Standard library only.
"""

from __future__ import annotations

import argparse
import bisect
import csv
import json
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


def ints(path: str) -> list[dict]:
    with open(path) as f:
        return [{k: int(v) for k, v in r.items()} for r in csv.DictReader(f)]


def report(server_csv: str, client_csv: str, passes_csv: str | None = None) -> dict:
    pubs = sorted(ints(server_csv), key=lambda r: r["first_seq"])
    starts = [r["first_seq"] for r in pubs]
    first_of_order: dict[int, dict] = {}
    for row in ints(client_csv):
        t = row["t_intended_ns"]
        if t not in first_of_order or row["seq"] < first_of_order[t]["seq"]:
            first_of_order[t] = row
    wakes: dict[int, list[int]] = defaultdict(list)  # thread -> sorted wake times
    if passes_csv:
        passes = ints(passes_csv)
        for p in passes:
            wakes[p["thread"]].append(p["t_wake_ns"])
        for v in wakes.values():
            v.sort()
    stages: dict[str, list[float]] = defaultdict(list)
    share: list[float] = []
    before = unmatched = 0
    us = 1e-3
    for t_int, c in sorted(first_of_order.items()):
        i = bisect.bisect_right(starts, c["seq"]) - 1
        if i < 0 or pubs[i]["last_seq"] < c["seq"]:
            unmatched += 1
            continue
        p = pubs[i]
        s0, s1 = p["t_send0_ns"], p["t_send1_ns"]
        stages["order"].append((s0 - t_int) * us)
        if p.get("t_enq_ns"):
            stages["queue"].append((s0 - p["t_enq_ns"]) * us)
        stages["sendto"].append((s1 - s0) * us)
        stages["sendto_cpu"].append(p["cpu_send_ns"] * us)
        stages["packets"].append(float(p["packets"]))
        stages["first_after"].append((c["t_first_ns"] - s1) * us)
        stages["readers"].append((c["t_last_ns"] - s1) * us)
        if c["t_submit_ns"] and c["t_submit_done_ns"]:
            stages["rtt"].append((c["t_submit_done_ns"] - c["t_submit_ns"]) * us)
            stages["reply"].append((c["t_submit_done_ns"] - s1) * us)
        stages["p99"].append((c["t_p99_ns"] - t_int) * us)
        stages["last"].append((c["t_last_ns"] - t_int) * us)
        if c["t_last_ns"] > t_int:
            share.append((s1 - s0) / (c["t_last_ns"] - t_int))
        before += c["t_first_ns"] < s1
        if wakes:
            firsts = []
            for v in wakes.values():
                j = bisect.bisect_left(v, s0)
                if j < len(v):
                    firsts.append(v[j])
            if len(firsts) == len(wakes):
                w = max(firsts)
                stages["wake"].append((w - s0) * us)
                stages["drain"].append((c["t_last_ns"] - w) * us)
    out: dict = {k: summary(v) for k, v in stages.items() if v}
    matched = len(first_of_order) - unmatched
    out["orders"] = len(first_of_order)
    out["unmatched"] = unmatched
    out["sendto_share"] = round(pct(share, 50), 3) if share else None
    out["first_before_send_end"] = round(before / matched, 3) if matched else None
    if passes_csv:
        out["passes"] = {
            "n": len(passes),
            "wall": summary([(p["t_end_ns"] - p["t_wake_ns"]) * us for p in passes])
            if passes
            else None,
            "ready": summary([float(p["ready"]) for p in passes]) if passes else None,
        }
    return out


ORDER = [
    "order",
    "queue",
    "sendto",
    "sendto_cpu",
    "first_after",
    "readers",
    "wake",
    "drain",
    "rtt",
    "reply",
    "p99",
    "last",
]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("server_csv")
    ap.add_argument("client_csv")
    ap.add_argument("--passes")
    ap.add_argument("--label", default="")
    ap.add_argument("--json")
    a = ap.parse_args(argv)
    r = report(a.server_csv, a.client_csv, a.passes)
    r["label"] = a.label
    print(
        f"{a.label}: {r['orders']} orders, {r['unmatched']} unmatched; sendto share "
        f"{r['sendto_share']}, first receipt before sendto returned in "
        f"{r['first_before_send_end']} of orders (us: p50 / p90 / p99 / max)"
    )
    for k in ORDER:
        if k in r:
            s = r[k]
            print(f"  {k:11s} {s['p50']:9.1f} {s['p90']:9.1f} {s['p99']:9.1f} {s['max']:9.1f}")
    if a.json:
        with open(a.json, "w") as f:
            json.dump(r, f, indent=1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
