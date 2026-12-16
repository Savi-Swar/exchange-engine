#!/usr/bin/env python3
"""Cost per million messages and per million new orders on GKE Autopilot, estimated
from measured CPU.

Nothing here runs on GKE. Each priced row is one committed run: the CPU each of its
venue processes used, the message rate it achieved, and (where recorded) each
process's peak memory. Every process becomes one Autopilot Pod in the
general-purpose class, sized from its own CPU, and is priced with the list prices
in bench/prices/. Two sizings:

  used          CPU requested = CPU used (a floor: no headroom at all)
  half_busy     CPU requested = 2 x CPU used (pods at 50% CPU)

Per pod (the class's rules on a cluster without bursting): CPU at least 250m,
rounded up to the next 0.25 vCPU; memory the largest of the pod's measured peak,
1 GiB per requested vCPU and 512 MiB; 1 GiB of ephemeral storage (Autopilot's
default request). Per hour on top:
  - the cluster fee and one forwarding rule for client traffic (fixed);
  - for the binary runs, whose wire sizes are known (64 bytes per request, 16 + 48
    per event back): load-balancer data in and out, and internet data transfer out
    for the responses (clients are outside Google Cloud);
  - inter-zone transfer for replication, 48 bytes of payload per message to each
    of 2 followers (a lower bound: framing is not counted);
  - one day of logs on balanced persistent disk for each process that writes them:
    48 bytes of input per message and 48 per event, plus 48 bytes of raft.log
    payload per message on a replica (lower bounds: no record framing; the venue's
    events per message were not recorded, so one event per message is assumed).
The competition venue's client traffic (gRPC, FIX, websocket bytes) was not
recorded and is not priced; the summary gives the kilobytes per message of client
responses that would take its worst day to the target instead.

Messages are orders, cancels and replaces. The roadmap's target is per million
orders, so every row is also given per million new orders (messages / new orders:
the binary runs' input flow, the competition week's totals), and the target is
judged on that, the larger figure.

  python3 scripts/cost_model.py build [OUT]   # write the summary (default below)
  python3 scripts/cost_model.py check [OUT]   # recompute and compare; rc 1 if different
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PRICES = REPO / "bench/prices/gcp-us-central1-20261216.json"
OUT = REPO / "bench/results/cost-per-million-20261216.json"
TARGET = 0.50  # roadmap: under $0.50 per million orders on GKE
GIB = 2**30
REQUEST_BYTES = 64  # binary_entry.h kRequestFrame
RESPONSE_HEADER = 16  # kHeader
EVENT_BYTES = 48  # sizeof(Event)
MESSAGE_BYTES = 48  # sizeof(Message)
LOG_RETENTION_H = 24.0  # logs kept on disk for one day
SIZINGS = {"used": 1.0, "half_busy": 2.0}
# bench/flow_600k_8sym.bin, the binary runs' input (gen-flow -n 600000 -k 8 -s 1):
# MsgKind New 438,266, Cancel 132,062, Replace 29,672. Pinned by a test that
# regenerates the file.
FLOW_MESSAGES, FLOW_NEW_ORDERS = 600_000, 438_266

SOURCES = {
    "shard": {
        "file": "bench/results/binclient-gha-49017094821-20261212.json",
        "what": "one unreplicated shard, binary entry with the shared client (the default), "
        "50,000 orders/s offered, 8 symbols; one pod: the server process",
        "cell": "sleep-engine-50000",
        "arm": "change",
        "replicated": False,
    },
    "replicated": {
        "file": "bench/results/rafttcp-ab-gha-49711686121-20261216.json",
        "what": "one shard as 3 Raft replicas over plain TCP (the default), binary entry, "
        "25,000 orders/s offered, 8 symbols; one pod per replica process",
        "cell": "sleep-engine-25000",
        "arm": "change",
        "replicated": True,
    },
    "venue": {
        "file": "bench/results/week-48311845440.json",
        "what": "the competition week's venue per day: 3 shards, the FIX gateway and the "
        "websocket gateway under 200 bots over gRPC, FIX and websocket; one pod per "
        "process, each from its own CPU over the day",
    },
}


def r6(x: float) -> float:
    return round(x, 6)


def pod(name: str, cores: float, peak_gib: float | None, log_bytes: float) -> dict:
    """One venue process: its CPU, its peak memory if recorded, and the bytes of log
    it writes per message of the run (0 for a process that keeps no log)."""
    return {
        "name": name,
        "cores": cores,
        "peak_gib": peak_gib,
        "log_bytes_per_message": log_bytes,
    }


def flow_log_bytes(events_per_message: float) -> float:
    """input.bin + events.bin bytes per message."""
    return MESSAGE_BYTES + EVENT_BYTES * events_per_message


def binary_rows(doc: dict, src: dict) -> list[dict]:
    out = []
    for runner in doc["runners"]:
        for row in runner["result"]["rows"]:
            if row["cell"] != src["cell"] or row["arm"] != src["arm"]:
                continue
            lg = row["loadgen"]
            epm = lg["events"] / lg["messages"]
            if src["replicated"]:
                peaks = row["replicas_vmhwm_kb"]
                pods = [
                    pod(
                        f"replica{t['replica']}",
                        t["total"]["cpu"],
                        peaks[t["replica"]] * 1024 / GIB,
                        flow_log_bytes(epm) + MESSAGE_BYTES,  # and raft.log payload
                    )
                    for t in row["replica_threads"]
                ]
            else:
                pods = [
                    pod(
                        "server",
                        row["server_threads"]["total"]["cpu"],
                        None,
                        flow_log_bytes(epm),
                    )
                ]
            out.append(
                {
                    "run": runner["run"],
                    "cpu_model": runner["cpu_model"],
                    "pair": row["pair"],
                    "pods": pods,
                    "rate": lg["achieved_rate"],
                    "events_per_message": epm,
                    "replication_followers": len(pods) - 1,
                    "messages_per_new_order": FLOW_MESSAGES / FLOW_NEW_ORDERS,
                }
            )
    return out


def venue_rows(doc: dict, src: dict) -> list[dict]:
    jobs = {j["day"]: j for j in doc["jobs"]}
    per_order = doc["messages"] / doc["new_orders"]  # the week's; days do not record it
    out = []
    for day in doc["days"]:
        cpu = day["cpu"]
        venue = cpu["venue"]
        shards = [k for k in venue if k.startswith("shard")]
        # the shards log the day's messages between them (one event each: a lower bound)
        shard_log = flow_log_bytes(1.0) / len(shards)
        pods = [
            pod(k, v["cpu_s"] / cpu["wall_s"], None, shard_log if k in shards else 0.0)
            for k, v in venue.items()
        ]
        out.append(
            {
                "run": jobs[day["day"]]["runner"]["GITHUB_RUN_ID"],
                "cpu_model": None,  # not recorded by compete-week then
                "pair": day["day"],
                "pods": pods,
                "rate": day["messages"] / cpu["wall_s"],
                "events_per_message": None,  # client bytes unknown: not priced
                "replication_followers": 0,
                "messages_per_new_order": per_order,
            }
        )
    return out


READERS = {"shard": binary_rows, "replicated": binary_rows, "venue": venue_rows}


def pod_request(
    cores: float, headroom: float, peak_gib: float | None, p: dict
) -> tuple[float, float]:
    """(vCPU, GiB) that Autopilot bills for one pod on a cluster without bursting."""
    rules = p["autopilot_general_purpose_rules"]
    step = rules["vcpu_increment"]
    want = max(rules["min_vcpu_per_pod"], cores * headroom)
    vcpu = math.ceil(round(want / step, 9)) * step
    gib = max(rules["min_gib_per_pod"], vcpu * rules["min_gib_per_vcpu"])
    if peak_gib is not None:
        gib = max(gib, peak_gib)
    return vcpu, gib


def price_row(row: dict, p: dict, headroom: float) -> dict:
    """Dollars per hour, per million messages and per million new orders for one run
    at one sizing."""
    gp = p["autopilot_general_purpose"]
    msgs_hour = row["rate"] * 3600
    vcpu = gib = compute = 0.0
    for pd in row["pods"]:
        v, g = pod_request(pd["cores"], headroom, pd["peak_gib"], p)
        vcpu += v
        gib += g
        compute += v * gp["vcpu_hour"] + g * gp["gib_hour"]
    rules = p["autopilot_general_purpose_rules"]
    eph_gib = len(row["pods"]) * rules["default_ephemeral_gib_per_container"]
    log_bytes = sum(pd["log_bytes_per_message"] for pd in row["pods"])
    disk_gib = msgs_hour * LOG_RETENTION_H * log_bytes / GIB
    storage = eph_gib * p["autopilot_ephemeral_gib_hour"] + disk_gib * p["pd_balanced_gib_hour"]
    fixed = p["cluster_fee_hour"] + p["forwarding_rule_hour"]
    data = 0.0
    if row["events_per_message"] is not None:  # binary wire: client bytes known
        out_bytes = RESPONSE_HEADER + EVENT_BYTES * row["events_per_message"]
        out_price = p["lb_data_out_gib"] + p["internet_egress_north_america_gib"]
        data += msgs_hour * REQUEST_BYTES / GIB * p["lb_data_in_gib"]
        data += msgs_hour * out_bytes / GIB * out_price
    data += msgs_hour * row["replication_followers"] * EVENT_BYTES / GIB * p["inter_zone_gib"]
    per_m = 1e6 / msgs_hour
    total = compute + storage + fixed + data
    return {
        "vcpu_requested": r6(vcpu),
        "gib_requested": r6(gib),
        "disk_gib": r6(disk_gib),
        "compute_per_hour": r6(compute),
        "storage_per_hour": r6(storage),
        "fixed_per_hour": r6(fixed),
        "data_per_hour": r6(data),
        "compute_per_million": r6(compute * per_m),
        "total_per_million": r6(total * per_m),
        "total_per_million_new_orders": r6(total * per_m * row["messages_per_new_order"]),
        "compute_share": r6(compute / total),
        "fixed_share": r6(fixed / total),
        "data_share": r6(data / total),
        "storage_share": r6(storage / total),
    }


def span(xs: list[float]) -> dict:
    return {"min": min(xs), "max": max(xs)}


def rel(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(REPO))
    except ValueError:
        return str(path)


def client_kb_per_message_to_target(rows: list[dict], p: dict) -> float:
    """Kilobytes of client responses per message (load-balancer data out plus internet
    transfer out) that would take the worst row, pods at 50% CPU, to the target per
    million new orders."""
    out_price = p["lb_data_out_gib"] + p["internet_egress_north_america_gib"]
    per_kb_per_million_msgs = 1000 * 1e6 / GIB * out_price
    room = min(
        TARGET / r["messages_per_new_order"] - r["priced"]["half_busy"]["total_per_million"]
        for r in rows
    )
    return r6(room / per_kb_per_million_msgs)


def build(prices_path: Path = PRICES) -> dict:
    p = json.loads(prices_path.read_text())
    workloads = {}
    for name, src in SOURCES.items():
        doc = json.loads((REPO / src["file"]).read_text())
        rows = READERS[name](doc, src)
        if not rows:
            raise SystemExit(f"{name}: no rows in {src['file']}")
        for row in rows:
            cores = sum(pd["cores"] for pd in row["pods"])
            row["cores"] = r6(cores)
            row["cpu_us_per_message"] = r6(cores / row["rate"] * 1e6)
            row["priced"] = {s: price_row(row, p, h) for s, h in SIZINGS.items()}
            row["rate"] = r6(row["rate"])
            row["messages_per_new_order"] = r6(row["messages_per_new_order"])
            if row["events_per_message"] is not None:
                row["events_per_message"] = r6(row["events_per_message"])
            for pd in row["pods"]:
                pd["cores"] = r6(pd["cores"])
                pd["log_bytes_per_message"] = r6(pd["log_bytes_per_message"])
                if pd["peak_gib"] is not None:
                    pd["peak_gib"] = r6(pd["peak_gib"])
        models = sorted({r["cpu_model"] for r in rows if r["cpu_model"]})
        summary = {
            "rows": len(rows),
            "pods": len(rows[0]["pods"]),
            "cpu_model": models or None,
            "rate": span([r["rate"] for r in rows]),
            "messages_per_new_order": span([r["messages_per_new_order"] for r in rows]),
            "cpu_us_per_message": span([r["cpu_us_per_message"] for r in rows]),
        }
        for s in SIZINGS:
            for k in (
                "compute_per_million",
                "total_per_million",
                "total_per_million_new_orders",
                "compute_share",
                "fixed_share",
                "data_share",
                "storage_share",
                "gib_requested",
            ):
                summary[f"{s}_{k}"] = span([r["priced"][s][k] for r in rows])
        workloads[name] = {
            "source": src["file"],
            "what": src["what"],
            "summary": summary,
            "rows": rows,
        }
    fixed = p["cluster_fee_hour"] + p["forwarding_rule_hour"]
    every = [r for w in workloads.values() for r in w["rows"]]
    worst = max(r["priced"]["half_busy"]["total_per_million"] for r in every)
    worst_orders = max(r["priced"]["half_busy"]["total_per_million_new_orders"] for r in every)
    return {
        "_doc": "Cost per million messages (orders, cancels and replaces) and per million new "
        "orders on GKE Autopilot, estimated: list prices from bench/prices/ applied to the CPU "
        "and memory measured in committed runs on GitHub Actions runners. Not a GKE bill: "
        "nothing ran on GKE. scripts/cost_model.py build|check; see its docstring and "
        "DESIGN.md section 18.",
        "prices": rel(prices_path),
        "prices_used": p,
        "target_per_million_new_orders": TARGET,
        "sizings": {
            "used": "CPU requested = CPU used",
            "half_busy": "CPU requested = 2 x CPU used (pods at 50% CPU)",
        },
        "log_retention_hours": LOG_RETENTION_H,
        "flow_new_orders": {"messages": FLOW_MESSAGES, "new_orders": FLOW_NEW_ORDERS},
        "fixed_per_hour": r6(fixed),
        "fixed_only_reaches_target_below_rate": r6(fixed / TARGET * 1e6 / 3600),
        "venue_client_kb_per_message_to_target": client_kb_per_message_to_target(
            workloads["venue"]["rows"], p
        ),
        "workloads": workloads,
        "worst_total_per_million": worst,
        "worst_total_per_million_new_orders": worst_orders,
        "target_met_in_every_row": worst_orders < TARGET,
    }


def main(argv: list[str]) -> int:
    if len(argv) < 2 or argv[1] not in ("build", "check"):
        print(__doc__)
        return 2
    out = Path(argv[2]) if len(argv) > 2 else OUT
    doc = build()
    text = json.dumps(doc, indent=1) + "\n"
    if argv[1] == "build":
        out.write_text(text)
        print(
            f"wrote {out}: worst ${doc['worst_total_per_million']:.4f} per million messages, "
            f"${doc['worst_total_per_million_new_orders']:.4f} per million new orders"
        )
        return 0
    if out.read_text() != text:
        print(f"{out} differs from what the committed inputs give")
        return 1
    print(f"{out} matches")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
