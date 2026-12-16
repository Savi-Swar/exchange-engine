#!/usr/bin/env python3
"""Cost per million messages on GKE Autopilot, estimated from measured CPU.

Nothing here runs on GKE. Each priced row is one committed run: the CPU its
venue processes used, the message rate it achieved, and (where recorded) their
peak memory. Those become Autopilot Pod requests under the general-purpose
class's rules and are priced with the list prices in bench/prices/. Two sizings:

  used          CPU requested = CPU used (a floor: no headroom at all)
  half_busy     CPU requested = 2 x CPU used (pods at 50% CPU)

Memory per pod = the largest of its measured peak, 1 GiB per requested vCPU (the
class's lowest ratio) and 512 MiB; CPU per pod at least 250m. Per hour on top:
the cluster fee, one forwarding rule for client traffic, load-balancer data in
and out (binary wire sizes: 64 bytes per request, 16 + 48 per event back), and
inter-zone transfer for replication, counted as 48 bytes of payload per message
to each of 2 followers (a lower bound: framing is not counted).

  python3 scripts/cost_model.py build [OUT]   # write the summary (default below)
  python3 scripts/cost_model.py check [OUT]   # recompute and compare; rc 1 if different
"""

from __future__ import annotations

import json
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
SIZINGS = {"used": 1.0, "half_busy": 2.0}

SOURCES = {
    "shard": {
        "file": "bench/results/binclient-gha-49017094821-20261212.json",
        "what": "one unreplicated shard, binary entry with the shared client (the default), "
        "50,000 orders/s offered, 8 symbols; CPU = the server process",
        "cell": "sleep-engine-50000",
        "arm": "change",
    },
    "replicated": {
        "file": "bench/results/rafttcp-ab-gha-49711686121-20261216.json",
        "what": "one shard as 3 Raft replicas over plain TCP (the default), binary entry, "
        "25,000 orders/s offered, 8 symbols; CPU = the 3 replica processes",
        "cell": "sleep-engine-25000",
        "arm": "change",
    },
    "venue": {
        "file": "bench/results/week-48311845440.json",
        "what": "the competition week's venue per day: 3 shards, the FIX gateway and the "
        "websocket gateway under 200 bots over gRPC, FIX and websocket; CPU = those 5 "
        "processes over the day",
    },
}


def r6(x: float) -> float:
    return round(x, 6)


def shard_rows(doc: dict, src: dict) -> list[dict]:
    out = []
    for runner in doc["runners"]:
        for row in runner["result"]["rows"]:
            if row["cell"] != src["cell"] or row["arm"] != src["arm"]:
                continue
            lg = row["loadgen"]
            out.append(
                {
                    "run": runner["run"],
                    "cpu_model": runner["cpu_model"],
                    "pair": row["pair"],
                    "cores": row["server_threads"]["total"]["cpu"],
                    "rate": lg["achieved_rate"],
                    "events_per_message": lg["events"] / lg["messages"],
                    "pods": 1,
                    "peak_gib_per_pod": None,
                    "replication_followers": 0,
                    "client_bytes_known": True,
                }
            )
    return out


def replicated_rows(doc: dict, src: dict) -> list[dict]:
    out = []
    for runner in doc["runners"]:
        for row in runner["result"]["rows"]:
            if row["cell"] != src["cell"] or row["arm"] != src["arm"]:
                continue
            lg = row["loadgen"]
            out.append(
                {
                    "run": runner["run"],
                    "cpu_model": runner["cpu_model"],
                    "pair": row["pair"],
                    "cores": row["replicas_total"]["cpu"],
                    "rate": lg["achieved_rate"],
                    "events_per_message": lg["events"] / lg["messages"],
                    "pods": 3,
                    "peak_gib_per_pod": max(row["replicas_vmhwm_kb"]) * 1024 / GIB,
                    "replication_followers": 2,
                    "client_bytes_known": True,
                }
            )
    return out


def venue_rows(doc: dict, src: dict) -> list[dict]:
    jobs = {j["day"]: j for j in doc["jobs"]}
    out = []
    for day in doc["days"]:
        cpu = day["cpu"]
        out.append(
            {
                "run": jobs[day["day"]]["runner"]["GITHUB_RUN_ID"],
                "cpu_model": None,  # not recorded by compete-week then
                "pair": day["day"],
                "cores": cpu["venue_cores"],
                "rate": day["messages"] / cpu["wall_s"],
                "events_per_message": None,
                "pods": len(cpu["venue"]),
                "peak_gib_per_pod": None,
                "replication_followers": 0,
                "client_bytes_known": False,
            }
        )
    return out


READERS = {"shard": shard_rows, "replicated": replicated_rows, "venue": venue_rows}


def price_row(row: dict, p: dict, headroom: float) -> dict:
    """Dollars per hour and per million messages for one run at one sizing."""
    rules = p["autopilot_general_purpose_rules"]
    gp = p["autopilot_general_purpose"]
    pods = row["pods"]
    vcpu_pod = max(rules["min_vcpu_per_pod"], row["cores"] * headroom / pods)
    gib_pod = max(rules["min_gib_per_pod"], vcpu_pod * rules["min_gib_per_vcpu"])
    if row["peak_gib_per_pod"] is not None:
        gib_pod = max(gib_pod, row["peak_gib_per_pod"])
    compute = pods * (vcpu_pod * gp["vcpu_hour"] + gib_pod * gp["gib_hour"])
    fixed = p["cluster_fee_hour"] + p["forwarding_rule_hour"]
    msgs_hour = row["rate"] * 3600
    data = 0.0
    if row["client_bytes_known"]:
        out_bytes = RESPONSE_HEADER + EVENT_BYTES * row["events_per_message"]
        data += msgs_hour * REQUEST_BYTES / GIB * p["lb_data_in_gib"]
        data += msgs_hour * out_bytes / GIB * p["lb_data_out_gib"]
    data += (
        msgs_hour
        * row["replication_followers"]
        * EVENT_BYTES
        / GIB
        * p["inter_zone_gib"]
    )
    per_m = 1e6 / msgs_hour
    total = compute + fixed + data
    return {
        "vcpu_requested": r6(pods * vcpu_pod),
        "gib_requested": r6(pods * gib_pod),
        "compute_per_hour": r6(compute),
        "fixed_per_hour": r6(fixed),
        "data_per_hour": r6(data),
        "compute_per_million": r6(compute * per_m),
        "total_per_million": r6(total * per_m),
        "fixed_share": r6(fixed / total),
    }


def span(xs: list[float]) -> dict:
    return {"min": min(xs), "max": max(xs)}


def rel(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(REPO))
    except ValueError:
        return str(path)


def build(prices_path: Path = PRICES) -> dict:
    p = json.loads(prices_path.read_text())
    workloads = {}
    for name, src in SOURCES.items():
        doc = json.loads((REPO / src["file"]).read_text())
        rows = READERS[name](doc, src)
        if not rows:
            raise SystemExit(f"{name}: no rows in {src['file']}")
        for row in rows:
            row["cpu_us_per_message"] = r6(row["cores"] / row["rate"] * 1e6)
            row["priced"] = {s: price_row(row, p, h) for s, h in SIZINGS.items()}
            row["rate"] = r6(row["rate"])
            row["events_per_message"] = (
                None
                if row["events_per_message"] is None
                else r6(row["events_per_message"])
            )
            row["peak_gib_per_pod"] = (
                None if row["peak_gib_per_pod"] is None else r6(row["peak_gib_per_pod"])
            )
        models = sorted({r["cpu_model"] for r in rows if r["cpu_model"]})
        summary = {
            "rows": len(rows),
            "cpu_model": models or None,
            "rate": span([r["rate"] for r in rows]),
            "cpu_us_per_message": span([r["cpu_us_per_message"] for r in rows]),
        }
        for s in SIZINGS:
            for k in ("compute_per_million", "total_per_million", "fixed_share"):
                summary[f"{s}_{k}"] = span([r["priced"][s][k] for r in rows])
        workloads[name] = {
            "source": src["file"],
            "what": src["what"],
            "summary": summary,
            "rows": rows,
        }
    fixed = p["cluster_fee_hour"] + p["forwarding_rule_hour"]
    worst = max(
        w["summary"]["half_busy_total_per_million"]["max"] for w in workloads.values()
    )
    return {
        "_doc": "Cost per million messages (orders, cancels and replaces) on GKE Autopilot, "
        "estimated: list prices from bench/prices/ applied to the CPU and memory measured in "
        "committed runs on GitHub Actions runners. Not a GKE bill: nothing ran on GKE. "
        "scripts/cost_model.py build|check; see its docstring and DESIGN.md section 18.",
        "prices": rel(prices_path),
        "prices_used": p,
        "target_per_million": TARGET,
        "sizings": {
            "used": "CPU requested = CPU used",
            "half_busy": "CPU requested = 2 x CPU used (pods at 50% CPU)",
        },
        "fixed_per_hour": r6(fixed),
        "fixed_only_reaches_target_below_rate": r6(fixed / TARGET * 1e6 / 3600),
        "workloads": workloads,
        "worst_total_per_million": worst,
        "target_met_in_every_row": worst < TARGET,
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
        print(f"wrote {out}: worst ${doc['worst_total_per_million']:.4f} per million")
        return 0
    if out.read_text() != text:
        print(f"{out} differs from what the committed inputs give")
        return 1
    print(f"{out} matches")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
