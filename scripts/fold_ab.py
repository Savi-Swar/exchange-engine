#!/usr/bin/env python3
"""A/B for folding the per-order copies into the book (DESIGN.md 16).

Two builds, three measures, each arm order drawn at random per repeat and
measure (seeded, recorded), scored pooled and separately by which arm ran first:

- memory: scripts/mem_per_order.py, bytes of server RSS per resting order;
- inproc: replay --md --loops (risk, engine and market-data builder in one
  thread at a growing book), median msgs/s over the invocation's runs;
- e2e: uv run e2e (3 shards, gRPC, the README rate), a guard on RTT.

    cd tools && uv run python ../scripts/fold_ab.py --base B/build --new N/build \\
        --flow24 ../bench/flow_600k_24sym.bin --repeats 6 --seed 20261210 --out /tmp/ab.json
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import random
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
FIXTURE = REPO / "fixtures" / "flow_20k.bin"


def cpu_model() -> str | None:
    info = Path("/proc/cpuinfo")
    if info.exists():
        for line in info.read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    return None


def memory(build: Path, a: argparse.Namespace, label: str) -> dict:
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / "m.json"
        subprocess.run(
            [
                sys.executable,
                str(REPO / "scripts" / "mem_per_order.py"),
                "--build",
                str(build),
                "--input",
                str(a.flow24),
                "--symbols",
                "24",
                "--loops",
                str(a.mem_loops),
                "--label",
                label,
                "--out",
                str(out),
            ],
            check=True,
        )
        r = json.loads(out.read_text())
    return {
        "value": r["fit"]["bytes_per_resting_order"],
        "r2": r["fit"]["r2"],
        "n": r["fit"]["n"],
        "resting_orders": r["final"]["resting_orders"],
        "rss_bytes": r["final"]["rss_bytes"],
    }


def inproc(build: Path, a: argparse.Namespace, label: str) -> dict:
    with tempfile.TemporaryDirectory() as d:
        out = Path(d) / "r.json"
        subprocess.run(
            [
                str(build / "src" / "replay" / "replay"),
                str(FIXTURE),
                "--md",
                "--loops",
                str(a.loops),
                "--warmup",
                "1",
                "--repeat",
                str(a.runs),
                "--json",
                str(out),
            ],
            check=True,
            stderr=subprocess.DEVNULL,
        )
        r = json.loads(out.read_text())
    mps = [x["msgs_per_sec"] for x in r["runs"]]
    print(f"{label}: {statistics.median(mps):,.0f} msgs/s", flush=True)
    return {
        "value": statistics.median(mps),
        "msgs_per_sec": mps,
        "events": r["runs"][0]["events"],
        "md_updates": r["runs"][0]["md_updates"],
        "resting_orders": r["runs"][0]["resting_orders"],
    }


def e2e(build: Path, a: argparse.Namespace, label: str) -> dict:
    with tempfile.TemporaryDirectory() as d:
        subprocess.run(
            [
                "uv",
                "run",
                "e2e",
                "--build-dir",
                str(build),
                "--input",
                str(a.flow24),
                "--shards",
                "3",
                "--symbols",
                "24",
                "--rate",
                str(a.e2e_rate),
                "--repeat",
                "1",
                "--results-dir",
                d,
            ],
            check=True,
            cwd=REPO / "tools",
            stdout=subprocess.DEVNULL,
        )
        (f,) = Path(d).glob("e2e-*.json")
        s = json.loads(f.read_text())["summary"]
    print(
        f"{label}: rtt p50 {s['rtt_p50_ns'] / 1e3:.0f} us, p99 {s['rtt_p99_ns'] / 1e3:.0f} us",
        flush=True,
    )
    return {"value": s["rtt_p99_ns"], **s}


MEASURES = {"memory": memory, "inproc": inproc, "e2e": e2e}


def score(rows: list[dict], measure: str) -> dict:
    """Medians pooled and by first arm, change of new against base, and how many
    repeats had new better (lower for memory and e2e, higher for inproc)."""
    lower_better = measure != "inproc"
    out: dict = {}
    for name, sel in (
        ("pooled", lambda r: True),
        ("base_first", lambda r: r["order"][0] == "base"),
        ("new_first", lambda r: r["order"][0] == "new"),
    ):
        rs = [r for r in rows if r["measure"] == measure and sel(r)]
        if not rs:
            continue
        b = statistics.median(r["base"]["value"] for r in rs)
        n = statistics.median(r["new"]["value"] for r in rs)
        better = sum((r["new"]["value"] < r["base"]["value"]) == lower_better for r in rs)
        out[name] = {
            "repeats": len(rs),
            "base_median": b,
            "new_median": n,
            "change": n / b - 1,
            "new_better": better,
        }
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", type=Path, required=True)
    ap.add_argument("--new", type=Path, required=True)
    ap.add_argument("--flow24", type=Path, required=True)
    ap.add_argument("--repeats", type=int, default=6)
    ap.add_argument("--seed", type=int, default=20261210)
    ap.add_argument("--measures", default="inproc,memory,e2e")
    ap.add_argument(
        "--loops", type=int, default=50, help="replay --loops (fixture x 50: ~320k resting)"
    )
    ap.add_argument("--runs", type=int, default=5, help="replay --repeat per invocation")
    ap.add_argument("--mem-loops", type=int, default=5)
    ap.add_argument("--e2e-rate", type=float, default=150000)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    builds = {"base": a.base.resolve(), "new": a.new.resolve()}
    rows = []
    measures = a.measures.split(",")
    # Balanced and random: per measure, half the repeats run base first and half
    # new first, in a seeded random sequence, so each order can be scored alone.
    plan = {}
    for m in measures:
        firsts = ["base", "new"] * (a.repeats // 2) + (["base"] if a.repeats % 2 else [])
        rng.shuffle(firsts)
        plan[m] = [[f, "new" if f == "base" else "base"] for f in firsts]
    for rep in range(a.repeats):
        for measure in measures:
            order = plan[measure][rep]
            row = {"repeat": rep, "measure": measure, "order": order}
            for arm in order:
                row[arm] = MEASURES[measure](builds[arm], a, f"r{rep} {measure} {arm}")
            rows.append(row)
            a.out.write_text(json.dumps({"partial": True, "rows": rows}, indent=1))
    result = {
        "_source": "scripts/fold_ab.py",
        "seed": a.seed,
        "repeats": a.repeats,
        "builds": {k: str(v) for k, v in builds.items()},
        "cpu_model": cpu_model(),
        "kernel": platform.release(),
        "nproc": os.cpu_count(),
        "loops": a.loops,
        "runs": a.runs,
        "mem_loops": a.mem_loops,
        "e2e_rate": a.e2e_rate,
        "summary": {m: score(rows, m) for m in a.measures.split(",")},
        "rows": rows,
    }
    a.out.write_text(json.dumps(result, indent=1))
    print(json.dumps(result["summary"], indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
