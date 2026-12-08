"""Ring vs mutex handoff matrix: runs src/tools/handoff_bench over modes, producer
counts and loads, repeats every cell, and summarises the spread.

    uv run handoff-matrix --bin ../build/src/tools/handoff_bench \
        --input ../bench/flow_1m_8sym.bin --repeat 5 --out /tmp/handoff.json

One process per run. Repeats are the outer loop (repeat 1 of every cell, then
repeat 2, ...) so drift on a shared runner spreads over all cells instead of
landing on one. Every run must report results_match (the engine's events per
symbol equal a direct replay); the command fails otherwise.

The output is not a README block. Name a committed copy handoff-<utc>-<run>.json
in bench/results/: readme-check and the site loaders skip that prefix.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import statistics
import subprocess
import sys
from pathlib import Path

from exchange_tools.bench import git_commit, machine_info

PRODUCERS = (1, 2, 4, 8)
# (mode, wait, window): today's server path, then the ring with each wait
# strategy, synchronous producers (window 1) like today's handler threads.
KINDS = (("mutex", "futex", 1), ("ring", "spin", 1), ("ring", "yield", 1))
# Async producers (8 in flight each), closed loop only: what a completion-queue
# thread that does not wait for the answer could reach.
ASYNC_KINDS = (("ring", "spin", 8), ("ring", "yield", 8))
# (label, rate, count): closed loop over the file; open loop at a rate gRPC
# carries (100k/s, above the e2e table's 50k/s and below its 150k/s) and at 1M/s.
LOADS = (("closed", 0, 0), ("open-100k", 100_000, 300_000), ("open-1m", 1_000_000, 0))
SECONDS_CAP = 3.0


def cells(quick: bool = False) -> list[dict]:
    out = []
    loads = LOADS[:1] if quick else LOADS
    for label, rate, count in loads:
        for mode, wait, window in KINDS:
            for p in PRODUCERS:
                out.append(
                    dict(
                        mode=mode,
                        wait=wait,
                        window=window,
                        producers=p,
                        load=label,
                        rate=rate,
                        count=count,
                    )
                )
    for mode, wait, window in ASYNC_KINDS:
        for p in PRODUCERS:
            out.append(
                dict(
                    mode=mode, wait=wait, window=window, producers=p, load="closed", rate=0, count=0
                )
            )
    return out


def argv_for(binary: str, inp: str, c: dict, commit: str, cap: float) -> list[str]:
    a = [
        binary,
        "--input",
        inp,
        "--mode",
        c["mode"],
        "--producers",
        str(c["producers"]),
        "--rate",
        str(c["rate"]),
        "--count",
        str(c["count"]),
        "--seconds",
        str(cap),
        "--commit",
        commit,
        "--json",
        "-",
    ]
    if c["mode"] == "ring":
        a += ["--wait", c["wait"], "--window", str(c["window"])]
    return a


def key(c: dict) -> str:
    return f"{c['mode']}/{c['wait']}/w{c['window']}/{c['load']}/p{c['producers']}"


def spread(xs: list[float]) -> dict:
    return {"median": statistics.median(xs), "min": min(xs), "max": max(xs), "n": len(xs)}


def summarise(cell_list: list[dict], runs: list[dict]) -> list[dict]:
    by: dict[str, list[dict]] = {}
    for r in runs:
        by.setdefault(r["cell"], []).append(r)
    out = []
    for c in cell_list:
        rs = by.get(key(c), [])
        if not rs:
            continue
        s = dict(c, cell=key(c))
        s["orders_per_sec"] = spread([r["orders_per_sec"] for r in rs])
        for lat in ("rtt_ns", "response_ns"):
            s[lat] = {q: spread([r[lat][q] for r in rs]) for q in ("p50", "p99", "p999", "max")}
        s["cpu_cores_busy"] = spread([r["cpu_cores_busy"] for r in rs])
        s["involuntary_ctx_switches"] = spread([r["ctx_switches"]["involuntary"] for r in rs])
        s["complete_runs"] = sum(1 for r in rs if r["complete"])
        if "lock_wait" in rs[0]:
            lw = [r["lock_wait"] for r in rs]
            s["lock_wait"] = {
                "share_of_producer_time": spread([x["share_of_producer_time"] for x in lw]),
                "contended_frac": spread([x["contended_frac"] for x in lw]),
                "p99_ns": spread([x["hist_ns"]["p99"] for x in lw]),
                "max_ns": spread([x["hist_ns"]["max"] for x in lw]),
            }
        out.append(s)
    return out


def _r(sp: dict, scale: float = 1.0, nd: int = 0) -> str:
    f = f"{{:,.{nd}f}}"
    return (
        f"{f.format(sp['median'] * scale)} ({f.format(sp['min'] * scale)} to "
        f"{f.format(sp['max'] * scale)})"
    )


def markdown(d: dict) -> str:
    """A plain table of every cell: median (min to max) over the repeats."""
    rows = [
        "| cell | orders/s (M) | rtt p50 µs | rtt p99 µs | rtt p99.9 µs | rtt max µs "
        "| response p99 µs | lock wait share |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for s in d["summary"]:
        lw = s.get("lock_wait")
        rows.append(
            f"| {s['cell']} | {_r(s['orders_per_sec'], 1e-6, 2)} "
            f"| {_r(s['rtt_ns']['p50'], 1e-3, 2)} | {_r(s['rtt_ns']['p99'], 1e-3, 1)} "
            f"| {_r(s['rtt_ns']['p999'], 1e-3, 1)} | {_r(s['rtt_ns']['max'], 1e-3, 0)} "
            f"| {_r(s['response_ns']['p99'], 1e-3, 1)} "
            f"| {_r(lw['share_of_producer_time'], 100, 0) + ' %' if lw else 'n/a'} |"
        )
    return "\n".join(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--bin", required=True)
    ap.add_argument("--input", required=True)
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--seconds-cap", type=float, default=SECONDS_CAP)
    ap.add_argument("--quick", action="store_true", help="closed loop only (smoke)")
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)

    repo = Path(__file__).resolve().parents[2]
    commit = git_commit(repo)
    cell_list = cells(a.quick)
    started = dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    load_before = list(os.getloadavg())
    runs, failed = [], []
    for rep in range(a.repeat):
        for c in cell_list:
            p = subprocess.run(
                argv_for(a.bin, a.input, c, commit, a.seconds_cap),
                capture_output=True,
                text=True,
                check=False,
            )
            sys.stderr.write(p.stderr)
            try:
                r = json.loads(p.stdout)
            except json.JSONDecodeError:
                failed.append(f"{key(c)} rep {rep}: rc {p.returncode}, no JSON")
                continue
            r["cell"], r["rep"] = key(c), rep
            runs.append(r)
            if not r["results_match"]:
                failed.append(f"{key(c)} rep {rep}: results differ from a direct replay")
    d = {
        "kind": "handoff",
        "timestamp_utc": started,
        "commit": commit,
        "input": os.path.basename(a.input),
        "repeat": a.repeat,
        "seconds_cap": a.seconds_cap,
        "machine": machine_info(),
        "load_avg_before": load_before,
        "load_avg_after": list(os.getloadavg()),
        "closed_loop_note": "closed-loop cells: each producer submits its next order when the "
        "previous answer is back, so their latencies hide queueing; open-loop cells measure "
        "response_ns from the due time",
        "failures": failed,
        "summary": summarise(cell_list, runs),
        "runs": runs,
    }
    a.out.write_text(json.dumps(d, indent=1) + "\n")
    print(markdown(d))
    for f in failed:
        print(f"FAIL {f}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
