"""Horizontal scale study, in process: P shards on P cores at once.

    uv run scale --replay ../build/src/replay/replay --input ../bench/flow_1m_4sym.bin \
        --shards 1,2,4,6,8,10 --repeat 5 --out ../bench/results/scale-<ts>.json \
        --update-readme ../README.md

Shards share nothing (each owns its symbols, sequence counter and logs), so a
shard group's throughput is the number of shards times the throughput of one
shard while all of them run. This launches P `replay` processes at once, each
replaying the same flow `--repeat` times as its own shard, and reports
P x (median rate of the slowest shard): the slowest shard bounds a group that
splits load evenly. Efficiency is that over P x the one-shard rate. The runs
overlap because every process starts together and does the same work; the
spread of each process's runs is recorded as its noise floor.

This is the matching core across cores with no network; the gRPC front end is
measured separately (e2e), and one machine has one memory system, so the curve
bends where shards start sharing caches and bandwidth.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import statistics
import subprocess
import tempfile
from pathlib import Path

from exchange_tools.bench import git_commit, machine_info, sha256
from exchange_tools.rounding import fmt, scaled

REPO = Path(__file__).resolve().parents[2]


def run_group(replay: Path, flow: Path, shards: int, repeat: int, tmp: Path) -> dict:
    outs = [tmp / f"p{shards}-{i}.json" for i in range(shards)]
    ps = [
        subprocess.Popen(
            [str(replay), str(flow), "--repeat", str(repeat), "--warmup", "1", "--json", str(o)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for o in outs
    ]
    for p in ps:
        if p.wait() != 0:
            raise SystemExit("replay failed")
    per = []
    for o in outs:
        rates = [r["msgs_per_sec"] for r in json.loads(o.read_text())["runs"]]
        med = statistics.median(rates)
        per.append(
            {
                "median_msgs_per_sec": round(med),
                "noise_pct": round(100 * (max(rates) - min(rates)) / 2 / med, 1),
                "runs": [round(r) for r in rates],
            }
        )
    slowest = min(x["median_msgs_per_sec"] for x in per)
    return {
        "shards": shards,
        "aggregate_msgs_per_sec": shards * slowest,
        "slowest_shard": slowest,
        "fastest_shard": max(x["median_msgs_per_sec"] for x in per),
        "per_shard": per,
    }


def markdown(d: dict) -> str:
    m = d["machine"]
    st = m.get("state", {})
    one = d["rows"][0]["aggregate_msgs_per_sec"] / d["rows"][0]["shards"]
    lines = [
        f"Measured {d['utc'][:10]} at commit `{d['commit'][:7]}` on {m.get('cpu', '?')} "
        f"({m.get('cores', '?')} cores). Load average at start {m.get('load_avg_1m')}, swap in use "
        f"{st.get('swap_used_mb')} MiB, {len(st.get('heavy_processes') or [])} other process(es) "
        "above half a core or 1 GiB.",
        "",
        f"Input `{d['input_name']}` ({d['messages']:,} messages per shard), fast book, "
        f"{d['repeat']} runs per shard process after one warm-up run.",
        "",
        "| Shards | Aggregate (msgs/s) | Efficiency | Slowest shard | Fastest shard "
        "| Worst noise floor |",
        "|---:|---:|---:|---:|---:|---:|",
    ]
    for r in d["rows"]:
        eff = r["aggregate_msgs_per_sec"] / (r["shards"] * one)
        noise = max(x["noise_pct"] for x in r["per_shard"])
        lines.append(
            f"| {r['shards']} | {r['aggregate_msgs_per_sec']:,} "
            f"| {fmt(scaled(eff, 100), 0, 'high')}% "
            f"| {r['slowest_shard']:,} | {r['fastest_shard']:,} | ±{noise}% |"
        )
    return "\n".join(lines)


def update_readme(readme: Path, block: str) -> None:
    text = readme.read_text()
    start, end = "<!-- scale:start -->", "<!-- scale:end -->"
    if start not in text:
        raise SystemExit(f"{readme} has no {start} marker")
    head, rest = text.split(start, 1)
    _, tail = rest.split(end, 1)
    readme.write_text(f"{head}{start}\n{block}\n{end}{tail}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--replay", type=Path, default=REPO / "build" / "src" / "replay" / "replay")
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--shards", default="1,2,4,6,8,10")
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--update-readme", type=Path)
    a = ap.parse_args(argv)
    machine = machine_info()
    tmp = Path(tempfile.mkdtemp(prefix="scale-"))
    rows = []
    for p in [int(x) for x in a.shards.split(",")]:
        r = run_group(a.replay, a.input, p, a.repeat, tmp)
        rows.append(r)
        print(f"{p} shards: {r['aggregate_msgs_per_sec']:,} msgs/s aggregate", flush=True)
    d = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "commit": git_commit(REPO),
        "machine": machine,
        "input_name": a.input.name,
        "input_sha256": sha256(a.input),
        "messages": a.input.stat().st_size // 48,
        "repeat": a.repeat,
        "rows": rows,
    }
    if a.out:
        a.out.write_text(json.dumps(d, indent=1))
    if a.update_readme:
        update_readme(a.update_readme, markdown(d))
    print(markdown(d))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
