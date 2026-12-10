#!/usr/bin/env python3
"""One shard over gRPC at a ladder of offered rates, both client modes.

Runs `uv run e2e` once per (mode, rate) cell, in a seeded random order
(recorded), each with --repeat R, and writes every cell's summary plus the
machine to one JSON. The quarter-1 target is per shard: p99 under 1 ms at
50,000 orders/s.

    cd tools && uv run python ../scripts/e2e_ladder.py --build ../build \\
        --input ../bench/flow_600k_8sym.bin --symbols 8 --rates 10000,25000,50000,75000 \\
        --modes stream,unary --repeat 3 --echo-at stream:50000 --out /tmp/ladder.json
"""

from __future__ import annotations

import argparse
import json
import random
import subprocess
import sys
import tempfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def cell(a: argparse.Namespace, mode: str, rate: int, echo: bool) -> dict:
    with tempfile.TemporaryDirectory() as d:
        cmd = [
            "uv",
            "run",
            "e2e",
            "--build-dir",
            str(a.build),
            "--input",
            str(a.input),
            "--shards",
            "1",
            "--symbols",
            str(a.symbols),
            "--rate",
            str(rate),
            "--mode",
            mode,
            "--repeat",
            str(a.repeat),
            "--results-dir",
            d,
        ]
        if echo:
            cmd.append("--with-echo")
        subprocess.run(cmd, check=True, cwd=REPO / "tools", stdout=subprocess.DEVNULL)
        (f,) = Path(d).glob("e2e-*.json")
        r = json.loads(f.read_text())
    s = r["summary"]
    print(
        f"{mode} {rate}: achieved {s['achieved_rate_median']:,.0f}, rtt p50 "
        f"{s['rtt_p50_ns'] / 1e3:.0f} us p99 {s['rtt_p99_ns'] / 1e3:.0f} us, "
        f"logs {s['logs_reproduced']}/{s['logs_total']}",
        flush=True,
    )
    return {
        "mode": mode,
        "rate": rate,
        "machine": r["machine"],
        "commit": r["commit"],
        "input": r["input"],
        "summary": s,
        "echo_summary": r.get("echo_summary"),
        "runs": [x["loadgen"] for x in r["runs"]],
        "echo_runs": [x["loadgen"] for x in r.get("echo_runs") or []],
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--symbols", type=int, required=True)
    ap.add_argument("--rates", default="10000,25000,50000,75000")
    ap.add_argument("--modes", default="stream,unary")
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--echo-at", default="stream:50000", help="mode:rate cells that also run echo")
    ap.add_argument("--seed", type=int, default=20261210)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.build, a.input = a.build.resolve(), a.input.resolve()
    cells = [(m, int(r)) for m in a.modes.split(",") for r in a.rates.split(",")]
    random.Random(a.seed).shuffle(cells)
    echo = {(m, int(r)) for m, r in (x.split(":") for x in a.echo_at.split(",") if x)}
    rows = []
    for m, r in cells:
        rows.append(cell(a, m, r, (m, r) in echo))
        a.out.write_text(json.dumps({"partial": True, "rows": rows}, indent=1))
    out = {
        "_source": "scripts/e2e_ladder.py",
        "seed": a.seed,
        "order": cells,
        "repeat": a.repeat,
        "shards": 1,
        "symbols": a.symbols,
        "cpu_model": rows[0]["machine"].get("cpu"),
        "rows": rows,
    }
    a.out.write_text(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
