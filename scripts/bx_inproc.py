#!/usr/bin/env python3
"""The server's per-message path in process on two inputs: a real day against synthetic flow.

  bx_inproc.py --build build --input bx=data/itch/bx_20191230_top24.bin
               --input synthetic=bench/flow_4811565_24sym.bin --out RESULT.json
               [--procs 11] [--lat-procs 3] [--repeat 3] [--symbols 24]

Runs `replay FILE --symbols S --md --repeat R --json` (risk, the engine and the
market-data builder, as a shard runs them; fast book) as separate processes:
--procs per input for throughput, then --lat-procs per input with --latency
(steady_clock around every message). Inputs alternate within each pair of
processes and the first of the pair alternates from pair to pair (a, b; b, a; ...).
Before every process it waits for at most 1.5 busy cores (180 s at most) and records
the machine before and after (scripts/m4_3shard.py: load, busy processes, 1 GB+
resident, memory, swap, power), as process categories, never names (public_machine,
since 2026-12-24; earlier results recorded names). Each input's sha256 is recorded; the file itself is
never copied. macOS only. Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from m4_3shard import cool_down, machine, public_machine, run_text  # noqa: E402


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def order(names: list[str], procs: int) -> list[str]:
    """Pair k runs every input once, rotated left by k: a, b; b, a; a, b; ..."""
    out = []
    for k in range(procs):
        r = k % len(names)
        out += names[r:] + names[:r]
    return out


def run_one(a, name: str, path: Path, latency: bool, work: Path, idx: int) -> dict:
    js = work / f"{name}-{'lat' if latency else 'tp'}-{idx}.json"
    cmd = [str(a.build / "src" / "replay" / "replay"), str(path), "--symbols", str(a.symbols),
           "--md", "--repeat", str(a.repeat), "--json", str(js)]  # fmt: skip
    if latency:
        cmd.append("--latency")
    cooled = cool_down() if a.cool_down else None
    before = machine(set())
    t0 = time.monotonic()
    r = subprocess.run(cmd, capture_output=True, text=True)
    wall = time.monotonic() - t0
    after = machine(set())
    if r.returncode != 0 or not js.exists():
        raise RuntimeError(f"replay rc={r.returncode}: {r.stderr[-2000:]}")
    res = json.loads(js.read_text())
    runs = res["runs"]
    return {
        "input": name,
        "kind": "latency" if latency else "throughput",
        "process": idx,
        "wall_s": round(wall, 3),
        "median_msgs_per_sec": statistics.median(x["msgs_per_sec"] for x in runs),
        "replay": res,
        "cool_down": cooled,
        "machine_before": public_machine(before),
        "machine_after": public_machine(after),
    }


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--input", action="append", required=True, metavar="NAME=FILE")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--procs", type=int, default=11)
    ap.add_argument("--lat-procs", type=int, default=3)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--symbols", type=int, default=24)
    ap.add_argument("--no-cool-down", dest="cool_down", action="store_false")
    a = ap.parse_args(argv)
    a.build = a.build.resolve()
    inputs: dict[str, Path] = {}
    for x in a.input:
        name, sep, p = x.partition("=")
        if not sep or not name.isidentifier() or name in inputs:
            ap.error(f"--input {x!r}: want NAME=FILE, each NAME once")
        inputs[name] = Path(p)  # as given: results record it, so keep it repo-relative
    names = list(inputs)
    doc = {
        "cpu_model": run_text(["sysctl", "-n", "machdep.cpu.brand_string"]),
        "platform": platform.platform(),
        "commit": run_text(["git", "rev-parse", "HEAD"]),
        "source_dirty": bool(
            run_text(["git", "status", "--porcelain", "--", "src", "CMakeLists.txt"])
        ),
        "inputs": {
            n: {"file": p.name, "sha256": sha256(p), "bytes": p.stat().st_size}
            for n, p in inputs.items()
        },  # fmt: skip
        "symbols": a.symbols,
        "repeat": a.repeat,
        "command": "replay FILE --symbols S --md --repeat R --json [--latency]",
        "order": {
            "throughput": order(names, a.procs),
            "latency": order(names, a.lat_procs),
        },
        "rows": [],
    }
    with tempfile.TemporaryDirectory(prefix="bx_inproc-") as tmp:
        work = Path(tmp)
        (work / ".metadata_never_index").touch()
        for latency, kind in ((False, "throughput"), (True, "latency")):
            seen: dict[str, int] = {}
            for name in doc["order"][kind]:
                idx = seen.get(name, 0)
                seen[name] = idx + 1
                row = run_one(a, name, inputs[name], latency, work, idx)
                doc["rows"].append(row)
                run0 = row["replay"]["runs"][0]
                print(f"{kind} {name} {idx}: {row['median_msgs_per_sec']:,.0f} msgs/s, p99 "
                      f"{run0.get('p99_ns')} ns p99.9 {run0.get('p999_ns')} ns, load "
                      f"{row['machine_before']['load_1m']}", flush=True)  # fmt: skip
                a.out.write_text(json.dumps(doc, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
