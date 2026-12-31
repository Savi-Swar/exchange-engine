#!/usr/bin/env python3
"""Shard memory per resting order, measured on a running exchange_server.

Starts one shard, drives it with `loadgen --loops K` (each pass is fresh order
ids, so whatever a pass leaves resting stays: the book grows without bound, the
soak's workload), and samples the server's RSS and `Info.resting_orders` once a
second. The slope of RSS over resting orders (least squares, samples after the
first 10% of the final count) is the memory each resting order costs.

    cd tools && uv run python ../scripts/mem_per_order.py --build ../build \\
        --input ../bench/flow_600k_24sym.bin --symbols 24 --loops 5 --out /tmp/m.json

Linux reads RSS from /proc; macOS from `ps` (diagnostics only there).

--server-arg ARG (repeatable) passes ARG on to exchange_server. Since 2026-12-30 a
default book starts its id map at 1,024 orders and grows it, so the map's doublings fall
inside the fitted slope; `--server-arg=--initial-orders --server-arg=65536` gives every
book the 131,072 id slots it had from the start before (the figures committed up to then).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import grpc
from exchange_sdk.ports import free_port

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc


def rss_bytes(pid: int) -> int:
    status = Path(f"/proc/{pid}/status")
    if status.exists():
        for line in status.read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    return int(out.stdout.strip()) * 1024


def cpu_model() -> str | None:
    info = Path("/proc/cpuinfo")
    if info.exists():
        for line in info.read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    out = subprocess.run(
        ["sysctl", "-n", "machdep.cpu.brand_string"], capture_output=True, text=True
    )
    return out.stdout.strip() or None


def fit(xs: list[float], ys: list[float]) -> dict:
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    slope = sxy / sxx
    intercept = my - slope * mx
    ss_res = sum((y - (intercept + slope * x)) ** 2 for x, y in zip(xs, ys, strict=True))
    ss_tot = sum((y - my) ** 2 for y in ys)
    return {
        "bytes_per_resting_order": slope,
        "intercept_bytes": intercept,
        "r2": 1 - ss_res / ss_tot,
        "n": n,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--server", type=Path, help="exchange_server (default: BUILD's)")
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--symbols", type=int, required=True)
    ap.add_argument("--loops", type=int, default=5)
    ap.add_argument("--rate", type=float, default=0, help="loadgen --rate (0 = as fast as it goes)")
    ap.add_argument("--label", default="")
    ap.add_argument(
        "--server-arg", action="append", default=[], help="passed on to exchange_server"
    )
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    server = a.server or a.build / "src/server/exchange_server"
    loadgen = a.build / "src/server/loadgen"

    port = free_port()
    with tempfile.TemporaryDirectory() as logdir:
        srv = subprocess.Popen(
            [
                str(server),
                "--port",
                str(port),
                "--shard",
                "0",
                "--shards",
                "1",
                "--symbols",
                str(a.symbols),
                "--log-dir",
                logdir,
                *a.server_arg,
            ],
            stderr=subprocess.DEVNULL,
        )
        try:
            chan = grpc.insecure_channel(f"127.0.0.1:{port}")
            grpc.channel_ready_future(chan).result(timeout=20)
            stub = rpc.ExchangeStub(chan)
            samples = []

            def sample() -> None:
                info = stub.Info(pb.InfoRequest(), timeout=5)
                samples.append(
                    {
                        "t": time.monotonic(),
                        "resting_orders": info.resting_orders,
                        "messages": info.messages,
                        "rss_bytes": rss_bytes(srv.pid),
                    }
                )

            sample()
            lg = subprocess.Popen(
                [
                    str(loadgen),
                    "--targets",
                    f"127.0.0.1:{port}",
                    "--input",
                    str(a.input),
                    "--rate",
                    str(a.rate),
                    "--mode",
                    "unary",
                    "--loops",
                    str(a.loops),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            while lg.poll() is None:
                time.sleep(1)
                sample()
            err = lg.stderr.read() if lg.stderr else ""
            if lg.returncode != 0:
                print(err, file=sys.stderr)
                return 1
            time.sleep(1)
            sample()
        finally:
            srv.terminate()
            srv.wait(timeout=10)

    last = samples[-1]["resting_orders"]
    use = [s for s in samples if s["resting_orders"] >= 0.1 * last]
    result = {
        "_source": "scripts/mem_per_order.py",
        "label": a.label,
        "server": str(server),
        "server_args": a.server_arg,
        "input": str(a.input),
        "symbols": a.symbols,
        "loops": a.loops,
        "rate": a.rate,
        "cpu_model": cpu_model(),
        "kernel": platform.release(),
        "nproc": os.cpu_count(),
        "final": samples[-1],
        "fit": fit([s["resting_orders"] for s in use], [s["rss_bytes"] for s in use]),
        "samples": samples,
    }
    a.out.write_text(json.dumps(result, indent=1))
    f = result["fit"]
    print(
        f"{a.label}: {last} resting, RSS {samples[-1]['rss_bytes'] / 2**20:.0f} MiB, "
        f"{f['bytes_per_resting_order']:.1f} B per resting order (r2 {f['r2']:.4f}, n {f['n']})"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
