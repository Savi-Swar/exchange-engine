"""Market data fan-out study: one shard, N gRPC subscribers, latency to each.

    uv run mdfanout --build ../build --subscribers 100,1000 --rate 1000 --seconds 20 \
        --out ../bench/results/mdfanout-<ts>.json

For each subscriber count it starts a fresh shard (1 shard, 4 symbols), runs
`md_fanout` (src/server/md_fanout_main.cpp) against it and keeps its JSON. The
latency is from an order's intended send time to the moment each subscriber
receives the update it caused, so it includes the order's own round trip,
queueing in the server's fan-out and the subscriber's thread waking up. The
roadmap target is 1,000 subscribers at p99 under 2 ms.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
import tempfile
from pathlib import Path

from exchange_tools.bench import git_commit, machine_info
from exchange_tools.e2e import start_shards, stop_shards

REPO = Path(__file__).resolve().parents[2]


def fmt_us(x: float) -> str:
    return f"{x:,.0f} µs" if x >= 100 else f"{x:.1f} µs"


def markdown(d: dict) -> str:
    m = d["machine"]
    st = m.get("state", {})
    lines = [
        f"Measured {d['utc'][:10]} at commit `{d['commit'][:7]}` on {m.get('cpu')} "
        f"({m.get('cores')} cores). Load average at start {m.get('load_avg_1m')}, swap in use "
        f"{st.get('swap_used_mb')} MB, {len(st.get('heavy_processes', []))} other process(es) "
        "above half a core or 1 GB.",
        "",
        f"One shard ({d['symbols']} symbols) and every subscriber on the same machine over "
        f"localhost gRPC, {d['channels']} channels shared by the subscribers, orders at "
        f"{d['offered_rate']:,} per second for {d['seconds']} s. Latency is from an order's "
        "intended send time to each subscriber's receipt of the update it caused.",
        "",
        "| Subscribers | Deliveries | p50 | p99 | p99.9 | max | First to last subscriber p99 "
        "| Dropped | Errors |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in d["runs"]:
        lat, sk = r["latency_us"], r["skew_us"]
        lines.append(
            f"| {r['subscribers']:,} | {r['deliveries']:,} | {fmt_us(lat['p50'])} "
            f"| {fmt_us(lat['p99'])} | {fmt_us(lat['p999'])} | {fmt_us(lat['max'])} "
            f"| {fmt_us(sk['p99'])} | {r['dropped_subscribers']} | {r['errors']} |"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--build", type=Path, default=REPO / "build")
    ap.add_argument("--subscribers", default="100,1000")
    ap.add_argument("--channels", type=int, default=10)
    ap.add_argument("--rate", type=int, default=1000)
    ap.add_argument("--seconds", type=float, default=20.0)
    ap.add_argument("--symbols", type=int, default=4)
    ap.add_argument("--port", type=int, default=50091)
    ap.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    server = a.build / "src" / "server" / "exchange_server"
    fanout = a.build / "src" / "server" / "md_fanout"
    machine = machine_info()
    runs, ok = [], True
    for n in [int(x) for x in a.subscribers.split(",")]:
        root = Path(tempfile.mkdtemp(prefix="mdfanout-"))
        procs = start_shards(server, 1, a.symbols, a.port, root, "fast", False)
        try:
            res = subprocess.run(
                [
                    str(fanout),
                    "--target",
                    f"127.0.0.1:{a.port}",
                    "--subscribers",
                    str(n),
                    "--channels",
                    str(min(a.channels, n)),
                    "--rate",
                    str(a.rate),
                    "--seconds",
                    str(a.seconds),
                    "--symbols",
                    str(a.symbols),
                    "--json",
                    str(root / "out.json"),
                ],
                capture_output=True,
                text=True,
            )
        finally:
            stop_shards(procs)
        print(res.stdout, end="")
        if res.returncode != 0:
            print(res.stderr, end="")
            ok = False
        if (root / "out.json").is_file():
            runs.append(json.loads((root / "out.json").read_text()))
    d = {
        "utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "commit": git_commit(REPO),
        "machine": machine,
        "symbols": a.symbols,
        "channels": a.channels,
        "offered_rate": a.rate,
        "seconds": a.seconds,
        "runs": runs,
    }
    if a.out:
        a.out.write_text(json.dumps(d, indent=1))
    print(markdown(d))
    return 0 if ok and runs else 1


if __name__ == "__main__":
    raise SystemExit(main())
