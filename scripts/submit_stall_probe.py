"""Submit and drop-copy latency from the Python SDK at a paced rate, base vs change.

For each arm (an exchange_server binary) and each kind of shard (one process, or
three replicas), alternating arms with the first arm balanced by repeat:

- `submit`: the SDK sends RATE orders/s for SECONDS with no market-data or
  drop-copy subscriber; each Submit's wall time is recorded.
- `dropcopy`: the same with one drop-copy stream (`executions()`) for the
  account; each order's latency is from the start of its Submit to the arrival
  of its Accepted on the drop copy.

Writes one JSON file: per run, p50/p99/max (us) and the count over 20 ms.

    cd tools && uv run python ../scripts/submit_stall_probe.py \\
        --base ../base/build/src/server/exchange_server \\
        --change ../build/src/server/exchange_server --repeat 3 --out /tmp/stall.json
"""

from __future__ import annotations

import argparse
import json
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import grpc
from exchange_sdk import ExchangeClient
from exchange_sdk.client import ACCEPTED, BUY, Heartbeat
from exchange_sdk.ports import free_port

SLOW_US = 20_000


def start(
    server: Path, root: Path, replicated: bool
) -> tuple[list[subprocess.Popen], str]:
    n = 3 if replicated else 1
    ports = [free_port() for _ in range(n)]
    addrs = [f"127.0.0.1:{p}" for p in ports]
    tcp = ",".join(f"127.0.0.1:{free_port()}" for _ in range(n))  # --raft-tcp
    procs = []
    for i, port in enumerate(ports):
        d = root / f"r{i}"
        d.mkdir(parents=True)
        extra = (
            ["--replicas", ",".join(addrs), "--replica-id", str(i), "--raft-tcp", tcp]
            if replicated
            else []
        )
        # The v1 Raft files, the arm of the committed runs (the server's default
        # until 2026-12-24), on a binary that has the flag (older ones run v1 anyway).
        if replicated and b"--raft-files" in server.read_bytes():
            extra += ["--raft-files", "v1"]
        procs.append(
            subprocess.Popen(
                [
                    str(server),
                    "--port",
                    str(port),
                    "--symbols",
                    "2",
                    "--log-dir",
                    str(d),
                ]
                + extra,
                stderr=subprocess.DEVNULL,
            )
        )
    return procs, "|".join(addrs)


def ready(target: str, account: int) -> ExchangeClient:
    c = ExchangeClient([target], account=account, timeout=5.0)
    end = time.monotonic() + 20
    while True:
        try:
            c.new(symbol=1, side=BUY, qty=1, price=10)
            return c
        except Exception:
            if time.monotonic() > end:
                raise
            time.sleep(0.1)


def summary(us: list[float]) -> dict:
    s = sorted(us)
    n = len(s)
    return {
        "n": n,
        "p50_us": round(s[n // 2], 1),
        "p99_us": round(s[min(n - 1, int(n * 0.99))], 1),
        "max_us": round(s[-1], 1),
        "over_20ms": sum(x > SLOW_US for x in s),
    }


def run(server: Path, replicated: bool, mode: str, rate: int, seconds: float) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        procs, target = start(server, Path(tmp), replicated)
        try:
            c = ready(target, account=7)
            arrived: dict[int, float] = {}
            if mode == "dropcopy":
                live = threading.Event()

                def follow() -> None:
                    try:
                        for e in c.executions(heartbeats=True):
                            if isinstance(e, Heartbeat):
                                live.set()  # the subscription is registered
                                continue
                            if e.type == ACCEPTED and e.id1 not in arrived:
                                arrived[e.id1] = time.perf_counter()
                    except grpc.RpcError:
                        pass  # the channel closed at the end of the run

                threading.Thread(target=follow, daemon=True).start()
                assert live.wait(10), "drop copy never heartbeated"
            n = int(rate * seconds)
            sent: list[tuple[int, float, float]] = []
            t0 = time.perf_counter()
            for i in range(n):
                due = t0 + i / rate
                while (now := time.perf_counter()) < due:
                    time.sleep(due - now)
                oid = c.next_id()
                a = time.perf_counter()
                c.new(symbol=0, side=BUY, qty=1, price=100 + i % 50, order_id=oid)
                sent.append((oid, a, time.perf_counter()))
            took = [(b - a) * 1e6 for _, a, b in sent]
            out = {"submit": summary(took)}
            if mode == "dropcopy":
                time.sleep(1.0)
                lat = [(arrived[o] - a) * 1e6 for o, a, _ in sent if o in arrived]
                out["dropcopy"] = summary(lat) if lat else {"n": 0}
                out["dropcopy_missing"] = n - len(lat)
            c.close()
            return out
        finally:
            for p in procs:
                p.terminate()
            for p in procs:
                p.wait(timeout=15)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", type=Path, required=True)
    ap.add_argument("--change", type=Path, required=True)
    ap.add_argument("--repeat", type=int, default=3)
    ap.add_argument("--rate", type=int, default=100)
    ap.add_argument("--seconds", type=float, default=10.0)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    cpu = (
        next(
            (
                ln.split(":", 1)[1].strip()
                for ln in Path("/proc/cpuinfo").read_text().splitlines()
                if ln.startswith("model name")
            ),
            None,
        )
        if Path("/proc/cpuinfo").exists()
        else None
    )
    runs = []
    for rep in range(a.repeat):
        for shard in ("unreplicated", "replicated"):
            for mode in ("submit", "dropcopy"):
                arms = ("base", "change") if rep % 2 == 0 else ("change", "base")
                for arm in arms:
                    server = a.base if arm == "base" else a.change
                    r = run(server, shard == "replicated", mode, a.rate, a.seconds)
                    row = {
                        "repeat": rep,
                        "shard": shard,
                        "mode": mode,
                        "arm": arm,
                        "first_arm": arms[0],
                        **r,
                    }
                    runs.append(row)
                    print(json.dumps(row), flush=True)
    a.out.write_text(
        json.dumps(
            {
                "kind": "submit-stall-probe",
                "cpu_model": cpu,
                "rate": a.rate,
                "seconds": a.seconds,
                "slow_us": SLOW_US,
                "runs": runs,
            },
            indent=1,
        )
        + "\n"
    )


if __name__ == "__main__":
    main()
