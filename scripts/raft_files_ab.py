#!/usr/bin/env python3
"""The v2-vs-v1 Raft files A/B on one runner (bench/predictions/2026-12-23-raft-files-ab.md).

    cd sdk/python && uv run python -B ../../scripts/raft_files_ab.py \
        --build ../../build --work /tmp/rfab --out OUT.json [--cycles 2]

One binary serves both arms (exchange_server --raft-files v1|v2). The blocks run in
ABBA order per cycle, v1 first: v1 v2 v2 v1, then again. Each block is one arm and
runs three phases, each on fresh replicas in a fresh directory:

- steady: 3 replicas, --raft-fsync, 5 ms tick, the server's snapshot cadence, the chaos
  client (one call in flight, each order cancelled 64 acknowledgements later) for
  --steady-s seconds; then every replica's Info (raft_stages: append, pass, rewrite,
  and on v2 fdatasyncs, extensions, extension_stalls) and every Raft loop pass of
  --slow-pass-ms or more (EXCHANGE_RAFT_SLOW_PASS_MS, split into its parts).
- rewrite: the same with --snapshot-every 40 and a 10 ms tick (the PR 163 loop-time
  config) for --rewrite-s seconds.
- failover: exchange_sdk.chaos.run with --kills leader kills, --raft-fsync, 5 ms tick,
  the server's snapshot cadence, slow passes on; per kill the failover and election
  times, the survivors' dropped ticks and their slow passes from 500 ms before the kill
  to the failover; and the run's correctness check.

The raw result is written atomically (a temporary file, then a rename) after every
block, with "partial": true until the last block is in. Nothing here scores: the
scorer is scripts/raft_files_ab_score.py.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path

from exchange_sdk import chaos
from exchange_sdk.client import ExchangeClient
from exchange_sdk.machine import cpu_model, machine_state

SCHEMA = 1
ARMS = ("v1", "v2")
SYMBOLS = 2
# The Info stages kept per replica (count, sum_ns, hist); v1 has no store stages.
STAGES = (
    "pass",
    "append",
    "rewrite",
    "rewrite_queued",
    "fdatasyncs",
    "extensions",
    "extension_stalls",
)


def order(cycles: int) -> list[str]:
    """ABBA per cycle, v1 first: v1 v2 v2 v1 ..."""
    return [a for _ in range(cycles) for a in ("v1", "v2", "v2", "v1")]


def write_atomic(path: Path, obj: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1))
    os.replace(tmp, path)


def stages(info) -> dict:
    return {
        s.name: {"count": s.count, "sum_ns": s.sum_ns, "hist": list(s.hist)}
        for s in info.raft_stages
        if s.name in STAGES
    }


def replica_row(info, passes: list[dict]) -> dict | None:
    if info is None:
        return None
    return {
        "stages": stages(info),
        "dropped_ticks": info.dropped_ticks,
        "log_append_max_us": info.log_append_max_us,
        "log_rewrite_max_us": info.log_rewrite_max_us,
        "commit_index": info.commit_index,
        "slow_passes": passes,
    }


def load_phase(
    build: Path,
    root: Path,
    arm: str,
    seconds: float,
    tick_ms: int,
    snapshot_every,
    slow_ms,
) -> dict:
    """Fresh replicas, the chaos client for `seconds`, then Info and slow passes."""
    server = build / "src" / "server" / "exchange_server"
    g = chaos.Group(
        server,
        3,
        SYMBOLS,
        root,
        tick_ms,
        True,
        snapshot_every,
        env=chaos.replica_env(slow_ms),
        raft_files=arm,
    )
    t0 = time.monotonic()
    g.start_all()
    try:
        if g.leader(timeout=10.0) is None:
            return {"error": "no leader elected"}
        client = ExchangeClient(["|".join(g.addrs)], account=1, timeout=chaos.CLIENT_TIMEOUT_S)
        sub = chaos.Submitter(client, SYMBOLS)
        t_load_ns = chaos.steady_ns()  # slow passes that woke before it are start-up
        sub.start()
        time.sleep(seconds)
        sub.stop.set()
        sub.join(timeout=chaos.CLIENT_TIMEOUT_S + 5)
        infos = [g.info(i, timeout=2.0) for i in range(3)]
    finally:
        g.stop_all()
    passes = [chaos.slow_passes(root / f"r{i}" / "stderr.log") for i in range(3)]
    return {
        "seconds": seconds,
        "t_load_ns": t_load_ns,
        "wall_s": round(time.monotonic() - t0, 1),
        "acked": len(sub.acked),
        "failed_calls": sub.failed,
        "replicas": [replica_row(x, p) for x, p in zip(infos, passes, strict=True)],
    }


def failover_phase(build: Path, root: Path, arm: str, kills: int, seed: int, slow_ms) -> dict:
    res = chaos.run(
        build,
        3,
        kills,
        1.0,
        0.5,
        SYMBOLS,
        root,
        5,
        True,
        seed=seed,
        slow_pass_ms=slow_ms,
        raft_files=arm,
    )
    keep = (
        "wall_s",
        "kills",
        "raft_files",
        "seed",
        "client_ok",
        "failover_ms",
        "election_ms",
        "slow_pass_counts",
        "check",
    )
    out = {k: res.get(k) for k in keep}
    out["check"] = {k: v for k, v in (res.get("check") or {}).items() if k != "anomalies"}
    out["kill_detail"] = res.get("kill_detail")
    return out


def run_text(cmd: list[str]) -> str | None:
    """A command's stdout, or None where it does not exist (macOS has no lsblk)."""
    try:
        return subprocess.run(cmd, capture_output=True, text=True, check=False).stdout
    except OSError:
        return None


def lsblk() -> str | None:
    return run_text(["lsblk", "-d", "-o", "NAME,MODEL,SIZE,ROTA"])


def work_device(work: Path) -> str | None:
    return (run_text(["findmnt", "-no", "SOURCE", "--target", str(work)]) or "").strip() or None


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--work", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--cycles", type=int, default=2)
    ap.add_argument("--steady-s", type=float, default=30.0)
    ap.add_argument("--rewrite-s", type=float, default=15.0)
    ap.add_argument("--kills", type=int, default=50)
    ap.add_argument("--slow-pass-ms", type=float, default=20.0)
    ap.add_argument("--seed", type=int, default=20261223)
    a = ap.parse_args(argv)
    build = a.build.resolve()
    a.work.mkdir(parents=True, exist_ok=True)
    plan = order(a.cycles)
    raw = {
        "schema": SCHEMA,
        "commit": os.environ.get("RFAB_COMMIT"),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "cpu_model": cpu_model(),
        "platform": platform.platform(),
        "nproc": os.cpu_count(),
        "lsblk": lsblk(),
        "work_device": work_device(a.work),
        "disk_model": os.environ.get("RFAB_DISK_MODEL"),
        "build": str(build),
        "args": {
            "cycles": a.cycles,
            "steady_s": a.steady_s,
            "rewrite_s": a.rewrite_s,
            "kills": a.kills,
            "slow_pass_ms": a.slow_pass_ms,
            "seed": a.seed,
        },
        "order": plan,
        "machine_before": machine_state(),
        "blocks": [],
        "partial": True,
    }
    write_atomic(a.out, raw)
    for b, arm in enumerate(plan):
        d = a.work / f"b{b}-{arm}"
        shutil.rmtree(d, ignore_errors=True)
        t0 = time.monotonic()
        print(f"block {b} {arm}: steady", flush=True)
        steady = load_phase(build, d / "steady", arm, a.steady_s, 5, None, a.slow_pass_ms)
        print(f"block {b} {arm}: rewrite", flush=True)
        rewrite = load_phase(build, d / "rewrite", arm, a.rewrite_s, 10, 40, a.slow_pass_ms)
        print(f"block {b} {arm}: failover", flush=True)
        fo = failover_phase(build, d / "failover", arm, a.kills, a.seed + b, a.slow_pass_ms)
        raw["blocks"].append(
            {
                "block": b,
                "arm": arm,
                "wall_s": round(time.monotonic() - t0, 1),
                "steady": steady,
                "rewrite": rewrite,
                "failover": fo,
            }
        )
        write_atomic(a.out, raw)
        shutil.rmtree(d, ignore_errors=True)  # the runner's disk stays the same size
    raw["machine_after"] = machine_state()
    raw["partial"] = False
    write_atomic(a.out, raw)
    print("raft_files_ab: done", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
