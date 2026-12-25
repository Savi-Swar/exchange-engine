#!/usr/bin/env python3
"""The shared-disk floor run's kill-free blocks (spurious elections).

    cd sdk/python && uv run python -B ../../scripts/kills_floor_killfree.py \
        --build ../../build --run RUN --short-tick N --work /mnt/kills-floor --out-dir OUT

Three blocks, one per arm, in the order of the runner's first three scored blocks
(scripts/kills_floor_order.py). Each: a fresh group of 3 replicas (v2 files, the arm's
fsync flag and tick, slow passes of 20 ms or more on), a leader within 10 s, then the chaos
client for --seconds (300) with every replica's Info (term, role) sampled every 2 s; at the
end each replica's term, role, dropped ticks and loop-pass histogram, and the slow passes.
Spurious elections = the highest sampled term at the end minus the highest at the start of
load (the group's first election is before it). One JSON per block, written when the block
ends: OUT/kills-floor-RUN-killfree-K-ARM.json. Runs on gated-out jobs too (description).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import sys
import time
from pathlib import Path

from exchange_sdk import chaos
from exchange_sdk.client import ExchangeClient

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from kills_floor_order import order  # noqa: E402

SYMBOLS = 2
SAMPLE_S = 2.0
FSYNC = {"sync": True, "async": "async", "short": "async"}


def elections(samples: list) -> int | None:
    """Highest term over the replicas at the last sample minus at the first."""
    tops = [max((r[0] for r in row if r), default=None) for _, row in samples]
    tops = [t for t in tops if t is not None]
    return tops[-1] - tops[0] if len(tops) >= 2 else None


def leaderless(samples: list) -> int:
    return sum(1 for _, row in samples if not any(r and r[1] == "leader" for r in row))


def block(build: Path, root: Path, arm: str, tick: int, seconds: float) -> dict:
    server = build / "src" / "server" / "exchange_server"
    g = chaos.Group(
        server, 3, SYMBOLS, root, tick, FSYNC[arm], None, env=chaos.replica_env(20), raft_files="v2"
    )
    out: dict = {"arm": arm, "tick_ms": tick, "seconds": seconds, "t_start_ns": time.monotonic_ns()}
    samples: list = []
    g.start_all()
    try:
        if g.leader(timeout=10.0) is None:
            out["error"] = "no leader within 10 s"
            return out

        def sample() -> None:
            row = []
            for i in range(3):
                x = g.info(i, timeout=1.0)
                row.append(None if x is None else [int(x.term), x.role])
            samples.append([time.monotonic_ns(), row])

        client = ExchangeClient(["|".join(g.addrs)], account=1, timeout=chaos.CLIENT_TIMEOUT_S)
        sub = chaos.Submitter(client, SYMBOLS)
        sample()
        out["t_load_ns"] = time.monotonic_ns()
        sub.start()
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            time.sleep(SAMPLE_S)
            sample()
        sub.stop.set()
        sub.join(timeout=chaos.CLIENT_TIMEOUT_S + 5)
        out["t_stop_ns"] = time.monotonic_ns()
        out["acked"], out["failed_calls"] = len(sub.acked), sub.failed
        infos = [g.info(i, timeout=2.0) for i in range(3)]
        out["replicas"] = [
            None
            if x is None
            else {
                "term": int(x.term),
                "role": x.role,
                "dropped_ticks": x.dropped_ticks,
                "pass": next(
                    (
                        {"count": s.count, "sum_ns": s.sum_ns, "hist": list(s.hist)}
                        for s in x.raft_stages
                        if s.name == "pass"
                    ),
                    None,
                ),
            }
            for x in infos
        ]
    finally:
        out["stop_sigkill"] = g.stop_all()
        out["samples"] = samples
        out["elections"] = elections(samples)
        out["leaderless_samples"] = leaderless(samples)
        out["slow_passes"] = [chaos.slow_passes(root / f"r{i}" / "stderr.log") for i in range(3)]
    return out


PREDICTION = REPO / "bench" / "predictions" / "2026-12-25-failover-shared-disk-floor.md"


def prediction_stamp() -> dict | None:
    """sha256 and length of the prediction file in this checkout (the job's commit)."""
    try:
        data = PREDICTION.read_bytes()
    except OSError:
        return None
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--run", type=int, required=True)
    ap.add_argument("--short-tick", type=int, required=True)
    ap.add_argument("--work", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--seconds", type=float, default=300.0)
    a = ap.parse_args(argv)
    if a.short_tick < 1:
        raise SystemExit("--short-tick must be at least 1")
    a.out_dir.mkdir(parents=True, exist_ok=True)
    for k, arm in enumerate(order(a.run)[:3]):
        tick = a.short_tick if arm == "short" else 5
        try:
            res = block(a.build.resolve(), a.work / f"kf{k}", arm, tick, a.seconds)
        except Exception as e:  # noqa: BLE001 - record it; the next block still runs
            res = {"arm": arm, "tick_ms": tick, "error": repr(e)}
        res.update(
            {
                "run": a.run,
                "k": k,
                "commit": os.environ.get("HEAD_SHA"),
                "host": socket.gethostname(),
                "gh_run_id": os.environ.get("GITHUB_RUN_ID"),
                "prediction": prediction_stamp(),
            }
        )
        p = a.out_dir / f"kills-floor-{a.run}-killfree-{k}-{arm}.json"
        tmp = p.with_name(p.name + ".tmp")
        tmp.write_text(json.dumps(res, indent=1))
        os.replace(tmp, p)
        print(
            f"kills_floor run {a.run} kill-free {k} {arm} (tick {tick}): "
            f"elections {res.get('elections')}, leaderless samples {res.get('leaderless_samples')}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
