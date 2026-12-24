#!/usr/bin/env python3
"""The one unscored diagnostic before the Raft files A/B prediction is frozen
(bench/predictions/2026-12-23-raft-files-ab.md, "Exploration").

    cd sdk/python && uv run python -B ../../scripts/raft_files_ab_diag.py \
        --build ../../build --work /tmp/rfab --out OUT.json [--rounds 12]

Four arms on one binary, the steady and rewrite phases of scripts/raft_files_ab.py
(same flags, cadence and client; steady shortened to --steady-s 15 to fit four arms):

- v1: --raft-files v1
- v2: --raft-files v2 as is
- v2_nospare: v2 with EXCHANGE_TEST_NO_SPARE=1 (the extender builds no raft.log.spare;
  a rewrite writes its data and one 256 KiB room, and the extender grows the live file).
  The switch is a diagnostic patch on the build, not in PR 163.
- v2_step256k: v2 with EXCHANGE_TEST_LOG_STEP_BYTES=262144 (the existing test hook: a
  256 KiB step instead of 4 MiB, so a rewrite asks for about 0.75 MiB of zeros, not 8.25)

Rounds follow a 4x4 Williams square (each arm first in one row; the rows are closed
under reversal, so in every 4 rounds each arm runs before each other arm twice and after
it twice), repeated --rounds / 4 times. The raw result is written atomically after every
block, "partial": true until the end.
"""

from __future__ import annotations

import argparse
import os
import platform
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import raft_files_ab as ab  # noqa: E402
from exchange_sdk import chaos  # noqa: E402
from exchange_sdk.client import ExchangeClient  # noqa: E402
from exchange_sdk.machine import cpu_model, machine_state  # noqa: E402

SCHEMA = 1
ARMS = {
    "v1": ("v1", {}),
    "v2": ("v2", {}),
    "v2_nospare": ("v2", {"EXCHANGE_TEST_NO_SPARE": "1"}),
    "v2_step256k": ("v2", {"EXCHANGE_TEST_LOG_STEP_BYTES": "262144"}),
}
WILLIAMS = [
    ["v1", "v2", "v2_step256k", "v2_nospare"],
    ["v2", "v2_nospare", "v1", "v2_step256k"],
    ["v2_nospare", "v2_step256k", "v2", "v1"],
    ["v2_step256k", "v1", "v2_nospare", "v2"],
]


def plan(rounds: int) -> list[list[str]]:
    return [WILLIAMS[r % 4] for r in range(rounds)]


def load_phase(build: Path, root: Path, arm: str, seconds: float, tick_ms: int, every, slow_ms):
    """scripts/raft_files_ab.py's load phase with the arm's extra environment."""
    files, extra = ARMS[arm]
    server = build / "src" / "server" / "exchange_server"
    env = {**chaos.replica_env(slow_ms), **extra}
    g = chaos.Group(server, 3, ab.SYMBOLS, root, tick_ms, True, every, env=env, raft_files=files)
    t0 = time.monotonic()
    g.start_all()
    try:
        if g.leader(timeout=10.0) is None:
            return {"error": "no leader elected"}
        client = ExchangeClient(["|".join(g.addrs)], account=1, timeout=chaos.CLIENT_TIMEOUT_S)
        sub = chaos.Submitter(client, ab.SYMBOLS)
        t_load_ns = chaos.steady_ns()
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
        "replicas": [ab.replica_row(x, p) for x, p in zip(infos, passes, strict=True)],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--build", type=Path, required=True)
    ap.add_argument("--work", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--rounds", type=int, default=12)
    ap.add_argument("--steady-s", type=float, default=15.0)
    ap.add_argument("--rewrite-s", type=float, default=15.0)
    ap.add_argument("--slow-pass-ms", type=float, default=20.0)
    a = ap.parse_args(argv)
    build = a.build.resolve()
    a.work.mkdir(parents=True, exist_ok=True)
    rounds = plan(a.rounds)
    raw = {
        "schema": SCHEMA,
        "kind": "raft-files-ab-diagnostic",
        "commit": os.environ.get("RFAB_COMMIT"),
        "patch_sha256": os.environ.get("RFAB_PATCH_SHA256"),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
        "cpu_model": cpu_model(),
        "platform": platform.platform(),
        "nproc": os.cpu_count(),
        "lsblk": ab.lsblk(),
        "work_device": ab.work_device(a.work),
        "disk_model": os.environ.get("RFAB_DISK_MODEL"),
        "args": {
            "rounds": a.rounds,
            "steady_s": a.steady_s,
            "rewrite_s": a.rewrite_s,
            "slow_pass_ms": a.slow_pass_ms,
        },
        "arms": {k: {"raft_files": f, "env": e} for k, (f, e) in ARMS.items()},
        "rounds": rounds,
        "machine_before": machine_state(),
        "blocks": [],
        "partial": True,
    }
    ab.write_atomic(a.out, raw)
    b = 0
    for r, arms in enumerate(rounds):
        for pos, arm in enumerate(arms):
            d = a.work / f"b{b}-{arm}"
            shutil.rmtree(d, ignore_errors=True)
            t0 = time.monotonic()
            print(f"round {r} block {b} {arm}: steady", flush=True)
            steady = load_phase(build, d / "steady", arm, a.steady_s, 5, None, a.slow_pass_ms)
            print(f"round {r} block {b} {arm}: rewrite", flush=True)
            rewrite = load_phase(build, d / "rewrite", arm, a.rewrite_s, 10, 40, a.slow_pass_ms)
            raw["blocks"].append(
                {
                    "block": b,
                    "round": r,
                    "position": pos,
                    "arm": arm,
                    "wall_s": round(time.monotonic() - t0, 1),
                    "steady": steady,
                    "rewrite": rewrite,
                }
            )
            ab.write_atomic(a.out, raw)
            shutil.rmtree(d, ignore_errors=True)
            b += 1
    raw["machine_after"] = machine_state()
    raw["partial"] = False
    ab.write_atomic(a.out, raw)
    print("raft_files_ab_diag: done", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
