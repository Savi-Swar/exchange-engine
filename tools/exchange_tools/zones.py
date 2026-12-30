"""README block for the cross-zone failover study (tests/raft_zone_study.cpp).

    ./build/tests/raft_zone_study --failures 1000 --json bench/results/zones-sim-<ts>.json

The study runs on the Raft simulator, so its numbers are simulated time and
reproduce exactly from the seed; they do not depend on the machine.
"""

from __future__ import annotations

from exchange_tools import rounding


def fmt(x: float) -> str:
    """A simulated failover time in ms, rounded up (exchange_tools.rounding)."""
    return rounding.fmt(x, 1, "low")


def markdown(d: dict) -> str:
    lo, hi = d["election_timeout_ms"]
    intra = d["delay_ms"]["intra_zone"]
    cross = d["delay_ms"]["cross_zone_extra"]
    lines = [
        f"Run `{d['_file']}` (simulated time, seed {d['seed']}): "
        f"{d['failures_per_layout']:,} leader crashes per layout, "
        f"election timeout {lo} to {hi} ms, heartbeat {d['heartbeat_ms']} ms, "
        f"one-way delay {intra[0]} to {intra[1]} ms inside a zone plus {cross[0]} to {cross[1]} ms "
        "between zones.",
        "",
        "| Layout | Failover p50 / p99 / max | Under 100 ms | Commit p50 / p99 | Extra elections "
        "| Safety violations |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for r in d["layouts"]:
        f, c = r["failover_ms"], r["commit_ms"]
        under = r.get("failover_under_100ms")
        under_s = f"{under:,} of {f['n']:,}" if under is not None else "n/a"
        lines.append(
            f"| {r['layout']} | {fmt(f['p50'])} / {fmt(f['p99'])} / {fmt(f['max'])} ms | {under_s} "
            f"| {rounding.fmt(c['p50'], 2, 'low')} / {rounding.fmt(c['p99'], 2, 'low')} ms "
            f"| {r['extra_elections']} | {r['violations']} |"
        )
    return "\n".join(lines)
