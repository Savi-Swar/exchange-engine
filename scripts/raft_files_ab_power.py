#!/usr/bin/env python3
"""The power statement of the Raft files A/B (bench/predictions/2026-12-23-raft-files-ab.md),
simulated from diagnostic runs of the harness.

  raft_files_ab_power.py RAW.json [RAW.json ...] [--sims 20000] [--seed 1] [--out P.json]

Each RAW is a complete raft-files-ab.json from a diagnostic dispatch (any runner). Per
ratio metric, every pair of blocks (v1 block, v2 block, as the scorer pairs them) gives a
log ratio; the pairs give the effect (mean log ratio) and the pair noise (its standard
deviation within a runner), and the runners' means give a runner-to-runner spread (0 with
one runner: stated, not hidden). A simulated scored run draws RUNNERS runner effects, then
2 pairs per order per runner, and takes the scorer's statistic (the geometric mean of the
pair ratios per order). It reports, per metric: the observed effect, the noise, the chance
that each order's statistic lands in a given band, and the minimum detectable effect: the
smallest true change of the ratio away from 1 that the statistic would put past
1 +/- MARGIN in both orders 80% of the time. Counts (tail passes, failovers over 100 ms)
are reported as observed per arm only. Standard library only.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import math
import random
import statistics
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location(
    "raft_files_ab_score", HERE / "raft_files_ab_score.py"
)
sc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sc)

METRICS = {
    "steady_append_mean": "steady.append.mean_us",
    "rewrite_append_mean": "rewrite.append.mean_us",
    "rewrite_mean": "rewrite.rewrite.mean_us",
    "failover_median": "failover.failover_median_ms",
}
COUNTS = {
    "steady_append_slow": "steady.append_slow",
    "rewrite_slow": "rewrite.rewrite_slow",
    "failover_over_100": "failover.failover_over_100",
    "append_stall_kills": "failover.append_stall_kills",
}


def pair_logs(blocks: list[dict], path: str) -> list[float]:
    out = []
    for pairs in sc.PAIRS.values():
        for a, b in pairs:
            v1, v2 = sc.get(blocks[a], path), sc.get(blocks[b], path)
            if v1 and v2 and v1 > 0 and v2 > 0:
                out.append(math.log(v2 / v1))
    return out


def simulate(effect: float, pair_sd: float, runner_sd: float, sims: int, rng) -> list[float]:
    """The scorer's per-order statistic (as a log) over `sims` simulated runs."""
    out = []
    n = 2 * sc.RUNNERS
    for _ in range(sims):
        tot = 0.0
        for _r in range(sc.RUNNERS):
            mu = effect + rng.gauss(0.0, runner_sd)
            tot += sum(mu + rng.gauss(0.0, pair_sd) for _ in range(2))
        out.append(tot / n)
    return out


def chance(stats: list[float], lo: float, hi: float) -> float:
    """P(one order in [lo, hi]); both orders are independent draws, so squared."""
    p = sum(1 for s in stats if math.log(lo) <= s <= math.log(hi)) / len(stats)
    return p * p


def mde(pair_sd: float, runner_sd: float, margin: float, sims: int, rng) -> float | None:
    """The smallest |log effect| that puts both orders past 1 +/- margin 80% of the time."""
    for k in range(1, 400):
        e = k * 0.005
        st = simulate(e, pair_sd, runner_sd, sims, rng)
        p = sum(1 for s in st if s > math.log(1 + margin)) / len(st)
        if p * p >= 0.8:
            return round(math.exp(e), 3)
    return None


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("raw", nargs="+", type=Path)
    ap.add_argument("--sims", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--margin", type=float, default=0.05)
    ap.add_argument("--band", action="append", default=[], help="METRIC=LO:HI")
    ap.add_argument("--out", type=Path)
    a = ap.parse_args(argv)
    rng = random.Random(a.seed)
    runs = []
    for p in a.raw:
        raw = json.loads(p.read_text())
        runs.append(
            {
                "file": p.name,
                "cpu_model": raw.get("cpu_model"),
                "disk_model": raw.get("disk_model"),
                "blocks": [sc.block_summary(b, i) for i, b in enumerate(raw["blocks"])],
            }
        )
    bands = {}
    for s in a.band:
        m, _, r = s.partition("=")
        lo, _, hi = r.partition(":")
        bands[m] = (float(lo), float(hi))
    res = {"runs": [{k: r[k] for k in ("file", "cpu_model", "disk_model")} for r in runs]}
    res["sims"], res["seed"], res["margin"] = a.sims, a.seed, a.margin
    res["metrics"] = {}
    for m, path in METRICS.items():
        per_run = [pair_logs(r["blocks"], path) for r in runs]
        logs = [x for xs in per_run for x in xs]
        if len(logs) < 2:
            res["metrics"][m] = {"pairs": len(logs)}
            continue
        means = [statistics.fmean(xs) for xs in per_run if xs]
        within = [x - statistics.fmean(xs) for xs in per_run for x in xs]
        pair_sd = math.sqrt(sum(d * d for d in within) / max(1, len(within) - len(per_run)))
        runner_sd = statistics.stdev(means) if len(means) > 1 else 0.0
        effect = statistics.fmean(logs)
        st = simulate(effect, pair_sd, runner_sd, a.sims, rng)
        q = sorted(st)
        row = {
            "pairs": len(logs),
            "pair_ratios": [round(math.exp(x), 3) for x in logs],
            "observed_ratio": round(math.exp(effect), 3),
            "pair_sd_log": round(pair_sd, 4),
            "runner_sd_log": round(runner_sd, 4),
            "per_order_stat_90pct": [
                round(math.exp(q[int(0.05 * len(q))]), 3),
                round(math.exp(q[int(0.95 * len(q))]), 3),
            ],
            "mde_ratio": mde(pair_sd, runner_sd, a.margin, max(2000, a.sims // 10), rng),
        }
        if m in bands:
            row["band"] = list(bands[m])
            row["p_band_both_orders"] = round(chance(st, *bands[m]), 3)
        res["metrics"][m] = row
    res["counts"] = {
        m: {
            arm: [sum(sc.get(b, path) for b in r["blocks"] if b["arm"] == arm) for r in runs]
            for arm in ("v1", "v2")
        }
        for m, path in COUNTS.items()
    }
    text = json.dumps(res, indent=1)
    if a.out:
        a.out.write_text(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
