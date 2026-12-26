#!/usr/bin/env python3
"""Reduce itch_fillgrade's per-order rows to aggregates (DECISIONS.md D27, D28).

    python3 -I scripts/fillgrade_summarize.py --orders ORDERS.csv --meta META.json \\
        --out AGG.json [--boot 10000] [--boot-seed 1]

ORDERS.csv is per-stock and per-order data: it is read here, on the machine that made it,
and never copied, printed or uploaded (D11, D29). AGG.json holds only aggregates over the
whole sample or the large-tick group: counts, means, quantiles and bootstrap intervals.
It names no stock and holds no per-stock or per-order row.

Definitions (D28): an order's value at horizon h is, in ticks of $0.01, m - p for a buy
and p - m for a sell, with m the BX mid h after the fill; 0 if it did not fill. delta is
the order's price against the mid at placement (half the spread at the best); AS the mid's
move against the order from placement to h after the fill; on a fill V = delta - AS.
QV = mean V of the front orders minus mean V of the regular (truth) orders. An
estimator's P&L error is its mean value minus truth's, split into false fills, missed
fills and the timing of joint fills. Intervals come from a bootstrap over stocks (D27).

Standard library only, so it runs on a bare runner with python3 -I.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import platform
import random
import sys
from pathlib import Path

ARMS = [
    "truth",
    "front",
    "truth_no_c",
    "front_no_c",
    "on_touch",
    "on_through",
    "queue_none",
    "queue_prorata",
    "queue_all",
    "queue_power2",
    "l3_fifo",
]
ESTIMATORS = ARMS[4:]
QUEUE_ARMS = ["queue_none", "queue_prorata", "queue_all", "queue_power2"]
HORIZONS = ["1", "10", "60"]  # seconds; "60" is the primary markout (D28)
PRIMARY = "60"
AGES = ["1", "5", "10", "30", "60"]
FILLED, WITHDRAWN = 1, 2
TICK = 100  # 1/10000 dollar
THIN = 10  # D26: stocks with fewer truth fills than this are counted (and kept)


class SummaryError(Exception):
    pass


# ---------------------------------------------------------------- reading


def read_orders(path: str | Path) -> list[dict]:
    """Rows as dicts of ints/floats; refuses a file that is not itch_fillgrade's."""
    with open(path, newline="") as f:
        rd = csv.DictReader(f)
        need = {"stock", "large_tick", "side", "price", "mid2_0"} | {
            f"{a}_{c}" for a in ARMS for c in ("state", "why", "ts", "m1", "m10", "m60")
        }
        missing = need - set(rd.fieldnames or [])
        if missing:
            raise SummaryError(f"{path}: missing columns {sorted(missing)[:5]}")
        rows = []
        for r in rd:
            o: dict = {}
            for k, v in r.items():
                if k.endswith("_why"):
                    o[k] = v
                elif k.endswith("_err"):
                    o[k] = float(v)
                else:
                    o[k] = int(v)
            rows.append(o)
    return rows


# ---------------------------------------------------------------- per-order values


def value(o: dict, arm: str, h: str) -> float:
    """Ticks per order at horizon h (0 if not filled)."""
    if o[f"{arm}_state"] != FILLED:
        return 0.0
    m2 = o[f"{arm}_m{h}"]
    if m2 < 0:
        raise SummaryError(f"{arm}: a fill with no markout mid")
    m = m2 / 2.0
    p = o["price"]
    return ((m - p) if o["side"] == 0 else (p - m)) / TICK


def delta(o: dict) -> float:
    m = o["mid2_0"] / 2.0
    p = o["price"]
    return ((m - p) if o["side"] == 0 else (p - m)) / TICK


def filled(o: dict, arm: str) -> bool:
    return o[f"{arm}_state"] == FILLED


# ---------------------------------------------------------------- statistics


def quantile(xs: list[float], q: float) -> float | None:
    """Linear interpolation between order statistics (numpy's default)."""
    if not xs:
        return None
    s = sorted(xs)
    pos = (len(s) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def ci(xs: list[float]) -> list[float | None]:
    return [quantile(xs, 0.025), quantile(xs, 0.975)]


def excludes_zero(iv: list[float | None]) -> bool:
    lo, hi = iv
    return lo is not None and hi is not None and (lo > 0 or hi < 0)


# ---------------------------------------------------------------- per-stock sums


def stock_sums(rows: list[dict], truth: str, front: str) -> tuple[list[str], dict[int, list]]:
    """Per stock: the sums every bootstrapped statistic is a ratio of."""
    names = ["n", f"fill_{truth}", f"fill_{front}"]
    for h in HORIZONS:
        names += [f"v_{truth}_{h}", f"v_{front}_{h}"]
    for e in ESTIMATORS:
        names += [f"fill_{e}"]
        for h in HORIZONS:
            names += [f"v_{e}_{h}", f"fp_{e}_{h}", f"fn_{e}_{h}", f"tm_{e}_{h}"]
    idx = {k: i for i, k in enumerate(names)}
    sums: dict[int, list] = {}
    for o in rows:
        s = sums.setdefault(o["stock"], [0.0] * len(names))
        s[idx["n"]] += 1
        ft = filled(o, truth)
        s[idx[f"fill_{truth}"]] += ft
        s[idx[f"fill_{front}"]] += filled(o, front)
        vt = {}
        for h in HORIZONS:
            vt[h] = value(o, truth, h)
            s[idx[f"v_{truth}_{h}"]] += vt[h]
            s[idx[f"v_{front}_{h}"]] += value(o, front, h)
        for e in ESTIMATORS:
            fe = filled(o, e)
            s[idx[f"fill_{e}"]] += fe
            for h in HORIZONS:
                ve = value(o, e, h)
                s[idx[f"v_{e}_{h}"]] += ve
                if fe and not ft:
                    s[idx[f"fp_{e}_{h}"]] += ve
                elif ft and not fe:
                    s[idx[f"fn_{e}_{h}"]] -= vt[h]
                elif fe and ft:
                    s[idx[f"tm_{e}_{h}"]] += ve - vt[h]
    return names, sums


def stats_from(tot: list[float], idx: dict[str, int], truth: str, front: str) -> dict:
    """The bootstrapped statistics from summed columns."""
    n = tot[idx["n"]]
    out = {}
    if n == 0:
        return out
    for h in HORIZONS:
        vt = tot[idx[f"v_{truth}_{h}"]] / n
        vf = tot[idx[f"v_{front}_{h}"]] / n
        out[f"v_truth_{h}"] = vt
        out[f"v_front_{h}"] = vf
        out[f"qv_{h}"] = vf - vt
        for e in ESTIMATORS:
            err = tot[idx[f"v_{e}_{h}"]] / n - vt
            out[f"err_{e}_{h}"] = err
            out[f"ratio_{e}_{h}"] = err / (vf - vt) if vf != vt else None
    out["fill_truth"] = tot[idx[f"fill_{truth}"]] / n
    for e in ESTIMATORS:
        out[f"fill_diff_{e}"] = (tot[idx[f"fill_{e}"]] - tot[idx[f"fill_{truth}"]]) / n
    return out


def bootstrap(
    names: list[str],
    sums: dict[int, list],
    truth: str,
    front: str,
    boot: int,
    seed: int,
) -> dict[str, list[float]]:
    idx = {k: i for i, k in enumerate(names)}
    stocks = sorted(sums)
    mat = [sums[s] for s in stocks]
    k = len(mat)
    rng = random.Random(seed)
    draws: dict[str, list[float]] = {}
    for _ in range(boot):
        counts = [0] * k
        for _ in range(k):
            counts[rng.randrange(k)] += 1
        tot = [0.0] * len(names)
        for c, row in zip(counts, mat, strict=True):
            if c:
                for q, v in enumerate(row):
                    tot[q] += c * v
        for key, val in stats_from(tot, idx, truth, front).items():
            if val is not None:
                draws.setdefault(key, []).append(val)
    return draws


# ---------------------------------------------------------------- the summary


def bias(fill_diff: float, time_median_ms: float | None, err: float) -> str:
    signs = set()
    for x in (
        fill_diff,
        time_median_ms if time_median_ms is None else -time_median_ms,
        err,
    ):
        if x is None or x == 0:
            continue
        signs.add("optimistic" if x > 0 else "pessimistic")
    if not signs:
        return "none"
    return signs.pop() if len(signs) == 1 else "mixed"


def group_summary(rows: list[dict], truth: str, front: str, boot: int, seed: int) -> dict:
    n = len(rows)
    stocks = sorted({o["stock"] for o in rows})
    out: dict = {"orders": n, "stocks": len(stocks)}
    if n == 0:
        return out
    per_stock_truth = {s: 0 for s in stocks}
    for o in rows:
        per_stock_truth[o["stock"]] += filled(o, truth)
    out["stocks_under_10_truth_fills"] = sum(1 for v in per_stock_truth.values() if v < THIN)
    out["stocks_with_no_truth_fill"] = sum(1 for v in per_stock_truth.values() if v == 0)
    out["mean_half_spread_ticks"] = sum(delta(o) for o in rows) / n

    names, sums = stock_sums(rows, truth, front)
    idx = {k: i for i, k in enumerate(names)}
    tot = [0.0] * len(names)
    for row in sums.values():
        for q, v in enumerate(row):
            tot[q] += v
    point = stats_from(tot, idx, truth, front)
    draws = bootstrap(names, sums, truth, front, boot, seed) if boot else {}

    def with_ci(key: str) -> dict:
        return {"value": point.get(key), "ci95": ci(draws.get(key, []))}

    # truth and front: fill rate and MY's decomposition (alpha, delta, AS)
    for arm in (truth, front):
        f = [o for o in rows if filled(o, arm)]
        d = {"fill_rate": len(f) / n, "fills": len(f)}
        for h in HORIZONS:
            vs = [value(o, arm, h) for o in f]
            ds = [delta(o) for o in f]
            d[f"h{h}"] = {
                "value_per_order": sum(value(o, arm, h) for o in rows) / n,
                "delta_given_fill": (sum(ds) / len(f)) if f else None,
                "as_given_fill": (sum(dd - v for dd, v in zip(ds, vs, strict=True)) / len(f))
                if f
                else None,
            }
        out["regular" if arm == truth else "front"] = d
    out["qv"] = {f"h{h}": with_ci(f"qv_{h}") for h in HORIZONS}
    qv_ok = {h: excludes_zero(out["qv"][f"h{h}"]["ci95"]) for h in HORIZONS}
    hs = out["mean_half_spread_ticks"]

    ests = {}
    for e in ESTIMATORS:
        both = [o for o in rows if filled(o, e) and filled(o, truth)]
        eo = sum(1 for o in rows if filled(o, e) and not filled(o, truth))
        to = sum(1 for o in rows if filled(o, truth) and not filled(o, e))
        nb = len(both)
        ne = nb + eo
        nt = nb + to
        dt = [(o[f"{e}_ts"] - o[f"{truth}_ts"]) / 1e6 for o in both]
        med = quantile(dt, 0.5)
        d = {
            "confusion": {
                "both": nb,
                "estimator_only": eo,
                "truth_only": to,
                "neither": n - nb - eo - to,
            },
            "fill_rate": ne / n,
            "fill_rate_minus_truth": with_ci(f"fill_diff_{e}"),
            "precision": nb / ne if ne else None,
            "recall": nb / nt if nt else None,
            "fill_time_error_ms": {
                "joint_fills": nb,
                "median": med,
                "p10": quantile(dt, 0.1),
                "p90": quantile(dt, 0.9),
                "share_earlier": (sum(1 for x in dt if x < 0) / nb) if nb else None,
                "share_same_ns": (sum(1 for x in dt if x == 0) / nb) if nb else None,
                "share_later": (sum(1 for x in dt if x > 0) / nb) if nb else None,
            },
        }
        for h in HORIZONS:
            err = with_ci(f"err_{e}_{h}")
            split = {
                "false_fills": tot[idx[f"fp_{e}_{h}"]] / n,
                "missed_fills": tot[idx[f"fn_{e}_{h}"]] / n,
                "timing": tot[idx[f"tm_{e}_{h}"]] / n,
            }
            ratio = (
                with_ci(f"ratio_{e}_{h}")
                if qv_ok[h]
                else {
                    "value": None,
                    "ci95": [None, None],
                    "why": "QV's 95% interval includes 0",
                }
            )
            d[f"h{h}"] = {
                "value_per_order": tot[idx[f"v_{e}_{h}"]] / n,
                "pnl_error": err,
                "pnl_error_split": split,
                "multiple_of_qv": ratio,
                "multiple_of_half_spread": (err["value"] / hs) if hs else None,
            }
        d["bias"] = bias(point[f"fill_diff_{e}"], med, point[f"err_{e}_{PRIMARY}"])
        ests[e] = d
    out["estimators"] = ests
    return out


def queue_errors(rows: list[dict]) -> dict:
    out = {}
    for a in QUEUE_ARMS:
        d = {}
        for age in AGES:
            v = [o for o in rows if o.get(f"q{age}_{a}_valid") == 1]
            errs = [o[f"q{age}_{a}_err"] for o in v]
            fr = [
                o[f"q{age}_{a}_err"] / o[f"q{age}_{a}_level"] for o in v if o[f"q{age}_{a}_level"]
            ]
            d[f"age_{age}s"] = {
                "samples": len(v),
                "shares_median": quantile(errs, 0.5),
                "shares_mean_abs": (sum(abs(x) for x in errs) / len(errs)) if errs else None,
                "fraction_median": quantile(fr, 0.5),
                "fraction_mean_abs": (sum(abs(x) for x in fr) / len(fr)) if fr else None,
            }
        out[a] = d
    return out


def summarize(rows: list[dict], meta: dict, boot: int, seed: int) -> dict:
    counts = meta.get("counts", {})
    out = {
        "tool": "fillgrade_summarize",
        "python": platform.python_version(),
        "bootstrap": {"resamples": boot, "seed": seed, "unit": "stock"},
        "meta": {k: meta[k] for k in ("input", "config", "handler", "counts", "arms") if k in meta},
        "primary_horizon_s": int(PRIMARY),
    }
    groups = {"all": rows, "large_tick": [o for o in rows if o["large_tick"] == 1]}
    out["groups"] = {}
    for g, rs in groups.items():
        out["groups"][g] = group_summary(rs, "truth", "front", boot, seed)
        out["groups"][g]["queue_error"] = queue_errors(rs)
    c_first = sum(o.get("c_with_display", 0) for o in rows)
    out["c_with_display"] = {
        "regular_truth_fills_first_by_c_with_display": c_first,
        "counted_by_tool": counts.get("c_with_display"),
    }
    if c_first:
        out["c_off"] = {
            g: group_summary(rs, "truth_no_c", "front_no_c", boot, seed) for g, rs in groups.items()
        }
    check_public(out)
    return out


FORBIDDEN_KEYS = {"stock", "locate", "ticker", "symbol", "ref", "rows", "by_stock"}


def check_public(obj, path: str = "") -> None:
    """Refuse anything that looks like per-stock or per-order data (D11)."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in FORBIDDEN_KEYS:
                raise SummaryError(f"refusing key {path}/{k}: not an aggregate")
            check_public(v, f"{path}/{k}")
    elif isinstance(obj, list):
        if len(obj) > 16:
            raise SummaryError(f"refusing a list of {len(obj)} at {path}: rows are not public")
        for i, v in enumerate(obj):
            check_public(v, f"{path}[{i}]")
    elif isinstance(obj, str) and len(obj) > 200:
        raise SummaryError(f"refusing a long string at {path}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--orders", required=True)
    ap.add_argument("--meta", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--boot", type=int, default=10_000)
    ap.add_argument("--boot-seed", type=int, default=1)
    a = ap.parse_args(argv)
    try:
        rows = read_orders(a.orders)
        meta = json.loads(Path(a.meta).read_text())
        out = summarize(rows, meta, a.boot, a.boot_seed)
    except SummaryError as e:
        print(f"fillgrade_summarize: {e}", file=sys.stderr)
        return 2
    Path(a.out).write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
