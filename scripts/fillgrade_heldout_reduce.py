#!/usr/bin/env python3
"""The held-out days' reductions (DECISIONS.md D32): net of the add credit, pooled over days.

    python3 -I scripts/fillgrade_heldout_reduce.py day --day K --orders ORDERS.csv \\
        --meta META.json --ids IDS.csv --sums SUMS.json --out DAY.json --summary SUMMARY.json
    python3 -I scripts/fillgrade_heldout_reduce.py pool --days N --out HELDOUT.json SUMS.json ...

`day` reads one day's per-order rows and the tool's identity file (itch_fillgrade
--large-tick-only --stock-ids), on the machine that made them. It writes three files.
SUMS.json is per-stock data (each stock's symbol bytes and its sums): it stays in the job's
work directory, is read only by `pool` on the same machine, and never goes to git, an
artifact or a log (D11, D32). DAY.json and SUMMARY.json are aggregates over the day's
stocks and name none; SUMMARY.json is scripts/fillgrade_summarize.py's summary of the day
(the earlier studies' table, without the credit). `day` also prints one line of the day's
aggregates, which the scorer compares with DAY.json.

`pool` reads every day's SUMS.json and writes HELDOUT.json, aggregates only: the pooled
statistics with a bootstrap over stocks across days. A resample draws as many symbols as
the pooled sample holds, with replacement, and a drawn symbol brings its placements from
every day it appears on (D27's bootstrap with the stock, not the stock-day, as the unit).

The measure (D32). Every filled order of every arm gains a credit of c ticks. In the
primary variant c is the stock's base add credit by listing market, read from the Stock
Directory's Market Category: Q, G, S (Nasdaq) 0.15 ticks; N (NYSE) 0.20; A, P, Z, V (the
other exchanges) 0.20; any other code 0.15, and the count that took it is reported. The
other variants are reported beside it: no credit, 0.15 on every fill, 0.305 on every fill.
Per variant and horizon: QV is the front orders' mean value minus the regular orders'; an
estimator's error is its mean value minus the regular orders'; the credit term is QV less
the no-credit QV, which is the credit-weighted difference in fill rates.

Standard library only, so it runs on a bare runner with python3 -I.
"""

from __future__ import annotations

import argparse
import csv
import importlib.util
import json
import math
import platform
import random
import re
import sys
from pathlib import Path


def _load_summarize():
    path = Path(__file__).resolve().with_name("fillgrade_summarize.py")
    spec = importlib.util.spec_from_file_location("fillgrade_summarize", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


fs = _load_summarize()
SummaryError = fs.SummaryError

TRUTH, FRONT = "truth", "front"
ARMS = [TRUTH, FRONT, *fs.ESTIMATORS]
HORIZONS = fs.HORIZONS
PRIMARY_H = fs.PRIMARY
# Credits in ticks of $0.01 per filled share (Equity 7, Section 118(a), "Credit to other
# members": $0.0015 Nasdaq-listed, $0.0020 NYSE-listed, $0.0020 other exchanges' listings).
LISTING_OF = {
    "Q": "nasdaq",
    "G": "nasdaq",
    "S": "nasdaq",
    "N": "nyse",
    "A": "other",
    "P": "other",
    "Z": "other",
    "V": "other",
}
FALLBACK = "fallback"  # any other Market Category byte
LISTING_CREDIT = {"nasdaq": 0.15, "nyse": 0.20, "other": 0.20, FALLBACK: 0.15}
LISTINGS = ["nasdaq", "nyse", "other", FALLBACK]
# The variants: the primary first. A number is one flat credit on every fill.
VARIANTS: dict[str, float | None] = {
    "listing": None,
    "gross": 0.0,
    "flat15": 0.15,
    "flat305": 0.305,
}
PRIMARY_V = "listing"
T_975_DF4 = 2.7764451051977987  # Student's t, 97.5% point, 4 degrees of freedom
SYMBOL_HEX = re.compile(r"[0-9a-f]{16}$")

NAMES = (
    ["n"]
    + [f"fill_{a}" for a in ARMS]
    + [f"v_{a}_{h}" for a in ARMS for h in HORIZONS]
    + [f"cf_{a}" for a in ARMS]  # the listing credit times the arm's fills
)
IDX = {k: i for i, k in enumerate(NAMES)}


def listing(code: int) -> str:
    return LISTING_OF.get(chr(code) if 0 < code < 128 else "", FALLBACK)


# ---------------------------------------------------------------- one day's sums


def read_ids(path: str | Path) -> dict[int, tuple[str, int]]:
    """rank -> (the symbol's 8 bytes in hex, its Market Category byte)."""
    out: dict[int, tuple[str, int]] = {}
    with open(path, newline="") as f:
        rd = csv.DictReader(f)
        if rd.fieldnames != ["stock", "symbol_hex", "market_category"]:
            raise SummaryError(f"{path}: not itch_fillgrade's --stock-ids file")
        for r in rd:
            rank, sym, cat = int(r["stock"]), r["symbol_hex"], int(r["market_category"])
            if not SYMBOL_HEX.match(sym) or not 0 <= cat < 256 or rank in out:
                raise SummaryError(f"{path}: a bad identity row")
            out[rank] = (sym, cat)
    if len({s for s, _ in out.values()}) != len(out):
        raise SummaryError(f"{path}: two chosen stocks share a symbol")
    return out


def day_sums(rows: list[dict], ids: dict[int, tuple[str, int]]) -> dict[str, dict]:
    """symbol hex -> {"market": byte, "vec": the sums every statistic is a ratio of}."""
    by_rank: dict[int, list[float]] = {}
    for o in rows:
        if o["large_tick"] != 1:
            raise SummaryError("a row of a stock that is not large-tick (D32 keeps none)")
        v = by_rank.setdefault(o["stock"], [0.0] * len(NAMES))
        v[IDX["n"]] += 1
        for a in ARMS:
            v[IDX[f"fill_{a}"]] += fs.filled(o, a)
            for h in HORIZONS:
                v[IDX[f"v_{a}_{h}"]] += fs.value(o, a, h)
    if set(by_rank) - set(ids):
        raise SummaryError("orders of a stock the identity file does not name")
    out = {}
    for rank, v in by_rank.items():
        sym, cat = ids[rank]
        c = LISTING_CREDIT[listing(cat)]
        for a in ARMS:
            v[IDX[f"cf_{a}"]] = c * v[IDX[f"fill_{a}"]]
        out[sym] = {"market": cat, "vec": v}
    return out


# ---------------------------------------------------------------- statistics


def total(vecs: list[list[float]], counts: list[int] | None = None) -> list[float]:
    tot = [0.0] * len(NAMES)
    for i, v in enumerate(vecs):
        c = 1 if counts is None else counts[i]
        if c:
            for q, x in enumerate(v):
                tot[q] += c * x
    return tot


def stats_from(tot: list[float]) -> dict[str, float | None]:
    """Every bootstrapped statistic, flat: "qv|variant|h", "err|estimator|variant|h",
    "margin|..." (the error less half of QV), "ratio|..." (the error over QV),
    "v|arm|variant|h", "credit_term|variant", "fill|arm"."""
    n = tot[IDX["n"]]
    out: dict[str, float | None] = {}
    if n == 0:
        return out
    for a in ARMS:
        out[f"fill|{a}"] = tot[IDX[f"fill_{a}"]] / n
    qv_gross = {}
    for vname, flat in VARIANTS.items():

        def net(a: str, h: str, flat=flat) -> float:
            credit = tot[IDX[f"cf_{a}"]] if flat is None else flat * tot[IDX[f"fill_{a}"]]
            return (tot[IDX[f"v_{a}_{h}"]] + credit) / n

        for h in HORIZONS:
            vt, vf = net(TRUTH, h), net(FRONT, h)
            qv = vf - vt
            out[f"v|{TRUTH}|{vname}|{h}"] = vt
            out[f"v|{FRONT}|{vname}|{h}"] = vf
            out[f"qv|{vname}|{h}"] = qv
            if vname == "gross":
                qv_gross[h] = qv
            for e in fs.ESTIMATORS:
                err = net(e, h) - vt
                out[f"err|{e}|{vname}|{h}"] = err
                out[f"margin|{e}|{vname}|{h}"] = err - 0.5 * qv
                out[f"ratio|{e}|{vname}|{h}"] = err / qv if qv != 0 else None
    for vname, flat in VARIANTS.items():
        # the credit term does not depend on the horizon: credit x (front fills - regular's)
        cf = (
            tot[IDX[f"cf_{FRONT}"]] - tot[IDX[f"cf_{TRUTH}"]]
            if flat is None
            else flat * (tot[IDX[f"fill_{FRONT}"]] - tot[IDX[f"fill_{TRUTH}"]])
        )
        out[f"credit_term|{vname}"] = cf / n
    return out


def bootstrap(vecs: list[list[float]], boot: int, seed: int) -> dict[str, list[float]]:
    """Resample the units (one vector each) with replacement, `boot` times."""
    k = len(vecs)
    rng = random.Random(seed)
    draws: dict[str, list[float]] = {}
    for _ in range(boot):
        counts = [0] * k
        for _ in range(k):
            counts[rng.randrange(k)] += 1
        for key, val in stats_from(total(vecs, counts)).items():
            if val is not None:
                draws.setdefault(key, []).append(val)
    return draws


def tables(point: dict, draws: dict[str, list[float]]) -> dict:
    """The public shape: per variant and horizon, each statistic with its interval."""

    def with_ci(key: str) -> dict:
        return {"value": point.get(key), "ci95": fs.ci(draws.get(key, []))}

    out: dict = {"fill_rate": {}, "variants": {}}
    for a in ARMS:
        out["fill_rate"]["regular" if a == TRUTH else a] = point.get(f"fill|{a}")
    for vname in VARIANTS:
        d: dict = {"credit_term": with_ci(f"credit_term|{vname}")}
        for h in HORIZONS:
            d[f"h{h}"] = {
                "qv": with_ci(f"qv|{vname}|{h}"),
                "regular_value_per_order": point.get(f"v|{TRUTH}|{vname}|{h}"),
                "front_value_per_order": point.get(f"v|{FRONT}|{vname}|{h}"),
                "estimators": {
                    e: {
                        "pnl_error": with_ci(f"err|{e}|{vname}|{h}"),
                        "pnl_error_minus_half_qv": with_ci(f"margin|{e}|{vname}|{h}"),
                        "multiple_of_qv": with_ci(f"ratio|{e}|{vname}|{h}"),
                    }
                    for e in fs.ESTIMATORS
                },
            }
        out["variants"][vname] = d
    return out


def listing_counts(markets: list[int]) -> dict[str, int]:
    out = dict.fromkeys(LISTINGS, 0)
    for m in markets:
        out[listing(m)] += 1
    return out


def claim_figures(day: int, vecs: list[list[float]], handler: dict) -> dict:
    """What the claim reads of one day: counts and three statistics at the primary horizon,
    with the handler's message and anomaly counts. Printed in the log and written to
    DAY.json; two dispatches must give the same."""
    tot = total(vecs)
    p = stats_from(tot)
    return {
        "day": day,
        "messages": handler.get("messages"),
        "anomalies": handler.get("anomalies"),
        "stocks": len(vecs),
        "orders": int(tot[IDX["n"]]),
        "fills_regular": int(tot[IDX[f"fill_{TRUTH}"]]),
        "fills_front": int(tot[IDX[f"fill_{FRONT}"]]),
        "fills_on_touch": int(tot[IDX["fill_on_touch"]]),
        "qv_gross": p.get(f"qv|gross|{PRIMARY_H}"),
        "qv_net": p.get(f"qv|{PRIMARY_V}|{PRIMARY_H}"),
        "on_touch_error_net": p.get(f"err|on_touch|{PRIMARY_V}|{PRIMARY_H}"),
    }


CLAIM_LINE = "day {day} result: {json}"


def no_identity(obj, symbols: set[str], path: str = "") -> None:
    """Refuse a public object in which any key or string is a symbol: its hex anywhere, or
    its text as a whole key or value. fs.check_public refuses per-stock shapes; this
    refuses the names themselves."""
    texts = {bytes.fromhex(s).decode("latin-1").rstrip(" \0") for s in symbols} - {""}

    def bad(s: str) -> bool:
        return s in texts or any(h in s.lower() for h in symbols)

    if isinstance(obj, dict):
        for k, v in obj.items():
            if bad(str(k)):
                raise SummaryError(f"refusing a stock's name as a key at {path}")
            no_identity(v, symbols, f"{path}/{k}")
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            no_identity(v, symbols, f"{path}[{i}]")
    elif isinstance(obj, str) and bad(obj):
        raise SummaryError(f"refusing a stock's name as a value at {path}")


def public(obj: dict, symbols: set[str]) -> dict:
    fs.check_public(obj)
    no_identity(obj, symbols)
    return obj


# ---------------------------------------------------------------- day


def reduce_day(day: int, rows: list[dict], meta: dict, ids: dict, boot: int, seed: int):
    """(the private sums, the public day file, the public summary)."""
    if fs_get(meta, "config", "large_tick_only") is not True:
        raise SummaryError("the tool did not run with --large-tick-only")
    handler = {k: fs_get(meta, "handler", k) for k in ("messages", "anomalies")}
    sums = day_sums(rows, ids)
    order = sorted(sums)
    vecs = [sums[s]["vec"] for s in order]
    point = stats_from(total(vecs))
    draws = bootstrap(vecs, boot, seed) if boot else {}
    out = {
        "tool": "fillgrade_heldout_reduce",
        "kind": "day",
        "python": platform.python_version(),
        "bootstrap": {"resamples": boot, "seed": seed, "unit": "stock"},
        "meta": {
            k: meta[k] for k in ("input", "config", "handler", "counts", "heldout") if k in meta
        },
        "primary_horizon_s": int(PRIMARY_H),
        "primary_variant": PRIMARY_V,
        "credit_ticks": {"listing": LISTING_CREDIT, "variants": VARIANTS},
        "listing_stocks": listing_counts([sums[s]["market"] for s in order]),
        "claim": claim_figures(day, vecs, handler),
        **tables(point, draws),
    }
    summary = fs.summarize(rows, meta, boot, seed)
    private = {"day": day, "names": NAMES, "handler": handler, "stocks": sums}
    syms = set(sums)
    return private, public(out, syms), public(summary, syms)


def fs_get(d, *path):
    for k in path:
        if not isinstance(d, dict) or k not in d:
            return None
        d = d[k]
    return d


# ---------------------------------------------------------------- pool


def t_interval(xs: list[float]) -> dict:
    """Mean and Student's t 95% interval of five daily values (reported beside the day rule)."""
    n = len(xs)
    mean = sum(xs) / n
    if n != 5:
        return {
            "mean": mean,
            "sd": None,
            "ci95": [None, None],
            "why": "defined for five days",
        }
    sd = math.sqrt(sum((x - mean) ** 2 for x in xs) / (n - 1))
    half = T_975_DF4 * sd / math.sqrt(n)
    return {"mean": mean, "sd": sd, "ci95": [mean - half, mean + half]}


def pool(days: list[dict], expect_days: int, boot: int, seed: int) -> dict:
    """days: the private SUMS.json objects, any order."""
    days = sorted(days, key=lambda d: d["day"])
    if [d["day"] for d in days] != list(range(1, expect_days + 1)):
        raise SummaryError(f"days {[d['day'] for d in days]}, not 1 to {expect_days}")
    for d in days:
        if d.get("names") != NAMES:
            raise SummaryError(f"day {d['day']}: sums of another layout")
    by_symbol: dict[str, list[float]] = {}
    present: dict[str, int] = {}
    for d in days:
        for sym, s in d["stocks"].items():
            if not SYMBOL_HEX.match(sym) or len(s["vec"]) != len(NAMES):
                raise SummaryError(f"day {d['day']}: a bad sums row")
            v = by_symbol.setdefault(sym, [0.0] * len(NAMES))
            for q, x in enumerate(s["vec"]):
                v[q] += x
            present[sym] = present.get(sym, 0) + 1
    order = sorted(by_symbol)
    vecs = [by_symbol[s] for s in order]
    tot = total(vecs)
    point = stats_from(tot)
    draws = bootstrap(vecs, boot, seed) if boot else {}
    # a day's stocks in symbol order, as `day` summed them, so its figures are bit-equal
    day_vecs = [[d["stocks"][s]["vec"] for s in sorted(d["stocks"])] for d in days]
    per_day = [
        claim_figures(d["day"], v, d.get("handler", {}))
        for d, v in zip(days, day_vecs, strict=True)
    ]
    day_rule = {}
    for vname in VARIANTS:
        qs = []
        for v in day_vecs:
            qs.append(stats_from(total(v))[f"qv|{vname}|{PRIMARY_H}"])
        day_rule[vname] = {
            "qv_by_day": qs,
            "days_above_zero": sum(1 for q in qs if q > 0),
            "t": t_interval(qs),
        }
    by_days = dict.fromkeys((str(k) for k in range(1, expect_days + 1)), 0)
    for k in present.values():
        by_days[str(k)] += 1
    out = {
        "tool": "fillgrade_heldout_reduce",
        "kind": "pool",
        "python": platform.python_version(),
        "bootstrap": {"resamples": boot, "seed": seed, "unit": "symbol across days"},
        "primary_horizon_s": int(PRIMARY_H),
        "primary_variant": PRIMARY_V,
        "credit_ticks": {"listing": LISTING_CREDIT, "variants": VARIANTS},
        "days": len(days),
        "stocks_by_day": [len(d["stocks"]) for d in days],
        "distinct_symbols": len(order),
        "stock_days": sum(len(d["stocks"]) for d in days),
        "symbols_by_days_present": by_days,
        "orders": int(tot[IDX["n"]]),
        "listing_stock_days": listing_counts(
            [s["market"] for d in days for s in d["stocks"].values()]
        ),
        "per_day": per_day,
        "day_rule": day_rule,
        **tables(point, draws),
    }
    return public(out, set(order))


# ---------------------------------------------------------------- command line


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("day")
    d.add_argument("--day", type=int, required=True)
    for k in ("orders", "meta", "ids", "sums", "out", "summary"):
        d.add_argument(f"--{k}", required=True)
    p = sub.add_parser("pool")
    p.add_argument("--days", type=int, required=True)
    p.add_argument("--out", required=True)
    p.add_argument("sums", nargs="+")
    for s in (d, p):
        s.add_argument("--boot", type=int, default=10_000)
        s.add_argument("--boot-seed", type=int, default=1)
    a = ap.parse_args(argv)
    try:
        if a.cmd == "day":
            rows = fs.read_orders(a.orders)
            meta = json.loads(Path(a.meta).read_text())
            private, out, summary = reduce_day(
                a.day, rows, meta, read_ids(a.ids), a.boot, a.boot_seed
            )
            Path(a.sums).write_text(json.dumps(private, sort_keys=True) + "\n")
            Path(a.out).write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
            Path(a.summary).write_text(json.dumps(summary, indent=1, sort_keys=True) + "\n")
            print(CLAIM_LINE.format(day=a.day, json=json.dumps(out["claim"], sort_keys=True)))
        else:
            days = [json.loads(Path(s).read_text()) for s in a.sums]
            out = pool(days, a.days, a.boot, a.boot_seed)
            Path(a.out).write_text(json.dumps(out, indent=1, sort_keys=True) + "\n")
    except SummaryError as e:
        print(f"fillgrade_heldout_reduce: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
