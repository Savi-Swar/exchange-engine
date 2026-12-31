"""The held-out days (DECISIONS.md D32): scripts/fillgrade_heldout_reduce.py (the net
measure, the pooled bootstrap over stocks across days, what may leave the runner),
scripts/fillgrade_heldout_score.py (the four conditions, void against finding, the
attempts) and scripts/fillgrade_heldout_job.sh (the pin gate, the fetches, a synthetic
run end to end through the built tool)."""

from __future__ import annotations

import copy
import csv
import hashlib
import importlib.util
import json
import math
import os
import random
import re
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


hr = load("fillgrade_heldout_reduce")
hs = load("fillgrade_heldout_score")
fs = hr.fs

JOB = REPO / "scripts" / "fillgrade_heldout_job.sh"
COMMIT = "c8e130380846a9f2b55b2ae02b4182ec2e125bc3"
OTHER = "d61199aeccd9ae445ef8282b00fb1af9ba8f62c5"
BID, ASK = 100_000, 100_100
NO_MOVE = BID + ASK  # mid2 unchanged: a buy at the bid is worth +0.5 ticks


def sym(i: int) -> str:
    return f"T{i:07d}".encode().hex()


def row(stock, filled, mid2=NO_MOVE, side=0, large=1):
    r = {
        "stock": stock,
        "large_tick": large,
        "side": side,
        "t_place": 0,
        "price": BID if side == 0 else ASK,
        "mid2_0": BID + ASK,
        "level0": 100,
        "c_with_display": 0,
    }
    for a in fs.ARMS:
        f = a in filled
        r[f"{a}_state"] = fs.FILLED if f else fs.WITHDRAWN
        r[f"{a}_why"] = "x"
        r[f"{a}_ts"] = 10 if f else 0
        for h in fs.HORIZONS:
            r[f"{a}_m{h}"] = mid2 if f else -1
    for age in fs.AGES:
        for q in fs.QUEUE_ARMS:
            r[f"q{age}_{q}_valid"] = 0
            r[f"q{age}_{q}_err"] = 0.0
            r[f"q{age}_{q}_truth"] = 0
            r[f"q{age}_{q}_level"] = 0
    return r


def meta(rows, k=1, anomalies=0, stocks=None):
    name, size = hs.DAYS[k - 1][:2]
    chosen = len({r["stock"] for r in rows}) if stocks is None else stocks
    return {
        "tool": "itch_fillgrade",
        "input": {"name": name, "bytes": size},
        "config": dict(hs.CONFIG),
        "handler": {"messages": 1000 + k, "bytes_fed": 5, "anomalies": anomalies, "peak_live": 9},
        "counts": {
            "chosen": chosen,
            "large_tick": chosen,
            "placed": len(rows),
            "skipped_after_end": 0,
            "markouts_no_mid": 0,
            "c_with_display": 0,
        },
        "heldout": {
            "eligible": 900,
            "eligible_large_tick": 300 + k,
            "anomaly_classes": {"unknown_ref": anomalies, "bad_side": 0},
        },
        "arms": list(fs.ARMS),
    }


# ------------------------------------------------- the net measure, by hand


def two_stocks():
    """Stock 0 (Nasdaq-listed, 0.15): 4 buys; front and on_touch fill 3, the regular order
    1. Stock 1 (NYSE-listed, 0.20): 4 buys; front and on_touch fill 2, regular 2. Every
    fill is worth +0.5 ticks before the credit."""
    rows = [row(0, ("truth", "front", "on_touch"))]
    rows += [row(0, ("front", "on_touch")) for _ in range(2)]
    rows += [row(0, ())]
    rows += [row(1, ("truth", "front", "on_touch")) for _ in range(2)]
    rows += [row(1, ()) for _ in range(2)]
    ids = {0: (sym(0), ord("Q")), 1: (sym(1), ord("N"))}
    return rows, ids


def test_qv_net_is_qv_gross_plus_the_credit_weighted_fill_difference():
    rows, ids = two_stocks()
    sums = hr.day_sums(rows, ids)
    p = hr.stats_from(hr.total([sums[s]["vec"] for s in sorted(sums)]))
    # 8 orders; regular fills 3, front fills 5; each fill +0.5 ticks gross
    assert p["qv|gross|60"] == pytest.approx((5 - 3) * 0.5 / 8)
    # credits: stock 0 front 3 x 0.15, regular 1 x 0.15; stock 1 2 x 0.20 each
    term = ((3 - 1) * 0.15 + (2 - 2) * 0.20) / 8
    assert p["credit_term|listing"] == pytest.approx(term)
    assert p["qv|listing|60"] == pytest.approx(p["qv|gross|60"] + term)
    assert p["credit_term|gross"] == 0
    assert p["credit_term|flat15"] == pytest.approx(0.15 * (5 - 3) / 8)
    assert p["credit_term|flat305"] == pytest.approx(0.305 * (5 - 3) / 8)
    assert p["qv|flat305|60"] == pytest.approx(p["qv|gross|60"] + 0.305 * 2 / 8)
    # on_touch fills what front fills here, so its net error is QV net and the margin half
    assert p["err|on_touch|listing|60"] == pytest.approx(p["qv|listing|60"])
    assert p["margin|on_touch|listing|60"] == pytest.approx(0.5 * p["qv|listing|60"])
    assert p["ratio|on_touch|listing|60"] == pytest.approx(1.0)
    assert p["fill|truth"] == 3 / 8 and p["fill|front"] == 5 / 8


def test_the_credit_goes_to_every_arm_truth_included():
    rows, ids = two_stocks()
    sums = hr.day_sums(rows, ids)
    p = hr.stats_from(hr.total([sums[s]["vec"] for s in sorted(sums)]))
    assert p["v|truth|gross|60"] == pytest.approx(3 * 0.5 / 8)
    assert p["v|truth|listing|60"] == pytest.approx((3 * 0.5 + 0.15 + 2 * 0.20) / 8)
    assert p["v|front|listing|60"] == pytest.approx((5 * 0.5 + 3 * 0.15 + 2 * 0.20) / 8)


def test_an_estimator_that_never_fills_loses_the_regular_orders_net_value():
    rows, ids = two_stocks()
    sums = hr.day_sums(rows, ids)
    p = hr.stats_from(hr.total([sums[s]["vec"] for s in sorted(sums)]))
    assert p["err|on_through|listing|60"] == pytest.approx(-p["v|truth|listing|60"])
    assert p["margin|on_through|listing|60"] == pytest.approx(
        -p["v|truth|listing|60"] - 0.5 * p["qv|listing|60"]
    )


@pytest.mark.parametrize(
    "code,group",
    [("Q", "nasdaq"), ("G", "nasdaq"), ("S", "nasdaq"), ("N", "nyse"), ("A", "other")]
    + [("P", "other"), ("Z", "other"), ("V", "other"), (" ", "fallback"), ("X", "fallback")]
    + [("q", "fallback")],
)
def test_the_listing_market_is_the_directory_code(code, group):
    assert hr.listing(ord(code)) == group


def test_a_missing_or_high_category_byte_takes_the_fallback_credit():
    assert hr.listing(0) == "fallback" and hr.listing(200) == "fallback"
    assert hr.LISTING_CREDIT["fallback"] == 0.15
    rows, ids = two_stocks()
    ids[1] = (sym(1), 0)
    out = hr.reduce_day(1, rows, meta(rows), ids, boot=0, seed=1)[1]
    assert out["listing_stocks"] == {"nasdaq": 1, "nyse": 0, "other": 0, "fallback": 1}


def test_the_credits_are_the_rule_texts_amounts_in_ticks():
    # $0.0015 Nasdaq-listed, $0.0020 NYSE-listed, $0.0020 other listings; a tick is $0.01
    assert hr.LISTING_CREDIT == {"nasdaq": 0.15, "nyse": 0.20, "other": 0.20, "fallback": 0.15}
    assert hr.VARIANTS == {"listing": None, "gross": 0.0, "flat15": 0.15, "flat305": 0.305}
    assert list(hr.VARIANTS)[0] == hr.PRIMARY_V == "listing"
    assert hr.PRIMARY_H == "60"


# ------------------------------------------------- one day, and what it may publish


def day_rows(k: int, stocks: int = 50, bad_days=(), drop=0):
    """`stocks` stocks, 6 buys each. Stock i's front order fills 4 times (5 from i = 40),
    its regular order twice; on_touch fills what front fills. On a day in bad_days the
    front fills are worth less than nothing. Stock i's symbol is the same on every day."""
    rows = []
    for i in range(stocks - drop):
        nf = 5 if i >= 40 else 4
        mid = NO_MOVE - (300 if k in bad_days else 0) + 2 * ((i + k) % 3)
        for j in range(6):
            filled = []
            if j < nf:
                filled += ["front", "on_touch"]
            if j < 2:
                filled += ["truth"]
            rows.append(row(i, filled, mid2=mid))
    codes = "QNPZGSAV "
    ids = {i: (sym(i), ord(codes[i % len(codes)])) for i in range(stocks - drop)}
    return rows, ids


def test_the_day_file_names_no_stock_and_the_sums_file_does(tmp_path):
    rows, ids = day_rows(1, stocks=6)
    private, out, summary = hr.reduce_day(1, rows, meta(rows), ids, boot=50, seed=1)
    assert set(private["stocks"]) == {sym(i) for i in range(6)}
    for obj in (out, summary):
        text = json.dumps(obj)
        fs.check_public(obj)
        for i in range(6):
            assert sym(i) not in text and f"T{i:07d}" not in text
    assert out["claim"]["stocks"] == 6 and out["claim"]["orders"] == 36
    assert out["claim"]["messages"] == 1001 and out["claim"]["anomalies"] == 0
    assert sum(out["listing_stocks"].values()) == 6
    assert out["bootstrap"] == {"resamples": 50, "seed": 1, "unit": "stock"}
    assert summary["groups"]["all"]["stocks"] == 6  # the earlier studies' table, same rows


@pytest.mark.parametrize("where", ["key", "value", "hex", "list"])
def test_a_stocks_name_in_a_public_object_is_refused(where):
    symbols = {sym(3)}
    name = "T0000003"
    obj = {
        "key": {"a": {name: 1}},
        "value": {"a": {"b": name}},
        "hex": {"a": f"x{sym(3).upper()}y"},
        "list": {"a": [1, {"c": [name]}]},
    }[where]
    with pytest.raises(hr.SummaryError, match="stock's name"):
        hr.no_identity(obj, symbols)
    hr.no_identity({"a": {"b": "T0000004", "T": 1, "note": "T0000003 and more"}}, symbols)


def test_public_also_refuses_per_stock_shapes():
    with pytest.raises(hr.SummaryError, match="not an aggregate"):
        hr.public({"by_stock": {}}, set())
    with pytest.raises(hr.SummaryError, match="rows are not public"):
        hr.public({"a": list(range(17))}, set())


def test_public_refuses_a_stocks_name_too():
    """public() is the one door to the upload folder: it runs both checks."""
    with pytest.raises(hr.SummaryError, match="stock's name as a value"):
        hr.public({"a": {"b": "T0000003"}}, {sym(3)})
    with pytest.raises(hr.SummaryError, match="stock's name as a key"):
        hr.public({"a": {sym(3): 1}}, {sym(3)})
    ok = {"a": {"b": "T0000004"}}
    assert hr.public(ok, {sym(3)}) is ok


def test_a_day_refuses_what_is_not_d32s_sample(tmp_path):
    rows, ids = day_rows(1, stocks=4)
    m = meta(rows)
    with pytest.raises(hr.SummaryError, match="not large-tick"):
        hr.reduce_day(1, [*rows, row(0, (), large=0)], m, ids, 0, 1)
    with pytest.raises(hr.SummaryError, match="does not name"):
        hr.reduce_day(1, [*rows, row(9, ())], m, ids, 0, 1)
    m2 = copy.deepcopy(m)
    del m2["config"]["large_tick_only"]
    with pytest.raises(hr.SummaryError, match="--large-tick-only"):
        hr.reduce_day(1, rows, m2, ids, 0, 1)


def write_ids(path, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["stock", "symbol_hex", "market_category"])
        w.writerows(rows)
    return path


def test_the_identity_file_must_be_the_tools(tmp_path):
    ok = write_ids(tmp_path / "ok.csv", [(0, sym(0), 81), (1, sym(1), 0)])
    assert hr.read_ids(ok) == {0: (sym(0), 81), 1: (sym(1), 0)}
    for bad in (
        [(0, sym(0), 81), (1, sym(0), 81)],  # two chosen stocks share a symbol
        [(0, sym(0), 81), (0, sym(1), 81)],  # a rank twice
        [(0, "SYN00001", 81)],  # text, not 8 bytes in hex
        [(0, sym(0), 256)],
    ):
        with pytest.raises(hr.SummaryError):
            hr.read_ids(write_ids(tmp_path / "bad.csv", bad))
    (tmp_path / "other.csv").write_text("stock,symbol\n0,AAAA\n")
    with pytest.raises(hr.SummaryError, match="--stock-ids"):
        hr.read_ids(tmp_path / "other.csv")


def test_the_command_line_writes_three_files_and_prints_the_claim_line(tmp_path, capsys):
    rows, ids = day_rows(2, stocks=5)
    with open(tmp_path / "o.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    write_ids(tmp_path / "ids.csv", [(r, s, c) for r, (s, c) in ids.items()])
    (tmp_path / "meta.json").write_text(json.dumps(meta(rows, k=2)))
    args = ["day", "--day", "2", "--boot", "20"]
    for k in ("orders", "meta", "ids", "sums", "out", "summary"):
        src = {"orders": "o.csv", "meta": "meta.json", "ids": "ids.csv"}.get(k, f"{k}.json")
        args += [f"--{k}", str(tmp_path / src)]
    assert hr.main(args) == 0
    line = capsys.readouterr().out.strip()
    day = json.loads((tmp_path / "out.json").read_text())
    m = hs.RESULT_LINE.match(line)
    assert m and m.group(1) == "2" and json.loads(m.group(2)) == day["claim"]
    assert sym(0) not in line and "T0000000" not in line
    assert (
        hr.main(
            ["pool", "--days", "1", "--out", str(tmp_path / "p.json"), str(tmp_path / "sums.json")]
        )
        == 2
    )
    one = json.loads((tmp_path / "sums.json").read_text())
    one["day"] = 1
    (tmp_path / "sums.json").write_text(json.dumps(one))
    pool_args = ["pool", "--days", "1", "--boot", "20", "--out", str(tmp_path / "p.json")]
    assert hr.main([*pool_args, str(tmp_path / "sums.json")]) == 0
    assert json.loads((tmp_path / "p.json").read_text())["days"] == 1


# ------------------------------------------------- the pool: stocks across days


def private_days(n=5, **kw):
    out = []
    for k in range(1, n + 1):
        rows, ids = day_rows(k, **kw)
        out.append(hr.reduce_day(k, rows, meta(rows, k), ids, boot=0, seed=1)[0])
    return out


def test_the_pooled_unit_is_the_symbol_not_the_stock_day():
    days = private_days(stocks=12)
    p = hr.pool(days, 5, boot=300, seed=1)
    assert p["distinct_symbols"] == 12 and p["stock_days"] == 60
    assert p["symbols_by_days_present"] == {"1": 0, "2": 0, "3": 0, "4": 0, "5": 12}
    assert p["bootstrap"]["unit"] == "symbol across days"
    # the same draws as resampling 12 vectors, each a symbol's five days summed
    by = {}
    for d in days:
        for s, x in d["stocks"].items():
            by[s] = [a + b for a, b in zip(by.get(s, [0.0] * len(hr.NAMES)), x["vec"], strict=True)]
    draws = hr.bootstrap([by[s] for s in sorted(by)], 300, 1)
    assert p["variants"]["listing"]["h60"]["qv"]["ci95"] == fs.ci(draws["qv|listing|60"])


def test_five_copies_of_a_day_give_the_one_days_interval_not_a_narrower_one():
    """With the stock-day as the unit, five identical days would shrink the interval by
    about the square root of five. With the symbol as the unit they change nothing."""
    rows, ids = day_rows(1, stocks=12)
    one = hr.reduce_day(1, rows, meta(rows), ids, boot=0, seed=1)[0]
    copies = [dict(one, day=k) for k in range(1, 6)]
    single = hr.pool([one], 1, boot=400, seed=1)["variants"]["listing"]["h60"]["qv"]
    five = hr.pool(copies, 5, boot=400, seed=1)["variants"]["listing"]["h60"]["qv"]
    assert five["value"] == pytest.approx(single["value"])
    assert five["ci95"] == pytest.approx(single["ci95"])
    assert single["ci95"][0] < single["value"] < single["ci95"][1]


def test_a_symbol_seen_on_some_days_brings_only_those(tmp_path):
    days = private_days(stocks=6)
    del days[4]["stocks"][sym(5)]
    days[2]["stocks"][sym(77)] = copy.deepcopy(days[2]["stocks"][sym(0)])
    p = hr.pool(days, 5, boot=20, seed=1)
    assert p["stocks_by_day"] == [6, 6, 7, 6, 5]
    assert p["distinct_symbols"] == 7 and p["stock_days"] == 30
    assert p["symbols_by_days_present"] == {"1": 1, "2": 0, "3": 0, "4": 1, "5": 5}
    assert sum(p["listing_stock_days"].values()) == 30
    assert json.dumps(p).count("T00000") == 0 and sym(77) not in json.dumps(p)


def test_the_pools_per_day_figures_are_the_days_own_bit_for_bit():
    days, claims = [], []
    for k in range(1, 6):
        rows, ids = day_rows(k, stocks=9)
        private, out, _ = hr.reduce_day(k, rows, meta(rows, k), ids, boot=0, seed=1)
        days.append(json.loads(json.dumps(private, sort_keys=True)))
        claims.append(json.loads(json.dumps(out["claim"], sort_keys=True)))
    p = hr.pool(list(reversed(days)), 5, boot=0, seed=1)
    assert p["per_day"] == claims
    assert p["day_rule"]["listing"]["qv_by_day"] == [c["qv_net"] for c in claims]
    assert p["day_rule"]["gross"]["qv_by_day"] == [c["qv_gross"] for c in claims]


def test_the_day_rule_counts_days_above_zero_and_reports_the_t_interval():
    p = hr.pool(private_days(stocks=6, bad_days=(2, 5)), 5, boot=0, seed=1)
    r = p["day_rule"]["listing"]
    assert [q > 0 for q in r["qv_by_day"]] == [True, False, True, True, False]
    assert r["days_above_zero"] == 3
    xs = r["qv_by_day"]
    mean = sum(xs) / 5
    sd = math.sqrt(sum((x - mean) ** 2 for x in xs) / 4)
    assert r["t"]["mean"] == pytest.approx(mean) and r["t"]["sd"] == pytest.approx(sd)
    # Student's t, 4 degrees of freedom, 97.5%: 2.776
    assert r["t"]["ci95"] == pytest.approx(
        [mean - 2.7764 * sd / math.sqrt(5), mean + 2.7764 * sd / math.sqrt(5)], rel=1e-4
    )
    assert hr.t_interval([0.1, 0.2])["ci95"] == [None, None]


def test_a_day_exactly_at_zero_is_not_above_zero():
    assert hr.pool(private_days(stocks=3), 5, 0, 1)["day_rule"]["gross"]["days_above_zero"] == 5
    days = private_days(stocks=3)
    for s in days[0]["stocks"].values():
        for a in hr.ARMS:
            for h in hr.HORIZONS:
                s["vec"][hr.IDX[f"v_{a}_{h}"]] = 0.0
    r = hr.pool(days, 5, 0, 1)["day_rule"]["gross"]
    assert r["qv_by_day"][0] == 0 and r["days_above_zero"] == 4


def test_the_bootstrap_is_fixed_by_its_seed():
    days = private_days(stocks=8)
    a = hr.pool(days, 5, boot=100, seed=1)
    assert a == hr.pool(copy.deepcopy(days), 5, boot=100, seed=1)
    b = hr.pool(days, 5, boot=100, seed=2)
    assert (
        a["variants"]["listing"]["h60"]["qv"]["ci95"]
        != b["variants"]["listing"]["h60"]["qv"]["ci95"]
    )
    assert (
        a["variants"]["listing"]["h60"]["qv"]["value"]
        == b["variants"]["listing"]["h60"]["qv"]["value"]
    )


GOLDEN_SYMBOLS = {1: [6, 5, 4, 3, 2, 1, 0], 2: [8, 0, 7, 1, 6, 2, 5]}


def golden_day(k: int):
    """Seven stocks, all different, 3 to 7 buys each. Rank i carries symbol
    GOLDEN_SYMBOLS[k][i], so the order the stocks arrive in is not symbol order, and the
    two days share five of their nine symbols."""
    rows = []
    for i in range(7):
        for j in range(3 + (i + k) % 5):
            filled = []
            if (3 * j + i + k) % 4:
                filled += ["front", "on_touch"]
            if (j + 2 * i + k) % 3 == 0:
                filled += ["truth"]
            rows.append(row(i, filled, mid2=NO_MOVE + 40 * ((5 * i + 3 * j + k) % 7 - 3)))
    ids = {i: (sym(s), ord("QNPZGSAV "[s])) for i, s in enumerate(GOLDEN_SYMBOLS[k])}
    return rows, ids


def reference_qv_gross_ci(units: list[list[dict]], boot: int, seed: int):
    """The resampling written out on the rows themselves: `units` holds each symbol's rows,
    in symbol order; a resample is as many draws as there are symbols, each
    rng.randrange(k), from random.Random(seed); QV gross is the mean front value less the
    mean regular value over the rows drawn."""
    rng = random.Random(seed)
    k = len(units)
    draws = []
    for _ in range(boot):
        picked = [r for _ in range(k) for r in units[rng.randrange(k)]]
        gain = sum(
            fs.value(r, hr.FRONT, hr.PRIMARY_H) - fs.value(r, hr.TRUTH, hr.PRIMARY_H)
            for r in picked
        )
        draws.append(gain / len(picked))
    return fs.ci(draws)


def by_symbol(*days):
    """symbol -> its rows on the days given, for the reference above."""
    out: dict[str, list[dict]] = {}
    for rows, ids in days:
        for r in rows:
            out.setdefault(ids[r["stock"]][0], []).append(r)
    return [out[s] for s in sorted(out)]


def test_the_day_bootstrap_is_these_draws_to_the_last_digit():
    """Pins the seed, the draw (rng.randrange(k)), the number of draws in a resample (k)
    and the order of the units (symbol order, whatever order the rows arrive in)."""
    rows, ids = golden_day(1)
    private, out, _ = hr.reduce_day(1, rows, meta(rows), ids, boot=200, seed=1)
    assert list(private["stocks"]) != sorted(private["stocks"])  # arrival order differs
    v = out["variants"]
    assert v["listing"]["h60"]["qv"] == {
        "value": 0.3764705882352941,
        "ci95": [0.31514772727272733, 0.43209280303030306],
    }
    assert v["gross"]["h60"]["qv"]["ci95"] == [0.23333333333333328, 0.3515807254623045]
    assert v["gross"]["h60"]["qv"]["ci95"] == pytest.approx(
        reference_qv_gross_ci(by_symbol((rows, ids)), 200, 1), abs=1e-12
    )
    # another seed gives other draws, and the reference follows it
    other = hr.reduce_day(1, rows, meta(rows), ids, boot=200, seed=2)[1]["variants"]
    assert other["gross"]["h60"]["qv"]["ci95"] != v["gross"]["h60"]["qv"]["ci95"]
    assert other["gross"]["h60"]["qv"]["ci95"] == pytest.approx(
        reference_qv_gross_ci(by_symbol((rows, ids)), 200, 2), abs=1e-12
    )


def test_the_pooled_bootstrap_is_these_draws_to_the_last_digit():
    """The same four things for the pool, whose unit is a symbol with all its days. The
    days are given out of order and their stocks in arrival order."""
    d1, d2 = golden_day(1), golden_day(2)
    p1 = hr.reduce_day(1, d1[0], meta(d1[0], 1), d1[1], boot=0, seed=1)[0]
    p2 = hr.reduce_day(2, d2[0], meta(d2[0], 2), d2[1], boot=0, seed=1)[0]
    p = hr.pool([p2, p1], 2, boot=200, seed=1)
    assert p["distinct_symbols"] == 9 and p["symbols_by_days_present"] == {"1": 4, "2": 5}
    v = p["variants"]
    assert v["listing"]["h60"]["qv"] == {
        "value": 0.33785714285714297,
        "ci95": [0.2840692640692641, 0.39338636363636376],
    }
    assert v["gross"]["h60"]["qv"]["ci95"] == [0.21249519230769226, 0.31871948051948057]
    assert v["gross"]["h60"]["qv"]["ci95"] == pytest.approx(
        reference_qv_gross_ci(by_symbol(d1, d2), 200, 1), abs=1e-12
    )
    # the order the days and their stocks are handed over in changes nothing
    again = hr.pool([p1, {**p2, "stocks": dict(sorted(p2["stocks"].items()))}], 2, 200, 1)
    assert again == p


def test_the_pool_refuses_missing_days_and_other_layouts():
    days = private_days(stocks=3)
    with pytest.raises(hr.SummaryError, match="not 1 to 5"):
        hr.pool(days[:4], 5, 0, 1)
    with pytest.raises(hr.SummaryError, match="not 1 to 5"):
        hr.pool([*days[:4], days[3]], 5, 0, 1)
    other = copy.deepcopy(days)
    other[1]["names"] = other[1]["names"][:-1]
    with pytest.raises(hr.SummaryError, match="another layout"):
        hr.pool(other, 5, 0, 1)
    other = copy.deepcopy(days)
    other[1]["stocks"]["AAPL"] = other[1]["stocks"].pop(sym(0))
    with pytest.raises(hr.SummaryError, match="bad sums row"):
        hr.pool(other, 5, 0, 1)


# ------------------------------------------------- the scorer: fixtures


SHAS = [f"{k:02x}" * 32 for k in range(1, 6)]


def make_artifacts(stocks=50, bad_days=(), drop_on=None, anomalies_on=None, n_anom=3):
    """Five days through the real reductions (few resamples, then labelled as the
    predicted settings: the verdicts under test read the intervals, not their count)."""
    art, private = {}, []
    for k in range(1, 6):
        rows, ids = day_rows(k, stocks=stocks, bad_days=bad_days, drop=1 if drop_on == k else 0)
        m = meta(rows, k, anomalies=n_anom if anomalies_on == k else 0)
        p, day, summ = hr.reduce_day(k, rows, m, ids, boot=60, seed=1)
        day["bootstrap"] = dict(hs.BOOT_DAY)
        summ["bootstrap"] = dict(hs.BOOT_DAY)
        private.append(p)
        art[f"day-{k}.meta.json"] = m
        art[f"day-{k}.json"] = day
        art[f"day-{k}.summary.json"] = summ
    pool = hr.pool(private, 5, boot=200, seed=1)
    pool["bootstrap"] = dict(hs.BOOT_POOL)
    art["heldout.json"] = pool
    art["heldout-host.json"] = {
        "mode": "scored",
        "days": 5,
        "seed": 1,
        "boot": 10_000,
        "stocks": 50,
        "per_stock": 1000,
        "input_sha256_by_day": list(SHAS),
    }
    return json.loads(json.dumps(art))


@pytest.fixture(scope="module")
def clean():
    return make_artifacts()


@pytest.fixture()
def artifacts(clean):
    return copy.deepcopy(clean)


def dispatch(
    tmp_path,
    run,
    art=None,
    rc=0,
    ok=True,
    commit=COMMIT,
    pin=COMMIT,
    shas=SHAS,
    heads=None,
    failed=None,
    passed=(1, 2, 3, 4, 5),
    fetched=(),
    results=True,
    extra="",
    claims_from=None,
):
    """One dispatch's folder: offload.log as the job writes it, and the artifacts."""
    d = tmp_path / run
    (d / "a").mkdir(parents=True)
    log = f"repo Savi-Swar/exchange-engine commit {commit}\nrunner x86_64\n"
    if pin:
        log += f"pin: commit {pin} is the one {hs.PIN_TAG} names on the remote (D32)\n"
    for k, (name, size, etag, lm) in enumerate(hs.DAYS, 1):
        h = (heads or {}).get(k, (name, size, etag, lm))
        if pin and h:
            log += f"head: day {k} {h[0]} content-length {h[1]} etag {h[2]}"
            log += f" last-modified {h[3]} (D32)\n"
    for k, (name, size, _, _) in enumerate(hs.DAYS, 1):
        if not pin or (failed and failed.get(k) == "head"):
            continue
        if k in passed or k in fetched or (failed and k in failed):
            log += f"input: day {k} {name} {size} bytes sha256 {shas[k - 1]} (D32)\n"
        if failed and k in failed:
            log += f"input check failed: day {k} {failed[k]} (D32)\n"
        elif k in passed:
            claim = (claims_from or art or {}).get(f"day-{k}.json", {}).get("claim")
            if results and claim:
                log += f"day {k} result: {json.dumps(claim, sort_keys=True)}\n"
            log += f"input: day {k} size and gzip CRC checked (D32)\n"
    log += extra
    log += f"{hs.JOB_OK}\n" if ok else ""
    log += f"--- reaped 0 process(es)\n--- rc={rc} seconds=100\n"
    (d / "a" / "offload.log").write_text(log)
    for n, obj in (art or {}).items():
        (d / "a" / n).write_text(json.dumps(obj))
    return f"{run}={d}"


def build(tmp_path, *specs):
    return hs.build(tmp_path / "out.json", COMMIT, list(specs))


# ------------------------------------------------- the scorer: the four conditions


def test_a_clean_dispatch_is_scored_held_and_check_agrees(tmp_path, artifacts, capsys):
    res = build(tmp_path, dispatch(tmp_path, "r1", artifacts))
    o = res["outcome"]
    assert o["status"] == "scored" and o["run"] == "r1" and o["primary"] == "held"
    c = o["claims"]["listing"]
    assert all(c["conditions"].values()) and len(c["conditions"]) == 4
    assert c["days_above_zero"] == 5 and len(c["qv_by_day"]) == 5
    assert o["input_sha256_by_day"] == SHAS
    assert set(o["claims"]) == {"listing", "gross", "flat15", "flat305"}
    assert hs.check(tmp_path / "out.json") == 0
    assert "scored, primary held" in capsys.readouterr().out


def test_the_report_carries_the_decomposition_with_three_intervals(tmp_path, artifacts):
    d = build(tmp_path, dispatch(tmp_path, "r1", artifacts))["outcome"]["report"]["decomposition"]
    assert d["qv_net"]["value"] == pytest.approx(d["qv_gross"]["value"] + d["credit_term"]["value"])
    for k in ("qv_net", "qv_gross", "credit_term"):
        assert len(d[k]["ci95"]) == 2 and d[k]["ci95"][0] <= d[k]["value"] <= d[k]["ci95"][1]


def scored(tmp_path, art):
    return build(tmp_path, dispatch(tmp_path, "r1", art))["outcome"]


def test_condition_1_needs_the_pooled_lower_end_strictly_above_zero(tmp_path, artifacts):
    qv = artifacts["heldout.json"]["variants"]["listing"]["h60"]["qv"]
    qv["ci95"][0] = 0.0
    o = scored(tmp_path, artifacts)
    assert o["primary"] == "not held"
    c = o["claims"]["listing"]["conditions"]
    assert c["c1_pooled_qv_interval_above_zero"] is False
    assert c["c2_qv_above_zero_on_every_day"] and c["c3_error_minus_half_qv_interval_above_zero"]
    assert o["claims"]["flat15"]["verdict"] == "held"  # each variant has its own line


def test_condition_2_needs_every_day_above_zero(tmp_path):
    art = make_artifacts(bad_days=(4,))
    o = scored(tmp_path, art)
    c = o["claims"]["listing"]
    assert c["conditions"]["c2_qv_above_zero_on_every_day"] is False
    assert c["days_above_zero"] == 4 and o["primary"] == "not held"


def test_condition_2_a_day_exactly_at_zero_is_not_above(tmp_path, artifacts):
    artifacts["heldout.json"]["day_rule"]["listing"]["qv_by_day"][2] = 0.0
    assert scored(tmp_path, artifacts)["primary"] == "not held"


def test_condition_3_reads_the_error_minus_half_of_qv(tmp_path, artifacts):
    e = artifacts["heldout.json"]["variants"]["listing"]["h60"]["estimators"]["on_touch"]
    assert e["pnl_error_minus_half_qv"]["value"] == pytest.approx(
        e["pnl_error"]["value"]
        - hs.HALF * artifacts["heldout.json"]["variants"]["listing"]["h60"]["qv"]["value"]
    )
    e["pnl_error_minus_half_qv"]["ci95"][0] = -1e-9
    o = scored(tmp_path, artifacts)
    assert o["primary"] == "not held"
    assert (
        o["claims"]["listing"]["conditions"]["c3_error_minus_half_qv_interval_above_zero"] is False
    )


def test_condition_3_reads_on_touch_and_no_other_estimator(tmp_path, artifacts):
    ests = artifacts["heldout.json"]["variants"]["listing"]["h60"]["estimators"]
    for e, d in ests.items():
        if e != "on_touch":
            d["pnl_error_minus_half_qv"]["ci95"] = [-9.0, -8.0]
    assert scored(tmp_path, artifacts)["primary"] == "held"


def test_condition_4_fewer_than_fifty_stocks_on_a_day_is_undefined(tmp_path):
    art = make_artifacts(drop_on=3)
    o = scored(tmp_path, art)
    assert o["status"] == "scored" and o["primary"] == "undefined"
    assert o["claims"]["listing"]["conditions"]["c4_five_days_of_fifty_stocks"] is False
    assert all(c["verdict"] == "undefined" for c in o["claims"].values())
    assert o["report"]["per_day"][2]["stocks"] == 49


def test_the_gross_variant_is_scored_on_its_own_figures(tmp_path, artifacts):
    artifacts["heldout.json"]["variants"]["gross"]["h60"]["qv"]["ci95"] = [-0.2, 0.1]
    o = scored(tmp_path, artifacts)
    assert o["primary"] == "held" and o["claims"]["gross"]["verdict"] == "not held"


# ------------------------------------------------- the scorer: void against finding


def test_a_head_that_differs_from_the_table_is_a_void(tmp_path):
    name, size, etag, lm = hs.DAYS[1]
    others = ((name, size + 1, etag, lm), (name, size, '"x"', lm), (name, size, etag, "none"))
    for i, other in enumerate(others):
        spec = dispatch(
            tmp_path, f"r{i}", rc=1, ok=False, heads={2: other}, passed=(), failed={2: "head"}
        )
        res = build(tmp_path, spec)
        a = res["attempts"][0]
        assert a["status"] == "void"
        assert any("day 2" in v and "differs from the table" in v for v in a["void"])
        assert res["outcome"]["status"] == "open"


@pytest.mark.parametrize("kind", ["size", "crc"])
def test_a_file_that_failed_its_check_twice_is_a_void_and_a_clean_dispatch_follows(
    tmp_path, artifacts, kind
):
    partial = {k: v for k, v in artifacts.items() if k[4] in "124" and k.startswith("day-")}
    v = dispatch(tmp_path, "r1", partial, rc=1, ok=False, passed=(1, 2, 4, 5), failed={3: kind})
    res = build(tmp_path, v)
    assert res["attempts"][0]["status"] == "void"
    assert res["attempts"][0]["void"] == [f"day 3: input failed its {kind} check"]
    res = build(tmp_path, v, dispatch(tmp_path, "r2", artifacts))
    assert res["outcome"]["status"] == "scored" and res["outcome"]["run"] == "r2"
    assert hs.check(tmp_path / "out.json") == 0


def test_a_handler_anomaly_is_a_finding_not_a_void(tmp_path):
    art = make_artifacts(anomalies_on=4)
    res = build(tmp_path, dispatch(tmp_path, "r1", art))
    a = res["attempts"][0]
    assert a["status"] == "finding" and "void" not in a
    assert a["findings"] == ['day 4: 3 handler anomalies {"unknown_ref": 3}']
    assert res["outcome"]["status"] == "open"  # one more dispatch tells it from the rig


def test_the_same_finding_twice_makes_the_claim_undefined_and_is_printed(tmp_path):
    art = make_artifacts(anomalies_on=4)
    res = build(tmp_path, dispatch(tmp_path, "r1", art), dispatch(tmp_path, "r2", art))
    o = res["outcome"]
    assert o["status"] == "undefined" and o["primary"] == "undefined"
    assert o["findings"] == ['day 4: 3 handler anomalies {"unknown_ref": 3}']
    assert "claims" not in o  # no verdict is drawn from a day the handler misread
    assert hs.check(tmp_path / "out.json") == 0
    with pytest.raises(hs.ScoreError, match="after a repeated finding"):
        build(
            tmp_path,
            dispatch(tmp_path, "s1", art),
            dispatch(tmp_path, "s2", art),
            dispatch(tmp_path, "s3", art),
        )


def test_an_anomaly_that_does_not_repeat_on_the_same_file_is_refused(tmp_path, artifacts):
    """Same sha256, other figures: the run is not a fixed function of the file."""
    art = make_artifacts(anomalies_on=4)
    with pytest.raises(hs.ScoreError, match="day 4's figures differ"):
        build(tmp_path, dispatch(tmp_path, "r1", art), dispatch(tmp_path, "r2", artifacts))


def test_a_different_count_of_anomalies_is_not_the_same_finding(tmp_path):
    a3, a5 = make_artifacts(anomalies_on=4), make_artifacts(anomalies_on=4, n_anom=5)
    with pytest.raises(hs.ScoreError, match="figures differ"):
        build(tmp_path, dispatch(tmp_path, "r1", a3), dispatch(tmp_path, "r2", a5))


def test_a_tool_failure_on_a_checked_file_is_a_finding_and_repeats_to_undefined(
    tmp_path, artifacts
):
    partial = {k: v for k, v in artifacts.items() if not k.startswith(("day-2.", "heldout"))}
    kw = dict(
        rc=1,
        ok=False,
        passed=(1, 3, 4, 5),
        fetched=(2,),
        extra="defect: day 2 tool rc=1 (D32)\n",
    )
    r1, r2 = dispatch(tmp_path, "r1", partial, **kw), dispatch(tmp_path, "r2", partial, **kw)
    res = build(tmp_path, r1)
    assert res["attempts"][0]["status"] == "finding"
    # the tool may have stopped before the CRC: the finding names the bytes it failed on
    assert res["attempts"][0]["findings"] == [
        f"job step failed: day 2 tool rc=1 on sha256 {SHAS[1]}"
    ]
    assert build(tmp_path, r1, r2)["outcome"]["status"] == "undefined"
    # the same failure on other bytes is not the same finding: a damaged file, not our defect
    other = [*SHAS[:1], "f" * 64, *SHAS[2:]]
    r4 = dispatch(tmp_path, "r4", partial, **(kw | {"shas": other}))
    assert build(tmp_path, r1, r4)["outcome"]["status"] == "open"
    r5 = dispatch(tmp_path, "r5", partial, **(kw | {"shas": [*SHAS[:1], "e" * 64, *SHAS[2:]]}))
    assert build(tmp_path, r1, r4, r5)["outcome"]["status"] == "not measured"
    # the same step failing once and then not: the first was the rig's, the second is scored
    res = build(tmp_path, r1, dispatch(tmp_path, "r3", artifacts))
    assert res["outcome"]["status"] == "scored" and res["outcome"]["run"] == "r3"


def _set(path, value):
    """An edit: set artifacts[path[0]][path[1]]... to value (None: delete the last key)."""

    def edit(a):
        d = a
        for k in path[:-1]:
            d = d[k]
        if value is None:
            del d[path[-1]]
        else:
            d[path[-1]] = value

    return edit


M2, D2, POOL, HOST = "day-2.meta.json", "day-2.json", "heldout.json", "heldout-host.json"


@pytest.mark.parametrize(
    "edit,text",
    [
        (_set((M2, "counts", "skipped_after_end"), 7), "7 placements after"),
        (_set((M2, "counts", "markouts_no_mid"), 1), "1 markouts with no mid"),
        (_set((M2, "handler", "messages"), 0), "no messages read"),
        (_set((M2, "config", "seed"), 2), "tool configuration differs"),
        (_set((M2, "config", "large_tick_only"), None), "tool configuration differs"),
        (_set((M2, "input", "bytes"), 1), "another input"),
        (_set((D2, "claim", "qv_net"), 9.0), "result line differs"),
        (_set((D2, "bootstrap"), {"resamples": 5}), "predicted bootstrap"),
        (_set(("day-2.summary.json", "bootstrap", "seed"), 3), "summary's bootstrap"),
        (_set((D2, "credit_ticks", "listing", "nasdaq"), 0.2), "credits differ"),
        (_set((D2, "listing_stocks", "nyse"), 0), "do not add up"),
        (_set((POOL, "per_day", 1, "qv_net"), 1.0), "read other figures"),
        (_set((POOL, "bootstrap", "unit"), "stock"), "kind, bootstrap or day"),
        (_set((POOL, "primary_variant"), "gross"), "pooled reduction's credits"),
        (_set((POOL, "primary_horizon_s"), 10), "horizon differs"),
        (_set((POOL, "stocks_by_day"), [50] * 4), "stocks per day differ"),
        (_set((HOST, "mode"), "synthetic"), "mode, days, seed"),
        (_set((HOST, "boot"), 200), "mode, days, seed"),
        (_set((HOST, "input_sha256_by_day"), ["00" * 32] * 5), "recorded sha256s"),
        (_set((POOL,), None), "finished without heldout.json"),
        (_set(("day-5.summary.json",), None), "finished without day-5.summary.json"),
    ],
)
def test_an_artifact_that_contradicts_the_log_or_the_prediction_is_a_finding(
    artifacts, clean, tmp_path, edit, text
):
    edit(artifacts)
    # the log keeps the run's own result lines, whatever the artifact was edited to say
    a = build(tmp_path, dispatch(tmp_path, "r1", artifacts, claims_from=clean))["attempts"][0]
    assert a["status"] == "finding", a
    assert any(text in f for f in a["findings"]), a["findings"]


def test_the_clean_fixture_has_no_finding_and_no_void(tmp_path, clean):
    d = Path(dispatch(tmp_path, "r1", clean).split("=")[1])
    log = hs.parse_log((d / "a" / "offload.log").read_text())
    assert hs.findings(log, clean) == [] and hs.rig_reasons(log) == []


def test_a_finished_job_without_a_days_lines_is_a_finding(tmp_path, artifacts):
    a = build(tmp_path, dispatch(tmp_path, "r1", artifacts, passed=(1, 2, 3, 4)))["attempts"][0]
    assert a["status"] == "finding"
    assert "day 5: the job finished without its head, input or checks line" in a["findings"]


# ------------------------------------------------- the scorer: attempts


def test_a_run_that_did_not_finish_and_says_nothing_is_no_result(tmp_path, artifacts):
    partial = {k: v for k, v in artifacts.items() if k.startswith("day-1.")}
    res = build(tmp_path, dispatch(tmp_path, "r1", partial, rc=124, ok=False, passed=(1,)))
    assert res["attempts"][0]["status"] == "no_result"
    assert res["outcome"]["status"] == "open"


def test_a_result_needs_both_a_zero_exit_and_the_ok_line(tmp_path, artifacts):
    """Each half alone, on a log and artifacts that are otherwise a clean result's."""
    res = build(tmp_path, dispatch(tmp_path, "r1", artifacts, rc=1, ok=True))
    a = res["attempts"][0]
    assert a["status"] == "no_result" and a["why"] == "rc 1"
    assert res["outcome"]["status"] == "open"
    res = build(tmp_path, dispatch(tmp_path, "r2", artifacts, rc=0, ok=False))
    a = res["attempts"][0]
    assert a["status"] == "no_result" and a["why"] == f"rc 0, no '{hs.JOB_OK}' line"
    assert res["outcome"]["status"] == "open"
    assert build(tmp_path, dispatch(tmp_path, "r3", artifacts))["attempts"][0]["status"] == "result"


def test_a_finding_beside_a_rig_reason_is_a_finding(tmp_path):
    """Day 3 fails its CRC twice (the rig) and day 4, whose checks passed, has handler
    anomalies (ours). The dispatch is a finding that also records the rig's reason, so
    the same again makes the claim undefined; as a void it would stay open."""
    art = make_artifacts(anomalies_on=4)
    partial = {k: v for k, v in art.items() if k.startswith("day-") and k[4] != "3"}
    kw = dict(rc=1, ok=False, passed=(1, 2, 4, 5), failed={3: "crc"})
    r1 = dispatch(tmp_path, "r1", partial, **kw)
    res = build(tmp_path, r1)
    a = res["attempts"][0]
    assert a["status"] == "finding"
    assert a["findings"] == ['day 4: 3 handler anomalies {"unknown_ref": 3}']
    assert a["void"] == ["day 3: input failed its crc check"]
    assert res["outcome"]["status"] == "open"
    o = build(tmp_path, r1, dispatch(tmp_path, "r2", partial, **kw))["outcome"]
    assert o["status"] == "undefined" and o["findings"] == a["findings"]


def test_a_repeated_finding_is_the_same_list_of_findings(tmp_path):
    """A dispatch's findings repeat only as a whole: [A] and then [A, B] is not a repeat,
    though A is in both. [A] a second time is."""
    art = make_artifacts(anomalies_on=4)
    a_only = ['day 4: 3 handler anomalies {"unknown_ref": 3}']
    r1 = dispatch(tmp_path, "r1", art)
    r2 = dispatch(tmp_path, "r2", art, rc=1, ok=False, extra="defect: pool rc=2 (D32)\n")
    res = build(tmp_path, r1, r2)
    assert res["attempts"][0]["findings"] == a_only
    assert res["attempts"][1]["findings"] == [*a_only, "job step failed: pool rc=2"]
    assert res["outcome"]["status"] == "open"
    o = build(tmp_path, r1, r2, dispatch(tmp_path, "r3", art))["outcome"]
    assert o["status"] == "undefined" and o["findings"] == a_only


def test_three_dispatches_without_a_result_are_not_measured(tmp_path, artifacts):
    specs = [dispatch(tmp_path, f"r{i}", rc=124, ok=False, passed=()) for i in range(3)]
    assert build(tmp_path, *specs)["outcome"]["status"] == "not measured"
    with pytest.raises(hs.ScoreError, match="at most 3"):
        build(tmp_path, *specs, dispatch(tmp_path, "r9", artifacts))


def test_a_day_that_fails_its_check_in_every_dispatch_makes_the_claim_undefined(tmp_path):
    kw = dict(rc=1, ok=False, passed=(1, 2, 3, 5), results=False)
    specs = [dispatch(tmp_path, f"r{i}", failed={4: "crc"}, **kw) for i in range(3)]
    o = build(tmp_path, *specs)["outcome"]
    assert o["status"] == "undefined" and "day 4 failed an integrity check in every" in o["why"]
    # in two of three only: not measured, the day did pass once
    specs[1] = dispatch(tmp_path, "q1", rc=124, ok=False, passed=(1, 2, 3, 4, 5), results=False)
    assert build(tmp_path, *specs)["outcome"]["status"] == "not measured"


def test_nothing_is_dispatched_after_a_result(tmp_path, artifacts):
    a, b = dispatch(tmp_path, "r1", artifacts), dispatch(tmp_path, "r2", artifacts)
    with pytest.raises(hs.ScoreError, match="after the result"):
        build(tmp_path, a, b)


def test_a_days_sha256_must_be_the_same_in_every_checked_dispatch(tmp_path, artifacts):
    partial = {k: v for k, v in artifacts.items() if k.startswith("day-1.")}
    other = ["ff" * 32, *SHAS[1:]]
    first = dispatch(tmp_path, "r1", partial, rc=124, ok=False, passed=(1,), shas=other)
    with pytest.raises(hs.ScoreError, match="day 1's sha256 differs"):
        build(tmp_path, first, dispatch(tmp_path, "r2", artifacts))
    # a fetch that failed its check may have logged a sha256 of damaged bytes: not compared
    first = dispatch(tmp_path, "r3", rc=1, ok=False, passed=(), failed={1: "crc"}, shas=other)
    assert (
        build(tmp_path, first, dispatch(tmp_path, "r4", artifacts))["outcome"]["status"] == "scored"
    )


def test_a_days_figures_must_be_the_same_in_every_dispatch_that_reports_it(tmp_path, artifacts):
    partial = copy.deepcopy({k: v for k, v in artifacts.items() if k.startswith("day-1.")})
    partial["day-1.json"]["claim"]["fills_front"] += 1
    first = dispatch(tmp_path, "r1", partial, rc=124, ok=False, passed=(1,))
    with pytest.raises(hs.ScoreError, match="day 1's figures differ"):
        build(tmp_path, first, dispatch(tmp_path, "r2", artifacts))


def differing(tmp_path, artifacts, what="figures"):
    partial = copy.deepcopy({k: v for k, v in artifacts.items() if k.startswith("day-1.")})
    kw = dict(rc=124, ok=False, passed=(1,))
    if what == "figures":
        partial["day-1.json"]["claim"]["fills_front"] += 1
    else:
        kw["shas"] = ["ff" * 32, *SHAS[1:]]
    return dispatch(tmp_path, "r1", partial, **kw), dispatch(tmp_path, "r2", artifacts)


@pytest.mark.parametrize(
    "what,where,status",
    [
        ("figures", "code", "not measured"),
        ("figures", "input", "undefined"),
        ("sha256", "code", "not measured"),
        ("sha256", "input", "undefined"),
    ],
)
def test_two_checked_dispatches_that_differ_are_scored_only_by_their_cause(
    tmp_path, artifacts, what, where, status
):
    r1, r2 = differing(tmp_path, artifacts, what)
    out = tmp_path / "out.json"
    res = hs.build(out, COMMIT, [r1, r2], [where, "an unseeded map order in the reduction"])
    o = res["outcome"]
    assert o["status"] == status and "claims" not in o and "report" not in o
    assert o.get("primary") == ("undefined" if status == "undefined" else None)
    assert f"day 1's {what} differ" in o["why"]
    assert o["cause"] == {"where": where, "words": "an unseeded map order in the reduction"}
    assert hs.check(out) == 0
    # the recorded cause is part of what check recomputes
    edited = json.loads(out.read_text())
    edited["outcome"]["cause"]["where"] = "input" if where == "code" else "code"
    out.write_text(json.dumps(edited))
    with pytest.raises(hs.ScoreError, match="outcome differs"):
        hs.check(out)


def test_a_cause_is_refused_where_nothing_differs_or_it_says_nothing(tmp_path, artifacts):
    clean_run = dispatch(tmp_path, "c1", artifacts)
    with pytest.raises(hs.ScoreError, match="no two checked dispatches differ"):
        hs.build(tmp_path / "o.json", COMMIT, [clean_run], ["code", "words"])
    r1, r2 = differing(tmp_path, artifacts)
    for cause in (["rig", "words"], ["code", " "], ["code"]):
        with pytest.raises(hs.ScoreError, match="--cause takes"):
            hs.build(tmp_path / "o.json", COMMIT, [r1, r2], cause)


def test_nothing_is_dispatched_after_two_checked_dispatches_differ(tmp_path, artifacts):
    r1, r2 = differing(tmp_path, artifacts)
    partial = {k: v for k, v in artifacts.items() if k.startswith("day-1.")}
    r2 = dispatch(tmp_path, "r2b", partial, rc=124, ok=False, passed=(1,))
    r3 = dispatch(tmp_path, "r3", artifacts)
    for cause in (None, ["code", "words"]):
        with pytest.raises(hs.ScoreError, match="dispatch after r2b, where day 1's figures differ"):
            hs.build(tmp_path / "o.json", COMMIT, [r1, r2, r3], cause)


def test_the_command_line_takes_the_cause(tmp_path, artifacts, capsys):
    r1, r2 = differing(tmp_path, artifacts)
    out = str(tmp_path / "o.json")
    assert hs.main(["build", out, "--commit", COMMIT, r1, r2]) == 2
    assert "Find the cause, then --cause" in capsys.readouterr().err
    assert hs.main(["build", out, "--commit", COMMIT, "--cause", "code", "the words", r1, r2]) == 0
    assert capsys.readouterr().out.strip() == "not measured"
    assert hs.main(["check", out]) == 0
    assert hs.main(["build", out, "--commit", COMMIT, "--cause", "code"]) == 2


def test_the_log_must_name_the_pinned_commit_and_carry_the_pin_line(tmp_path, artifacts):
    with pytest.raises(hs.ScoreError, match="log names commit"):
        build(tmp_path, dispatch(tmp_path, "r1", artifacts, commit=OTHER, pin=OTHER))
    with pytest.raises(hs.ScoreError, match="pin line names"):
        build(tmp_path, dispatch(tmp_path, "r2", artifacts, pin=OTHER))
    # a job the gate refused requested nothing and reads no day
    res = build(tmp_path, dispatch(tmp_path, "r3", rc=3, ok=False, pin=None))
    assert res["attempts"][0]["status"] == "no_result"
    assert "requested nothing" in res["attempts"][0]["why"]


def test_a_log_without_the_pin_line_that_reads_a_day_is_refused(tmp_path, artifacts):
    d = tmp_path / "r1" / "a"
    d.mkdir(parents=True)
    name, size = hs.DAYS[0][:2]
    (d / "offload.log").write_text(
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
        f"input: day 1 {name} {size} bytes sha256 {SHAS[0]} (D32)\n{hs.JOB_OK}\n--- rc=0\n"
    )
    with pytest.raises(hs.ScoreError, match="no pin line but reads a day"):
        build(tmp_path, f"r1={tmp_path / 'r1'}")


def test_a_preflight_or_calibration_log_is_never_a_result(tmp_path, artifacts):
    d = tmp_path / "r1" / "a"
    d.mkdir(parents=True)
    name, size, etag, lm = hs.DAYS[0]
    (d / "offload.log").write_text(
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
        f"head: day 1 {name} content-length {size} etag {etag} last-modified {lm} (D32)\n"
        "fillgrade_heldout preflight ok\n--- rc=0\n"
    )
    with pytest.raises(hs.ScoreError, match="no pin line"):
        build(tmp_path, f"r1={tmp_path / 'r1'}")
    (d / "offload.log").write_text(
        f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
        f"pin: commit {COMMIT} is the one {hs.PIN_TAG} names on the remote (D32)\n"
        f"input: day 1 12302019.NASDAQ_ITCH50.gz 3524013057 bytes sha256 {SHAS[0]} (D32)\n"
        f"{hs.JOB_OK}\n--- rc=0\n"
    )
    with pytest.raises(hs.ScoreError, match="names another file"):
        build(tmp_path, f"r1={tmp_path / 'r1'}")


def test_log_lines_that_contradict_each_other_are_refused():
    top = f"repo Savi-Swar/exchange-engine commit {COMMIT}\n"
    name, size, etag, lm = hs.DAYS[0]
    head = f"head: day 1 {name} content-length {size} etag {etag} last-modified {lm} (D32)\n"
    inp = f"input: day 1 {name} {size} bytes sha256 {SHAS[0]} (D32)\n"
    for text, why in (
        (head + head, "two head lines"),
        (inp * 3, "more than two fetches"),
        (
            "input: day 1 size and gzip CRC checked (D32)\ninput check failed: day 1 crc (D32)\n",
            "both",
        ),
        ('day 1 result: {"a": 1}\nday 1 result: {"a": 1}\n', "two result lines"),
        ("day 1 result: {nope}\n", "unreadable"),
        ("input check failed: day 6 crc (D32)\n", "names day 6"),
        (
            f"pin: commit {COMMIT} is the one {hs.PIN_TAG} names on the remote (D32)\n" * 2,
            "pin line",
        ),
    ):
        with pytest.raises(hs.ScoreError, match=why):
            hs.parse_log(top + text)
    two = hs.parse_log(top + inp + inp.replace(SHAS[0], SHAS[1]))
    assert two["days"]["1"]["inputs"][-1][2] == SHAS[1]  # fetched twice: the last was read


@pytest.mark.parametrize(
    "edit,why",
    [
        (lambda r: r["outcome"].update(primary="not held"), "outcome differs"),
        (lambda r: r["attempts"][0].update(status="void", void=["x"]), "as recorded"),
        (
            lambda r: r["attempts"][0]["artifacts"]["heldout.json"]["variants"]["listing"]["h60"][
                "qv"
            ]["ci95"].__setitem__(0, -1.0),
            "outcome differs",
        ),
        (
            lambda r: r["attempts"][0]["artifacts"]["day-3.meta.json"]["handler"].update(
                anomalies=2
            ),
            "as recorded",
        ),
        (lambda r: r["attempts"][0]["log"]["days"]["2"].update(check_failed="crc"), "as recorded"),
        (lambda r: r.update(prediction="x"), "not this prediction"),
    ],
)
def test_check_refuses_an_edited_result(tmp_path, artifacts, edit, why):
    build(tmp_path, dispatch(tmp_path, "r1", artifacts))
    res = json.loads((tmp_path / "out.json").read_text())
    edit(res)
    (tmp_path / "out.json").write_text(json.dumps(res))
    with pytest.raises(hs.ScoreError, match=why):
        hs.check(tmp_path / "out.json")


def test_the_command_line(tmp_path, artifacts, capsys):
    spec = dispatch(tmp_path, "r1", artifacts)
    assert hs.main(["build", str(tmp_path / "o.json"), "--commit", COMMIT, spec]) == 0
    assert capsys.readouterr().out.strip() == "scored, primary held"
    assert hs.main(["check", str(tmp_path / "o.json")]) == 0
    assert hs.main(["build", str(tmp_path / "o.json"), "--commit", OTHER, spec]) == 2
    assert hs.main(["nope"]) == 2


# ------------------------------------------------- constants: one statement, three places


def job_days():
    text = JOB.read_text()
    block = text[text.index("DAYS=(") : text.index(")\n", text.index("DAYS=("))]
    return [tuple(m) for m in re.findall(r"'([^|']+)\|(\d+)\|([^|']+)\|([^|']+)'", block)]


def test_the_job_and_the_scorer_name_the_same_five_files():
    assert job_days() == [(n, str(b), e, lm) for n, b, e, lm in hs.DAYS]
    assert len(hs.DAYS) == 5 and sum(b for _, b, _, _ in hs.DAYS) == 22_718_011_465
    assert all(re.fullmatch(r"\d{8}\.NASDAQ_ITCH50\.gz", n) for n, *_ in hs.DAYS)
    # D30's day and the unapproved sixth file are not among them
    names = {n for n, *_ in hs.DAYS}
    assert "12302019.NASDAQ_ITCH50.gz" not in names and "01302019.NASDAQ_ITCH50.gz" not in names
    assert "01302019" not in JOB.read_text()


def test_the_scorers_constants_are_the_reductions_and_the_jobs():
    assert hs.LISTING_CREDIT == hr.LISTING_CREDIT and hs.VARIANTS == hr.VARIANTS
    assert hs.PRIMARY == hr.PRIMARY_V and f"h{hr.PRIMARY_H}" == hs.H
    text = JOB.read_text()
    assert f'PIN_TAG="{hs.PIN_TAG}"' in text
    assert f'echo "{hs.JOB_OK}"' in text
    m = re.search(r"stocks=(\d+) per_stock=(\d+) boot=(\d+) seed=(\d+)", text)
    assert [int(x) for x in m.groups()] == [
        hs.STOCKS,
        hs.CONFIG["per_stock"],
        hs.BOOT_POOL["resamples"],
        hs.CONFIG["seed"],
    ]
    assert hs.BOOT_DAY["resamples"] == hs.BOOT_POOL["resamples"] == 10_000
    assert hs.MAX_ATTEMPTS == 3 and hs.HALF == 0.5 and hs.ESTIMATOR == "on_touch"
    # the reduction's margin is error - HALF x QV with the same HALF
    rows, ids = two_stocks()
    sums = hr.day_sums(rows, ids)
    p = hr.stats_from(hr.total([sums[s]["vec"] for s in sorted(sums)]))
    assert p["margin|on_touch|listing|60"] == pytest.approx(
        p["err|on_touch|listing|60"] - hs.HALF * p["qv|listing|60"]
    )


def prediction() -> str:
    return (REPO / hs.PREDICTION).read_text()


def flat(text: str) -> str:
    """The text with every run of white space as one space: a sentence may wrap."""
    return " ".join(text.split())


def test_the_predictions_table_is_the_scorers_five_files():
    rows = re.findall(
        r"^\| (\d) \| `([^`]+)` \| \w{3} (\d{4}-\d{2}-\d{2}) \| ([\d,]+) "
        r"\| `([^`]+)` \| ([^|]+) \|$",
        prediction(),
        re.M,
    )
    assert [(n, int(b.replace(",", "")), e, lm.strip()) for _, n, _, b, e, lm in rows] == hs.DAYS
    assert [int(k) for k, *_ in rows] == [1, 2, 3, 4, 5]
    # each file's name is its date, month first
    for _, name, date, *_ in rows:
        y, m, d = date.split("-")
        assert name == f"{m}{d}{y}.NASDAQ_ITCH50.gz"
    assert "22,718,011,465 bytes in all" in prediction()


def test_the_constants_restate_the_prediction():
    text = flat(prediction())
    for s in (
        hs.PIN_TAG,
        "10,000 resamples",
        "`random.Random(1)`",
        "At most 3 dispatches",
        "error − 0.5 × QV net",
        "exactly 50 large-tick stocks",
        "(5 of 5)",
        "its lower end is greater than 0",
        "1,000 seeded placement times per stock",
        "| Nasdaq | Q, G, S | $0.0015 | 0.15 |",
        "| NYSE | N | $0.0020 | 0.20 |",
        "| other exchanges | A, P, Z, V | $0.0020 | 0.20 |",
        "| any other code | | $0.0015 | 0.15 |",
        "$0.0015 on every fill",
        "$0.00305 on every fill",
        "offload -L -t 300",
        "scripts/fillgrade_heldout_job.sh --scored",
    ):
        assert s in text, s
    # the scored words: each outcome the scorer can give is defined in the text
    for word in ("**HELD", "**NOT HELD", "**UNDEFINED**", "**NOT MEASURED**"):
        assert word in text, word


def test_the_prediction_says_what_it_must():
    first = flat(prediction().split("\n\n")[1])
    text = flat(prediction())
    # the first paragraph: chosen after seen data, with the seen-day arithmetic
    assert "chosen after two seen days" in first
    assert "−0.0072 + c × 0.1841" in first and "+0.020" in first and "+0.030" in first
    for s in (
        "A third null closes the question on this data.",
        "completes with no void reason and no finding is the result",
        "exactly one more, which counts toward the three",
        "The cause is in the pinned code: **NOT MEASURED**, with no re-pin on these five days",
        "the claim is **UNDEFINED**",
        "Departures from the two earlier predictions, each named.",
        "any handler anomaly and no messages read were void reasons in the Nasdaq one",
        "offload's command cap of 340 and its job timeout of 350",
        "in all 9 rows, and the simulated one in 6 of the 9",
        "other than Supplemental Orders or Designated Retail Orders",
        "net of Nasdaq's add rebate",
        "full-text search",
        "not from an index of every filing",
        "Two gaps",
        "SR-NASDAQ-2018-001",
        "SR-NASDAQ-2019-036",
        "SR-NASDAQ-2020-041",
        "about 35%",
        "a rule that fills more often is credited more",
        "QV net = QV gross + the credit term",
        "Spare day: none",
        "A void is for the rig",
        "not the NBBO",
        "statement day",
        "month ends",
        "seven years old",
    ):
        assert s in text, s
    assert "01302019" not in text  # the unapproved sixth file is not named as an input
    assert "top tier" not in text
    assert hs.CAUSES == {"code": "not measured", "input": "undefined"}
    assert prediction().count("\n## Results\n") == 1


# The prediction as first pushed (3416b4f): every later version must begin with these bytes.
PUSHED_BYTES = 23269
PUSHED_SHA256 = "ec8e122d00df1f4060cee6d1c85146616d3cee142ea990ccf80bf5d79b99c8b0"
CALIBRATION = REPO / "bench/results/fill-grade-heldout-calibration-20261231.json"


def test_the_prediction_still_begins_with_the_text_first_pushed():
    data = (REPO / hs.PREDICTION).read_bytes()
    assert hashlib.sha256(data[:PUSHED_BYTES]).hexdigest() == PUSHED_SHA256
    assert data[PUSHED_BYTES:].startswith(b"\n## Addendum, 2026-12-31 (before the pin;")


def down4(x: float) -> str:
    return f"{math.floor(x * 1e4) / 1e4:.4f}".replace("-", "\u2212")


def test_the_addendum_restates_the_committed_calibration_run():
    cal = json.loads(CALIBRATION.read_text())
    text = flat((REPO / hs.PREDICTION).read_bytes()[PUSHED_BYTES:].decode())
    job = JOB.read_text()
    # the seen day's file, and nothing else
    assert cal["mode"] == "calibrate" and cal["rc"] == 0
    assert cal["input"]["name"] == "12302019.NASDAQ_ITCH50.gz"
    assert f"SEEN_SHA256={cal['input']['sha256']}\n" in job and cal["input"]["sha256"] in text
    assert cal["host"]["input_sha256_by_day"] == [cal["input"]["sha256"]]
    assert cal["meta"]["config"] == hs.CONFIG and cal["meta"]["handler"]["anomalies"] == 0
    # the fetch rule the body froze: ranged only at 1.5 times the probe's rate or better
    r = cal["ranged_fetch"]
    assert r["ratio_to_probe"] == r["bytes_per_s"] / cal["probe"]["bytes_per_s"]
    assert not r["refused"] and r["ratio_to_probe"] < 1.5
    assert "\nSCORED_FETCH=single\n" in job and "**Fetch method: one connection per file,**" in text
    assert f"{r['ratio_to_probe']:.2f} of the probe's rate" in text
    # every figure the addendum prints of the seen day is the file's, rounded down
    v = cal["pool"]["variants"]

    def iv(o):
        return f"{down4(o['value'])} [{down4(o['ci95'][0])}, {down4(o['ci95'][1])}]"

    ot = v["listing"]["h60"]["estimators"]["on_touch"]
    for s in (
        f"QV net {iv(v['listing']['h60']['qv'])}",
        f"QV gross {iv(v['gross']['h60']['qv'])}",
        f"the credit term {iv(v['listing']['credit_term'])}",
        f"net error {iv(ot['pnl_error'])}",
        f"less 0.5 × QV net {iv(ot['pnl_error_minus_half_qv'])}",
        f"flat 0.15, QV {iv(v['flat15']['h60']['qv'])}",
        f"flat 0.305, QV {iv(v['flat305']['h60']['qv'])}",
        f"{cal['meta']['heldout']['eligible']:,} stocks were eligible",
        f"{cal['meta']['heldout']['eligible_large_tick']:,} of them large-tick",
        f"{cal['meta']['handler']['messages']:,} messages",
        "{nasdaq} Nasdaq, {nyse} NYSE, {other} other, {fallback} on the fallback".format(
            **cal["listing_stocks"]
        ),
    ):
        assert s in text, s
    assert cal["pool"]["stocks_by_day"] == [50] and cal["pool"]["days"] == 1
    # the committed file holds no per-stock shape (the reduction's own check)
    hr.public(cal["pool"], set())
    hr.public(cal["meta"], set())


def test_the_job_prints_the_lines_the_scorer_reads():
    text = JOB.read_text()
    name, size, etag, lm = hs.DAYS[0]
    for line, rx in (
        (
            f"head: day 1 {name} content-length {size} etag {etag} last-modified {lm} (D32)",
            hs.HEAD_LINE,
        ),
        (f"input: day 1 {name} {size} bytes sha256 {SHAS[0]} (D32)", hs.SHA_LINE),
        ("input: day 1 size and gzip CRC checked (D32)", hs.CHECKS_PASSED),
        ("input check failed: day 1 crc (D32)", hs.CHECK_FAILED),
        ("input check failed: day 1 head (D32)", hs.CHECK_FAILED),
        ("defect: day 1 tool rc=1 (D32)", hs.DEFECT),
        (f"pin: commit {COMMIT} is the one {hs.PIN_TAG} names on the remote (D32)", hs.PIN_LINE),
    ):
        assert rx.match(line), line
    for piece in (
        'echo "head: day $k $name content-length $len etag $e last-modified $lm (D32)"',
        'echo "input: day $k $name $got bytes sha256 $sha (D32)"',
        '((rc == 0 || rc == 12)) && echo "input: day $k size and gzip CRC checked (D32)"',
        'echo "input check failed: day $k $why (D32)"',
        'echo "input check failed: day $k head (D32)"',
        'echo "defect: day $k tool rc=$rc (D32)"',
        'echo "defect: day $k reduce rc=$rc (D32)"',
        'echo "pin: commit $head is the one $PIN_TAG names on the remote (D32)"',
        f'echo "{hs.RANGE_REFUSED}',
    ):
        assert piece in text, piece


# ------------------------------------------------- the job, with stub commands


def stubs(tmp_path, tag_line="", head_commit=COMMIT, heads=None, free_kb=89_481_188):
    """sudo, cmake, df, git and curl stubbed. Every stub appends its arguments to
    calls.txt. git answers rev-parse and ls-remote; curl answers a HEAD (-I) with the
    table's headers for the file named, and fails any other request."""
    stub = tmp_path / "stub"
    stub.mkdir(parents=True)
    calls = tmp_path / "calls.txt"
    rec = f'echo "$(basename "$0") $*" >> "{calls}"\n'
    (stub / "sudo").write_text("#!/bin/sh\n" + rec + "exit 0\n")
    (stub / "cmake").write_text("#!/bin/sh\n" + rec + "exit 0\n")
    (stub / "df").write_text(
        "#!/bin/sh\necho 'Filesystem 1024-blocks Used Available Capacity Mounted'\n"
        f"echo 'stub 999999999 1 {free_kb} 1% /'\n"
    )
    (stub / "git").write_text(
        "#!/bin/sh\n" + rec + 'case "$1" in\n'
        f"  rev-parse) echo {head_commit} ;;\n"
        f"  ls-remote) printf '%s' '{tag_line}' ;;\n"
        "  *) exit 1 ;;\nesac\n"
    )
    cases = ""
    for name, size, etag, lm in hs.DAYS:
        h = (heads or {}).get(name, (size, etag, lm))
        cases += (
            f"  *{name}*) printf 'HTTP/2 200\\r\\ncontent-length: {h[0]}\\r\\n"
            f"etag: {h[1]}\\r\\nlast-modified: {h[2]}\\r\\n'; exit 0 ;;\n"
        )
    (stub / "curl").write_text(
        "#!/bin/sh\n"
        + rec
        + 'case " $* " in *" -sSfIL "*)\n  case "$*" in\n'
        + cases
        + "  esac ;;\nesac\nexit 22\n"
    )
    for f in stub.iterdir():
        f.chmod(0o755)
    return stub, calls


def run_job(tmp_path, args, cwd=REPO, **kw):
    stub, calls = stubs(tmp_path, **kw)
    out = tmp_path / "out"
    out.mkdir()
    rt = tmp_path / "rt"
    rt.mkdir()
    env = dict(os.environ, PATH=f"{stub}:{os.environ['PATH']}", OUT=str(out), RUNNER_TEMP=str(rt))
    r = subprocess.run(
        ["bash", str(JOB), *args], cwd=cwd, env=env, capture_output=True, text=True, timeout=300
    )
    return r, (calls.read_text().splitlines() if calls.exists() else []), out, rt


def peeled(commit):
    return f"{commit}\trefs/tags/{hs.PIN_TAG}^{{}}\n"


@pytest.mark.parametrize(
    "tag_line,why",
    [
        ("", "no annotated tag"),  # no tag, or a lightweight one: no peeled line
        (peeled(OTHER), "is not the one"),
        ("not-a-commit\trefs/tags/x^{}\n", "no annotated tag"),
    ],
)
def test_the_scored_mode_requests_nothing_unless_it_runs_the_pinned_commit(tmp_path, tag_line, why):
    r, calls, out, rt = run_job(tmp_path, ["--scored"], tag_line=tag_line)
    assert r.returncode == 3, r.stdout + r.stderr
    assert why in r.stdout and "refused (D32)" in r.stdout
    assert r.stdout.strip().splitlines()[-1] == "fillgrade_heldout: nothing requested"
    # no curl at all (not even a HEAD), nothing installed or built, nothing written
    assert [c.split()[0] for c in calls] == ["git", "git"]
    assert calls[1].startswith(
        f"git ls-remote https://github.com/Savi-Swar/exchange-engine refs/tags/{hs.PIN_TAG}^{{}}"
    )
    assert list(out.iterdir()) == [] and list(rt.iterdir()) == []
    assert "pin: commit" not in r.stdout


def test_the_pin_gate_passes_only_on_the_tags_own_commit_and_then_checks_every_head_first(tmp_path):
    r, calls, out, rt = run_job(tmp_path, ["--scored"], tag_line=peeled(COMMIT))
    assert f"pin: commit {COMMIT} is the one {hs.PIN_TAG} names on the remote (D32)" in r.stdout
    log = hs.parse_log(f"repo x commit {COMMIT}\n" + r.stdout)
    assert log["pin"] == COMMIT and hs.rig_reasons(log) == []
    assert all("head" in log["days"][str(k)] for k in range(1, 6))
    curls = [c for c in calls if c.startswith("curl ")]
    # five HEADs, then the first body request (which the stub fails): no GET before the HEADs
    assert all(" -sSfIL " in c for c in curls[:5]) and len(curls) > 5
    assert " -sSfIL " not in curls[5] and hs.DAYS[0][0] in curls[5]
    assert r.returncode == 1 and "fillgrade_heldout incomplete" in r.stdout
    assert hs.JOB_OK not in r.stdout
    assert list(rt.iterdir()) == []  # the work directory is gone


@pytest.mark.parametrize("field", ["size", "etag", "last-modified"])
def test_a_head_that_differs_stops_the_scored_job_before_any_body_request(tmp_path, field):
    name, size, etag, lm = hs.DAYS[2]
    changed = {
        "size": (size + 1, etag, lm),
        "etag": (size, '"changed"', lm),
        "last-modified": (size, etag, "Sun, 01 Sep 2019 04:25:46 GMT"),
    }[field]
    r, calls, out, rt = run_job(
        tmp_path, ["--scored"], tag_line=peeled(COMMIT), heads={name: changed}
    )
    assert r.returncode == 1
    assert "input check failed: day 3 head (D32)" in r.stdout
    assert "no file's body requested" in r.stdout
    curls = [c for c in calls if c.startswith("curl ")]
    assert len(curls) == 5 and all(" -sSfIL " in c for c in curls)
    log = hs.parse_log(f"repo x commit {COMMIT}\n" + r.stdout)
    assert hs.rig_reasons(log) == [
        "day 3: the server's size, ETag or Last-Modified differs from the table",
        "day 3: input failed its head check",
    ]


@pytest.mark.parametrize(
    "args", [["--scored", "--boot", "5"], ["--boot", "5", "--scored"], ["--scored", "--scored"]]
)
def test_the_scored_mode_takes_no_option(tmp_path, args):
    r, calls, out, rt = run_job(tmp_path, args, tag_line=peeled(COMMIT))
    assert r.returncode == 2 and "takes no option" in r.stdout
    assert calls == []


def test_the_preflight_makes_five_heads_and_no_other_request(tmp_path):
    r, calls, out, rt = run_job(tmp_path, ["--preflight"])
    assert r.returncode == 0, r.stdout + r.stderr
    lines = r.stdout.strip().splitlines()
    assert lines[-1] == "fillgrade_heldout preflight ok"
    assert "preflight: the pin gate refused" in lines
    curls = [c for c in calls if c.startswith("curl ")]
    assert len(curls) == 5 and all(" -sSfIL " in c for c in curls)
    assert hs.JOB_OK not in lines and list(out.iterdir()) == []


def test_the_preflight_stops_on_a_changed_file_or_a_full_disk(tmp_path):
    name, size, etag, lm = hs.DAYS[4]
    r, calls, *_ = run_job(tmp_path / "a", ["--preflight"], heads={name: (size - 1, etag, lm)})
    assert r.returncode == 1 and "preflight ok" not in r.stdout
    assert "input check failed: day 5 head (D32)" in r.stdout
    r, calls, *_ = run_job(tmp_path / "b", ["--preflight"], free_kb=5_000_000)
    assert r.returncode == 1 and "disk:" in r.stdout and "preflight ok" not in r.stdout


def test_a_mode_is_required_and_unknown_arguments_stop(tmp_path):
    r, calls, *_ = run_job(tmp_path / "a", [])
    assert r.returncode == 2 and calls == []
    r, calls, *_ = run_job(tmp_path / "b", ["--scored-ish"])
    assert r.returncode == 2 and calls == []
    r, calls, *_ = run_job(tmp_path / "c", ["--calibrate", "--days", "2"])
    assert r.returncode == 2 and calls == []


# ------------------------------------------------- the job's fetch functions


def job_functions(*names):
    """The named top-level functions of the job script, as text (a one-line function or
    a block that ends at the first line that is just a closing brace)."""
    lines = JOB.read_text().splitlines()
    out = []
    for name in names:
        i = next(k for k, ln in enumerate(lines) if ln.startswith(f"{name}() {{"))
        if lines[i].rstrip().endswith("}"):
            out.append(lines[i])
            continue
        j = next(k for k in range(i, len(lines)) if lines[k] == "}")
        out += lines[i : j + 1]
    return "\n".join(out)


RANGED_CURL = r"""#!/bin/sh
# a stand-in for curl: serves byte ranges of $SRC; the range whose start is $REFUSE_AT
# answers $REFUSE_CODE instead of 206
echo "curl $*" >> "$CALLS"
out="" range=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out=$2; shift 2 ;;
    -r) range=$2; shift 2 ;;
    -w) shift 2 ;;
    *) shift ;;
  esac
done
if [ -z "$range" ]; then cp "$SRC" "$out"; exit 0; fi
a=${range%-*} b=${range#*-}
if [ "$a" = "${REFUSE_AT:-none}" ]; then printf '%s' "${REFUSE_CODE:-429}"; exit 0; fi
dd if="$SRC" of="$out" bs=1 skip="$a" count=$((b - a + 1)) 2>/dev/null
printf 206
"""


def run_fetch(tmp_path, size, **env):
    src = tmp_path / "src.bin"
    src.write_bytes(bytes((i * 37 + 11) % 251 for i in range(size)))
    stub = tmp_path / "stub"
    stub.mkdir()
    (stub / "curl").write_text(RANGED_CURL)
    (stub / "curl").chmod(0o755)
    script = (
        "RANGES=4\nfetch_method=ranged\n"
        + job_functions("file_bytes", "fetch_single", "fetch_ranged", "fetch")
        + f'\nfetch 1 http://x/f "{tmp_path}/got.bin" {size} || echo FETCH-FAILED\n'
        f'echo "method now $fetch_method"\n'
        f'fetch 2 http://x/f "{tmp_path}/got2.bin" {size} || echo FETCH-FAILED\n'
        f'ls "{tmp_path}"\n'
    )
    e = dict(
        os.environ,
        PATH=f"{stub}:{os.environ['PATH']}",
        SRC=str(src),
        CALLS=str(tmp_path / "calls.txt"),
    )
    e.update({k: str(v) for k, v in env.items()})
    r = subprocess.run(["bash", "-c", script], env=e, capture_output=True, text=True, timeout=60)
    return r, src, (tmp_path / "calls.txt").read_text().splitlines()


@pytest.mark.parametrize("size", [4000, 4001, 4003, 7])
def test_four_ranges_cover_the_file_exactly_and_join_to_its_bytes(tmp_path, size):
    r, src, calls = run_fetch(tmp_path, size)
    assert r.returncode == 0 and "FETCH-FAILED" not in r.stdout, r.stdout + r.stderr
    assert (tmp_path / "got.bin").read_bytes() == src.read_bytes()
    assert (tmp_path / "got2.bin").read_bytes() == src.read_bytes()
    first = [c for c in calls[:4]]
    ranges = sorted(tuple(map(int, re.search(r"-r (\d+)-(\d+)", c).groups())) for c in first)
    assert len(ranges) == 4 and ranges[0][0] == 0 and ranges[-1][1] == size - 1
    assert all(ranges[i][1] + 1 == ranges[i + 1][0] for i in range(3))  # no gap, no overlap
    assert "method now ranged" in r.stdout
    assert f"fetch: day 1 ranged, {size} bytes in" in r.stdout
    assert not [p for p in os.listdir(tmp_path) if ".part" in p or ".code" in p]
    assert not any("--retry" in c for c in calls)  # a range is never retried


@pytest.mark.parametrize("code", ["429", "503", "200", "403"])
def test_a_refused_range_falls_back_to_one_connection_for_good(tmp_path, code):
    r, src, calls = run_fetch(tmp_path, 4000, REFUSE_AT=2000, REFUSE_CODE=code)
    assert "FETCH-FAILED" not in r.stdout, r.stdout + r.stderr
    assert (tmp_path / "got.bin").read_bytes() == src.read_bytes()
    assert (tmp_path / "got2.bin").read_bytes() == src.read_bytes()
    assert hs.RANGE_REFUSED in r.stdout and code in r.stdout and "no parallel retry" in r.stdout
    assert "method now single" in r.stdout
    assert "fetch: day 1 single after a refused ranged fetch" in r.stdout
    assert "fetch: day 2 single," in r.stdout
    ranged = [c for c in calls if " -r " in c]
    assert len(ranged) == 4  # the one attempt; no range is asked for again, on any file
    assert len(calls) == 6 and all(" -r " not in c for c in calls[4:])
    assert not [p for p in os.listdir(tmp_path) if ".part" in p or ".code" in p]
    assert hs.parse_log(f"repo x commit {COMMIT}\n" + r.stdout)["range_refused"] is True


# ------------------------------------------------- the job's day ladder, with stubs

LADDER_TOOL = r"""#!/bin/sh
# a stand-in for itch_fillgrade. What it does with an input file is the next word of that
# file's plan ($CTL/NAME.tool, one word a call; no word left means ok):
#   ok       writes the day's orders, identities and counts
#   gzip     the tool's message for a damaged stream, exit 1
#   rc1      another failure, exit 1
#   badmeta  as ok, but the counts say the run was not --large-tick-only
# It also records which input files, and which per-order files, exist when it is called.
echo "tool $*" >> "$CALLS"
in=$1
shift
echo "held $(ls "$(dirname "$in")" | tr '\n' ' ')" >> "$CALLS"
orders="" ids="" json=""
while [ $# -gt 0 ]; do
  case "$1" in
    --orders) orders=$2; shift 2 ;;
    --stock-ids) ids=$2; shift 2 ;;
    --json) json=$2; shift 2 ;;
    *) shift ;;
  esac
done
echo "rows $(ls "$(dirname "$orders")" | grep '[.]csv$' | tr '\n' ' ')" >> "$CALLS"
name=$(basename "$in")
n=$(($(cat "$CTL/$name.tool.n" 2>/dev/null || echo 0) + 1))
echo "$n" > "$CTL/$name.tool.n"
step=$(sed -n "${n}p" "$CTL/$name.tool" 2>/dev/null)
# a tool that fails has already written rows
cp "$CTL/$name.orders.csv" "$orders" && cp "$CTL/$name.ids.csv" "$ids"
case "${step:-ok}" in
  gzip) echo "itch_fillgrade: gzip stream is damaged"; exit 1 ;;
  rc1) echo "itch_fillgrade: cannot go on"; exit 1 ;;
  badmeta) cp "$CTL/$name.badmeta.json" "$json" ;;
  *) cp "$CTL/$name.meta.json" "$json" ;;
esac
"""

LADDER_CURL = r"""#!/bin/sh
# a stand-in for curl. A HEAD (-sSfIL) answers the headers in $CTL/NAME.head. Any other
# request is a body: the next word of $CTL/NAME.fetch (no word left means ok) says whether
# the whole body arrives or one byte less.
echo "curl $*" >> "$CALLS"
out="" url="" head=0
while [ $# -gt 0 ]; do
  case "$1" in
    -sSfIL) head=1; shift ;;
    -o) out=$2; shift 2 ;;
    --retry) shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
name=${url##*/}
[ -f "$CTL/$name.body" ] || exit 22
if [ "$head" = 1 ]; then cat "$CTL/$name.head"; exit 0; fi
n=$(($(cat "$CTL/$name.fetch.n" 2>/dev/null || echo 0) + 1))
echo "$n" > "$CTL/$name.fetch.n"
step=$(sed -n "${n}p" "$CTL/$name.fetch" 2>/dev/null)
size=$(wc -c < "$CTL/$name.body" | tr -d ' ')
case "${step:-ok}" in
  short) head -c $((size - 1)) "$CTL/$name.body" > "$out" ;;
  *) cp "$CTL/$name.body" "$out" ;;
esac
"""


def ladder_size(k: int) -> int:
    return 4000 + k


def ladder_body(k: int) -> bytes:
    return bytes((i * 31 + 7 * k) % 251 for i in range(ladder_size(k)))


def run_ladder(tmp_path, tool=None, fetch=None):
    """The job itself, --scored, on the pinned commit, with stand-ins for curl and the
    tool. `tool` and `fetch` map a day to the plan its file follows (see the stubs).

    The script run is the job's text with one thing replaced: each row of its table gets
    a size of about 4 KB in place of the real file's, so a body can be served. The names,
    the ETags, the dates and every line of code are the job's own."""
    stub, calls = stubs(tmp_path, tag_line=peeled(COMMIT))
    ctl = tmp_path / "ctl"
    ctl.mkdir()
    cwd = tmp_path / "repo"
    (cwd / "build" / "src" / "itch").mkdir(parents=True)
    (cwd / "scripts").mkdir()
    text = JOB.read_text()
    for k, (name, size, etag, lm) in enumerate(hs.DAYS, 1):
        assert text.count(f"'{name}|{size}|") == 1
        text = text.replace(f"'{name}|{size}|", f"'{name}|{ladder_size(k)}|")
        (ctl / f"{name}.body").write_bytes(ladder_body(k))
        (ctl / f"{name}.head").write_text(
            f"HTTP/2 200\r\ncontent-length: {ladder_size(k)}\r\netag: {etag}\r\n"
            f"last-modified: {lm}\r\n"
        )
        rows, ids = day_rows(k, stocks=4)
        with open(ctl / f"{name}.orders.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
        write_ids(ctl / f"{name}.ids.csv", [(r, s, c) for r, (s, c) in ids.items()])
        m = meta(rows, k)
        (ctl / f"{name}.meta.json").write_text(json.dumps(m))
        del m["config"]["large_tick_only"]
        (ctl / f"{name}.badmeta.json").write_text(json.dumps(m))
        for kind, plans in (("tool", tool), ("fetch", fetch)):
            (ctl / f"{name}.{kind}").write_text("".join(f"{w}\n" for w in (plans or {}).get(k, [])))
    (cwd / "scripts" / JOB.name).write_text(text)
    for py in ("fillgrade_heldout_reduce.py", "fillgrade_summarize.py"):
        (cwd / "scripts" / py).symlink_to(REPO / "scripts" / py)
    (stub / "curl").write_text(LADDER_CURL)
    (cwd / "build" / "src" / "itch" / "itch_fillgrade").write_text(LADDER_TOOL)
    (cwd / "build" / "src" / "itch" / "itch_fillgrade").chmod(0o755)
    out, rt = tmp_path / "out", tmp_path / "rt"
    out.mkdir()
    rt.mkdir()
    env = dict(
        os.environ,
        PATH=f"{stub}:{os.environ['PATH']}",
        OUT=str(out),
        RUNNER_TEMP=str(rt),
        CTL=str(ctl),
        CALLS=str(calls),
    )
    r = subprocess.run(
        ["bash", f"scripts/{JOB.name}", "--scored"],
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )
    lines = r.stdout.splitlines()
    seen = calls.read_text().splitlines()
    per_day = {
        k: {
            "bodies": sum(1 for c in seen if c.startswith("curl ") and name in c and " -o " in c),
            "tool": sum(1 for c in seen if c.startswith("tool ") and name in c),
        }
        for k, (name, *_) in enumerate(hs.DAYS, 1)
    }
    # whenever the tool runs, the one input file on the runner is the one it reads: an
    # earlier day's file, read or refused, is gone before the next is fetched
    # and no per-order or identity file of an earlier run of the tool, failed or not
    for i, call in enumerate(seen):
        if call.startswith("tool "):
            assert seen[i + 1].split() == ["held", Path(call.split()[1]).name]
            assert seen[i + 2].split() == ["rows"]
    log = hs.parse_log(f"repo x commit {COMMIT}\n" + r.stdout)
    return r, lines, log, per_day, out, rt


def ladder_sha(k: int) -> str:
    return hashlib.sha256(ladder_body(k)).hexdigest()


def sha_line(k: int) -> str:
    return f"input: day {k} {hs.DAYS[k - 1][0]} {ladder_size(k)} bytes sha256 {ladder_sha(k)} (D32)"


def test_the_ladder_fetches_a_bad_file_once_more_and_then_reads_it(tmp_path):
    """Day 2's stream fails in the tool once; day 4 arrives a byte short once. Both are
    fetched again, pass every check on the second fetch, and the job finishes."""
    r, lines, log, per_day, out, rt = run_ladder(
        tmp_path, tool={2: ["gzip", "ok"]}, fetch={4: ["short", "ok"]}
    )
    assert r.returncode == 0 and lines[-1] == hs.JOB_OK, r.stdout + r.stderr
    assert log["pin"] == COMMIT and log["defects"] == []
    for k in range(1, 6):
        d = log["days"][str(k)]
        day_file = json.loads((out / f"day-{k}.json").read_text())
        assert d["checks_passed"] is True and "check_failed" not in d
        assert d["claim"] == day_file["claim"] and d["claim"]["day"] == k
        # the sha256 line is the sha256 of the bytes served, once per fetch that had the size
        assert lines.count(sha_line(k)) == (2 if k == 2 else 1)
        assert d["inputs"][-1] == [hs.DAYS[k - 1][0], str(ladder_size(k)), ladder_sha(k)]
    assert per_day == {
        1: {"bodies": 1, "tool": 1},
        2: {"bodies": 2, "tool": 2},
        3: {"bodies": 1, "tool": 1},
        4: {"bodies": 2, "tool": 1},
        5: {"bodies": 1, "tool": 1},
    }
    assert "input: day 2 failed its gzip CRC or length check (fetch 1 of 2)" in lines
    short = f"input: day 4 has {ladder_size(4) - 1} bytes, expected {ladder_size(4)}"
    assert f"{short} (fetch 1 of 2)" in lines
    assert not [ln for ln in lines if "(fetch 2 of 2)" in ln or "check failed" in ln]
    # the host file's row per day is the sha256 of the fetch the tool read
    host = json.loads((out / "heldout-host.json").read_text())
    assert host["input_sha256_by_day"] == [ladder_sha(k) for k in range(1, 6)]
    assert host["mode"] == "scored" and host["fetch_method_at_end"] == "single"
    assert json.loads((out / "heldout.json").read_text())["days"] == 5
    assert sorted(p.name for p in out.iterdir()) == sorted(
        [f.format(k=k) for k in range(1, 6) for f in hs.DAY_FILES] + list(hs.POOL_FILES)
    )
    assert list(rt.iterdir()) == []


def test_the_ladder_prints_each_failure_and_goes_on_to_the_next_day(tmp_path):
    """Day 1 a byte short on both fetches; day 2 the tool fails with no stream error; day 3
    a damaged stream on both fetches; day 4 the reduction refuses the tool's counts; day 5
    is clean, and is run and reduced after all four."""
    r, lines, log, per_day, out, rt = run_ladder(
        tmp_path,
        tool={2: ["rc1"], 3: ["gzip", "gzip"], 4: ["badmeta"]},
        fetch={1: ["short", "short"]},
    )
    assert r.returncode == 1 and hs.JOB_OK not in lines, r.stdout + r.stderr
    assert lines[-1] == "fillgrade_heldout incomplete: no result for day(s) 1 2 3 4"
    days = log["days"]
    # day 1: the size, twice; a void line; no sha256 line, the tool never ran
    short = f"input: day 1 has {ladder_size(1) - 1} bytes, expected {ladder_size(1)}"
    assert f"{short} (fetch 1 of 2)" in lines and f"{short} (fetch 2 of 2)" in lines
    assert "input check failed: day 1 size (D32)" in lines
    assert days["1"].get("check_failed") == "size" and "inputs" not in days["1"]
    assert per_day[1] == {"bodies": 2, "tool": 0}
    # day 2: a defect line, no checks line (the stream's end was not reached), no void
    # line, and no second fetch
    assert "defect: day 2 tool rc=1 (D32)" in lines and lines.count(sha_line(2)) == 1
    assert "checks_passed" not in days["2"] and "check_failed" not in days["2"]
    assert per_day[2] == {"bodies": 1, "tool": 1}
    # day 3: the stream, twice; a void line
    for n in (1, 2):
        assert f"input: day 3 failed its gzip CRC or length check (fetch {n} of 2)" in lines
    assert "input check failed: day 3 crc (D32)" in lines and lines.count(sha_line(3)) == 2
    assert days["3"].get("check_failed") == "crc" and "checks_passed" not in days["3"]
    assert per_day[3] == {"bodies": 2, "tool": 2}
    # day 4: the tool read the stream to its end, so the checks line stands beside the defect
    assert "defect: day 4 reduce rc=2 (D32)" in lines
    assert days["4"].get("checks_passed") is True and "claim" not in days["4"]
    assert per_day[4] == {"bodies": 1, "tool": 1}
    assert log["defects"] == ["day 2 tool rc=1", "day 4 reduce rc=2"]
    # day 5 ran after all of that
    assert days["5"].get("checks_passed") is True and days["5"]["claim"]["day"] == 5
    assert lines.count(sha_line(5)) == 1 and per_day[5] == {"bodies": 1, "tool": 1}
    assert [k for k in days if "claim" in days[k]] == ["5"]
    # nothing pooled, nothing per stock uploaded, the work directory gone
    names = sorted(p.name for p in out.iterdir())
    assert names == ["day-4.meta.json", "day-5.json", "day-5.meta.json", "day-5.summary.json"]
    assert list(rt.iterdir()) == []


def test_the_ladders_void_line_names_the_check_the_second_fetch_failed(tmp_path):
    """The second fetch goes through the same checks as the first, and the void line
    carries the one it failed: day 1 a damaged stream and then a short file, day 2 the
    other way round."""
    r, lines, log, per_day, out, rt = run_ladder(
        tmp_path, tool={1: ["gzip"], 2: ["gzip"]}, fetch={1: ["ok", "short"], 2: ["short", "ok"]}
    )
    assert r.returncode == 1, r.stdout + r.stderr
    assert lines[-1] == "fillgrade_heldout incomplete: no result for day(s) 1 2"
    assert "input: day 1 failed its gzip CRC or length check (fetch 1 of 2)" in lines
    assert f"input: day 1 has {ladder_size(1) - 1} bytes, expected 4001 (fetch 2 of 2)" in lines
    assert "input check failed: day 1 size (D32)" in lines
    assert f"input: day 2 has {ladder_size(2) - 1} bytes, expected 4002 (fetch 1 of 2)" in lines
    assert "input: day 2 failed its gzip CRC or length check (fetch 2 of 2)" in lines
    assert "input check failed: day 2 crc (D32)" in lines
    assert {k: d.get("check_failed") for k, d in log["days"].items() if "check_failed" in d} == {
        "1": "size",
        "2": "crc",
    }
    assert per_day[1] == {"bodies": 2, "tool": 1} and per_day[2] == {"bodies": 2, "tool": 1}
    assert lines.count(sha_line(1)) == 1 and lines.count(sha_line(2)) == 1
    assert [k for k in log["days"] if "claim" in log["days"][k]] == ["3", "4", "5"]
    assert not (out / "heldout.json").exists() and list(rt.iterdir()) == []


# ------------------------------------------------- a synthetic run, end to end


def fillgrade_bin() -> Path:
    env = os.environ.get("EXCHANGE_ITCH_FILLGRADE")
    for c in ([Path(env)] if env else []) + [REPO / "build" / "src" / "itch" / "itch_fillgrade"]:
        if c.is_file() and os.access(c, os.X_OK):
            return c
    pytest.skip("itch_fillgrade not built (set EXCHANGE_ITCH_FILLGRADE or build into ./build)")


SYNTH = ["--synthetic", "120000", "--days", "3", "--synth-stocks", "40"]
SYNTH += ["--stocks", "8", "--per-stock", "30", "--boot", "40"]
PUBLIC_FILES = sorted(
    [f"day-{k}.{s}" for k in (1, 2, 3) for s in ("meta.json", "json", "summary.json")]
    + ["heldout.json", "heldout-host.json"]
)


@pytest.fixture(scope="module")
def synthetic_run(tmp_path_factory):
    """The job itself, --synthetic, in a directory that holds only what it reads: the
    scripts and the built tool. cmake and sudo are stubbed; nothing is requested."""
    tool = fillgrade_bin()
    tmp = tmp_path_factory.mktemp("heldout-job")
    cwd = tmp / "repo"
    (cwd / "build" / "src" / "itch").mkdir(parents=True)
    (cwd / "scripts").symlink_to(REPO / "scripts")
    (cwd / "build" / "src" / "itch" / "itch_fillgrade").symlink_to(tool)
    r, calls, out, rt = run_job(tmp, SYNTH, cwd=cwd)
    return r, calls, out, rt


def test_the_synthetic_run_finishes_and_uploads_only_the_aggregate_files(synthetic_run):
    r, calls, out, rt = synthetic_run
    assert r.returncode == 0, r.stdout + r.stderr
    assert r.stdout.strip().splitlines()[-1] == hs.JOB_OK
    assert sorted(p.name for p in out.iterdir()) == PUBLIC_FILES
    assert list(rt.iterdir()) == []  # orders, identities and sums went with the work dir
    assert not [c for c in calls if c.startswith(("curl", "git"))]  # nothing requested
    pool = json.loads((out / "heldout.json").read_text())
    assert pool["days"] == 3 and pool["stocks_by_day"] == [8, 8, 8]
    assert pool["bootstrap"] == {"resamples": 40, "seed": 1, "unit": "symbol across days"}
    assert 8 <= pool["distinct_symbols"] <= 24 and pool["orders"] > 0
    host = json.loads((out / "heldout-host.json").read_text())
    assert host["mode"] == "synthetic" and host["input_sha256_by_day"] == []


def test_the_upload_folder_and_the_log_name_no_stock_and_hold_no_per_stock_row(synthetic_run):
    """Every synthetic stock is named SYN and five digits. Neither that text nor its hex
    may appear in anything uploaded or printed, and every uploaded file must pass the
    aggregate-only check (no per-stock key, no list long enough to be rows)."""
    r, calls, out, rt = synthetic_run
    assert r.returncode == 0, r.stdout + r.stderr
    hexed = b"SYN0".hex()
    for text, where in [(r.stdout, "the log"), (r.stderr, "stderr")] + [
        (p.read_text(), p.name) for p in out.iterdir()
    ]:
        assert "SYN0" not in text and hexed not in text.lower(), where
        assert "symbol_hex" not in text and "market_category" not in text, where
    for p in out.iterdir():
        assert p.suffix == ".json", p.name  # no CSV, no rows file
        fs.check_public(json.loads(p.read_text()))
    # the check has teeth: the same scan finds a name in the tool's own identity file
    ids = subprocess.run(
        [str(fillgrade_bin()), "--synthetic", "60000", "--synth-names", "--large-tick-only"]
        + ["--orders", os.devnull, "--stock-ids", "/dev/stdout", "--json", os.devnull],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert ids.returncode == 0 and hexed in ids.stdout and "symbol_hex" in ids.stdout


def test_the_logs_result_lines_are_the_day_files_claims_and_the_pools(synthetic_run):
    r, calls, out, rt = synthetic_run
    log = hs.parse_log(f"repo x commit {COMMIT}\n" + r.stdout)
    pool = json.loads((out / "heldout.json").read_text())
    for k in (1, 2, 3):
        day = json.loads((out / f"day-{k}.json").read_text())
        meta_k = json.loads((out / f"day-{k}.meta.json").read_text())
        assert log["days"][str(k)]["claim"] == day["claim"] == pool["per_day"][k - 1]
        assert day["claim"]["orders"] == meta_k["counts"]["placed"]
        assert (
            day["claim"]["stocks"] == meta_k["counts"]["chosen"] == meta_k["counts"]["large_tick"]
        )
        assert meta_k["config"]["large_tick_only"] is True
        assert meta_k["handler"]["anomalies"] == 0
        assert sum(meta_k["heldout"]["anomaly_classes"].values()) == 0
        assert meta_k["heldout"]["eligible_large_tick"] >= 8
        assert day["meta"]["counts"] == meta_k["counts"]
    assert log["defects"] == [] and log["job_ok"]


def test_the_tool_without_the_new_flags_writes_what_it_always_wrote(tmp_path):
    tool = fillgrade_bin()
    base = [str(tool), "--synthetic", "60000", "--per-stock", "20"]
    for tag, extra in (("a", []), ("b", ["--synth-names"])):
        subprocess.run(
            [
                *base,
                *extra,
                "--orders",
                str(tmp_path / f"{tag}.csv"),
                "--json",
                str(tmp_path / f"{tag}.json"),
            ],
            check=True,
            timeout=120,
        )
    a = json.loads((tmp_path / "a.json").read_text())
    assert sorted(a) == ["arms", "config", "counts", "handler", "input", "tool"]
    assert "large_tick_only" not in a["config"]
    # names change no order: the rows are the same file, byte for byte
    assert (tmp_path / "a.csv").read_bytes() == (tmp_path / "b.csv").read_bytes()
    assert (tmp_path / "a.csv").read_text().splitlines()[0].startswith("stock,large_tick,side,")
    r = subprocess.run(
        [str(tool), "FILE", "--orders", "x", "--synth-names"], capture_output=True, text=True
    )
    assert r.returncode == 2 and "--synth-names needs --synthetic" in r.stderr
