"""scripts/fillgrade_summarize.py: values, QV, the estimator split, the QV gate, privacy."""

from __future__ import annotations

import csv
import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "fillgrade_summarize", REPO / "scripts" / "fillgrade_summarize.py"
)
fs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fs)

BID = 100_000  # $10.00
ASK = BID + 100


def row(stock=0, side=0, large=1, filled=(), mid_after=None, ts=None, c_with_display=0):
    """One order: placed at BID/ASK; arms in `filled` filled at ts[arm] (default 10),
    every markout mid2 = mid_after (default: unchanged)."""
    price = BID if side == 0 else ASK
    m2 = BID + ASK if mid_after is None else mid_after
    r = {
        "stock": stock,
        "large_tick": large,
        "side": side,
        "t_place": 0,
        "price": price,
        "mid2_0": BID + ASK,
        "level0": 100,
        "c_with_display": c_with_display,
    }
    for a in fs.ARMS:
        f = a in filled
        r[f"{a}_state"] = fs.FILLED if f else fs.WITHDRAWN
        r[f"{a}_why"] = "x" if f else "end_of_data"
        r[f"{a}_ts"] = (ts or {}).get(a, 10) if f else 0
        for h in fs.HORIZONS:
            r[f"{a}_m{h}"] = m2 if f else -1
    for age in fs.AGES:
        for q in fs.QUEUE_ARMS:
            r[f"q{age}_{q}_valid"] = 0
            r[f"q{age}_{q}_err"] = 0.0
            r[f"q{age}_{q}_truth"] = 0
            r[f"q{age}_{q}_level"] = 0
    return r


def write(tmp_path, rows):
    p = tmp_path / "o.csv"
    with open(p, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    return p


META = {"counts": {"c_with_display": 0}, "config": {"per_stock": 2}, "arms": fs.ARMS}


def test_value_is_ticks_against_the_later_mid_for_each_side():
    buy = row(side=0, filled=["truth"], mid_after=2 * BID + 300)  # mid +1 tick after
    sell = row(side=1, filled=["truth"], mid_after=2 * BID + 300)
    assert fs.value(buy, "truth", "60") == pytest.approx(1.5)  # mid 10.015 vs 10.00
    assert fs.value(sell, "truth", "60") == pytest.approx(-0.5)  # 10.01 vs 10.015
    assert fs.value(buy, "front", "60") == 0.0  # not filled
    assert fs.delta(buy) == pytest.approx(0.5)
    with pytest.raises(fs.SummaryError):
        bad = row(filled=["truth"])
        bad["truth_m60"] = -1
        fs.value(bad, "truth", "60")


def test_qv_split_and_confusion_by_hand():
    # Two stocks, each: an order both truth and front fill, and one only front fills;
    # on_touch fills everything, queue_none nothing. Mids unchanged: each fill is +0.5.
    every = ["front", "front_no_c", "on_touch"]
    rows = []
    for s in (0, 1):
        rows.append(row(stock=s, filled=["truth", "truth_no_c", *every]))
        rows.append(row(stock=s, filled=every))
    out = fs.summarize(rows, META, boot=200, seed=1)
    g = out["groups"]["all"]
    assert g["orders"] == 4 and g["stocks"] == 2
    assert g["regular"]["fill_rate"] == 0.5
    assert g["front"]["fill_rate"] == 1.0
    assert g["qv"]["h60"]["value"] == pytest.approx(0.5 - 0.25)
    t = g["estimators"]["on_touch"]
    assert t["confusion"] == {"both": 2, "estimator_only": 2, "truth_only": 0, "neither": 0}
    assert t["precision"] == 0.5 and t["recall"] == 1.0
    assert t["h60"]["pnl_error"]["value"] == pytest.approx(0.25)
    assert t["h60"]["pnl_error_split"] == {
        "false_fills": pytest.approx(0.25),
        "missed_fills": 0.0,
        "timing": 0.0,
    }
    n = g["estimators"]["queue_none"]
    assert n["h60"]["pnl_error"]["value"] == pytest.approx(-0.25)
    assert n["h60"]["pnl_error_split"]["missed_fills"] == pytest.approx(-0.25)
    assert n["bias"] == "pessimistic"
    assert t["bias"] == "optimistic"
    # Every stock is identical, so the bootstrap interval is a point.
    assert g["qv"]["h60"]["ci95"] == [pytest.approx(0.25), pytest.approx(0.25)]
    assert t["h60"]["multiple_of_qv"]["value"] == pytest.approx(1.0)
    assert g["stocks_under_10_truth_fills"] == 2
    assert "c_off" not in out


def test_fill_time_error_sign_is_estimator_minus_truth():
    rows = [
        row(stock=s, filled=["truth", "l3_fifo"], ts={"truth": 5_000_000, "l3_fifo": 2_000_000})
        for s in (0, 1)
    ]
    out = fs.summarize(rows, META, boot=0, seed=1)
    e = out["groups"]["all"]["estimators"]["l3_fifo"]["fill_time_error_ms"]
    assert e["median"] == pytest.approx(-3.0)
    assert e["share_earlier"] == 1.0


def test_multiple_of_qv_is_withheld_when_its_interval_includes_zero():
    # Stock 0: front beats truth by 1 tick; stock 1: truth beats front by 1 tick.
    up, down = 2 * BID + 300, 2 * BID - 100
    rows = [
        row(stock=0, filled=["front", "on_touch"], mid_after=up),
        row(stock=1, filled=["truth", "on_touch"], mid_after=up),
        row(stock=0, filled=["truth"], mid_after=down),
        row(stock=1, filled=["front"], mid_after=down),
    ]
    out = fs.summarize(rows, META, boot=500, seed=3)
    g = out["groups"]["all"]
    lo, hi = g["qv"]["h60"]["ci95"]
    assert lo < 0 < hi
    r = g["estimators"]["on_touch"]["h60"]["multiple_of_qv"]
    assert r["value"] is None and "includes 0" in r["why"]


def test_the_c_off_view_appears_only_when_c_fired_first_with_display():
    rows = [row(stock=s, filled=["truth", "front"]) for s in (0, 1)]
    rows[0]["c_with_display"] = 1
    out = fs.summarize(rows, {"counts": {"c_with_display": 1}}, boot=0, seed=1)
    assert out["c_with_display"]["regular_truth_fills_first_by_c_with_display"] == 1
    assert out["c_off"]["all"]["regular"]["fill_rate"] == 0.0  # truth_no_c never filled


def test_the_large_tick_group_holds_only_large_tick_stocks():
    rows = [row(stock=0, large=1, filled=["truth"]), row(stock=1, large=0)]
    out = fs.summarize(rows, META, boot=0, seed=1)
    assert out["groups"]["large_tick"]["orders"] == 1
    assert out["groups"]["large_tick"]["stocks"] == 1


def test_bootstrap_is_fixed_by_its_seed():
    rows = [
        row(stock=s, filled=["truth"] if s % 2 else ["front"], mid_after=2 * BID + 40 * s)
        for s in range(9)
    ]
    a = fs.summarize(rows, META, boot=300, seed=7)
    b = fs.summarize(rows, META, boot=300, seed=7)
    c = fs.summarize(rows, META, boot=300, seed=8)
    assert a == b
    assert a["groups"]["all"]["qv"] != c["groups"]["all"]["qv"]


def test_the_output_is_aggregates_only(tmp_path):
    # Stock ranks 0..39: no per-stock key, no long list, no row in the output.
    rows = [row(stock=s, side=s % 2, filled=["truth"] if s % 3 else []) for s in range(40)]
    o = write(tmp_path, rows)
    m = tmp_path / "meta.json"
    m.write_text(json.dumps(META))
    out_p = tmp_path / "agg.json"
    assert fs.main(["--orders", str(o), "--meta", str(m), "--out", str(out_p), "--boot", "50"]) == 0
    out = json.loads(out_p.read_text())
    fs.check_public(out)

    def walk(x):
        if isinstance(x, dict):
            for k, v in x.items():
                assert k not in fs.FORBIDDEN_KEYS
                walk(v)
        elif isinstance(x, list):
            assert len(x) <= 16
            for v in x:
                walk(v)

    walk(out)
    with pytest.raises(fs.SummaryError):
        fs.check_public({"groups": {"by_stock": {}}})
    with pytest.raises(fs.SummaryError):
        fs.check_public({"x": list(range(40))})


def test_a_file_that_is_not_the_tools_is_refused(tmp_path):
    p = tmp_path / "o.csv"
    p.write_text("stock,side\n0,0\n")
    m = tmp_path / "meta.json"
    m.write_text("{}")
    rc = fs.main(["--orders", str(p), "--meta", str(m), "--out", str(tmp_path / "a.json")])
    assert rc == 2
    assert not (tmp_path / "a.json").exists()
