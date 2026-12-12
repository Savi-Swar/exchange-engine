"""scripts/ws_writers_score.py: the writer sweep's verdicts, split by run order."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "ws_writers_score", REPO / "scripts" / "ws_writers_score.py"
)
wws = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wws)

# p99 us, skew p50 us, gateway cores at 100 orders/s, by writers K
SHAPE = {1: (9000, 6000, 1.0), 2: (5000, 3000, 1.1), 4: (4600, 2700, 1.2)}


def run(k, t, q, rep, p99=None, complete=True):
    b = SHAPE[k]
    return {
        "variant": f"w{k}c{t}",
        "subscribers": 1000,
        "offered_rate": q,
        "repeat": rep,
        "latency_us": {"p99": p99 if p99 is not None else b[0] * (2 if q == 1000 else 1)},
        "skew_us": {"p50": b[1]},
        "cpu": {"gateway_cores": b[2], "machine_cores": 3.0},
        "complete": complete,
        "dropped_subscribers": 0,
        "sender_saturated": False,
    }


def result(over=None):
    over = over or {}
    runs = [
        over.get((k, t, q, rep), run(k, t, q, rep))
        for k in (1, 2, 4)
        for t in (1, 3)
        for q in (100, 1000)
        for rep in range(4)
    ]
    return {"runs": runs}


def test_the_expected_shape_holds_all_seven():
    s = wws.score(result())
    assert s["held_count"] == 7, s["held"]
    assert s["ratios_by_order"]["forward"]["p99_w2_over_w1_c3"] == round(5000 / 9000, 3)


def test_a_gain_in_one_run_order_only_does_not_hold():
    # w2 is as slow as w1 in the reverse-order repeats (1 and 3)
    over = {(2, 3, 100, r): run(2, 3, 100, r, p99=9000) for r in (1, 3)}
    s = wws.score(result(over))
    assert s["ratios_by_order"]["forward"]["p99_w2_over_w1_c3"] <= 0.7
    assert not s["held"]["1_w2_p99_at_most_0.7x_w1"]


def test_flattening_needs_w4_close_to_w2_in_each_order():
    over = {(4, 3, 100, r): run(4, 3, 100, r, p99=2500) for r in (0, 2)}
    assert not wws.score(result(over))["held"]["2_w4_p99_at_least_0.85x_w2"]


def test_a_writer_count_that_meets_the_target_fails_3():
    over = {(4, 3, 100, r): run(4, 3, 100, r, p99=1500) for r in range(4)}
    held = wws.score(result(over))["held"]
    assert not held["3_no_writer_count_meets_target_c3"]
    # three of four repeats under 2 ms is still a miss of the target
    over[(4, 3, 100, 3)] = run(4, 3, 100, 3, p99=2500)
    assert wws.score(result(over))["held"]["3_no_writer_count_meets_target_c3"]


def test_incomplete_and_missing_runs():
    over = {(1, 1, 100, 0): run(1, 1, 100, 0, complete=False)}
    assert not wws.score(result(over))["held"]["7_complete_at_100_per_s"]
    r = result()
    r["runs"] = [x for x in r["runs"] if x["variant"] != "w2c3"]
    held = wws.score(r)["held"]
    assert not held["1_w2_p99_at_most_0.7x_w1"] and not held["4_w2_skew_at_most_0.7x_w1"]


def test_check_catches_an_edited_run(tmp_path):
    res = result()
    d = {"runners": [{"run": "1", "scored": wws.score(res), "result": res}]}
    p = tmp_path / "r.json"
    p.write_text(json.dumps(d))
    assert wws.main(["check", str(p)]) == 0
    d["runners"][0]["result"]["runs"][0]["latency_us"]["p99"] += 1000
    p.write_text(json.dumps(d))
    assert wws.main(["check", str(p)]) == 1
