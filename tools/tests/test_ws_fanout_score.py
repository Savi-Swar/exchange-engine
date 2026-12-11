"""scripts/ws_fanout_score.py: the websocket fan-out study's verdicts from runs."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "ws_fanout_score", REPO / "scripts" / "ws_fanout_score.py"
)
wfs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wfs)

# p99 us, skew p50 us, order rtt p50 us per (variant, subscribers, rate)
BASE = {
    "cq1": (7000, 3000, 280),
    "udp3": (1500, 400, 1100),
    "ws1": (4000, 2500, 300),
    "ws3": (3000, 2000, 300),
}


def run(v, n, q, rep, p99=None, skew=None, complete=True):
    b = BASE[v]
    scale = 1 if n == 1000 else 0.1
    return {
        "variant": v,
        "subscribers": n,
        "offered_rate": q,
        "repeat": rep,
        "latency_us": {"p99": p99 if p99 is not None else b[0] * scale},
        "skew_us": {"p50": skew if skew is not None else b[1] * scale},
        "order_rtt_us": {"p50": b[2]},
        "complete": complete,
        "dropped_subscribers": 0,
        "sender_saturated": False,
    }


def result(over=None):
    over = over or {}
    runs = []
    for v in BASE:
        for n in (100, 1000):
            for q in (100, 1000):
                for rep in range(3):
                    runs.append(over.get((v, n, q, rep), run(v, n, q, rep)))
    return {"runs": runs}


def test_the_expected_shape_holds_all_seven():
    s = wfs.score(result())
    assert s["held_count"] == 7, s["held"]
    assert s["cells"]["ws3_1000x100"]["p99_ms"] == [3.0, 3.0, 3.0]


def test_one_fast_repeat_does_not_make_the_target():
    # ws3 meets in two repeats and misses in one: 1 still holds (a miss)
    over = {("ws3", 1000, 100, r): run("ws3", 1000, 100, r, p99=1500) for r in (0, 1)}
    assert wfs.score(result(over))["held"]["1_ws3_misses_target_in_A"]
    over[("ws3", 1000, 100, 2)] = run("ws3", 1000, 100, 2, p99=1500)
    assert not wfs.score(result(over))["held"]["1_ws3_misses_target_in_A"]


def test_comparisons_are_paired_by_repeat():
    over = {("ws3", 1000, 100, 1): run("ws3", 1000, 100, 1, p99=8000)}
    held = wfs.score(result(over))["held"]
    assert not held["2_ws3_p99_below_cq1_each_repeat_in_A"]
    assert held["3_ws3_p99_above_udp3_each_repeat_in_A"]


def test_an_incomplete_ws_run_at_100_per_s_fails_4():
    over = {("ws1", 100, 100, 0): run("ws1", 100, 100, 0, complete=False)}
    assert not wfs.score(result(over))["held"]["4_ws_complete_at_100_per_s"]


def test_skew_ratio_and_missing_runs():
    over = {("ws3", 100, 100, r): run("ws3", 100, 100, r, skew=500) for r in range(3)}
    assert not wfs.score(result(over))["held"]["5_ws3_skew_p50_A_at_least_5x_100_subs"]
    r = result()
    r["runs"] = [x for x in r["runs"] if x["variant"] != "ws3"]
    assert wfs.score(r)["held_count"] == 0


def test_check_catches_an_edited_score(tmp_path):
    res = result()
    d = {"runners": [{"run": "1", "scored": wfs.score(res), "result": res}]}
    p = tmp_path / "r.json"
    p.write_text(json.dumps(d))
    assert wfs.main(["check", str(p)]) == 0
    d["runners"][0]["result"]["runs"][0]["latency_us"]["p99"] += 1000  # over the 0.01 ms rounding
    p.write_text(json.dumps(d))
    assert wfs.main(["check", str(p)]) == 1
