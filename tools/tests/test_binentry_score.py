"""scripts/binentry_score.py: the binary order-entry A/B verdicts, split by first arm."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "binentry_score", REPO / "scripts" / "binentry_score.py"
)
bs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bs)

# server cpu (cores), loadgen cpu (cores), rtt p99 ns at 50k; 25k halves the cpu
SHAPE = {"base": (1.75, 1.2, 2_400_000), "change": (0.5, 0.4, 300_000)}


def row(cell, arm, pair, first, srv=None, p99=None, errors=0, reproduced=True):
    rate = 50000 if "50000" in cell else 25000
    s, c, p = SHAPE[arm]
    k = rate / 50000
    return {
        "cell": cell,
        "arm": arm,
        "pair": pair,
        "first": first,
        "perf": False,
        "server_threads": {"total": {"cpu": (srv if srv is not None else s) * k}},
        "loadgen_threads": {"total": {"cpu": c * k}},
        "machine_busy_cores": 2.0,
        "log_reproduced": reproduced,
        "loadgen": {
            "achieved_rate": rate,
            "offered_rate": rate,
            "errors": errors,
            "rtt": {"p99_ns": p99 if p99 is not None else p, "p50_ns": p / 4},
            "response_time": {"p99_ns": p},
        },
    }


def result(over=None):
    over = over or {}
    rows = []
    for cell in bs.CELLS:
        for pair in range(6):
            first = "base" if pair % 2 == 0 else "change"
            for arm in ("base", "change"):
                rows.append(over.get((cell, arm, pair), row(cell, arm, pair, first)))
    return {"rows": rows}


def test_the_expected_shape_holds_all_six():
    s = bs.score(result())
    assert s["held_count"] == 6, s["held"]
    assert s["ratios_by_first_arm"]["base"]["server_cpu_50k"] == round(0.5 / 1.75, 3)


def test_a_gain_in_one_first_arm_group_only_does_not_hold():
    hi = bs.CELLS[0]
    over = {(hi, "change", p): row(hi, "change", p, "change", srv=1.75) for p in (1, 3, 5)}
    s = bs.score(result(over))
    assert s["ratios_by_first_arm"]["base"]["server_cpu_50k"] <= 0.5
    assert not s["held"]["1_server_cpu_per_order_50k_at_most_0.5x"]


def test_one_binary_run_over_1ms_misses_the_target():
    hi = bs.CELLS[0]
    over = {(hi, "change", 4): row(hi, "change", 4, "base", p99=1_000_000)}
    assert not bs.score(result(over))["held"]["4_binary_rtt_p99_under_1ms_at_50k_every_run"]


def test_errors_or_an_unreproduced_log_fail_soundness():
    lo = bs.CELLS[1]
    for kw in ({"errors": 1}, {"reproduced": False}):
        over = {(lo, "base", 2): row(lo, "base", 2, "base", **kw)}
        assert not bs.score(result(over))["held"]["6_every_run_sound"]


def test_check_catches_an_edited_row(tmp_path):
    res = result()
    d = {"runners": [{"run": "1", "scored": bs.score(res), "result": res}]}
    p = tmp_path / "r.json"
    p.write_text(json.dumps(d))
    assert bs.main(["check", str(p)]) == 0
    d["runners"][0]["result"]["rows"][0]["loadgen"]["rtt"]["p99_ns"] += 10_000
    p.write_text(json.dumps(d))
    assert bs.main(["check", str(p)]) == 1


def test_a_run_short_of_99_percent_of_the_offered_rate_is_unsound():
    lo = bs.CELLS[1]
    r = row(lo, "base", 2, "base")
    r["loadgen"]["achieved_rate"] = 0.985 * r["loadgen"]["offered_rate"]
    assert not bs.score(result({(lo, "base", 2): r}))["held"]["6_every_run_sound"]


def test_perf_rows_are_not_scored():
    # A perf run (perturbed latencies) appended to the binary arm would flip the
    # 50k median and the every-run target if it were counted.
    res = result()
    hi = bs.CELLS[0]
    for _ in range(7):
        p = row(hi, "change", 99, "base", srv=5.0, p99=5_000_000)
        p["perf"] = True
        res["rows"].append(p)
    s = bs.score(res)
    assert s["held_count"] == 6, s["held"]


def test_the_every_run_target_needs_six_binary_runs():
    res = result()
    hi = bs.CELLS[0]
    drop = next(
        i
        for i, r in enumerate(res["rows"])
        if r["cell"] == hi and r["arm"] == "change" and r["pair"] == 5
    )
    del res["rows"][drop]
    held = bs.score(res)["held"]
    assert not held["4_binary_rtt_p99_under_1ms_at_50k_every_run"]


def test_soundness_needs_all_24_rows():
    res = result()
    res["rows"].pop()
    assert not bs.score(res)["held"]["6_every_run_sound"]
