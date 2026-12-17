"""scripts/bx_quiet_score.py: the quiet-gate BX cell's verdicts, one edge per bound, on
made-up rows shaped like scripts/m4_3shard.py's."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


qs = load("bx_quiet_score")
P99 = {("bx", "engine"): 70_000, ("synthetic", "engine"): 75_000,
       ("bx", "echo"): 60_000, ("synthetic", "echo"): 65_000}  # fmt: skip


def row(client, arm, block, p99=None, p999=300_000, busy=0.4, limit=0.5, met=True):
    p = p99 or P99[(client, arm)]
    return {
        "client": client, "arm": arm, "block": block, "run": block,
        "loadgen": {"achieved_rate": 149_900.0, "errors": 0,
                    "rtt": {"p50_ns": 20_000, "p99_ns": p, "p999_ns": p999, "max_ns": 2 * p999}},
        "shard_cores": [0.4, 0.3, 0.3],
        "logs_replay_identical": [True] * 3 if arm == "engine" else None,
        "cool_down": {"waited_s": 30.0, "cpubusy": busy, "limit": limit, "cap_s": 600,
                      "quiet_gate_met": met},
        "machine_before": {"load_1m": 2.0, "cpubusy": 0.6},
    }  # fmt: skip


def doc():
    rows = [row(c, a, b) for b in range(3) for c in ("bx", "synthetic") for a in ("engine", "echo")]
    return {"rate": 150_000.0, "rows": rows}


def cell(d, client, arm):
    return [r for r in d["rows"] if r["client"] == client and r["arm"] == arm]


def test_all_hold_on_the_predicted_shape():
    out = qs.score(doc())
    assert out["claims"] == {str(k): True for k in range(1, 9)}
    s = out["summary"]
    assert s["median_p99_ns"]["bx_engine"] == 70_000
    assert s["gate_rows"][0] == {"client": "bx", "arm": "engine", "block": 0, "waited_s": 30.0,
                                 "cool_down_cpubusy": 0.4, "limit": 0.5,
                                 "busy_before_launch": 0.6}  # fmt: skip
    # every synthetic engine row the same: a spread of 1, so any steady gap reads as one
    assert s["reading"] == {"engine": "bx lower", "echo": "bx lower"}


def test_gate_span_overall_and_by_input():
    d = doc()
    cell(d, "synthetic", "engine")[1]["machine_before"]["cpubusy"] = 0.8
    cell(d, "bx", "echo")[0]["machine_before"]["cpubusy"] = 0.2
    cell(d, "bx", "engine")[2]["cool_down"]["cpubusy"] = 0.2
    cell(d, "bx", "engine")[2]["cool_down"]["waited_s"] = 15.2
    cell(d, "synthetic", "echo")[0]["machine_before"]["cpubusy"] = None
    g = qs.score(d)["summary"]["gate_span"]
    assert g["waited_s"] == [15.2, 30.0] and g["cool_down_cpubusy"] == [0.2, 0.4]
    assert g["busy_before_launch"] == [0.2, 0.8]
    assert g["busy_before_launch_by_client"] == {"bx": [0.2, 0.6], "synthetic": [0.6, 0.8]}


def test_1_soundness_comes_from_the_replay_scorer():
    d = doc()
    d["rows"][4]["loadgen"]["errors"] = 1
    assert qs.score(d)["claims"]["1"] is False


@pytest.mark.parametrize("change, ok", [
    ({"busy": 0.5}, True), ({"busy": 0.51}, False), ({"met": False}, False),
    ({"limit": 1.5}, False), ({"busy": None}, False)])  # fmt: skip
def test_2_gate(change, ok):
    d = doc()
    d["rows"][5] = row("bx", "echo", 1, **change)
    assert qs.score(d)["claims"]["2"] is ok


def test_2_fails_on_a_row_without_a_cool_down():
    d = doc()
    d["rows"][2]["cool_down"] = None
    assert qs.score(d)["claims"]["2"] is False


@pytest.mark.parametrize("p99, ok", [(50_000, True), (49_999, False), (100_000, True),
                                     (100_001, False)])  # fmt: skip
def test_3_band_on_every_row(p99, ok):
    d = doc()
    cell(d, "synthetic", "echo")[2]["loadgen"]["rtt"]["p99_ns"] = p99
    assert qs.score(d)["claims"]["3"] is ok


@pytest.mark.parametrize("mid, ok", [(57_000, True), (56_999, False), (82_000, True),
                                     (82_001, False)])  # fmt: skip
def test_4_median_of_each_cell(mid, ok):
    d = doc()
    for r, v in zip(cell(d, "bx", "echo"), (52_000, mid, 99_000), strict=True):
        r["loadgen"]["rtt"]["p99_ns"] = v
    assert qs.score(d)["claims"]["4"] is ok


@pytest.mark.parametrize("hi, ok", [(90_000, True), (90_001, False)])
def test_5_synthetic_engine_spread(hi, ok):
    d = doc()
    for r, v in zip(cell(d, "synthetic", "engine"), (60_000, 75_000, hi), strict=True):
        r["loadgen"]["rtt"]["p99_ns"] = v
    assert qs.score(d)["claims"]["5"] is ok


@pytest.mark.parametrize("arm, claim", [("engine", "6"), ("echo", "7")])
@pytest.mark.parametrize("bx, ok", [(42_880, True), (42_879, False), (96_000, True),
                                    (96_001, False)])  # fmt: skip
def test_6_7_ratio_each_block(arm, claim, bx, ok):
    d = doc()
    for r in d["rows"]:
        if r["arm"] == arm:
            r["loadgen"]["rtt"]["p99_ns"] = 64_000
    cell(d, "bx", arm)[1]["loadgen"]["rtt"]["p99_ns"] = bx
    assert qs.score(d)["claims"][claim] is ok


@pytest.mark.parametrize("p999, ok", [(999_999, True), (1_000_000, False)])
def test_8_bx_engine_p999(p999, ok):
    d = doc()
    cell(d, "bx", "engine")[2]["loadgen"]["rtt"]["p999_ns"] = p999
    for r in cell(d, "synthetic", "engine"):
        r["loadgen"]["rtt"]["p999_ns"] = 5_000_000
    assert qs.score(d)["claims"]["8"] is ok


def test_missing_cell_fails_the_cell_claims():
    d = doc()
    d["rows"] = [r for r in d["rows"] if not (r["client"] == "bx" and r["arm"] == "echo"
                                              and r["block"] == 2)]  # fmt: skip
    c = qs.score(d)["claims"]
    assert c["1"] is False and c["3"] is False and c["4"] is False and c["7"] is False


def test_build_then_check(tmp_path):
    p = tmp_path / "r.json"
    p.write_text(json.dumps(doc()))
    assert qs.main(["build", str(p)]) == 0
    assert qs.main(["check", str(p)]) == 0
    d = json.loads(p.read_text())
    d["scored"]["claims"]["3"] = False
    p.write_text(json.dumps(d))
    assert qs.main(["check", str(p)]) == 1
