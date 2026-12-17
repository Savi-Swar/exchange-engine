"""scripts/bx_replay_score.py: the verdicts on the timed BX day, one edge per bound, on
made-up results shaped like scripts/bx_inproc.py's and scripts/m4_3shard.py's."""

from __future__ import annotations

import copy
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


sc = load("bx_replay_score")
inproc_runner = load("bx_inproc")

MACHINE = {"load_1m": 1.2, "cpubusy": 1.0, "power": "Now drawing from 'AC Power'"}
COOL = {"waited_s": 1.0, "cpubusy": 0.4, "quiet_gate_met": True}
TP = {"bx": 10_000_000, "synthetic": 5_000_000}
LAT = {"bx": (80, 208, 248), "synthetic": (160, 496, 864)}
EVENTS = {"bx": (4_923_747, 112_129), "synthetic": (5_714_956, 734_474)}


def replay_row(name, kind, idx, tp=None, lat=None, events=None):
    ev, tr = events or EVENTS[name]
    p50, p99, p999 = lat or LAT[name] if kind == "latency" else (0, 0, 0)
    tps = tp or [TP[name]] * 3
    return {
        "input": name, "kind": kind, "process": idx, "wall_s": 2.0,
        "median_msgs_per_sec": sorted(tps)[1],
        "replay": {"runs": [{"run": k, "msgs_per_sec": t, "events": ev, "trades": tr,
                             "p50_ns": p50, "p99_ns": p99, "p999_ns": p999}
                            for k, t in enumerate(tps)]},
        "cool_down": COOL, "machine_before": MACHINE, "machine_after": MACHINE,
    }  # fmt: skip


def inproc_doc(procs=11, lat_procs=3):
    rows = [
        replay_row(n, "throughput", k // 2)
        for k, n in enumerate(inproc_runner.order(["bx", "synthetic"], procs))
    ]
    rows += [replay_row(n, "latency", k // 2) for k, n in
             enumerate(inproc_runner.order(["bx", "synthetic"], lat_procs))]  # fmt: skip
    return {"cpu_model": "Apple M4", "commit": "c", "source_dirty": False, "rows": rows}


P99 = {("bx", "engine"): 150_000, ("synthetic", "engine"): 140_000,
       ("bx", "echo"): 100_000, ("synthetic", "echo"): 100_000}  # fmt: skip


def e2e_row(client, arm, block, p99=None, achieved=149_000.0, errors=0, replay=None):
    p = p99 or P99[(client, arm)]
    return {
        "client": client, "arm": arm, "block": block, "run": block,
        "loadgen": {"achieved_rate": achieved, "errors": errors,
                    "rtt": {"p50_ns": p // 4, "p99_ns": p, "p999_ns": 2 * p, "max_ns": 4 * p}},
        "shard_cores": [0.5, 0.4, 0.4],
        "logs_replay_identical": (replay or [True] * 3) if arm == "engine" else None,
        "cool_down": COOL, "machine_before": MACHINE, "machine_after": MACHINE,
    }  # fmt: skip


def e2e_doc(blocks=3):
    return {"cpu_model": "Apple M4", "commit": "c", "source_dirty": False, "rate": 150_000.0,
            "rows": [e2e_row(c, a, b) for b in range(blocks) for c in ("bx", "synthetic")
                     for a in ("engine", "echo")]}  # fmt: skip


def scored(tmp_path, a, b):
    pa, pb = tmp_path / "a.json", tmp_path / "b.json"
    pa.write_text(json.dumps(a))
    pb.write_text(json.dumps(b))
    return sc.score(pa, pb)


def rows_of(d, **match):
    return [r for r in d["rows"] if all(r.get(k) == v for k, v in match.items())]


def test_all_claims_hold_on_the_shape_the_prediction_expects(tmp_path):
    out = scored(tmp_path, inproc_doc(), e2e_doc())
    assert out["claims"] == {k: True for k in
                             ("A1", "A2", "A3", "A4", "B5", "B6", "B7", "B8", "B9")}  # fmt: skip
    s = out["inproc_summary"]
    assert s["throughput_processes"] == {"bx": 11, "synthetic": 11}
    assert s["latency_runs"] == {"bx": 9, "synthetic": 9}
    assert out["e2e_summary"]["synthetic_engine_spread"] == 1.0
    assert out["e2e_summary"]["rtt_range_ns"]["bx_engine"]["p99_ns"] == [150_000, 150_000]
    assert out["e2e_summary"]["rtt_range_ns"]["synthetic_echo"]["p999_ns"] == [200_000, 200_000]
    assert out["e2e_summary"]["reading"] == {"engine": "bx higher", "echo": "not distinguishable"}


def test_order_alternates_which_input_goes_first():
    assert inproc_runner.order(["a", "b"], 3) == ["a", "b", "b", "a", "a", "b"]


@pytest.mark.parametrize("bx_tp, ok", [(7_500_000, True), (7_499_999, False)])
def test_a1_needs_one_and_a_half_times_synthetic(tmp_path, bx_tp, ok):
    a = inproc_doc()
    for r in rows_of(a, input="bx", kind="throughput"):
        r["median_msgs_per_sec"] = bx_tp
    assert scored(tmp_path, a, e2e_doc())["claims"]["A1"] is ok


def test_a1_fails_when_the_ranges_touch(tmp_path):
    a = inproc_doc()
    rows_of(a, input="bx", kind="throughput")[0]["median_msgs_per_sec"] = 5_000_000
    out = scored(tmp_path, a, e2e_doc())
    assert out["claims"]["A1"] is False
    assert out["inproc_summary"]["throughput_median"]["bx"] == 10_000_000


@pytest.mark.parametrize("which, value, ok", [
    (1, 495, True), (1, 496, False), (2, 863, True), (2, 864, False)])  # fmt: skip
def test_a2_every_bx_run_under_every_synthetic_run(tmp_path, which, value, ok):
    a = inproc_doc()
    run = rows_of(a, input="bx", kind="latency")[2]["replay"]["runs"][1]
    run[("p50_ns", "p99_ns", "p999_ns")[which]] = value
    assert scored(tmp_path, a, e2e_doc())["claims"]["A2"] is ok


def test_a2_compares_with_the_lowest_synthetic_run(tmp_path):
    a = inproc_doc()
    rows_of(a, input="synthetic", kind="latency")[1]["replay"]["runs"][2]["p99_ns"] = 208
    assert scored(tmp_path, a, e2e_doc())["claims"]["A2"] is False


@pytest.mark.parametrize("value, ok", [(999, True), (1000, False)])
def test_a3_bx_p999_under_one_microsecond(tmp_path, value, ok):
    a = inproc_doc()
    rows_of(a, input="bx", kind="latency")[0]["replay"]["runs"][0]["p999_ns"] = value
    for r in rows_of(a, input="synthetic", kind="latency"):
        for run in r["replay"]["runs"]:
            run["p999_ns"] = 2000
    assert scored(tmp_path, a, e2e_doc())["claims"]["A3"] is ok


@pytest.mark.parametrize("kind, field", [("throughput", "events"), ("latency", "trades")])
def test_a4_every_bx_run_gives_the_day_s_events_and_trades(tmp_path, kind, field):
    a = inproc_doc()
    rows_of(a, input="bx", kind=kind)[-1]["replay"]["runs"][2][field] += 1
    assert scored(tmp_path, a, e2e_doc())["claims"]["A4"] is False


def test_a4_ignores_synthetic_counts(tmp_path):
    a = inproc_doc()
    rows_of(a, input="synthetic", kind="latency")[0]["replay"]["runs"][0]["events"] = 1
    assert scored(tmp_path, a, e2e_doc())["claims"]["A4"] is True


@pytest.mark.parametrize("change", [
    {"errors": 1}, {"achieved": 148_499.0}, {"replay": [True, False, True]}])  # fmt: skip
def test_b5_soundness(tmp_path, change):
    b = e2e_doc()
    b["rows"][-2] = e2e_row("synthetic", "engine", 2, **change)
    assert scored(tmp_path, inproc_doc(), b)["claims"]["B5"] is False


def test_b5_achieved_at_exactly_99_percent_passes(tmp_path):
    b = e2e_doc()
    b["rows"][0] = e2e_row("bx", "engine", 0, achieved=148_500.0)
    assert scored(tmp_path, inproc_doc(), b)["claims"]["B5"] is True


def test_b5_and_others_fail_when_a_cell_is_missing(tmp_path):
    b = e2e_doc()
    del b["rows"][5]
    c = scored(tmp_path, inproc_doc(), b)["claims"]
    assert c["B5"] is False and c["B6"] is False and c["B8"] is False


@pytest.mark.parametrize("p99, ok", [(999_999, True), (1_000_000, False)])
def test_b6_bx_engine_p99_under_one_ms(tmp_path, p99, ok):
    b = e2e_doc()
    for r in rows_of(b, client="synthetic", arm="engine"):
        r["loadgen"]["rtt"]["p99_ns"] = 900_000
    rows_of(b, client="bx", arm="engine")[1]["loadgen"]["rtt"]["p99_ns"] = p99
    assert scored(tmp_path, inproc_doc(), b)["claims"]["B6"] is ok


@pytest.mark.parametrize("arm, claim", [("engine", "B7"), ("echo", "B8")])
@pytest.mark.parametrize("bx_p99, ok", [(67_000, True), (66_999, False), (150_000, True),
                                        (150_001, False)])  # fmt: skip
def test_b7_b8_ratio_bounds_in_each_block(tmp_path, arm, claim, bx_p99, ok):
    b = e2e_doc()
    for r in rows_of(b, arm=arm):
        r["loadgen"]["rtt"]["p99_ns"] = 100_000
    rows_of(b, client="bx", arm=arm, block=2)[0]["loadgen"]["rtt"]["p99_ns"] = bx_p99
    assert scored(tmp_path, inproc_doc(), b)["claims"][claim] is ok


@pytest.mark.parametrize("bx_eng_p99, ok", [(20_801, True), (20_800, False)])
def test_b9_inproc_p99_under_one_percent_of_rtt_p99(tmp_path, bx_eng_p99, ok):
    b = e2e_doc()
    for r in rows_of(b, arm="engine"):
        r["loadgen"]["rtt"]["p99_ns"] = bx_eng_p99
    assert scored(tmp_path, inproc_doc(), b)["claims"]["B9"] is ok


def test_b9_uses_the_median_engine_row(tmp_path):
    b = e2e_doc()
    for r, v in zip(rows_of(b, client="bx", arm="engine"), (10_000, 30_000, 40_000), strict=True):
        r["loadgen"]["rtt"]["p99_ns"] = v
    out = scored(tmp_path, inproc_doc(), b)
    assert out["e2e_summary"]["inproc_p99_share_of_rtt_p99"] == 208 / 30_000


def test_reading_needs_every_block_beyond_the_synthetic_spread(tmp_path):
    b = e2e_doc()
    for r, v in zip(
        rows_of(b, client="synthetic", arm="engine"), (100_000, 110_000, 120_000), strict=True
    ):
        r["loadgen"]["rtt"]["p99_ns"] = v
    for r, v in zip(
        rows_of(b, client="bx", arm="engine"), (130_000, 140_000, 150_000), strict=True
    ):
        r["loadgen"]["rtt"]["p99_ns"] = v
    s = scored(tmp_path, inproc_doc(), b)["e2e_summary"]
    assert s["synthetic_engine_spread"] == pytest.approx(1.2)
    assert s["reading"]["engine"] == "bx higher"  # 1.30, 1.27, 1.25 all over 1.2
    rows_of(b, client="bx", arm="engine")[2]["loadgen"]["rtt"]["p99_ns"] = 144_000
    s = scored(tmp_path, inproc_doc(), b)["e2e_summary"]
    assert s["reading"]["engine"] == "not distinguishable"  # 1.20 is not beyond
    for r in rows_of(b, client="bx", arm="engine"):
        r["loadgen"]["rtt"]["p99_ns"] = 80_000
    s = scored(tmp_path, inproc_doc(), b)["e2e_summary"]
    assert s["reading"]["engine"] == "bx lower"


def test_post_hoc_split_by_busy_cores_at_the_start(tmp_path):
    b = e2e_doc()
    for r, busy in zip(b["rows"], [1.5] * 12, strict=True):
        r["cool_down"] = {"waited_s": 1.0, "cpubusy": busy, "quiet_gate_met": True}
    b["rows"][3]["cool_down"]["cpubusy"] = 0.99
    b["rows"][3]["loadgen"]["rtt"]["p99_ns"] = 60_000
    b["rows"][7]["cool_down"]["cpubusy"] = 1.0
    s = scored(tmp_path, inproc_doc(), b)["e2e_summary"]["post_hoc_by_start_busy"]
    assert s["under_1"] == {
        "rows": ["synthetic echo 0"],
        "start_busy": [0.99, 0.99],
        "busy_before_launch": [1.0, 1.0],
        "p99_ns": [60_000, 60_000],
    }
    assert len(s["1_or_more"]["rows"]) == 11
    assert s["1_or_more"]["start_busy"] == [1.0, 1.5]
    assert s["1_or_more"]["p99_ns"] == [100_000, 150_000]


def test_post_hoc_split_leaves_out_rows_without_a_cool_down_reading(tmp_path):
    b = e2e_doc()
    for r in b["rows"]:
        r["cool_down"] = {"waited_s": 1.0, "cpubusy": 0.5, "quiet_gate_met": True}
    b["rows"][0]["cool_down"] = None  # --no-cool-down
    b["rows"][1]["cool_down"]["cpubusy"] = None  # no reading
    b["rows"][2]["machine_before"] = {**MACHINE, "cpubusy": None}  # in a group, no reading
    b["rows"][0]["loadgen"]["rtt"]["p99_ns"] = 1  # would show in the span if counted
    s = scored(tmp_path, inproc_doc(), b)["e2e_summary"]["post_hoc_by_start_busy"]
    assert len(s["under_1"]["rows"]) == 10 and s["1_or_more"]["rows"] == []
    assert s["under_1"]["start_busy"] == [0.5, 0.5]
    assert s["under_1"]["busy_before_launch"] == [1.0, 1.0]
    assert s["under_1"]["p99_ns"][0] > 1
    assert s["1_or_more"] == {"rows": [], "start_busy": None, "busy_before_launch": None,
                              "p99_ns": None}  # fmt: skip


def test_machine_records_the_gate_reading_and_the_one_before_launch(tmp_path):
    a, b = inproc_doc(), e2e_doc()
    b["rows"][2]["machine_before"] = {**MACHINE, "cpubusy": 4.6}
    b["rows"][5]["machine_before"] = {**MACHINE, "cpubusy": 0.5}
    a["rows"][0]["cool_down"] = {**COOL, "cpubusy": 1.5}
    b["rows"][5]["cool_down"] = {**COOL, "cpubusy": 0.3}
    out = scored(tmp_path, a, b)
    assert out["machine"]["cool_down_cpubusy"] == [0.3, 1.5]
    assert out["machine"]["cpubusy_before_launch"] == [0.5, 4.6]
    split = out["e2e_summary"]["post_hoc_by_start_busy"]["under_1"]
    assert split["busy_before_launch"][1] == 4.6


def test_check_matches_its_own_build_and_catches_an_edit(tmp_path, capsys):
    pa, pb, out = tmp_path / "a.json", tmp_path / "b.json", tmp_path / "s.json"
    pa.write_text(json.dumps(inproc_doc()))
    pb.write_text(json.dumps(e2e_doc()))
    assert sc.main(["build", str(pa), str(pb), str(out)]) == 0
    assert sc.main(["check", str(out)]) == 0
    d = json.loads(out.read_text())
    d2 = copy.deepcopy(d)
    d2["claims"]["B6"] = False
    out.write_text(json.dumps(d2))
    assert sc.main(["check", str(out)]) == 1
