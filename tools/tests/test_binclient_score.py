"""scripts/binclient_score.py: the binary client A/B verdicts and their guards."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "binclient_score", REPO / "scripts" / "binclient_score.py"
)
bs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bs)

# arm -> (client run-queue cores, rtt p99 ns, response p99 ns)
SHAPE = {"base": (2.2, 600_000, 900_000), "change": (0.2, 300_000, 500_000)}


def row(cell, arm, pair, first, runq=None, p99=None, resp=None, achieved=50_000, client=None):
    q, p, rp = SHAPE[arm]
    if cell == bs.U:
        p = p * 2
    return {
        "cell": cell,
        "arm": arm,
        "pair": pair,
        "first": first,
        "perf": False,
        "server": "echo" if cell == bs.E else "engine",
        "log_reproduced": None if cell == bs.E else True,
        "machine_busy_cores": 2.0,
        "server_threads": {"total": {"cpu": 0.5}},
        "loadgen_threads": {"total": {"cpu": 1.0, "runq_wait": q if runq is None else runq}},
        "loadgen": {
            "mode": "binary",
            "binary_client": client or ("per-symbol" if arm == "base" else "shared"),
            "achieved_rate": achieved,
            "offered_rate": 50_000,
            "errors": 0,
            "rtt": {"p99_ns": p if p99 is None else p99, "p50_ns": 50_000, "p999_ns": 2 * p},
            "response_time": {"p99_ns": rp if resp is None else resp},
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


def test_the_expected_shape_holds_all_seven():
    s = bs.score(result())
    assert s["held_count"] == 7, s["held"]
    assert s["contended"] and s["rtt_bound_P"] == 0.8


def test_an_uncontended_runner_is_held_to_1x_not_0_8x():
    over = {
        (bs.P, "base", p): row(
            bs.P, "base", p, "base" if p % 2 == 0 else "change", runq=0.5, p99=330_000
        )
        for p in range(6)
    }
    s = bs.score(result(over))
    assert not s["contended"] and s["rtt_bound_P"] == 1.0
    assert s["held"]["4_rtt_p99_P_at_most_bound"]  # 300/330 = 0.91


def test_a_client_that_sends_less_is_not_sound():
    over = {(bs.P, "change", 3): row(bs.P, "change", 3, "change", achieved=49_000)}
    assert not bs.score(result(over))["held"]["7_every_run_sound"]


def test_a_row_from_the_wrong_client_is_not_sound():
    over = {(bs.E, "change", 2): row(bs.E, "change", 2, "base", client="per-symbol")}
    assert not bs.score(result(over))["held"]["7_every_run_sound"]


def test_a_row_not_in_binary_mode_is_not_sound():
    r = row(bs.P, "base", 4, "base")
    r["loadgen"]["mode"] = "stream"
    assert not bs.score(result({(bs.P, "base", 4): r}))["held"]["7_every_run_sound"]


def test_an_engine_run_whose_log_did_not_replay_is_not_sound():
    r = row(bs.U, "change", 1, "change")
    assert r["server"] == "engine"
    r["log_reproduced"] = False
    assert not bs.score(result({(bs.U, "change", 1): r}))["held"]["7_every_run_sound"]


def test_one_shared_run_over_1ms_misses_the_target():
    over = {(bs.P, "change", 5): row(bs.P, "change", 5, "change", p99=1_000_000)}
    assert not bs.score(result(over))["held"]["3_shared_rtt_p99_under_1ms_every_P_run"]


def test_a_late_client_fails_the_response_guard_in_one_group():
    over = {
        (bs.P, "change", p): row(bs.P, "change", p, "change", resp=2_000_000) for p in (1, 3, 5)
    }
    s = bs.score(result(over))
    assert s["ratios_by_first_arm"]["base"]["response_p99_P"] <= 1.0
    assert not s["held"]["2_response_p99_P_at_most_1.0x"]


def test_check_catches_an_edited_row(tmp_path):
    res = result()
    d = {"runners": [{"run": "1", "scored": bs.score(res), "result": res}]}
    p = tmp_path / "r.json"
    p.write_text(json.dumps(d))
    assert bs.main(["check", str(p)]) == 0
    d["runners"][0]["result"]["rows"][0]["loadgen_threads"]["total"]["runq_wait"] = 0.01
    p.write_text(json.dumps(d))
    assert bs.main(["check", str(p)]) == 1
