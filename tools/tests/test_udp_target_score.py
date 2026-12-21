"""scripts/udp_target_score.py: the UDP fan-out target run's claims, from made-up runners."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "udp_target_score", REPO / "scripts" / "udp_target_score.py"
)
us = importlib.util.module_from_spec(spec)
sys.modules["udp_target_score"] = us
spec.loader.exec_module(us)

C = "c" * 40


def runner_file(p99s=(1200.0, 1300.0, 1250.0), commit=C, model="AMD EPYC 9V74 80-Core Processor"):
    return {
        "_source": "scripts/udp_cost_profile.sh",
        "configs": "target",
        "commit": commit,
        "cpu_model": model,
        "host": "runnervm0",
        "kernel": "6.8.0",
        "runner_name": "GitHub Actions 1",
        "runs": [
            {
                "config": "u1000",
                "repeat": i + 1,
                "fanout": {
                    "subscribers": 1000,
                    "complete": True,
                    "udp_gaps": 0,
                    "dropped_subscribers": 0,
                    "latency_us": {"p99": 1179.648},
                    "latency_exact_us": {"p99": p},
                },
            }
            for i, p in enumerate(p99s)
        ],
    }


def made_raw(n=8) -> dict:
    return {str(100 + i): runner_file() for i in range(n)}


def held(raw) -> dict:
    return {k: v["held"] for k, v in us.score(raw, C)["claims"].items()}


def test_eight_runners_under_2_ms_hold_every_claim():
    s = us.score(made_raw(), C)
    assert all(v["held"] for v in s["claims"].values())
    assert (s["under_target"], s["slowest_p99_us"], s["complete"]) == (8, 1300.0, True)


def test_a_runner_s_worst_repeat_decides_and_2_ms_exactly_misses():
    raw = made_raw()
    raw["101"] = runner_file((1200.0, 2000.0, 1100.0))
    s = us.score(raw, C)
    assert s["under_target"] == 7 and s["runners"][1]["p99_us"] == 2000.0
    h = held(raw)
    assert h["1_at_least_6_of_8_under_2ms"] and not h["2_all_8_under_2ms_row_met"]
    raw["101"] = runner_file((1200.0, 1999.9, 1100.0))
    assert held(raw)["2_all_8_under_2ms_row_met"]


def test_six_of_eight_holds_claim_1_and_five_does_not():
    raw = made_raw()
    for r in ("100", "101"):
        raw[r] = runner_file((2500.0, 1000.0, 1000.0))
    assert held(raw)["1_at_least_6_of_8_under_2ms"]
    raw["102"] = runner_file((2100.0, 1000.0, 1000.0))
    assert not held(raw)["1_at_least_6_of_8_under_2ms"]


def test_slowest_runner_under_3_ms():
    raw = made_raw()
    raw["107"] = runner_file((2999.0, 1000.0, 1000.0))
    assert held(raw)["3_slowest_runner_under_3ms"]
    raw["107"] = runner_file((3000.0, 1000.0, 1000.0))
    assert not held(raw)["3_slowest_runner_under_3ms"]


def test_a_runner_that_never_returned_counts_as_a_miss():
    raw = made_raw()
    raw["103"] = None
    s = us.score(raw, C)
    assert s["under_target"] == 7 and not s["complete"]
    h = held(raw)
    assert h["1_at_least_6_of_8_under_2ms"] and not h["2_all_8_under_2ms_row_met"]
    assert not h["3_slowest_runner_under_3ms"] and not h["4_every_run_complete"]


def test_a_spoiled_runner_counts_as_a_miss_and_the_run_is_incomplete():
    for spoil in (
        lambda f: f.update(commit="d" * 40),
        lambda f: f.update(configs="subs"),
        lambda f: f["runs"].pop(),
        lambda f: f["runs"][0].update(config="u100"),
        lambda f: f["runs"][1]["fanout"].update(complete=False),
        lambda f: f["runs"][1]["fanout"].update(udp_gaps=3),
        lambda f: f["runs"][2]["fanout"].update(dropped_subscribers=1),
        lambda f: f["runs"][2]["fanout"].update(subscribers=100),
        lambda f: f["runs"][0]["fanout"].pop("latency_exact_us"),
    ):
        raw = made_raw()
        spoil(raw["104"])
        s = us.score(raw, C)
        assert s["under_target"] == 7 and not s["complete"], spoil
        assert not held(raw)["2_all_8_under_2ms_row_met"]


def test_seven_or_nine_runners_fail_the_share_claims():
    for n in (7, 9):
        h = held(made_raw(n))
        assert not h["1_at_least_6_of_8_under_2ms"] and not h["2_all_8_under_2ms_row_met"]


def test_the_histogram_figure_is_kept_but_never_judged():
    raw = made_raw()
    for f in raw.values():
        for r in f["runs"]:
            r["fanout"]["latency_us"]["p99"] = 2031.616  # a bucket's lower edge, over 2 ms
    assert all(held(raw).values())


def test_build_then_check_and_check_catches_an_edit(tmp_path):
    raw = made_raw()
    pairs = []
    for run, f in raw.items():
        (tmp_path / f"{run}.json").write_text(json.dumps(f))
        pairs.append(f"{run}={tmp_path / f'{run}.json'}")
    pairs[3] = pairs[3].split("=")[0] + "=-"
    out = tmp_path / "score.json"
    assert us.main(["build", str(out), "--commit", C, *pairs]) == 0
    doc = json.loads(out.read_text())
    assert doc["raw"]["103"] is None and doc["under_target"] == 7
    assert us.main(["check", str(out)]) == 0
    for edit in (
        lambda d: d["raw"]["100"]["runs"][0]["fanout"]["latency_exact_us"].update(p99=2500.0),
        lambda d: d["claims"]["1_at_least_6_of_8_under_2ms"].update(held=False),
        lambda d: d.update(under_target=8),
        lambda d: d["runners"][0].update(host="elsewhere"),
    ):
        bad = copy.deepcopy(doc)
        edit(bad)
        out.write_text(json.dumps(bad))
        assert us.main(["check", str(out)]) == 1


def test_seven_or_nine_runners_are_never_complete():
    for n in (7, 9):
        s = us.score(made_raw(n), C)
        assert not s["complete"] and s["slowest_p99_us"] is None
        h = held(made_raw(n))
        assert not h["3_slowest_runner_under_3ms"] and not h["4_every_run_complete"]


def test_nine_runners_with_exactly_eight_under_do_not_meet_the_row():
    raw = made_raw(9)
    raw["108"] = runner_file((2500.0, 1000.0, 1000.0))
    s = us.score(raw, C)
    assert s["under_target"] == 8 and not held(raw)["2_all_8_under_2ms_row_met"]


def test_an_incomplete_run_reports_no_slowest_runner():
    raw = made_raw()
    raw["105"]["runs"][0]["fanout"].update(udp_gaps=1)
    raw["106"] = runner_file((2900.0, 1000.0, 1000.0))
    s = us.score(raw, C)
    assert not s["complete"] and s["slowest_p99_us"] is None
    assert s["claims"]["3_slowest_runner_under_3ms"]["slowest_p99_us"] is None
