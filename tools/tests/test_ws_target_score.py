"""scripts/ws_target_score.py: the websocket fan-out target run's claims, from made-up runners."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "ws_target_score", REPO / "scripts" / "ws_target_score.py"
)
ws = importlib.util.module_from_spec(spec)
sys.modules["ws_target_score"] = ws
spec.loader.exec_module(ws)

C = "c" * 40
OLD, NEW = ws.OLD, ws.NEW


def run_row(name, rep, pos, p99, gw_cores):
    wait, write = ws.PATH[name]
    return {
        "variant": name,
        "repeat": rep,
        "position": pos,
        "exit_code": 0,
        "complete": True,
        "dropped_subscribers": 0,
        "errors": 0,
        "subscribers": 1000,
        "offered_rate": 100,
        "sender_saturated": False,
        "ws_threads": 3,
        "drive_s": 20.0,
        "deliveries": 3_000_000,
        "latency_exact_us": {"p99": p99},
        "cpu": {"gateway_cores": gw_cores},
        "ws_gateway": {"writers": 4, "wait": wait, "write": write},
    }


def runner_file(
    new=(1500.0, 1500.0, 1500.0),
    old=(1600.0, 1600.0, 1600.0),
    new_cores=(0.95, 0.95, 0.95),
    old_cores=(1.0, 1.0, 1.0),
    commit="c" * 7,
    model="AMD EPYC 7763 64-Core Processor",
):
    """mdfanout's layout: old first on repeats 0 and 2, new first on repeat 1."""
    runs = []
    for rep in range(3):
        first_old = rep % 2 == 0
        o = run_row(OLD, rep, 0 if first_old else 1, old[rep], old_cores[rep])
        n = run_row(NEW, rep, 1 if first_old else 0, new[rep], new_cores[rep])
        runs += [o, n] if first_old else [n, o]
    return {
        "commit": commit,
        "machine": {"cpu": model, "cores": 4},
        "ci": {"runner_name": "GitHub Actions 1", "github_run_id": "1"},
        "variants": [{"name": k, "client_args": list(v)} for k, v in ws.VARIANTS.items()],
        "runs": runs,
    }


def made_raw(n=8, **kw) -> dict:
    return {str(100 + i): runner_file(**kw) for i in range(n)}


def held(raw) -> dict:
    return {k: v["held"] for k, v in ws.score(raw, C)["claims"].items()}


def test_eight_runners_under_2_ms_meet_the_row_and_the_paired_claims():
    s = ws.score(made_raw(), C)
    h = {k: v["held"] for k, v in s["claims"].items()}
    assert h == {
        "1_all_8_under_2ms_row_met": True,
        "2_no_runner_under_2ms": False,
        "3_new_p99_no_worse_in_each_order": True,
        "4_new_cpu_per_delivery_at_least_0_90x_in_each_order": True,
        "5_every_run_complete": True,
    }
    assert (s["under_target"], s["old_under_target"], s["complete"]) == (8, 8, True)
    r = s["runners"][0]
    assert r["p99_us"] == 1500.0 and r["old_p99_us"] == 1600.0
    # 0.95 cores × 20 s / 3,000,000 deliveries = 6.333 µs per delivery
    assert abs(r["gw_us_per_delivery"][NEW][0] - 6.3333333) < 1e-6
    assert [p["order"] for p in r["pairs"]] == ["old_first", "new_first", "old_first"]


def test_a_runner_s_worst_repeat_decides_and_2_ms_exactly_misses():
    raw = made_raw()
    raw["103"] = runner_file(new=(1200.0, 2000.0, 1100.0))
    s = ws.score(raw, C)
    assert s["under_target"] == 7 and s["runners"][3]["p99_us"] == 2000.0
    assert s["worst_runner"] == {
        "run": "103",
        "cpu_model": "AMD EPYC 7763 64-Core Processor",
        "p99_us": 2000.0,
    }
    assert not held(raw)["1_all_8_under_2ms_row_met"]
    raw["103"] = runner_file(new=(1200.0, 1999.9, 1100.0))
    assert held(raw)["1_all_8_under_2ms_row_met"]


def test_every_runner_over_2_ms_holds_claim_2_and_one_under_breaks_it():
    raw = made_raw(new=(3000.0,) * 3, old=(3100.0,) * 3)
    h = held(raw)
    assert h["2_no_runner_under_2ms"] and not h["1_all_8_under_2ms_row_met"]
    raw["107"] = runner_file(new=(1900.0, 1950.0, 1999.0), model="Intel Xeon 6975P-C")
    assert not held(raw)["2_no_runner_under_2ms"]


def test_a_runner_with_no_file_misses_the_row_and_voids_the_paired_claims():
    raw = made_raw(7, new=(3000.0,) * 3, old=(3100.0,) * 3)
    raw["199"] = None
    s = ws.score(raw, C)
    assert s["dispatched"] == 8 and not s["complete"] and s["under_target"] == 0
    assert not any(v["held"] for v in s["claims"].values())
    assert s["runners"][-1]["why"] == "no result"


def test_seven_runners_are_not_the_fixed_count():
    s = ws.score(made_raw(7), C)
    assert not s["claims"]["1_all_8_under_2ms_row_met"]["held"]
    assert not s["claims"]["5_every_run_complete"]["held"]


def test_the_p99_claim_must_hold_in_each_run_order():
    # new is worse only when it runs first (repeat 1): the old_first median is fine
    raw = made_raw(new=(1500.0, 1700.0, 1500.0))
    s = ws.score(raw, C)
    m = s["claims"]["3_new_p99_no_worse_in_each_order"]["median_ratio"]
    assert m["old_first"] < 1.0 < m["new_first"]
    assert not s["claims"]["3_new_p99_no_worse_in_each_order"]["held"]
    # equal p99s are no worse
    assert held(made_raw(new=(1600.0,) * 3))["3_new_p99_no_worse_in_each_order"]


def test_the_cpu_claim_needs_0_90_in_each_order():
    k = "4_new_cpu_per_delivery_at_least_0_90x_in_each_order"
    s = ws.score(made_raw(new_cores=(0.901, 0.899, 0.901)), C)
    m = s["claims"][k]["median_ratio"]
    assert abs(m["old_first"] - 0.901) < 1e-9 and abs(m["new_first"] - 0.899) < 1e-9
    assert not s["claims"][k]["held"]
    assert held(made_raw(new_cores=(0.901,) * 3))[k]
    assert not held(made_raw(new_cores=(0.899,) * 3))[k]


def test_the_order_comes_from_each_run_s_position_not_its_repeat():
    f = runner_file(new=(1500.0, 1700.0, 1500.0))
    for r in f["runs"]:  # swap who ran first in every repeat
        r["position"] = 1 - r["position"]
    raw = made_raw()
    raw = {k: copy.deepcopy(f) for k in raw}
    m = ws.score(raw, C)["claims"]["3_new_p99_no_worse_in_each_order"]["median_ratio"]
    assert m["new_first"] < 1.0 < m["old_first"]


def bad(mutate) -> dict:
    f = runner_file()
    mutate(f)
    return ws.runner("1", f, C)


def test_a_run_off_its_gateway_path_or_unpaced_or_short_does_not_count():
    def wrong_path(f):
        f["runs"][1]["ws_gateway"]["wait"] = "poll"

    def saturated(f):
        f["runs"][0]["sender_saturated"] = True

    def dropped(f):
        f["runs"][2]["dropped_subscribers"] = 1

    def incomplete(f):
        f["runs"][3]["complete"] = False

    def three_writers(f):
        f["runs"][4]["ws_gateway"]["writers"] = 3

    def no_exact(f):
        del f["runs"][5]["latency_exact_us"]

    def no_cpu(f):
        f["runs"][0]["cpu"] = {}

    def a_run_short(f):
        f["runs"].pop()

    def failed_exit(f):
        f["runs"][1]["exit_code"] = 1

    for m in (
        wrong_path,
        saturated,
        dropped,
        incomplete,
        three_writers,
        no_exact,
        no_cpu,
        a_run_short,
        failed_exit,
    ):
        r = bad(m)
        assert not r["valid"] and not r["under_target"], m.__name__


def test_the_variants_must_be_the_written_ones():
    def four_readers(f):
        f["variants"][1]["client_args"] = [
            "4" if a == "3" else a for a in f["variants"][1]["client_args"]
        ]

    r = bad(four_readers)
    assert r["why"] == "variants are not old_w4c3 and new_w4c3 as written"


def test_the_commit_is_checked_by_prefix_of_the_full_sha():
    assert ws.runner("1", runner_file(commit="c" * 7), C)["valid"]
    assert ws.runner("1", runner_file(commit=C), C)["valid"]
    assert not ws.runner("1", runner_file(commit="c" * 6), C)["valid"]
    assert ws.runner("1", runner_file(commit="d" * 7), C)["why"] == "not on the scored commit"


def test_build_then_check_round_trips_and_a_tampered_file_differs(tmp_path):
    files = []
    for i in range(7):
        p = tmp_path / f"r{i}.json"
        p.write_text(json.dumps(runner_file(new=(2500.0, 2600.0, 2700.0), old=(2600.0,) * 3)))
        files.append(f"{i}={p}")
    out = tmp_path / "score.json"
    assert ws.main(["build", str(out), "--commit", C, *files, "7=-"]) == 0
    doc = json.loads(out.read_text())
    assert doc["dispatched"] == 8 and doc["raw"]["7"] is None
    assert ws.main(["check", str(out)]) == 0
    doc["runners"][0]["p99_us"] = 1.0
    out.write_text(json.dumps(doc))
    assert ws.main(["check", str(out)]) == 1


def test_build_wants_the_full_sha(tmp_path):
    assert ws.main(["build", str(tmp_path / "o.json"), "--commit", "c" * 7, "1=-"]) == 2


def test_the_run_script_passes_exactly_the_scored_variants():
    sh = (REPO / "scripts" / "ws_target_run.sh").read_text()
    base = " ".join(ws.WS)
    assert f'WS="{base}"' in sh
    for name, args in ws.VARIANTS.items():
        assert args[: len(ws.WS)] == ws.WS
        assert f'"{name}=$WS {" ".join(args[len(ws.WS) :])}"' in sh
    assert "--subscribers 1000 --rate 100 --seconds 20 --repeat 3" in sh


def test_the_prediction_states_the_scorer_s_constants():
    doc = (REPO / ws.PREDICTION).read_text()
    for s in (
        "8 runners",
        "worst of its 3",
        "under 2,000 µs",
        "0.90",
        "`old_w4c3`",
        "`new_w4c3`",
        "scripts/ws_target_score.py",
        "scripts/ws_target_run.sh",
    ):
        assert s in doc, s
