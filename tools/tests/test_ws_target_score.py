"""scripts/ws_target_score.py: the websocket fan-out target run's claims, from made-up runners."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "ws_target_score", REPO / "scripts" / "ws_target_score.py"
)
ws = importlib.util.module_from_spec(spec)
sys.modules["ws_target_score"] = ws
spec.loader.exec_module(ws)

C = "c" * 40
OLD, NEW = ws.OLD, ws.NEW
K4 = "4_new_cpu_per_delivery_at_least_0_90x_in_each_order"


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


def result_file(
    run="100",
    new=(1500.0, 1500.0, 1500.0),
    old=(1600.0, 1600.0, 1600.0),
    new_cores=(0.95, 0.95, 0.95),
    old_cores=(1.0, 1.0, 1.0),
    commit=C,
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
        "ci": {"runner_name": "GitHub Actions 1", "github_run_id": run},
        "variants": [{"name": k, "client_args": list(v)} for k, v in ws.VARIANTS.items()],
        "runs": runs,
    }


def entry(run="100", rc=0, off_commit=C, folder=None, **kw):
    """What load() reads from one offload download folder."""
    return {
        "folder": folder or f"offload-{run}-o123",
        "offload": {"rc": rc, "seconds": 300, "commit": off_commit},
        "wstarget": result_file(run=run, **kw),
    }


def made_raw(n=8, **kw) -> dict:
    return {str(100 + i): entry(str(100 + i), **kw) for i in range(n)}


def held(raw) -> dict:
    return {k: v["held"] for k, v in ws.score(raw, C)["claims"].items()}


def test_eight_runners_under_2_ms_meet_the_row_and_the_paired_claims():
    s = ws.score(made_raw(), C)
    h = {k: v["held"] for k, v in s["claims"].items()}
    assert h == {
        "1_all_8_under_2ms_row_met": True,
        "2_no_runner_under_2ms": False,
        "3_new_p99_no_worse_in_each_order": True,
        K4: True,
        "5_every_run_complete": True,
    }
    assert (s["under_target"], s["old_under_target"], s["complete"]) == (8, 8, True)
    assert s["run_ids"] == [str(100 + i) for i in range(8)]
    r = s["runners"][0]
    assert r["p99_us"] == 1500.0 and r["old_p99_us"] == 1600.0
    assert (r["offload_commit"], r["wstarget_commit"], r["offload_rc"]) == (C, C, 0)
    # 0.95 cores × 20 s / 3,000,000 deliveries = 6.333 µs per delivery
    assert abs(r["gw_us_per_delivery"][NEW][0] - 6.3333333) < 1e-6
    assert [p["order"] for p in r["pairs"]] == ["old_first", "new_first", "old_first"]


def test_a_runner_s_worst_repeat_decides_and_2_ms_exactly_misses():
    raw = made_raw()
    raw["103"] = entry("103", new=(1200.0, 2000.0, 1100.0))
    s = ws.score(raw, C)
    assert s["under_target"] == 7 and s["runners"][3]["p99_us"] == 2000.0
    assert s["worst_runner"] == {
        "run": "103",
        "cpu_model": "AMD EPYC 7763 64-Core Processor",
        "p99_us": 2000.0,
    }
    assert not held(raw)["1_all_8_under_2ms_row_met"]
    raw["103"] = entry("103", new=(1200.0, 1999.9, 1100.0))
    assert held(raw)["1_all_8_under_2ms_row_met"]


def test_every_runner_over_2_ms_holds_claim_2_and_one_under_breaks_it():
    raw = made_raw(new=(3000.0,) * 3, old=(3100.0,) * 3)
    h = held(raw)
    assert h["2_no_runner_under_2ms"] and not h["1_all_8_under_2ms_row_met"]
    raw["107"] = entry("107", new=(1900.0, 1950.0, 1999.0), model="Intel Xeon 6975P-C")
    assert not held(raw)["2_no_runner_under_2ms"]


def test_a_runner_with_no_folder_misses_and_the_paired_claims_are_scored_not_held():
    raw = made_raw(7, new=(3000.0,) * 3, old=(3100.0,) * 3)
    raw["199"] = None
    s = ws.score(raw, C)
    assert s["dispatched"] == 8 and not s["complete"] and s["under_target"] == 0
    # not held, never void: a lost runner cannot turn a miss into a void
    assert all(v["held"] is False for v in s["claims"].values())
    assert s["runners"][-1]["why"] == "no folder"


def test_seven_runners_are_not_the_fixed_count():
    s = ws.score(made_raw(7), C)
    assert not s["claims"]["1_all_8_under_2ms_row_met"]["held"]
    assert not s["claims"]["5_every_run_complete"]["held"]


def test_nine_files_with_eight_under_do_not_meet_the_row():
    raw = made_raw(8)
    raw["900"] = entry("900", new=(2500.0,) * 3)
    s = ws.score(raw, C)
    assert s["under_target"] == 8
    assert not s["claims"]["1_all_8_under_2ms_row_met"]["held"]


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
    s = ws.score(made_raw(new_cores=(0.901, 0.899, 0.901)), C)
    m = s["claims"][K4]["median_ratio"]
    assert abs(m["old_first"] - 0.901) < 1e-9 and abs(m["new_first"] - 0.899) < 1e-9
    assert not s["claims"][K4]["held"]
    assert held(made_raw(new_cores=(0.901,) * 3))[K4]
    assert not held(made_raw(new_cores=(0.899,) * 3))[K4]


def test_a_cpu_median_of_exactly_0_90_holds(monkeypatch):
    monkeypatch.setattr(ws, "order_medians", lambda rs, key: {o: 0.90 for o in ws.ORDERS})
    assert ws.score(made_raw(), C)["claims"][K4]["held"]
    monkeypatch.setattr(ws, "order_medians", lambda rs, key: {o: 1.0 for o in ws.ORDERS})
    assert ws.score(made_raw(), C)["claims"]["3_new_p99_no_worse_in_each_order"]["held"]


def test_order_medians_reads_each_order_s_pairs():
    rs = [
        {"pairs": [{"order": "old_first", "x": 0.9}, {"order": "new_first", "x": 0.8}]},
        {"pairs": [{"order": "old_first", "x": 1.1}, {"order": "old_first", "x": 1.0}]},
        {"why": "no folder"},
    ]
    assert ws.order_medians(rs, "x") == {"old_first": 1.0, "new_first": 0.8}


def test_the_order_comes_from_each_run_s_position_not_its_repeat():
    raw = made_raw(new=(1500.0, 1700.0, 1500.0))
    for e in raw.values():  # swap who ran first in every repeat
        for r in e["wstarget"]["runs"]:
            r["position"] = 1 - r["position"]
    m = ws.score(raw, C)["claims"]["3_new_p99_no_worse_in_each_order"]["median_ratio"]
    assert m["new_first"] < 1.0 < m["old_first"]


def bad(mutate, **kw) -> dict:
    e = entry("1", **kw)
    mutate(e["wstarget"])
    return ws.runner("1", e, C)


@pytest.mark.parametrize(
    "field,value",
    [
        ("exit_code", 1),
        ("complete", False),
        ("dropped_subscribers", 1),
        ("errors", 1),
        ("subscribers", 999),
        ("offered_rate", 1000),
        ("sender_saturated", True),
        ("ws_threads", 4),
    ],
)
def test_a_run_that_is_not_whole_or_paced_does_not_count(field, value):
    def m(f):
        f["runs"][2][field] = value

    r = bad(m)
    assert not r["valid"] and not r["under_target"]
    assert r["why"] == "a run is not whole, paced, on its path, or measured"


def test_a_run_off_its_gateway_path_or_unmeasured_or_short_does_not_count():
    def wrong_path(f):
        f["runs"][1]["ws_gateway"]["wait"] = "poll"

    def three_writers(f):
        f["runs"][4]["ws_gateway"]["writers"] = 3

    def no_exact(f):
        del f["runs"][5]["latency_exact_us"]

    def no_cpu(f):
        f["runs"][0]["cpu"] = {}

    def a_run_short(f):
        f["runs"].pop()

    for m in (wrong_path, three_writers, no_exact, no_cpu, a_run_short):
        r = bad(m)
        assert not r["valid"] and not r["under_target"], m.__name__


def test_the_variants_must_be_the_written_ones():
    def four_readers(f):
        f["variants"][1]["client_args"] = [
            "4" if a == "3" else a for a in f["variants"][1]["client_args"]
        ]

    r = bad(four_readers)
    assert r["why"] == "variants are not old_w4c3 and new_w4c3 as written"


def test_both_commits_must_be_the_full_pin():
    assert ws.runner("1", entry("1"), C)["valid"]
    r = ws.runner("1", entry("1", commit="c" * 7), C)
    assert r["why"] == "wstarget.json commit is not the pin"
    r = ws.runner("1", entry("1", commit="d" * 40), C)
    assert r["why"] == "wstarget.json commit is not the pin"
    r = ws.runner("1", entry("1", off_commit="d" * 40), C)
    assert r["why"] == "offload.json commit is not the pin"


def test_a_job_that_exited_non_zero_is_a_miss_even_with_a_whole_file():
    s = ws.score(made_raw(), C)
    assert s["claims"]["1_all_8_under_2ms_row_met"]["held"]
    raw = made_raw()
    raw["104"] = entry("104", rc=1)
    s = ws.score(raw, C)
    r = s["runners"][4]
    assert r["returned"] and not r["valid"] and r["why"] == "offload rc is not 0"
    assert s["dispatched"] == 8 and s["under_target"] == 7
    assert not s["claims"]["1_all_8_under_2ms_row_met"]["held"]
    assert not s["claims"]["5_every_run_complete"]["held"]


def test_a_folder_without_its_files_is_a_miss():
    e = entry("1")
    e["wstarget"] = None
    assert ws.runner("1", e, C)["why"] == "no wstarget.json"
    e = entry("1")
    e["offload"] = None
    assert ws.runner("1", e, C)["why"] == "no offload.json"


def test_the_folder_and_the_file_must_name_the_run_id():
    r = ws.runner("1", entry("1", folder="offload-2-o123"), C)
    assert r["why"] == "folder is not offload-<this run id>-<token>"
    r = ws.runner("1", entry("1", folder="somewhere"), C)
    assert r["why"] == "folder is not offload-<this run id>-<token>"
    # one runner's files copied into a second run's folder do not score twice
    copied = entry("1", folder="offload-2-o999")
    assert ws.runner("2", copied, C)["why"] == "wstarget.json is from another run"


def folders(tmp_path, runs, mutate=None):
    args = []
    for run in runs:
        d = tmp_path / f"offload-{run}-o1"
        d.mkdir()
        e = entry(run, new=(2500.0, 2600.0, 2700.0), old=(2600.0,) * 3)
        if mutate:
            mutate(run, e)
        (d / "offload.json").write_text(json.dumps(e["offload"]))
        if e["wstarget"] is not None:
            (d / "wstarget.json").write_text(json.dumps(e["wstarget"]))
        args.append(f"{run}={d}")
    return args


def test_build_then_check_round_trips_and_a_tampered_file_differs(tmp_path):
    args = folders(tmp_path, [str(500 + i) for i in range(7)]) + ["599=-"]
    out = tmp_path / "score.json"
    assert ws.main(["build", str(out), "--commit", C, *args]) == 0
    doc = json.loads(out.read_text())
    assert doc["dispatched"] == 8 and doc["raw"]["599"] is None
    assert doc["run_ids"] == [str(500 + i) for i in range(7)] + ["599"]
    assert doc["runners"][0]["folder"] == "offload-500-o1"
    assert ws.main(["check", str(out)]) == 0
    doc["runners"][0]["p99_us"] = 1.0
    out.write_text(json.dumps(doc))
    assert ws.main(["check", str(out)]) == 1


def test_build_reads_a_partial_file_as_a_miss(tmp_path):
    def partial(run, e):
        if run == "500":
            e["wstarget"] = None

    args = folders(tmp_path, [str(500 + i) for i in range(8)], partial)
    (tmp_path / "offload-500-o1" / "wstarget.json").write_text('{"runs": [')
    out = tmp_path / "score.json"
    assert ws.main(["build", str(out), "--commit", C, *args]) == 0
    doc = json.loads(out.read_text())
    assert doc["runners"][0]["why"] == "no wstarget.json" and not doc["complete"]


def test_build_wants_the_full_sha_eight_runs_and_no_run_twice(tmp_path):
    o = str(tmp_path / "o.json")
    eight = [f"{500 + i}=-" for i in range(8)]
    assert ws.main(["build", o, "--commit", "c" * 7, *eight]) == 2
    assert ws.main(["build", o, "--commit", C, *eight[:7]]) == 2
    assert ws.main(["build", o, "--commit", C, *eight, "900=-"]) == 2
    assert ws.main(["build", o, "--commit", C, *eight[:7], "500=-"]) == 2
    assert ws.main(["build", o, "--commit", C, *eight[:7], "abc=-"]) == 2
    assert ws.main(["build", o, "--commit", C, *eight]) == 0


def test_the_job_and_run_scripts_pass_exactly_the_scored_setup():
    sh = (REPO / "scripts" / "ws_target_run.sh").read_text()
    base = " ".join(ws.WS)
    assert f'WS="{base}"' in sh
    for name, args in ws.VARIANTS.items():
        assert args[: len(ws.WS)] == ws.WS
        assert f'"{name}=$WS {" ".join(args[len(ws.WS) :])}"' in sh
    assert "--subscribers 1000 --rate 100 --seconds 20 --repeat 3" in sh
    assert (
        'EXCHANGE_COMMIT=$(git -C "$REPO" rev-parse HEAD)' in sh and "export EXCHANGE_COMMIT" in sh
    )
    job = (REPO / "scripts" / "ws_target_job.sh").read_text()
    assert "-DEXCHANGE_BUILD_GRPC=ON -DEXCHANGE_BUILD_TESTS=OFF" in job
    assert "--target exchange_server md_ws_gateway md_fanout" in job
    assert 'exec scripts/ws_target_run.sh build "$OUT/wstarget.json"' in job


def test_the_prediction_states_the_scorer_s_rules():
    doc = (REPO / ws.PREDICTION).read_text()
    for s in (
        "first 8 dispatches",
        "one at a time",
        "exit 75",
        "`offload-<run id>-<token>`",
        "scored as not held",
        "worst of its 3",
        "under 2,000 µs",
        "0.90",
        "`old_w4c3`",
        "`new_w4c3`",
        "scripts/ws_target_score.py",
        "scripts/ws_target_run.sh",
        "scripts/ws_target_job.sh",
        "EXCHANGE_COMMIT",
    ):
        assert s in doc, s
