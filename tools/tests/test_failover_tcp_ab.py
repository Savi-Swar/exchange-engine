"""The exploratory A/B behind bench/predictions/2026-12-21-failover-stale-tcp.md: main
(4b9235a) against the Raft TCP sender fix (b8e47a0), 4 offload jobs of 4 blocks of 100
kills, fsync on. The committed report recomputes from the 16 block files, and every
figure the prediction's table quotes is the report's."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
REPORT = REPO / "bench/results/failover-tcp-ab-20261221.json"
PREDICTION = REPO / "bench/predictions/2026-12-21-failover-stale-tcp.md"
JOBS = ("50919827433", "50919914481", "50920678393", "50922319575")


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


pv = load("failover_prevote_report")
R = json.loads(REPORT.read_text())["sets"]


def arms(job: str) -> tuple[dict, dict]:
    return R[f"{job}-main-4b9235a"], R[f"{job}-fix-b8e47a0"]


def test_report_recomputes_and_names_each_block_once():
    assert pv.main(["check", str(REPORT)]) == 0
    files = [f for s in R.values() for f in s["files"]]
    assert len(files) == len(set(files)) == 16
    for job in JOBS:
        main, fix = arms(job)
        assert all(f.endswith("-A.json") for f in main["files"])
        assert all(f.endswith("-B.json") for f in fix["files"])
        assert main["kills_traced_total"] == fix["kills_traced_total"] == 200
        # one runner per job: both arms on the same CPU
        assert {r["cpu_model"] for r in main["runs"] + fix["runs"]} == {
            main["runs"][0]["cpu_model"]
        }


def test_prediction_table_is_the_report():
    text = PREDICTION.read_text()
    for job in JOBS:
        main, fix = arms(job)
        row = re.search(rf"^\| {job} \|.*$", text, re.M).group(0)
        cells = [c.strip() for c in row.strip("|").split("|")]
        assert cells[3] == f"{main['second_round_total']} / {fix['second_round_total']}"
        assert cells[4] == f"{main['under_100ms_total']} / {fix['under_100ms_total']}"


def test_fix_wins_in_every_job_and_the_quoted_totals():
    fix_second = fix_over = main_over = main_over_second = 0
    for job in JOBS:
        main, fix = arms(job)
        assert fix["second_round_total"] * 4 < main["second_round_total"]
        assert fix["under_100ms_total"] > main["under_100ms_total"]
        fix_second += fix["second_round_total"]
        fix_over += fix["over_100ms_total"]
        main_over += main["over_100ms_total"]
        main_over_second += main["over_100ms_second_round_total"]
    assert round(100 * fix_second / 800, 1) == 6.1
    assert (main_over, main_over_second, fix_over) == (128, 126, 2)
    # the fix's two slow kills both had a stalled survivor; one of them also took more
    # pre-vote rounds (the other survivor waited on the stalled one)
    fix_runs = [r for job in JOBS for r in arms(job)[1]["runs"]]
    assert sum(r["over_100ms_dropped_ticks"] for r in fix_runs) == 2
    assert sum(r["over_100ms_second_round"] for r in fix_runs) == 1


def test_quoted_text_figures_from_the_block_files():
    """The prediction's prose: 6.1% pooled second rounds with the fix, failover medians
    66.9 ms (fix) and 79.3 ms (main), and survivor stalls as common in both arms."""
    import statistics

    text = PREDICTION.read_text()
    fix_second = sum(arms(j)[1]["second_round_total"] for j in JOBS)
    assert f"the second-round rate ({100 * fix_second / 800:.1f}% pooled)" in text
    med, stalled = {}, {}
    for arm in "AB":
        kills = [
            k
            for f in sorted(REPORT.parent.glob(f"failover-tcp-ab-5*-{arm}.json"))
            for k in json.loads(f.read_text())["kill_detail"]
            if k.get("failover_ms") is not None
        ]
        assert len(kills) == 800
        med[arm] = round(statistics.median(k["failover_ms"] for k in kills), 1)
        stalled[arm] = sum(
            any(s["dropped_ticks"] > 0 for s in k["survivors"].values()) for k in kills
        )
    assert f"median is {med['B']} ms ({med['A']} ms on main)" in text
    assert (med["A"], med["B"]) == (79.3, 66.9)
    # "Survivor stalls were as common with main as with the fix"
    assert (stalled["A"], stalled["B"]) == (7, 8)
