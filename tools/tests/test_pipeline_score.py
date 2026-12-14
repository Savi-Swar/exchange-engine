"""scripts/pipeline_score.py: the pipelined-appends A/B verdicts, one edge per bound."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location(
    "pipeline_score", REPO / "scripts" / "pipeline_score.py"
)
ps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ps)

C25, C50, PAIRS = ps.C25, ps.C50, ps.PAIRS
ORDERS = 600_000
NAMES = ["pass", "step", "append", "rewrite", "send", "apply", "queue", "commit", "hold", "call"]
# arm -> what a run of it looks like
SHAPE = {
    "base": {
        "step": 4.0,  # us per order on the leader
        "hold": 200.0,  # each follower's mean wait for its sender, us
        "commit": 400.0,  # mean us per order
        "built": 30.0,  # entries per order
        "sent": 5.0,
        "p50": 500_000,
        "p99": 1_400_000,
        "cpu": 3.0,  # cores at 25,000/s
    },
    "change": {
        "step": 2.0,
        "hold": 50.0,
        "commit": 220.0,
        "built": 2.0,
        "sent": 2.0,
        "p50": 350_000,
        "p99": 1_000_000,
        "cpu": 2.9,
    },
}
K = {k.split("_")[0]: k for k in ps.score({"rows": []})["held"]}


def stage(count=0, mean_us=0.0):
    hist = [0] * 24
    hist[5] = count
    return {"count": count, "sum_ns": round(count * mean_us * 1000), "hist": hist}


def info(pipe, failures=0, counts=(0, 0), **stages):
    return {
        "raft_stages": {n: stages.get(n, stage()) for n in NAMES},
        "appends_built": 0,
        "entries_built": counts[0],
        "appends_sent": 0,
        "entries_sent": counts[1],
        "appends_coalesced": 0,
        "raft_pipeline": pipe,
        "step_failures": failures,
    }


def row(cell, arm, pair, rate=25_000, **kw):
    v = {**SHAPE[arm], **kw}
    pipe = v.get("pipe", arm == "change")
    holds = v.get("holds", (v["hold"], v["hold"]))
    leader = info(
        pipe,
        counts=(round(v["built"] * ORDERS), round(v["sent"] * ORDERS)),
        failures=v.get("failures", 0),
        **{
            "pass": stage(300_000, 20.0),
            "step": stage(300_000, v["step"] * ORDERS / 300_000),
            "commit": stage(ORDERS, v["commit"]),
            "queue": stage(ORDERS, 20.0),
            "hold": stage(100_000, 70.0),
            "call": stage(100_000, 170.0),
        },
    )
    followers = [
        info(pipe, **{"pass": stage(100_000, 20.0), "hold": stage(100_000, h)}) for h in holds
    ]
    return {
        "cell": cell,
        "arm": arm,
        "pair": pair,
        "first": "base" if pair % 2 == 0 else "change",
        "replicas": 3,
        "server_args": ["--raft-tick-ms", "50"],
        "leader": 0,
        "leader_after": v.get("leader_after", 0),
        "elections_during_run": v.get("elections", 0),
        "converged": True,
        "log_reproduced": True,
        "machine_busy_cores": 3.4,
        "replicas_total": {"cpu": v["cpu"] * rate / 25_000, "runq_wait": 0.2},
        "raft_before": [info(pipe) for _ in range(3)],
        "raft_after": [leader, *followers],
        "loadgen": {
            "mode": "binary",
            "binary_client": "shared",
            "seconds": 24.0,
            "achieved_rate": v.get("achieved", rate),
            "offered_rate": rate,
            "errors": 0,
            "status_frames": 0,
            "streams_failed": 0,
            "rtt": {"p50_ns": v["p50"], "p99_ns": v["p99"], "p999_ns": 4 * v["p99"]},
        },
    }


def result(over=None):
    over = over or {}
    rows = []
    for cell, rate in ((C25, 25_000), (C50, 50_000)):
        for p in range(PAIRS):
            for arm in ("base", "change"):
                rows.append(over.get((cell, arm, p), row(cell, arm, p, rate)))
    return {"rows": rows}


def arm_rows(arm, pairs=range(PAIRS), **kw):
    return {(C25, arm, p): row(C25, arm, p, **kw) for p in pairs}


def one(arm, p, **kw):
    return {(C25, arm, p): row(C25, arm, p, **kw)}


def held(over=None):
    return ps.score(result(over))["held"]


def test_the_expected_shape_holds_all_nine_claims():
    s = ps.score(result())
    assert (s["held_count"], s["claims"]) == (9, 9), s["held"]
    assert s["base_runs_on_their_path"] == PAIRS
    assert s["ratios_by_first_arm"]["base"]["commit_25"] == 0.55
    assert s["cells"][C25]["change"]["sound_runs"] == PAIRS


@pytest.mark.parametrize("claim,key", [("A1", "built"), ("A2", "sent")])
def test_entry_bounds_hold_in_every_change_run(claim, key):
    assert held(one("change", 4, **{key: 2.2}))[K[claim]]
    assert not held(one("change", 4, **{key: 2.201}))[K[claim]]


def test_the_every_run_claims_need_all_six_change_runs():
    r = result()
    r["rows"] = [
        x for x in r["rows"] if not (x["cell"] == C25 and x["arm"] == "change" and x["pair"] == 5)
    ]
    h = ps.score(r)["held"]
    assert not h[K["A1"]] and not h[K["A2"]] and not h[K["A9"]]
    assert not h[K["A3"]]  # and the change-first group has no ratio


@pytest.mark.parametrize(
    "claim,key,ok,over",
    [
        ("A3", "step", 3.0, 3.01),
        ("A4", "hold", 100.0, 100.1),
        ("A5", "commit", 300.0, 300.1),
        ("A6", "p50", 425_000, 425_001),
        ("A7", "p99", 1_260_000, 1_260_001),
        ("A8", "cpu", 3.1499, 3.1501),  # 3.15 / 3.0 is not exact
    ],
)
def test_ratio_bounds(claim, key, ok, over):
    assert held(arm_rows("change", **{key: ok}))[K[claim]]
    assert not held(arm_rows("change", **{key: over}))[K[claim]]


def test_a_ratio_must_hold_in_each_first_arm_group():
    only_base_first = arm_rows("change", pairs=range(0, PAIRS, 2), commit=390.0)
    s = ps.score(result(only_base_first))
    assert s["ratios_by_first_arm"]["change"]["commit_25"] == 0.55
    assert s["ratios_by_first_arm"]["base"]["commit_25"] == 0.975
    assert not s["held"][K["A5"]]


def test_the_followers_wait_is_the_mean_of_the_two():
    assert held(arm_rows("change", holds=(0.0, 200.0)))[K["A4"]]  # mean 100: 0.50x
    assert not held(arm_rows("change", holds=(0.0, 200.4)))[K["A4"]]


def test_a_run_that_changed_leader_has_no_metrics_and_holds_nothing():
    over = one("change", 2, leader_after=1)
    s = ps.score(result(over))
    assert s["ratios_by_first_arm"]["base"]["step_25"] is None
    assert s["ratios_by_first_arm"]["base"]["rtt_p50_25"] == 0.7  # the client's view stays
    h = s["held"]
    assert not h[K["A1"]] and not h[K["A3"]] and not h[K["A5"]] and not h[K["A9"]]
    assert h[K["A6"]]


@pytest.mark.parametrize(
    "kw",
    [
        {"pipe": False},  # a change run on the stop-and-wait path
        {"elections": 1},
        {"achieved": 24_749},
        {"failures": 1},  # a sender's call or write failed during the run
    ],
)
def test_a9_each_rule_for_a_change_run(kw):
    assert not held(one("change", 1, **kw))[K["A9"]]


def test_a9_does_not_read_the_base_arm_but_reports_it():
    s = ps.score(result(one("base", 2, elections=1, failures=3)))
    assert s["held"][K["A9"]]
    assert s["cells"][C25]["base"]["sound_runs"] == PAIRS - 1
    assert s["cells"][C25]["base"]["runs_with_a_failed_send"] == 1
    wrong = ps.score(result(one("base", 2, pipe=True)))
    assert wrong["base_runs_on_their_path"] == PAIRS - 1
    assert wrong["cells"][C25]["base"]["sound_runs"] == PAIRS - 1


def test_a_send_failure_needs_the_counter_at_both_ends():
    r = row(C25, "change", 0)
    assert ps.no_failed_send(r)
    del r["raft_before"][1]["step_failures"]
    assert not ps.no_failed_send(r)
    r = row(C25, "change", 0)
    r["raft_after"][2] = None
    assert not ps.no_failed_send(r)


def test_the_50k_cell_is_data_only():
    over = {
        (C50, "change", p): row(C50, "change", p, rate=50_000, commit=9_000.0, p99=90_000_000)
        for p in range(PAIRS)
    }
    s = ps.score(result(over))
    assert (s["held_count"], s["claims"]) == (9, 9)
    assert s["ratios_by_first_arm"]["base"]["rtt_p99_50"] > 60


def test_build_and_check_round_trip(tmp_path, capsys):
    log = tmp_path / "123" / "o1" / "offload.log"
    log.parent.mkdir(parents=True)
    sha = "cd" * 20
    log.write_text(
        f"BUILD_OK\n{sha}\nMODEL: AMD EPYC 9V45\n==AB_JSON_BEGIN tick50\n"
        + json.dumps(result())
        + "\n==AB_JSON_END\n"
    )
    out = tmp_path / "r.json"
    assert ps.main(["build", str(out), "abc", "doc", str(log)]) == 0
    assert "9 of 9" in capsys.readouterr().out
    d = json.loads(out.read_text())
    assert d["runners"][0]["run"] == "123" and d["runners"][0]["built_commit"] == sha
    assert ps.main(["check", str(out)]) == 0
    d["runners"][0]["scored"]["held_count"] = 8
    out.write_text(json.dumps(d))
    assert ps.main(["check", str(out)]) == 1
