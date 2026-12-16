"""scripts/raft_tcp_score.py: the Raft-over-TCP A/B verdicts, one edge per bound, and
the committed result (bench/results/rafttcp-ab-gha-49711686121-20261216.json) as the
scorer's own output on its raw rows. README.md, DESIGN.md 17.7 and the prediction's
outcome quote its `scored` blocks."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
RESULT = REPO / "bench" / "results" / "rafttcp-ab-gha-49711686121-20261216.json"
sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location(
    "raft_tcp_score", REPO / "scripts" / "raft_tcp_score.py"
)
ts = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ts)

CELL, PAIRS = ts.CELL, ts.PAIRS
SLOW = "AMD EPYC 7763 64-Core Processor"
MET = "Intel(R) Xeon(R) 6975P-C"
# arm -> one run on a runner where the target is not met (cpu in cores at 25,000/s,
# so base is 100 us per order and change 70)
SHAPE = {
    "base": {"cpu": 2.5, "p50": 400_000, "p99": 1_000_000},
    "change": {"cpu": 1.75, "p50": 300_000, "p99": 700_000},
}
# the same on the Xeon 6975P-C, where every change run is under 500 us
SHAPE_MET = {
    "base": {"cpu": 2.5, "p50": 200_000, "p99": 300_000},
    "change": {"cpu": 1.75, "p50": 150_000, "p99": 200_000},
}


def first_of(pair: int) -> str:
    return "base" if pair % 2 == 0 else "change"


def row(arm, pair, shape=SHAPE, **kw):
    v = {**shape[arm], **kw}
    tcp = v.get("tcp", 1 if arm == "change" else 0)
    pipes = v.get("pipes", 0 if arm == "change" else 1)
    return {
        "cell": CELL,
        "arm": arm,
        "pair": pair,
        "first": first_of(pair),
        "replicas": v.get("replicas", 3),
        "server_args": ["--raft-tick-ms", str(v.get("tick", 50))],
        "leader": 0,
        "leader_after": v.get("leader_after", 0),
        "elections_during_run": v.get("elections", 0),
        "converged": v.get("converged", True),
        "log_reproduced": v.get("log_reproduced", True),
        "machine_busy_cores": 2.0,
        "replicas_total": {"cpu": v["cpu"], "runq_wait": 0.2},
        "raft_before": [{"raft_tcp_connects": 0, "pipe_opens": 0} for _ in range(3)],
        "raft_after": v.get(
            "after", [{"raft_tcp_connects": tcp, "pipe_opens": pipes} for _ in range(3)]
        ),
        "loadgen": {
            "mode": v.get("mode", "binary"),
            "binary_client": v.get("binary_client", "shared"),
            "achieved_rate": v.get("achieved", 25_000),
            "offered_rate": 25_000,
            "errors": v.get("errors", 0),
            "status_frames": v.get("status_frames", 0),
            "streams_failed": v.get("streams_failed", 0),
            "rtt": {"p50_ns": v["p50"], "p99_ns": v["p99"], "p999_ns": 3 * v["p99"]},
        },
    }


def result(over=None, shape=SHAPE, drop=()):
    over = over or {}
    rows = []
    for p in range(PAIRS):
        for arm in ("base", "change"):
            if (arm, p) not in drop:
                rows.append(over.get((arm, p), row(arm, p, shape)))
    return {"rows": rows}


def group(arm, first, shape=SHAPE, **kw):
    """Every run of `arm` in the pairs that ran `first` first."""
    return {(arm, p): row(arm, p, shape, **kw) for p in range(PAIRS) if first_of(p) == first}


def both(arm, shape=SHAPE, **kw):
    return {**group(arm, "base", shape, **kw), **group(arm, "change", shape, **kw)}


K = {k.split("_")[0]: k for k in ts.score(result(), SLOW)["held"]}


def held(over=None, model=SLOW, shape=SHAPE, drop=()):
    return ts.score(result(over, shape, drop), model)["held"]


def test_the_expected_shape_holds_every_claim_that_applies():
    s = ts.score(result(), SLOW)
    assert s["applies"] == [K["C1"], K["C2"], K["C3"], K["C5"], K["C6"]]
    assert (s["held_count"], s["claims"]) == (5, 5), s["held"]
    assert s["ratios_by_first_arm"]["base"] == {
        "replicas_cpu": 0.7,
        "rtt_p99": 0.7,
        "rtt_p50": 0.75,
    }
    m = ts.score(result(shape=SHAPE_MET), MET)
    assert m["applies"] == [K["C1"], K["C4"], K["C5"]]
    assert (m["held_count"], m["claims"]) == (3, 3), m["held"]
    assert m["held"][K["C2"]] is None and m["held"][K["C6"]] is None


# change values that put a ratio exactly on its bound, and just past it
@pytest.mark.parametrize(
    "claim,key,edge,past",
    [
        ("C1", "cpu", 2.0, 2.0025),  # 80 vs 100 us per order; 80.1
        ("C2", "p99", 800_000, 801_000),  # base 1,000,000 ns
        ("C3", "p50", 340_000, 340_400),  # base 400,000 ns
    ],
)
def test_a_ratio_on_its_bound_holds_and_past_it_does_not(claim, key, edge, past):
    assert held(both("change", **{key: edge}))[K[claim]] is True
    assert held(both("change", **{key: past}))[K[claim]] is False


def test_the_no_harm_bound_on_the_6975p_c_is_1_00():
    at = both("change", SHAPE_MET, p99=300_000)  # base 300,000 ns
    assert held(at, MET, SHAPE_MET)[K["C4"]] is True
    past = both("change", SHAPE_MET, p99=300_300)
    assert held(past, MET, SHAPE_MET)[K["C4"]] is False


def test_the_target_is_strictly_under_500_us_in_every_change_run():
    under = one_change(0, SHAPE_MET, p99=499_999)
    assert held(under, MET, SHAPE_MET)[K["C4"]] is True
    at = one_change(0, SHAPE_MET, p99=500_000)  # the group's median is unchanged
    assert ts.score(result(at, SHAPE_MET), MET)["ratios_by_first_arm"]["base"]["rtt_p99"] == 0.667
    assert held(at, MET, SHAPE_MET)[K["C4"]] is False
    # claim 6 says the target is NOT met elsewhere: every change run under it makes it false
    fast = both("change", p99=499_999, p50=200_000)
    assert held(fast)[K["C6"]] is False
    one_slow = {**fast, **one_change(3, p99=500_000, p50=200_000)}
    assert held(one_slow)[K["C6"]] is True


def one_change(pair, shape=SHAPE, **kw):
    return {("change", pair): row("change", pair, shape, **kw)}


@pytest.mark.parametrize("claim,key,past", [("C1", "cpu", 2.1), ("C2", "p99", 900_000)])
@pytest.mark.parametrize("first", ["base", "change"])
def test_a_ratio_must_hold_in_each_first_arm_group(claim, key, past, first):
    h = held(group("change", first, **{key: past}))
    assert h[K[claim]] is False
    other = "change" if first == "base" else "base"
    s = ts.score(result(group("change", first, **{key: past})), SLOW)
    assert s["ratios_by_first_arm"][other][{"cpu": "replicas_cpu", "p99": "rtt_p99"}[key]] <= 0.8


def test_one_run_past_the_bound_moves_no_median_of_three():
    assert held(one_change(1, p99=2_000_000))[K["C2"]] is True


def test_a_group_with_a_run_missing_has_no_ratio_and_holds_nothing():
    s = ts.score(result(drop={("change", 1)}), SLOW)
    assert s["ratios_by_first_arm"]["change"] == {
        "replicas_cpu": None,
        "rtt_p99": None,
        "rtt_p50": None,
    }
    assert s["ratios_by_first_arm"]["base"]["rtt_p99"] == 0.7
    for c in ("C1", "C2", "C3", "C5"):
        assert s["held"][K[c]] is False, c
    # and claim 6 cannot hold on a short run: `under` needs all six pairs
    assert s["change_p99_all_under_500us"] is False
    m = ts.score(result(shape=SHAPE_MET, drop={("base", 0)}), MET)
    assert m["held"][K["C4"]] is False and m["held"][K["C1"]] is False


def test_a_base_run_missing_makes_the_run_short_for_claims_5_and_6():
    """Six change runs but five base runs: not the six pairs claims 5 and 6 need."""
    fast = both("change", p99=200_000, p50=150_000)
    s = ts.score(result(fast, drop={("base", 4)}), SLOW)
    assert s["change_p99_all_under_500us"] is False
    assert s["held"][K["C5"]] is False
    assert s["held"][K["C6"]] is True  # "not met" because the run was short


def test_a_run_with_no_value_gives_its_group_no_ratio():
    r = result()
    r["rows"][3]["loadgen"]["rtt"]["p99_ns"] = None  # pair 1 (change first), change arm
    assert ts.ratio(r, ts.ss.rtt_p99, "change") is None
    assert ts.ratio(r, ts.ss.rtt_p99, "base") == 0.7


def test_a_whole_group_missing_holds_nothing():
    gone = {(a, p) for a in ("base", "change") for p in range(PAIRS) if first_of(p) == "change"}
    s = ts.score(result(drop=gone), SLOW)
    assert s["ratios_by_first_arm"]["change"]["rtt_p99"] is None
    assert s["held"][K["C1"]] is False and s["held"][K["C5"]] is False


@pytest.mark.parametrize(
    "kw",
    [
        {"replicas": 1},
        {"tick": 5},
        {"mode": "stream"},
        {"achieved": 24_700},  # 98.8% of offered
        {"errors": 1},
        {"status_frames": 1},
        {"streams_failed": 1},
        {"binary_client": "per-symbol"},
        {"leader_after": 1},
        {"elections": 1},
        {"converged": False},
        {"log_reproduced": None},
    ],
)
def test_one_unsound_change_run_fails_claim_5(kw):
    assert held(one_change(2, **kw))[K["C5"]] is False


def test_99_percent_achieved_is_sound():
    assert held(one_change(2, achieved=24_750))[K["C5"]] is True


@pytest.mark.parametrize(
    "arm,kw,ok",
    [
        ("change", {}, True),
        ("base", {}, True),
        ("change", {"pipes": 1}, False),  # a stream opened on the TCP arm
        ("change", {"tcp": 0}, False),  # no TCP connection on the TCP arm
        ("base", {"tcp": 1}, False),  # a TCP connection on the stream arm
        ("base", {"pipes": 0}, False),  # no stream on the stream arm
        ("change", {"after": [{"raft_tcp_connects": 1, "pipe_opens": 0}] * 2}, False),
        (  # one replica on TCP, the others on neither
            "change",
            {
                "after": [{"raft_tcp_connects": 1, "pipe_opens": 0}]
                + [{"raft_tcp_connects": 0, "pipe_opens": 0}] * 2
            },
            False,
        ),
        ("change", {"after": [{"pipe_opens": 0}] * 3}, False),  # an older build's Info
        ("change", {"after": [None, *[{"raft_tcp_connects": 1, "pipe_opens": 0}] * 2]}, False),
    ],
)
def test_on_path_needs_every_replica_on_its_arms_transport(arm, kw, ok):
    assert ts.on_path(row(arm, 0, **kw)) is ok
    if arm == "change":
        assert held(one_change(0, **kw))[K["C5"]] is ok


def test_a_base_run_off_its_path_is_counted_not_scored():
    s = ts.score(result({("base", 0): row("base", 0, tcp=1)}), SLOW)
    assert s["base_runs_sound"] == PAIRS - 1
    assert s["held"][K["C5"]] is True


def test_the_6975p_c_split_is_by_model_name():
    for model, claims in [
        (MET, {"C1", "C4", "C5"}),
        ("Intel(R) Xeon(R) 6975P-C @ 2.0GHz", {"C1", "C4", "C5"}),
        ("INTEL(R) XEON(R) PLATINUM 8573C", {"C1", "C2", "C3", "C5", "C6"}),
        ("Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz", {"C1", "C2", "C3", "C5", "C6"}),
        (SLOW, {"C1", "C2", "C3", "C5", "C6"}),
    ]:
        s = ts.score(result(), model)
        assert {k.split("_")[0] for k in s["applies"]} == claims, model
        assert s["claims"] == len(claims)


def test_the_score_is_not_changed_by_scoring():
    r = result()
    before = copy.deepcopy(r)
    ts.score(r, SLOW)
    assert r == before


# -- the committed result ----------------------------------------------------------


def test_every_scored_block_is_the_scorers_on_the_raw_rows():
    assert ts.main(["check", str(RESULT)]) == 0


def test_check_fails_on_a_scored_block_that_is_not_the_scorers(tmp_path, capsys):
    d = json.loads(RESULT.read_text())
    d["runners"][3]["scored"]["held_count"] -= 1
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps(d))
    assert ts.main(["check", str(bad)]) == 1
    assert d["runners"][3]["run"] in capsys.readouterr().out


def test_the_committed_runners_and_verdicts():
    d = json.loads(RESULT.read_text())
    runners = d["runners"]
    assert len(runners) == 12 and len({x["run"] for x in runners}) == 12
    assert {x["built_commit"] for x in runners} == {d["commit"]}
    misses = {}
    for x in runners:
        s = x["scored"]
        assert s["arms"]["change"]["runs"] == PAIRS and s["arms"]["base"]["runs"] == PAIRS
        assert s["arms"]["change"]["sound_runs"] == PAIRS, x["run"]
        assert sorted(s["arms"]["change"]["first"]) == ["base"] * 3 + ["change"] * 3
        misses[x["run"]] = sorted(k.split("_")[0] for k in s["applies"] if not s["held"][k])
    models = {x["run"]: x["cpu_model"] for x in runners}
    for run, missed in misses.items():
        m = models[run]
        if "6975P-C" in m or "7763" in m:
            assert missed == [], (run, m)
        elif "9V45" in m:
            assert missed == ["C2"], (run, m)  # 1.00 in its change-first pairs
        else:  # 8573C, 9V74: the target was met, so claim 6 (not met) was wrong
            assert missed == ["C6"], (run, m)
    assert sum("6975P-C" in m for m in models.values()) == 6
