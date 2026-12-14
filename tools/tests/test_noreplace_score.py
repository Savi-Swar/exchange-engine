"""scripts/noreplace_score.py: the files-without-replace A/B verdicts, one edge per bound."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "noreplace_score", REPO / "scripts" / "noreplace_score.py"
)
ns = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ns)

C25, C50, PAIRS = ns.C25, ns.C50, ns.PAIRS
# arm -> (rtt p99 ns, log rewrite us, log append us, image loop us)
SHAPE = {"base": (1_400_000, 5_000, 3_000, 7_000), "change": (1_400_000, 600, 1_500, 2_500)}
K = {
    "W1": "W1_change_log_rewrite_at_most_5ms_every_run",
    "W2": "W2_change_log_append_at_most_10ms_every_run",
    "W3": "W3_change_image_loop_max_at_most_8ms_every_run",
    "W4": "W4_rtt_p99_at_most_1.20x",
    "W5": "W5_slow_disk_change_rtt_p99_under_10ms_every_run",
    "W6": "W6_rtt_p50_at_most_1.11x",
    "W7": "W7_replicas_cpu_per_order_at_most_1.05x",
    "W8": "W8_every_change_run_sound_with_5_leader_images",
}


def row(cell, arm, pair, first, rate=25_000, **kw):
    p99, rewrite, append, loop_us = SHAPE[arm]
    rep = {
        "snapshots_taken": kw.get("taken", 6),
        "snapshots_installed": 0,
        "snapshot_max_us": 55_000,
        "image_loop_max_us": kw.get("loop_us", loop_us),
        "image_lag_max": 2_400,
        "image_on_loop": kw.get("on_loop", False),
        "raft_rename_over": kw.get("over", arm == "base"),
        "log_rewrite_max_us": kw.get("rewrite", rewrite),
        "log_append_max_us": kw.get("append", append),
        "image_compact_max_us": 1_200,
        "snapshot_save_max_us": 0,
        "append_gap_max_us": 150_000,
        "append_delay_max_us": 6_000,
    }
    p99 = kw.get("p99", p99)
    return {
        "cell": cell,
        "arm": arm,
        "pair": pair,
        "first": first,
        "replicas": 3,
        "server_args": ["--raft-tick-ms", "50"],
        "leader": 0,
        "leader_after": 0,
        "elections_during_run": kw.get("elections", 0),
        "converged": True,
        "log_reproduced": True,
        "machine_busy_cores": 3.4,
        "replicas_total": {"cpu": kw.get("cpu", 2.0), "runq_wait": 0.2},
        "replicas_vmhwm_kb": [190_000] * 3,
        "raft_before": [{"snapshots_taken": 0, "snapshots_installed": 0} for _ in range(3)],
        "raft_after": [dict(rep) for _ in range(3)],
        "loadgen": {
            "mode": "binary",
            "binary_client": "shared",
            "achieved_rate": kw.get("achieved", rate),
            "offered_rate": rate,
            "errors": 0,
            "status_frames": 0,
            "streams_failed": 0,
            "rtt": {"p99_ns": p99, "p50_ns": kw.get("p50", 500_000), "p999_ns": 4 * p99},
        },
    }


def first_of(p):
    return "base" if p % 2 == 0 else "change"


def result(over=None):
    over = over or {}
    rows = []
    for cell, rate in ((C25, 25_000), (C50, 50_000)):
        for p in range(PAIRS):
            for arm in ("base", "change"):
                rows.append(over.get((cell, arm, p), row(cell, arm, p, first_of(p), rate)))
    return {"rows": rows}


def arm_rows(arm, pairs=range(PAIRS), **kw):
    return {(C25, arm, p): row(C25, arm, p, first_of(p), **kw) for p in pairs}


def one(arm, p, **kw):
    return {(C25, arm, p): row(C25, arm, p, first_of(p), **kw)}


def held(over=None):
    return ns.score(result(over))["held"]


def test_the_expected_shape_holds_every_claim_that_applies():
    s = ns.score(result())
    assert s["held"][K["W5"]] is None and not s["slow_disk_runner"]
    assert (s["held_count"], s["claims_applying"]) == (7, 7), s["held"]


@pytest.mark.parametrize(
    "claim,key,bound",
    [("W1", "rewrite", 5_000), ("W2", "append", 10_000), ("W3", "loop_us", 8_000)],
)
def test_step_bounds_hold_in_every_change_run(claim, key, bound):
    assert held(one("change", 3, **{key: bound}))[K[claim]]
    assert not held(one("change", 3, **{key: bound + 1}))[K[claim]]


def test_a_step_is_the_longest_over_the_three_replicas():
    r = row(C25, "change", 4, "base")
    r["raft_after"][2]["log_rewrite_max_us"] = 5_001  # one follower
    assert not held({(C25, "change", 4): r})[K["W1"]]


def test_the_step_claims_need_all_six_change_runs():
    r = result()
    r["rows"] = [
        x for x in r["rows"] if not (x["cell"] == C25 and x["arm"] == "change" and x["pair"] == 5)
    ]
    h = ns.score(r)["held"]
    assert not h[K["W1"]] and not h[K["W2"]] and not h[K["W3"]] and not h[K["W8"]]


def test_w4_bound_is_1_20x_in_each_first_arm_group():
    assert held(arm_rows("change", p99=1_680_000))[K["W4"]]  # exactly 1.20x
    assert not held(arm_rows("change", p99=1_680_001))[K["W4"]]
    only_base_first = arm_rows("change", pairs=range(0, PAIRS, 2), p99=1_700_000)
    s = ns.score(result(only_base_first))
    assert s["ratios_by_first_arm"]["change"]["rtt_p99_25"] == 1.0
    assert not s["held"][K["W4"]]


def test_the_slow_disk_rule_reads_two_base_runs():
    slow1 = one("base", 0, rewrite=15_000)
    assert ns.score(result(slow1))["slow_base_runs"] == 1
    assert held(slow1)[K["W5"]] is None
    slow2 = {**slow1, **one("base", 3, append=15_000)}
    s = ns.score(result(slow2))
    assert s["slow_disk_runner"] and s["slow_base_runs"] == 2
    assert s["held"][K["W5"]] is True and s["claims_applying"] == 8
    almost = {**slow1, **one("base", 3, append=14_999)}
    assert not ns.score(result(almost))["slow_disk_runner"]


def test_the_slow_disk_rule_ignores_the_change_arm():
    over = arm_rows("change", rewrite=20_000)
    s = ns.score(result(over))
    assert not s["slow_disk_runner"] and s["held"][K["W5"]] is None
    assert not s["held"][K["W1"]]


def test_w5_bound_is_under_10ms_in_every_change_run_on_a_slow_disk():
    slow = arm_rows("base", pairs=(0, 1), rewrite=40_000, p99=300_000_000)
    assert held({**slow, **one("change", 2, p99=9_999_999)})[K["W5"]]
    assert not held({**slow, **one("change", 2, p99=10_000_000)})[K["W5"]]


def test_w6_and_w7_bounds():
    assert held(arm_rows("change", p50=555_000))[K["W6"]]
    assert not held(arm_rows("change", p50=555_001))[K["W6"]]
    assert held(arm_rows("change", cpu=2.0999))[K["W7"]]  # 2.1 / 2.0 is not exact
    assert not held(arm_rows("change", cpu=2.1001))[K["W7"]]


@pytest.mark.parametrize(
    "kw",
    [
        {"over": True},  # a change run on the rename-over path
        {"on_loop": True},  # a change run with the image on the loop
        {"elections": 1},
        {"achieved": 24_749},
        {"taken": 4},  # the leader took 4 images
    ],
)
def test_w8_each_rule_for_a_change_run(kw):
    assert not held(one("change", 1, **kw))[K["W8"]]


def test_w8_does_not_read_the_base_arm_but_reports_it():
    s = ns.score(result(one("base", 2, elections=1)))
    assert s["held"][K["W8"]]
    assert s["cells"][C25]["base"]["sound_runs"] == PAIRS - 1
    assert s["cells"][C25]["change"]["sound_runs"] == PAIRS
    wrong_path = ns.score(result(one("base", 2, over=False)))
    assert wrong_path["cells"][C25]["base"]["sound_runs"] == PAIRS - 1


def test_the_50k_cell_is_data_only():
    over = {
        (C50, "change", p): row(C50, "change", p, first_of(p), rate=50_000, rewrite=90_000)
        for p in range(PAIRS)
    }
    s = ns.score(result(over))
    assert (s["held_count"], s["claims_applying"]) == (7, 7)


def test_build_and_check_round_trip(tmp_path, capsys):
    log = tmp_path / "123" / "o1" / "offload.log"
    log.parent.mkdir(parents=True)
    slow = arm_rows("base", pairs=(0, 1), append=50_000)
    log.write_text(
        "MODEL: INTEL(R) XEON(R) PLATINUM 8573C\n==AB_JSON_BEGIN tick50\n"
        + json.dumps(result(slow))
        + "\n==AB_JSON_END\n"
    )
    out = tmp_path / "r.json"
    assert ns.main(["build", str(out), "abc", "doc", str(log)]) == 0
    assert "slow-disk 8 of 8" in capsys.readouterr().out
    d = json.loads(out.read_text())
    assert d["runners"][0]["run"] == "123" and d["runners"][0]["scored"]["slow_disk_runner"]
    assert ns.main(["check", str(out)]) == 0
    d["runners"][0]["scored"]["held_count"] = 7
    out.write_text(json.dumps(d))
    assert ns.main(["check", str(out)]) == 1


def test_a_ratio_with_an_unequal_first_arm_group_does_not_hold():
    r = result()
    r["rows"] = [
        x for x in r["rows"] if not (x["cell"] == C25 and x["arm"] == "change" and x["pair"] == 1)
    ]
    s = ns.score(r)
    assert s["ratios_by_first_arm"]["change"]["rtt_p99_25"] is None
    assert s["ratios_by_first_arm"]["base"]["rtt_p99_25"] == 1.0
    assert not s["held"][K["W4"]] and not s["held"][K["W6"]] and not s["held"][K["W7"]]


def test_the_committed_result_is_what_the_scorer_gives_on_its_raw_rows():
    """readme-numbers.json reads the `scored` blocks of this file."""
    committed = REPO / "bench" / "results" / "noreplace-ab-gha-49200383330-20261214.json"
    assert ns.main(["check", str(committed)]) == 0
