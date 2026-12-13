"""scripts/snapoff_score.py: the image-off-the-loop A/B verdicts, one edge per bound."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "snapoff_score", REPO / "scripts" / "snapoff_score.py"
)
ss = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ss)

# arm -> (rtt p99 ns, rtt p50 ns, replicas cpu cores, image loop us)
SHAPE = {"base": (150_000_000, 600_000, 2.0, 60_000), "change": (5_000_000, 600_000, 2.2, 4_000)}
KEYS = {
    "S1": "S1_rtt_p99_at_most_0.2x",
    "S2": "S2_change_rtt_p99_under_25ms_every_run",
    "S3": "S3_change_image_loop_max_at_most_15ms_every_run",
    "S4": "S4_leader_took_at_least_5_images_every_change_run",
    "S5": "S5_every_run_sound",
    "S6": "S6_rtt_p50_at_most_1.10x",
    "S7": "S7_replicas_cpu_per_order_at_most_1.25x",
}


def replica(arm, taken, loop_us, on_loop=None):
    return {
        "role": "follower",
        "term": 2,
        "snapshots_taken": taken,
        "snapshots_installed": 0,
        "snapshot_max_us": 50_000,
        "image_loop_max_us": loop_us,
        "image_lag_max": 1200 if arm == "change" else 0,
        "image_on_loop": (arm == "base") if on_loop is None else on_loop,
        "append_gap_max_us": 150_000,
        "append_delay_max_us": 20_000,
    }


def row(cell, arm, pair, first, rate=25_000, **kw):
    p99, p50, cpu, loop_us = SHAPE[arm]
    before = [replica(arm, 0, 0) for _ in range(3)]
    after = [
        replica(arm, kw.get("taken", 6), kw.get("loop_us", loop_us), kw.get("on_loop"))
        for _ in range(3)
    ]
    return {
        "cell": cell,
        "arm": arm,
        "pair": pair,
        "first": first,
        "replicas": 3,
        "server_args": ["--raft-tick-ms", "50"],
        "leader": 0,
        "leader_after": kw.get("leader_after", 0),
        "elections_during_run": 0,
        "converged": True,
        "log_reproduced": kw.get("log_reproduced", True),
        "machine_busy_cores": 3.4,
        "replicas_total": {"cpu": kw.get("cpu", cpu), "runq_wait": 0.2},
        "replicas_vmhwm_kb": [200_000, 200_000, 200_000],
        "raft_before": before,
        "raft_after": after,
        "loadgen": {
            "mode": "binary",
            "binary_client": "shared",
            "achieved_rate": kw.get("achieved", rate),
            "offered_rate": rate,
            "errors": kw.get("errors", 0),
            "status_frames": 0,
            "streams_failed": 0,
            "rtt": {"p99_ns": kw.get("p99", p99), "p50_ns": kw.get("p50", p50), "p999_ns": 2 * p99},
        },
    }


def result(over=None):
    """6 pairs per cell (3 with base first); `over` replaces rows by (cell, arm, pair)."""
    over = over or {}
    rows = []
    for cell, rate in ((ss.C25, 25_000), (ss.C50, 50_000)):
        for p in range(ss.PAIRS):
            first = "base" if p % 2 == 0 else "change"
            for arm in ("base", "change"):
                rows.append(over.get((cell, arm, p), row(cell, arm, p, first, rate)))
    return {"rows": rows}


def held(over=None):
    return ss.score(result(over))["held"]


def first_of(p):
    return "base" if p % 2 == 0 else "change"


def change_rows(**kw):
    return {
        (ss.C25, "change", p): row(ss.C25, "change", p, first_of(p), **kw) for p in range(ss.PAIRS)
    }


def test_the_expected_shape_holds_all_seven():
    s = ss.score(result())
    assert s["held_count"] == 7, s["held"]
    assert s["ratios_by_first_arm"]["base"]["rtt_p99_25"] == round(5 / 150, 3)


def test_s1_bound_is_0_2x():
    assert held(change_rows(p99=30_000_000))[KEYS["S1"]]  # exactly 0.2x
    assert not held(change_rows(p99=30_000_001))[KEYS["S1"]]


def test_s1_needs_both_first_arm_groups():
    # Only base-first pairs (even p) miss: the change-first group alone holds.
    over = {
        (ss.C25, "change", p): row(ss.C25, "change", p, "base", p99=40_000_000)
        for p in range(0, ss.PAIRS, 2)
    }
    s = ss.score(result(over))
    assert s["ratios_by_first_arm"]["change"]["rtt_p99_25"] <= 0.2
    assert not s["held"][KEYS["S1"]]


def test_s2_bound_is_under_25ms_in_every_run():
    over = {(ss.C25, "change", 3): row(ss.C25, "change", 3, "change", p99=24_999_999)}
    assert held(over)[KEYS["S2"]]
    over = {(ss.C25, "change", 3): row(ss.C25, "change", 3, "change", p99=25_000_000)}
    assert not held(over)[KEYS["S2"]]


def test_s3_bound_is_15ms_on_any_replica():
    over = {(ss.C25, "change", 1): row(ss.C25, "change", 1, "change", loop_us=15_000)}
    assert held(over)[KEYS["S3"]]
    r = row(ss.C25, "change", 1, "change")
    r["raft_after"][2]["image_loop_max_us"] = 15_001  # a follower, not the leader
    assert not held({(ss.C25, "change", 1): r})[KEYS["S3"]]


def test_s4_counts_the_leaders_images_since_the_run_started():
    over = {(ss.C25, "change", 0): row(ss.C25, "change", 0, "base", taken=5)}
    assert held(over)[KEYS["S4"]]
    r = row(ss.C25, "change", 0, "base", taken=9)
    r["raft_before"][0]["snapshots_taken"] = 5  # 4 during the run
    assert not held({(ss.C25, "change", 0): r})[KEYS["S4"]]
    r = row(ss.C25, "change", 0, "base", taken=4)
    r["leader"] = r["leader_after"] = 1
    r["raft_after"][1]["snapshots_taken"] = 6  # the leader is replica 1
    assert held({(ss.C25, "change", 0): r})[KEYS["S4"]]


@pytest.mark.parametrize(
    "arm,kw",
    [
        ("base", {"errors": 1}),
        ("change", {"achieved": 24_749}),
        ("base", {"leader_after": 1}),
        ("change", {"log_reproduced": False}),
        ("change", {"on_loop": True}),  # the change arm ran the old path
        ("base", {"on_loop": False}),
    ],
)
def test_s5_each_soundness_rule(arm, kw):
    over = {(ss.C25, arm, 2): row(ss.C25, arm, 2, "base", **kw)}
    assert not held(over)[KEYS["S5"]]


def test_s5_accepts_99pct_and_needs_every_run():
    over = {(ss.C25, "change", 2): row(ss.C25, "change", 2, "base", achieved=24_750)}
    assert held(over)[KEYS["S5"]]
    r = result()
    r["rows"] = [x for x in r["rows"] if not (x["cell"] == ss.C25 and x["pair"] == 5)]
    assert not ss.score(r)["held"][KEYS["S5"]]


def test_s6_bound_is_1_10x():
    assert held(change_rows(p50=660_000))[KEYS["S6"]]
    assert not held(change_rows(p50=660_001))[KEYS["S6"]]


def test_s7_bound_is_1_25x():
    assert held(change_rows(cpu=2.5))[KEYS["S7"]]
    assert not held(change_rows(cpu=2.5001))[KEYS["S7"]]


def test_the_50k_cell_is_data_only():
    over = {
        (ss.C50, "change", p): row(ss.C50, "change", p, first_of(p), rate=50_000, errors=9)
        for p in range(ss.PAIRS)
    }
    assert ss.score(result(over))["held_count"] == 7


def test_build_and_check_round_trip(tmp_path):
    log = tmp_path / "123" / "o1" / "offload.log"
    log.parent.mkdir(parents=True)
    log.write_text(
        "MODEL: AMD EPYC 7763\n==AB_JSON_BEGIN tick50\n"
        + json.dumps(result())
        + "\n==AB_JSON_END\n"
    )
    out = tmp_path / "r.json"
    assert ss.main(["build", str(out), "abc", "doc", str(log)]) == 0
    d = json.loads(out.read_text())
    assert d["runners"][0]["run"] == "123" and d["runners"][0]["cpu_model"] == "AMD EPYC 7763"
    assert ss.main(["check", str(out)]) == 0
    d["runners"][0]["scored"]["held_count"] = 6
    out.write_text(json.dumps(d))
    assert ss.main(["check", str(out)]) == 1


def stagger_result():
    rows = []
    for p in range(ss.PAIRS):
        first = first_of(p)
        for arm in ("base", "change"):
            r = row(ss.C25, arm, p, first)
            r["loadgen"]["rtt"]["p99_ns"] = 20_000_000 if arm == "base" else 5_000_000
            for x in r["raft_after"]:
                x["image_on_loop"] = False  # both arms run the image thread
                x["log_rewrite_max_us"] = 4_000 if arm == "base" else 2_500
            rows.append(r)
    return {"rows": rows}


def test_the_stagger_block_is_stored_as_data_and_checked(tmp_path):
    log = tmp_path / "456" / "o1" / "offload.log"
    log.parent.mkdir(parents=True)
    log.write_text(
        "MODEL: AMD EPYC 7763\n==AB_JSON_BEGIN tick50\n"
        + json.dumps(result())
        + "\n==AB_JSON_END\n==AB_JSON_BEGIN stagger\n"
        + json.dumps(stagger_result())
        + "\n==AB_JSON_END\n"
    )
    out = tmp_path / "r.json"
    assert ss.main(["build", str(out), "abc", "doc", str(log)]) == 0
    x = json.loads(out.read_text())["runners"][0]
    assert x["scored"]["held_count"] == 7  # the stagger rows took no part
    assert x["stagger"]["ratios_by_first_arm"]["change"]["rtt_p99_25"] == 0.25
    steps = x["stagger"]["cells"][ss.C25]["change"]["loop_step_max_ms"]
    assert steps["log_rewrite_max_us"] == [2.5] * ss.PAIRS
    assert steps["snapshot_save_max_us"] is None  # never recorded in these rows
    assert ss.main(["check", str(out)]) == 0
    d = json.loads(out.read_text())
    d["runners"][0]["stagger"]["ratios_by_first_arm"]["change"]["rtt_p99_25"] = 0.2
    out.write_text(json.dumps(d))
    assert ss.main(["check", str(out)]) == 1


def test_two_stagger_blocks_are_refused(tmp_path):
    log = tmp_path / "789" / "o1" / "offload.log"
    log.parent.mkdir(parents=True)
    block = "==AB_JSON_BEGIN stagger\n" + json.dumps(stagger_result()) + "\n==AB_JSON_END\n"
    log.write_text(
        "MODEL: x\n==AB_JSON_BEGIN tick50\n"
        + json.dumps(result())
        + "\n==AB_JSON_END\n"
        + block * 2
    )
    with pytest.raises(SystemExit):
        ss.main(["build", str(tmp_path / "r.json"), "abc", "doc", str(log)])
