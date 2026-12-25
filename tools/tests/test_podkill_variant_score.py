"""scripts/podkill_variant_score.py: the pod-kill variant run's claims, from made-up cells."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "podkill_variant_score", REPO / "scripts" / "podkill_variant_score.py"
)
pv = importlib.util.module_from_spec(spec)
sys.modules["podkill_variant_score"] = pv
spec.loader.exec_module(pv)

COMMIT = "c" * 40
# (ready, old_stopped, gone, new_seen, sandbox, old_exit, old_stop_returned) per arm and kill kind
SHAPE = {
    ("base", "first"): (5.5, 3.4, 3.8, 3.8, 4.05, 3.3, 3.6),
    ("base", "later"): (2.5, 0.2, 0.9, 0.9, 1.2, 0.04, 0.07),
    ("sts500", "first"): (5.3, 3.2, 3.6, 3.6, 3.85, 3.1, 3.4),
    ("sts500", "later"): (2.4, 0.2, 0.8, 0.8, 1.1, 0.04, 0.07),
    ("dep500", "first"): (1.7, 2.0, 2.3, 0.1, 0.33, 1.2, 2.0),
    ("dep500", "later"): (1.6, 0.2, 0.6, 0.1, 0.33, 0.04, 0.07),
}


def kill(arm: str, kind: str, n: int) -> dict:
    ready, stopped, gone, seen, sandbox, ex, ret = SHAPE[(arm, kind)]
    return {
        "old_not_ready": stopped,
        "old_stopped": stopped,
        "gone": gone,
        "new_seen": seen,
        "scheduled": seen,
        "running": ready - 1.0,
        "ready": ready,
        "old_uid": f"old-{n}",
        "new_uid": f"new-{n}",
        "old_container_id": f"cid-{n}",
        "unschedulable_first_s": None,
        "unschedulable_last_s": None,
        "delete_unix_s": 1000.0 + 10 * n,
        "containerd": {
            "old_stop_call_s": stopped - 0.1,
            "old_exit_s": ex,
            "old_stop_returned_s": ret,
            "new_sandbox_s": sandbox,
        },
    }


def block(arm: str, tag: str) -> dict:
    ks = [kill(arm, "first", 0)] + [kill(arm, "later", i) for i in range(1, pv.KILLS)]
    for k in ks:
        k["new_uid"] = f"{tag}-{k['new_uid']}"
    return {
        "label": arm,
        "selector": pv.SELECTORS[arm],
        "rollout_done_unix_s": 999.6,
        "kills": ks,
        "node": {
            "allocatable_cpu": 4.0,
            "pod_cpu_requests": {"kube-system/x": 0.95, "default/a": 0.5 if "500" in arm else 1.0},
            "read_rcs": {"node": 0, "pods": 0, "events": 0},
            # the cluster's own start: not a replacement, never counted
            "failed_scheduling": [{"pod": "coredns-1", "uid": "u-coredns", "count": 3}],
        },
    }


def made_raw() -> dict:
    raw = {}
    for c in range(pv.CELLS):
        order = pv.ORDERS[c]
        names = [f"block-{i}-{pv.ARMS[a]}.json" for i, a in enumerate(order)]
        raw[str(c)] = {
            "cell": {
                "cell": c,
                "order": order,
                "commit": COMMIT,
                "kills": pv.KILLS,
                "blocks": names,
                "cpu_model": "AMD EPYC 9V74 80-Core Processor",
            },
            "blocks": {
                n: block(pv.ARMS[a], f"c{c}b{i}")
                for i, (n, a) in enumerate(zip(names, order, strict=True))
            },
        }
    return raw


def score(raw: dict) -> dict:
    return pv.score(raw, "1", COMMIT)


def held(raw: dict) -> dict:
    return {k: v["held"] for k, v in score(raw)["claims"].items()}


def arm_blocks(raw: dict, arm: str, cell: str | None = None):
    for c, d in raw.items():
        if cell is not None and c != cell:
            continue
        for b in d["blocks"].values():
            if b["label"] == arm:
                yield b


def test_the_predicted_shape_holds_every_claim_and_picks_branch_a():
    s = score(made_raw())
    assert s["complete"] and all(v["held"] for v in s["claims"].values())
    assert s["readme_branch"] == "A"
    for arm in ("base", "sts500", "dep500"):
        assert s["arms"][arm]["kills"] == 24 * pv.KILLS
        assert len(s["arms"][arm]["first_kill_s"]) == 24
    assert s["arms"]["dep500"]["first_kill_after_rollout_s"] == [0.4, 0.4]
    assert s["arms"]["base"]["containerd_stop_after_exit_s"] == {
        "first": 0.3,
        "first_max": 0.3,
        "later": 0.03,
    }
    assert s["arms"]["dep500"]["node_cpu_requests_total"] == [1.45]
    assert (
        s["claims"]["7_dep500_replacement_never_unschedulable"]["other_failed_scheduling_events"]
        == 24
    )


def test_a_dep500_kill_at_5_s_misses_claim_1_and_branch_c():
    raw = made_raw()
    b = next(arm_blocks(raw, "dep500", "5"))
    b["kills"][6]["ready"] = 4.999
    assert held(raw)["1_dep500_every_kill_under_5s"]
    b["kills"][6]["ready"] = 5.0
    s = score(raw)
    assert not s["claims"]["1_dep500_every_kill_under_5s"]["held"] and s["readme_branch"] == "C"


def test_a_base_that_never_reaches_5_s_misses_claim_8_and_picks_branch_b():
    raw = made_raw()
    for b in arm_blocks(raw, "base"):
        b["kills"][0]["ready"] = 4.999
    s = score(raw)
    assert not s["claims"]["8_base_reproduces_the_cold_miss"]["held"]
    assert s["claims"]["1_dep500_every_kill_under_5s"]["held"] and s["readme_branch"] == "B"
    next(arm_blocks(raw, "base", "3"))["kills"][4]["ready"] = 5.0  # a later kill counts too
    assert score(raw)["readme_branch"] == "A"


def set_first(raw, arm, value, cells=None):
    for c in raw:
        if cells is None or int(c) in cells:
            for b in arm_blocks(raw, arm, c):
                b["kills"][0]["ready"] = value


def test_claim_2_needs_0_8_s_in_each_order():
    raw = made_raw()
    even = [c for c in range(pv.CELLS) if c % 2 == 0]
    set_first(raw, "dep500", 4.7, even)  # 5.5 - 4.7 = 0.8: holds
    assert held(raw)["2_dep500_first_kills_beat_base_each_order_and_runner"]
    set_first(raw, "dep500", 4.701, even)
    c2 = score(raw)["claims"]["2_dep500_first_kills_beat_base_each_order_and_runner"]
    assert not c2["held"]
    assert not c2["orders"]["ABCBCACAB"]["held"] and c2["orders"]["ACBCBABAC"]["held"]


def test_claim_2_needs_dep500_below_base_on_every_runner():
    raw = made_raw()
    set_first(raw, "dep500", 5.5, [7])  # one runner level: its median is not below base's
    c2 = score(raw)["claims"]["2_dep500_first_kills_beat_base_each_order_and_runner"]
    assert c2["orders"]["ACBCBABAC"]["held"]  # the order's median is unmoved
    assert not c2["cells"]["7"]["held"] and not c2["held"]


@pytest.mark.parametrize(("first", "ok"), [(2.1, True), (2.101, False)])
def test_claim_3_first_kill_median_at_most_0_5_s_above_later(first, ok):
    raw = made_raw()
    set_first(raw, "dep500", first)  # later kills are 1.6
    c3 = score(raw)["claims"]["3_dep500_first_kill_near_its_later_kills"]
    assert c3["held"] is ok and c3["gap_s"] == round(first - 1.6, 3)


def test_claim_4_bounds_the_dep500_sandbox_and_needs_the_sts_wait():
    raw = made_raw()
    b = next(arm_blocks(raw, "dep500", "2"))
    b["kills"][0]["containerd"]["new_sandbox_s"] = 1.0
    assert held(raw)["4_mechanism_replacement_starts_without_waiting"]
    b["kills"][0]["containerd"]["new_sandbox_s"] = 1.001
    assert not held(raw)["4_mechanism_replacement_starts_without_waiting"]
    raw = made_raw()
    s = next(arm_blocks(raw, "sts500", "4"))
    s["kills"][3]["containerd"]["new_sandbox_s"] = 0.06  # before the old stop returned (0.07)
    c4 = score(raw)["claims"]["4_mechanism_replacement_starts_without_waiting"]
    assert not c4["held"] and not c4["sts_arms_sandbox_after_old_stop"]


@pytest.mark.parametrize(
    ("arm", "field"), [("dep500", "new_sandbox_s"), ("base", "old_stop_returned_s")]
)
def test_missing_containerd_times_miss_claims_4_and_6_only(arm, field):
    raw = made_raw()
    next(arm_blocks(raw, arm, "1"))["kills"][2]["containerd"][field] = None
    h = held(raw)
    assert not h["4_mechanism_replacement_starts_without_waiting"]
    assert h["1_dep500_every_kill_under_5s"] and h["8_base_reproduces_the_cold_miss"]
    raw = made_raw()
    del next(arm_blocks(raw, "dep500", "1"))["kills"][2]["containerd"]
    h = held(raw)
    assert not h["4_mechanism_replacement_starts_without_waiting"]
    assert not h["6_dep500_overlap_under_5s"]


@pytest.mark.parametrize(
    ("sts500_first", "ok"), [(6.0, True), (5.0, True), (6.001, False), (4.999, False)]
)
def test_claim_5_is_two_sided(sts500_first, ok):
    raw = made_raw()
    set_first(raw, "sts500", sts500_first)  # base's first kills are 5.5
    c5 = score(raw)["claims"]["5_sts500_first_kills_within_band_of_base"]
    assert c5["held"] is ok and c5["difference_s"] == round(sts500_first - 5.5, 3)


def test_claim_6_bounds_both_overlap_measures():
    raw = made_raw()
    k = next(arm_blocks(raw, "dep500", "0"))["kills"][0]  # ready 1.7
    k["old_stopped"] = 6.699
    assert held(raw)["6_dep500_overlap_under_5s"]
    k["old_stopped"] = 6.7
    assert not held(raw)["6_dep500_overlap_under_5s"]
    k["old_stopped"] = None  # the stop fell between two polls: `gone` (2.3) stands in
    c6 = score(raw)["claims"]["6_dep500_overlap_under_5s"]
    assert c6["held"] and c6["poll_max_s"] == 0.6
    k["gone"] = 6.7
    assert not held(raw)["6_dep500_overlap_under_5s"]
    raw = made_raw()
    next(arm_blocks(raw, "dep500", "0"))["kills"][0]["containerd"]["old_exit_s"] = 6.7
    c6 = score(raw)["claims"]["6_dep500_overlap_under_5s"]
    assert not c6["held"] and c6["journal_max_s"] == 5.0


def test_claim_7_counts_only_the_replacements_own_conditions_and_events():
    raw = made_raw()
    b = next(arm_blocks(raw, "dep500", "6"))
    b["node"]["failed_scheduling"].append({"pod": "x", "uid": "someone-else", "count": 1})
    assert held(raw)["7_dep500_replacement_never_unschedulable"]
    b["node"]["failed_scheduling"].append({"pod": "r", "uid": b["kills"][3]["new_uid"], "count": 1})
    assert not held(raw)["7_dep500_replacement_never_unschedulable"]
    raw = made_raw()
    next(arm_blocks(raw, "dep500", "6"))["kills"][5]["unschedulable_first_s"] = 0.2
    assert not held(raw)["7_dep500_replacement_never_unschedulable"]
    raw = made_raw()
    del next(arm_blocks(raw, "dep500", "6"))["node"]
    assert not held(raw)["7_dep500_replacement_never_unschedulable"]
    raw = made_raw()  # a StatefulSet arm's events are not this claim's
    s = next(arm_blocks(raw, "base", "6"))
    s["node"]["failed_scheduling"].append({"pod": "r", "uid": s["kills"][1]["new_uid"], "count": 1})
    assert held(raw)["7_dep500_replacement_never_unschedulable"]


def drop_cell(raw):
    del raw["7"]


def wrong_order(raw):
    raw["2"]["cell"]["order"] = pv.ORDERS[1]


def wrong_commit(raw):
    raw["3"]["cell"]["commit"] = "d" * 40


def wrong_label(raw):
    raw["0"]["blocks"]["block-1-sts500.json"]["label"] = "dep500"


def wrong_selector(raw):
    raw["0"]["blocks"]["block-2-dep500.json"]["selector"] = pv.SELECTORS["base"]


def seven_kills(raw):
    raw["5"]["blocks"]["block-0-base.json"]["kills"].pop()


def no_ready(raw):
    raw["4"]["blocks"]["block-8-sts500.json"]["kills"][3]["ready"] = None


def missing_block(raw):
    del raw["1"]["blocks"]["block-4-sts500.json"]


def no_delete_time(raw):
    del raw["6"]["blocks"]["block-3-sts500.json"]["kills"][0]["delete_unix_s"]


@pytest.mark.parametrize(
    "spoil",
    [
        drop_cell,
        wrong_order,
        wrong_commit,
        wrong_label,
        wrong_selector,
        seven_kills,
        no_ready,
        missing_block,
        no_delete_time,
    ],
)
def test_an_incomplete_run_makes_every_claim_false(spoil):
    raw = made_raw()
    spoil(raw)
    s = score(raw)
    assert not s["complete"] and s["readme_branch"] == "incomplete"
    assert not any(v["held"] for v in s["claims"].values())


def test_build_then_check_round_trips_and_check_catches_an_edit(tmp_path, capsys):
    cells = tmp_path / "cells"
    for c, d in made_raw().items():
        cd = cells / f"cell-{c}"
        cd.mkdir(parents=True)
        (cd / "cell.json").write_text(json.dumps(d["cell"]))
        for name, b in d["blocks"].items():
            (cd / name).write_text(json.dumps(b))
    out = tmp_path / "s.json"
    assert pv.main(["build", str(out), "--run", "9", "--commit", COMMIT, str(cells)]) == 0
    doc = json.loads(out.read_text())
    assert doc["complete"] and doc["readme_branch"] == "A" and doc["run"] == "9"
    assert pv.main(["check", str(out)]) == 0
    bad = copy.deepcopy(doc)
    bad["raw"]["2"]["blocks"]["block-0-base.json"]["kills"][0]["ready"] = 4.0
    out.write_text(json.dumps(bad))
    assert pv.main(["check", str(out)]) == 1
    assert "differs" in capsys.readouterr().out


def test_claim_2_compares_the_unrounded_gap():
    raw = made_raw()
    set_first(raw, "dep500", 4.7004)  # 5.5 - 4.7004 = 0.7996: 0.8 only after rounding
    assert not held(raw)["2_dep500_first_kills_beat_base_each_order_and_runner"]
    set_first(raw, "dep500", 4.7)  # exactly 0.8 at the microsecond, not 0.79999... in floats
    assert held(raw)["2_dep500_first_kills_beat_base_each_order_and_runner"]


def test_claim_4_holds_at_sandbox_equal_to_the_old_stop_return():
    raw = made_raw()
    s = next(arm_blocks(raw, "sts500", "4"))
    c = s["kills"][3]["containerd"]
    c["new_sandbox_s"] = c["old_stop_returned_s"]  # "at or after"
    assert held(raw)["4_mechanism_replacement_starts_without_waiting"]


FOUR_TIMES = ("old_stop_call_s", "old_exit_s", "old_stop_returned_s", "new_sandbox_s")


@pytest.mark.parametrize("field", FOUR_TIMES)
def test_any_missing_containerd_time_in_any_arm_misses_claims_4_and_6(field):
    assert pv.CONTAINERD_TIMES == FOUR_TIMES  # all four times a kill records
    raw = made_raw()
    next(arm_blocks(raw, "sts500", "3"))["kills"][5]["containerd"][field] = None
    s = score(raw)
    h = {k: v["held"] for k, v in s["claims"].items()}
    assert not h["4_mechanism_replacement_starts_without_waiting"]
    assert not h["6_dep500_overlap_under_5s"]
    assert s["claims"]["6_dep500_overlap_under_5s"]["kills_without_times"] == 1
    assert h["1_dep500_every_kill_under_5s"] and h["7_dep500_replacement_never_unschedulable"]


@pytest.mark.parametrize(
    "spoil",
    [
        lambda n: n.update(allocatable_cpu=0.0),
        lambda n: n.update(pod_cpu_requests={}),
        lambda n: n["read_rcs"].update(events=1),
        lambda n: n.pop("read_rcs"),
        lambda n: n.clear(),
    ],
)
def test_claim_7_takes_a_failed_node_read_as_missing(spoil):
    raw = made_raw()
    spoil(next(arm_blocks(raw, "dep500", "6"))["node"])
    c7 = score(raw)["claims"]["7_dep500_replacement_never_unschedulable"]
    assert not c7["held"] and c7["blocks_without_node_facts"] == 1


def test_a_cell_that_ran_the_other_parity_order_is_rejected():
    raw = made_raw()
    order = pv.ORDERS[1]  # cell 2 should run ABCBCACAB; this one ran ACBCBABAC, labels matching
    names = [f"block-{i}-{pv.ARMS[a]}.json" for i, a in enumerate(order)]
    raw["2"]["cell"].update(order=order, blocks=names)
    raw["2"]["blocks"] = {
        n: block(pv.ARMS[a], f"c2b{i}") for i, (n, a) in enumerate(zip(names, order, strict=True))
    }
    assert len(pv.blocks_of(raw)) == 9 * pv.CELLS  # every block's label matches its order
    s = score(raw)
    assert not s["complete"] and s["readme_branch"] == "incomplete"


def test_claim_3_later_median_leaves_out_the_first_kill():
    raw = made_raw()
    for b in arm_blocks(raw, "dep500"):
        b["kills"][0]["ready"] = 4.0
        for i, k in enumerate(b["kills"][1:]):
            k["ready"] = 1.0 if i < 4 else 2.0  # later median 1.0; with the first kills, 1.5
    s = score(raw)
    assert s["arms"]["dep500"]["later_kill_median_s"] == 1.0
    assert s["claims"]["3_dep500_first_kill_near_its_later_kills"]["gap_s"] == 3.0


def test_claims_5_and_8_are_secondary_and_never_counted():
    s = score(made_raw())
    assert s["primary"] == list(pv.PRIMARY) and s["secondary"] == list(pv.SECONDARY)
    assert set(s["primary"]) | set(s["secondary"]) == set(s["claims"])
    assert s["primary_held"] == 6
    raw = made_raw()
    set_first(raw, "sts500", 6.001)  # claim 5 misses: the primary count does not move
    assert score(raw)["primary_held"] == 6


def test_claims_2_and_5_held_make_no_attribution_sentence():
    s = score(made_raw())
    c = s["claims"]
    assert c["2_dep500_first_kills_beat_base_each_order_and_runner"]["held"]
    assert c["5_sts500_first_kills_within_band_of_base"]["held"]
    assert s["attribution"].startswith("not made in this attempt")
    assert "controller kind would need its own prediction" in s["attribution"]


def test_build_refuses_an_empty_commit(tmp_path, capsys):
    out = tmp_path / "s.json"
    assert pv.main(["build", str(out), "--run", "9", str(tmp_path)]) == 2
    assert pv.main(["build", str(out), "--run", "9", "--commit", "", str(tmp_path)]) == 2
    assert not out.exists() and "--commit" in capsys.readouterr().err
