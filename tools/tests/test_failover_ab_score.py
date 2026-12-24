"""scripts/failover_ab_score.py (bench/predictions/2026-12-24-failover-fsync-loop-ab.md) on
blocks cut from the committed 3d87352 runs (50984031518) and on edits of them: every claim
must be able to fail, each arm is judged on its own blocks only, and the slow-kill classes
follow the instruments (slow passes, the disk probe, the survivors' timeouts)."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "failover_ab_score", REPO / "scripts" / "failover_ab_score.py"
)
fs = importlib.util.module_from_spec(spec)
sys.modules["failover_ab_score"] = fs
spec.loader.exec_module(fs)

SRC = [
    json.loads((REPO / "bench/results" / f"soaks-kills1000-50984031518-{i}.json").read_text())
    for i in range(3)
]
SHA = "f" * 40
T0 = 10**12  # ns; each runner's clock starts here (runners are separate machines)
KILL_GAP_NS = 2 * 10**9


def t_kill(block: int, i: int) -> int:
    return T0 + (block * 600 + i) * KILL_GAP_NS


def host(run: int) -> str:
    return f"runner-{run}"


def make_block(run: int, block: int) -> dict:
    """Block b of runner r: kills (b // 2) * 500 .. + 499 of 3d87352 run r, renumbered
    (so both blocks of a pair hold the same kills and the orders start out even),
    stamped as the job stamps them, with --slow-pass-ms 20 and no slow pass."""
    src, start = SRC[run], (block // 2) * fs.KILLS
    arm = fs.ORDER[run % 2][block]
    d = {
        k: src[k]
        for k in ("cpu_model", "client", "raft_transport", "faults", "replicas", "tick_ms")
    }
    d.update(
        fsync=fs.FSYNC[arm],
        raft_files="v2",
        slow_pass_ms=20,
        commit=SHA,
        ab={
            "run": run,
            "block": block,
            "arm": arm,
            "order": list(fs.ORDER[run % 2]),
            "rc": 0,
            "host": host(run),
            "gh_run_id": "1",
        },
        kills=copy.deepcopy(src["kills"][start : start + fs.KILLS]),
        check=copy.deepcopy(src["check"]),
    )
    d["check"]["reordered_acknowledged"] = 0
    fos = copy.deepcopy(src["failovers"][start : start + fs.KILLS])
    kds = copy.deepcopy(src["kill_detail"][start : start + fs.KILLS])
    for i, (f, k) in enumerate(zip(fos, kds, strict=True)):
        f["kill"] = k["kill"] = i
        f["t_kill_ns"] = t_kill(block, i)
        k["slow_passes"] = {s: [] for s in k["survivors"]}
    d["failovers"], d["kill_detail"] = fos, kds
    return d


def make_probe(run: int) -> list[dict]:
    end = t_kill(3, fs.KILLS) + 10 * 10**9
    lines = [
        {
            "type": "start",
            "t_ns": T0 - 10 * 10**9,
            "cpu_model": SRC[run]["cpu_model"],
            "matrix_run": run,
            "host": host(run),
            "gh_run_id": "1",
        }
    ]
    t = T0 - 5 * 10**9
    while t < end:
        lines.append({"type": "beat", "t_ns": t, "syncs": 1, "hist_us": {}})
        t += 5 * 10**9
    lines.append({"type": "stop", "t_ns": end, "syncs": 2, "hist_us": {}})
    return lines


_BASE: list[str] = []


def data() -> tuple[dict, dict]:
    """Fresh blocks and probes (a JSON copy of ones built once: cheaper than rebuilding)."""
    if not _BASE:
        blocks = [[r, b, make_block(r, b)] for r in range(3) for b in range(4)]
        probes = [[r, make_probe(r)] for r in range(3)]
        _BASE.append(json.dumps([blocks, probes]))
    blocks, probes = json.loads(_BASE[0])
    return {(r, b): d for r, b, d in blocks}, {r: lines for r, lines in probes}


def scored(blocks, probes) -> dict:
    return fs.score(blocks, probes, [], "1", SHA)


def held(out) -> dict:
    return {k: v["held"] for k, v in out["claims"].items()}


def slow_kills(src: dict, start: int) -> list[int]:
    fos = src["failovers"][start : start + fs.KILLS]
    return [i for i, f in enumerate(fos) if f["failover_ms"] >= fs.BOUND_MS]


def test_the_cut_runs_are_complete_safe_and_not_met():
    out = scored(*data())
    h = held(out)
    for arm in fs.ARMS:
        assert h[f"{arm}_R1_three_runners_1000_kills_complete"]
        assert h[f"{arm}_R3_none_lost_or_accepted_twice"]
        assert h[f"{arm}_R4_none_reordered"]
        assert h[f"{arm}_R5_logs_identical_and_replayed"]
        assert not h[f"{arm}_R2_every_failover_under_100ms"]  # the 14 slow kills are in both
        assert out["row_met"][arm] is False
        assert out["arms"][arm]["kills"] == 3000
        assert out["arms"][arm]["over_100ms"] == 14  # each arm holds each 1,000 once
    # each arm gets each runner's kills 0..499 and 500..999 exactly once
    assert out["arms"]["sync"]["by_runner"]["1"]["over_100ms"] == 9
    assert out["claims"]["E4_async_elects_no_more_than_sync"]["held"]


def test_the_arms_follow_abba_on_even_runners_and_baab_on_odd():
    assert fs.block_name(0, 0) == "kills-ab-0-0-sync.json"
    assert fs.block_name(0, 1) == "kills-ab-0-1-async.json"
    assert fs.block_name(1, 0) == "kills-ab-1-0-async.json"
    assert fs.block_name(1, 3) == "kills-ab-1-3-async.json"
    out = scored(*data())
    assert out["blocks"]["0-0"]["pair_order"] == "sync_first"
    assert out["blocks"]["0-2"]["pair_order"] == "async_first"
    assert out["blocks"]["1-0"]["pair_order"] == "async_first"
    assert out["blocks"]["1-3"]["pair_order"] == "sync_first"


def test_a_run_with_no_slow_kill_meets_the_row_for_that_arm_only():
    blocks, probes = data()
    for (r, b), d in blocks.items():
        if fs.ORDER[r % 2][b] == "async":
            for f in d["failovers"]:
                f["failover_ms"] = min(f["failover_ms"], 99.9)
    out = scored(blocks, probes)
    assert out["row_met"] == {"sync": False, "async": True}
    assert held(out)["async_R2_every_failover_under_100ms"]


@pytest.mark.parametrize(
    "edit",
    [
        ("fsync", True),  # an async block run with --raft-fsync
        ("raft_files", "v1"),
        ("slow_pass_ms", None),
        ("partial", True),
        ("commit", "0" * 40),
        ("raft_transport", "grpc"),
    ],
)
def test_a_block_of_the_wrong_configuration_makes_its_arm_incomplete(edit):
    blocks, probes = data()
    k, v = edit
    blocks[(0, 1)][k] = v  # runner 0's block 1 is async
    h = held(scored(blocks, probes))
    assert not h["async_R1_three_runners_1000_kills_complete"]
    assert not h["async_R2_every_failover_under_100ms"]
    assert h["sync_R1_three_runners_1000_kills_complete"]


def test_a_missing_block_or_a_kill_without_failover_makes_the_arm_incomplete():
    blocks, probes = data()
    blocks[(2, 3)] = None  # runner 2 (ABBA): block 3 is sync
    assert not held(scored(blocks, probes))["sync_R1_three_runners_1000_kills_complete"]
    blocks, probes = data()
    blocks[(2, 0)]["failovers"][10] = {"kill": 10, "error": "no leader before kill"}
    assert not held(scored(blocks, probes))["sync_R1_three_runners_1000_kills_complete"]
    blocks, probes = data()
    del blocks[(2, 0)]["failovers"][-1]
    assert not held(scored(blocks, probes))["sync_R1_three_runners_1000_kills_complete"]


def test_a_mislabelled_block_is_refused():
    blocks, probes = data()
    blocks[(0, 0)]["ab"]["arm"] = "async"
    assert not held(scored(blocks, probes))["sync_R1_three_runners_1000_kills_complete"]


@pytest.mark.parametrize(
    "key,value,claim",
    [
        ("lost_acknowledged", 1, "R3_none_lost_or_accepted_twice"),
        ("duplicate_accepts", 1, "R3_none_lost_or_accepted_twice"),
        ("reordered_acknowledged", 1, "R4_none_reordered"),
        ("reordered_acknowledged", None, "R4_none_reordered"),
        ("logs_replay_identically", False, "R5_logs_identical_and_replayed"),
        ("events_identical_across_replicas", False, "R5_logs_identical_and_replayed"),
    ],
)
def test_each_safety_claim_fails_on_one_block(key, value, claim):
    blocks, probes = data()
    blocks[(1, 0)]["check"][key] = value  # runner 1 block 0 is async
    h = held(scored(blocks, probes))
    assert h[f"async_{claim}"] is False and h[f"sync_{claim}"] is True


def test_a_history_gap_fails_r5():
    blocks, probes = data()
    blocks[(1, 1)]["check"]["history_gaps"] = {"inputs": [3], "events": []}  # sync
    assert not held(scored(blocks, probes))["sync_R5_logs_identical_and_replayed"]


def add_terms(d: dict, after_kill: int, n: int) -> None:
    """n elections no kill explains, between kill after_kill and the next."""
    for f in d["failovers"][after_kill + 1 :]:
        f["term_before"] += n
        f["term_after"] += n


def test_between_kill_elections_are_judged_against_the_bound():
    blocks, probes = data()
    out = scored(blocks, probes)
    base = out["arms"]["async"]["between_kills"]
    assert base == 38  # the baseline's 0 + 12 + 26: each arm holds each 1,000 once
    add_terms(blocks[(0, 1)], 100, fs.E_BETWEEN_MAX - base)  # async, to exactly the bound
    out = scored(blocks, probes)
    assert out["arms"]["async"]["between_kills"] == fs.E_BETWEEN_MAX
    assert held(out)["async_E1_between_kill_elections_no_worse"]
    add_terms(blocks[(0, 1)], 200, 1)
    out = scored(blocks, probes)
    assert not held(out)["async_E1_between_kill_elections_no_worse"]
    assert held(out)["sync_E1_between_kill_elections_no_worse"]
    assert not held(out)["E4_async_elects_no_more_than_sync"]


def test_within_failover_elections_and_terms_per_kill():
    blocks, probes = data()
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["within_failovers"] == 5
    assert out["arms"]["sync"]["terms_per_kill"] == round(1 + 43 / 3000, 4)
    f = blocks[(0, 0)]["failovers"][50]  # sync
    add_terms(blocks[(0, 0)], 50, fs.E_WITHIN_MAX - 5 + 1)  # shifts the later kills too
    f["term_after"] += fs.E_WITHIN_MAX - 5 + 1
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["within_failovers"] == fs.E_WITHIN_MAX + 1
    assert not held(out)["sync_E2_within_failover_elections_no_worse"]


def test_e3_fails_on_terms_per_kill_over_the_bound():
    blocks, probes = data()
    add_terms(blocks[(0, 0)], 10, 40)  # sync: 38 + 40 between, 5 within
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["terms_per_kill"] > fs.E_TERMS_PER_KILL_MAX
    assert not held(out)["sync_E3_terms_per_kill_no_worse"]


def test_e4_allows_two_more_in_one_order_but_not_more_pooled():
    blocks, probes = data()
    add_terms(blocks[(0, 1)], 10, 2)  # async, sync_first pair of runner 0
    add_terms(blocks[(0, 0)], 10, 2)  # sync, same pair: pooled equal
    add_terms(blocks[(0, 2)], 10, 2)  # async, async_first pair
    add_terms(blocks[(0, 3)], 10, 2)  # sync
    assert held(scored(blocks, probes))["E4_async_elects_no_more_than_sync"]
    add_terms(blocks[(0, 1)], 20, 2)  # async + 2 in sync_first order, pooled worse
    assert not held(scored(blocks, probes))["E4_async_elects_no_more_than_sync"]
    blocks, probes = data()
    add_terms(blocks[(0, 1)], 10, 3)  # async + 3 in sync_first
    add_terms(blocks[(0, 3)], 10, 3)  # sync + 3 in async_first: pooled even
    out = scored(blocks, probes)
    assert out["arms"]["async"]["by_order"]["sync_first"]["extra_elections"] == (
        out["arms"]["sync"]["by_order"]["sync_first"]["extra_elections"] + 3
    )
    assert not held(out)["E4_async_elects_no_more_than_sync"]


def test_p1_needs_fewer_slow_kills_pooled_and_no_more_in_each_order():
    blocks, probes = data()
    assert not held(scored(blocks, probes))["P1_async_fewer_slow_kills_in_each_order"]  # equal
    for i in slow_kills(SRC[1], 0):  # runner 1 block 0 is async (async_first order)
        blocks[(1, 0)]["failovers"][i]["failover_ms"] = 99.0
    out = scored(blocks, probes)
    assert out["arms"]["async"]["over_100ms"] < out["arms"]["sync"]["over_100ms"]
    assert held(out)["P1_async_fewer_slow_kills_in_each_order"]
    blocks[(0, 1)]["failovers"][0]["failover_ms"] = 150.0  # async, sync_first order: one more
    assert not held(scored(blocks, probes))["P1_async_fewer_slow_kills_in_each_order"]


def test_the_count_bands_and_the_ratio():
    out = scored(*data())
    assert out["arms"]["sync"]["over_100ms"] == 14
    h = held(out)
    assert h["sync_B_over_100ms_in_band"] and h["async_B_over_100ms_in_band"]
    assert out["claims"]["B3_async_to_sync_ratio_in_band"]["figure"] == 1.0
    assert h["B3_async_to_sync_ratio_in_band"]  # 1.0 is inside 0.3 to 1.0
    blocks, probes = data()
    for (r, b), d in blocks.items():
        if fs.ORDER[r % 2][b] == "sync":
            for f in d["failovers"]:
                f["failover_ms"] = min(f["failover_ms"], 99.9)
    out = scored(blocks, probes)
    h = held(out)
    assert not h["sync_B_over_100ms_in_band"]  # 0 < 3
    assert h["B3_async_to_sync_ratio_in_band"] is None  # void under 5


def first_slow(run: int, block: int) -> int:
    return slow_kills(SRC[run], (block // 2) * fs.KILLS)[0]


def slow_kill_out(out: dict, run: int, block: int, kill: int) -> dict:
    return next(k for k in out["blocks"][f"{run}-{block}"]["slow_kills"] if k["kill"] == kill)


def test_the_two_xeon_kills_classify_as_top_of_range():
    out = scored(*data())
    # runner 0, kills 252 (blocks 0 and 1) and 980 (blocks 2 and 3, as kill 480)
    for b in range(4):
        assert slow_kill_out(out, 0, b, 252 if b < 2 else 480)["class"] == "top"


def survivor(kd: dict) -> str:
    return next(s for s in kd["survivors"] if s != str(kd["killed"]))


def test_a_disk_bound_survivor_pass_classifies_as_disk_and_a_cpu_pass_as_cpu():
    blocks, probes = data()
    k = first_slow(1, 0)
    kd = blocks[(1, 0)]["kill_detail"][k]
    base = {"t_ms": 10.0, "late_us": 0, "pass_us": 60_000, "role": "F", "cpu_us": 100}
    parts = {p: 0 for p in fs.DISK_PARTS} | {"step_us": 0, "send_us": 0}
    kd["slow_passes"][survivor(kd)] = [base | parts | {"append_us": 59_000}]
    out = scored(blocks, probes)
    assert slow_kill_out(out, 1, 0, k)["class"] == "disk"
    assert slow_kill_out(out, 1, 0, k)["disk_by_pass"] is True
    kd["slow_passes"][survivor(kd)] = [base | parts | {"step_us": 59_000, "cpu_us": 58_000}]
    assert slow_kill_out(scored(blocks, probes), 1, 0, k)["class"] == "cpu"
    # the killed replica's own passes never count
    kd["slow_passes"] = {str(kd["killed"]): [base | parts | {"append_us": 59_000}]}
    assert slow_kill_out(scored(blocks, probes), 1, 0, k)["class"] != "disk"
    # a pass that ended before the kill is outside the window (the failover itself)...
    early = base | parts | {"append_us": 59_000, "t_ms": -200.0}
    kd["slow_passes"] = {survivor(kd): [early]}
    for s in kd["survivors"].values():
        s["timeout_ticks_at_kill"] = min(s["timeout_ticks_at_kill"], 17)
    assert slow_kill_out(scored(blocks, probes), 1, 0, k)["class"] != "disk"
    # ...unless that survivor's timeout at the kill was stretched (the adaptive rule after
    # a wide pass) and the pass was in the 500 ms before the kill
    kd["survivors"][survivor(kd)]["timeout_ticks_at_kill"] = 28
    got = slow_kill_out(scored(blocks, probes), 1, 0, k)
    assert got["class"] == "disk" and got["disk_by_pass"]
    kd["slow_passes"] = {survivor(kd): [early | {"t_ms": -600.0}]}
    assert slow_kill_out(scored(blocks, probes), 1, 0, k)["class"] != "disk"


def test_a_probe_stall_in_the_window_classifies_as_disk_and_a_late_wakeup_as_cpu():
    blocks, probes = data()
    k = first_slow(1, 0)
    t = blocks[(1, 0)]["failovers"][k]["t_kill_ns"]
    probes[1].insert(2, {"type": "sync", "t_ns": t + 40_000_000, "d_ns": 80_000_000})
    out = scored(blocks, probes)
    got = slow_kill_out(out, 1, 0, k)
    assert got["class"] == "disk" and got["disk_by_probe"] and got["probe_stall_past_90ms"]
    assert out["arms"]["async"]["probe_stall_past_90ms"] == 1
    blocks, probes = data()
    probes[1].insert(2, {"type": "sync", "t_ns": t + 40_000_000, "d_ns": 19_999_000})  # under
    assert slow_kill_out(scored(blocks, probes), 1, 0, k)["class"] != "disk"
    blocks, probes = data()  # a stall that ended before the kill is outside the window
    probes[1].insert(2, {"type": "sync", "t_ns": t - 300_000_000, "d_ns": 250_000_000})
    assert slow_kill_out(scored(blocks, probes), 1, 0, k)["class"] != "disk"
    blocks, probes = data()
    probes[1].insert(2, {"type": "late", "t_ns": t + 10_000_000, "late_ns": 30_000_000})
    assert slow_kill_out(scored(blocks, probes), 1, 0, k)["class"] == "cpu"


def test_m1_counts_other_classes_against_its_allowance():
    blocks, probes = data()
    out = scored(blocks, probes)
    # no slow pass and no probe stall anywhere: only the two Xeon kills are explained
    a = out["arms"]["sync"]
    assert a["slow_classes"]["top"] == 2  # kills 252 and 980; kill 458 (fired 15 and 17) has a
    # 5-tick stall on a survivor, so it is not top-of-range
    other = a["slow_classes"]["cpu"] + a["slow_classes"]["unexplained"]
    assert other > fs.other_allowed(14)
    assert not held(out)["sync_M1_slow_kills_are_disk_or_top"]
    for (r, _b), d in blocks.items():  # give every slow kill a probe stall
        for f in d["failovers"]:
            if f["failover_ms"] >= fs.BOUND_MS:
                probes[r].append({"type": "sync", "t_ns": f["t_kill_ns"], "d_ns": 50_000_000})
    for r in probes:
        probes[r] = [probes[r][0]] + sorted(probes[r][1:], key=lambda x: x["t_ns"])
    out = scored(blocks, probes)
    assert held(out)["sync_M1_slow_kills_are_disk_or_top"]
    assert held(out)["async_M1_slow_kills_are_disk_or_top"]
    # M2: every async slow kill that is not 'top' has a probe stall
    assert held(out)["M2_async_floor_is_the_disk"]


def test_a_probe_that_went_silent_fails_m1_whatever_the_classes():
    blocks, probes = data()
    for (r, _b), d in blocks.items():
        for f in d["failovers"]:
            if f["failover_ms"] >= fs.BOUND_MS:
                probes[r].append({"type": "sync", "t_ns": f["t_kill_ns"], "d_ns": 50_000_000})
    for r in probes:
        probes[r] = [probes[r][0]] + sorted(probes[r][1:], key=lambda x: x["t_ns"])
    lo, hi = t_kill(1, 100), t_kill(1, 120)  # 40 s of runner 2's block 1 (async) unprobed
    probes[2] = [x for x in probes[2] if not (lo <= x["t_ns"] <= hi)]
    out = scored(blocks, probes)
    assert out["blocks"]["2-1"]["probe_covers_block"] is False
    assert not held(out)["async_M1_slow_kills_are_disk_or_top"]
    assert held(out)["sync_M1_slow_kills_are_disk_or_top"]
    blocks2, probes2 = data()
    probes2[0][0]["t_ns"] = t_kill(0, 5)  # started after the first kill
    assert scored(blocks2, probes2)["blocks"]["0-0"]["probe_covers_block"] is False
    blocks3, probes3 = data()
    probes3[0] = None
    assert scored(blocks3, probes3)["blocks"]["0-0"]["probe_covers_block"] is False


def test_check_recomputes_and_refuses_an_edit(tmp_path):
    blocks, probes = data()
    d = tmp_path / "failover-ab-1"
    d.mkdir()
    for (r, b), x in blocks.items():
        (d / fs.block_name(r, b)).write_text(json.dumps(x))
    for r, lines in probes.items():
        (d / fs.probe_name(r)).write_text("".join(json.dumps(x) + "\n" for x in lines))
    out = tmp_path / "score.json"
    assert fs.main(["build", str(out), "--run", "1", "--commit", SHA, str(d)]) == 0
    res = json.loads(out.read_text())
    assert res["dir"] == str(d) and len(res["files"]) == 15
    assert fs.main(["check", str(out)]) == 0
    res["arms"]["sync"]["over_100ms"] = 0
    out.write_text(json.dumps(res))
    assert fs.main(["check", str(out)]) == 1


def test_a_stalled_kill_at_the_top_of_the_range_is_not_top():
    """Run 1's kill 458 (126.7 ms): survivors fired at 15 and 17 ticks, but one fell 5
    ticks behind (25 ms in all, at the instruments' threshold). Without disk evidence it is
    unexplained, never top-of-range; with 3 dropped ticks it would be top, with 4 not."""
    blocks, probes = data()
    out = scored(blocks, probes)
    assert slow_kill_out(out, 1, 0, 458)["class"] == "unexplained"
    kd = blocks[(1, 0)]["kill_detail"][458]
    for s in kd["survivors"].values():
        s["dropped_ticks"] = min(s["dropped_ticks"], 3)
    assert slow_kill_out(scored(blocks, probes), 1, 0, 458)["class"] == "top"
    for s in kd["survivors"].values():
        s["dropped_ticks"] = 4 if s["dropped_ticks"] == 3 else s["dropped_ticks"]
    assert slow_kill_out(scored(blocks, probes), 1, 0, 458)["class"] == "unexplained"


def test_the_block_script_runs_what_the_scorer_expects():
    """scripts/kills_ab_block.sh, which soaks.yml's kills_ab job runs per block: the same
    arm order per matrix run as fs.ORDER, the arm flags, v2 files and 20 ms slow passes
    in both arms, and 500 kills by default (fs.KILLS)."""
    src = (REPO / "scripts" / "kills_ab_block.sh").read_text()
    assert "order=(sync async async sync)" in src and "order=(async sync sync async)" in src
    assert fs.ORDER == {
        0: ("sync", "async", "async", "sync"),
        1: ("async", "sync", "sync", "async"),
    }
    assert "sync) flag=--fsync ;;" in src and "async) flag=--fsync-async ;;" in src
    assert "--raft-files v2 --slow-pass-ms 20" in src
    assert "kills=${KILLS:-500}" in src and fs.KILLS == 500
    wf = (REPO / ".github" / "workflows" / "soaks.yml").read_text()
    for b in range(4):
        assert f'scripts/kills_ab_block.sh ${{{{ matrix.run }}}} {b} "$GITHUB_WORKSPACE/ab"' in wf


def with_probe_stall_on(blocks, probes, pick) -> None:
    for (r, _b), d in blocks.items():
        for f in d["failovers"]:
            if pick(f):
                probes[r].append({"type": "sync", "t_ns": f["t_kill_ns"], "d_ns": 50_000_000})
    for r in probes:
        probes[r] = [probes[r][0]] + sorted(probes[r][1:], key=lambda x: x["t_ns"])


def test_m3_needs_the_disk_evidence_to_be_specific_to_slow_kills():
    blocks, probes = data()
    with_probe_stall_on(blocks, probes, lambda f: f["failover_ms"] >= fs.BOUND_MS)
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["fast_kills_with_disk_evidence"] == 0
    assert held(out)["sync_M3_disk_evidence_is_specific"]
    # the same stalls under every other kill too: slow share 1.0, fast share about 1 / 2
    blocks, probes = data()
    with_probe_stall_on(
        blocks, probes, lambda f: f["failover_ms"] >= fs.BOUND_MS or f["kill"] % 2 == 0
    )
    out = scored(blocks, probes)
    fig = out["claims"]["sync_M3_disk_evidence_is_specific"]["figure"]
    assert fig["slow_share"] == 1.0 and fig["fast_share"] > 1 / 3
    assert not held(out)["sync_M3_disk_evidence_is_specific"]
    # under SPECIFIC_MIN slow kills M3 is void
    blocks, probes = data()
    for (r, b), d in blocks.items():
        if fs.ORDER[r % 2][b] == "async":
            for f in d["failovers"]:
                f["failover_ms"] = min(f["failover_ms"], 99.9)
    assert held(scored(blocks, probes))["async_M3_disk_evidence_is_specific"] is None


# -- the addendum (2026-12-24, before the pin): boundaries pinned claim by claim ------


def test_the_constants_are_the_predictions_numbers():
    assert fs.BOUND_MS == 100.0 and fs.KILLS == 500 and fs.RUNNERS == 3 and fs.BLOCKS == 4
    assert fs.STALL_US == 20_000 and fs.WINDOW_BEFORE_MS == 500.0
    assert fs.PROBE_GAP_MAX_NS == 10 * 10**9
    assert fs.TOP_TICKS == (15, 17) and fs.TOP_DROPPED_MAX == 3 and fs.SURVIVORS == 2
    assert fs.DISK_PARTS == ("meta_us", "snapshot_us", "rewrite_us", "append_us", "extend_us")
    assert (fs.E_BETWEEN_MAX, fs.E_WITHIN_MAX, fs.E_TERMS_PER_KILL_MAX) == (62, 12, 1.0247)
    assert fs.PAIR_SLACK == 2
    assert fs.BAND_OVER == {"sync": (3, 45), "async": (2, 35)}
    assert fs.RATIO_BAND == (0.3, 1.0) and fs.RATIO_MIN == 5
    assert (fs.SPECIFIC_X, fs.SPECIFIC_MIN, fs.FLOOR_MIN) == (3, 4, 4)
    assert fs.FSYNC == {"sync": True, "async": "async"}
    assert fs.ROW_CLAIMS == [
        (1, "three_runners_1000_kills_complete"),
        (2, "every_failover_under_100ms"),
        (3, "none_lost_or_accepted_twice"),
        (4, "none_reordered"),
        (5, "logs_identical_and_replayed"),
    ]


def arm_keys(arm: str) -> list[tuple[int, int]]:
    return [(r, b) for r in range(3) for b in range(4) if fs.ORDER[r % 2][b] == arm]


TRACE = {
    "pre_vote_rounds": 1,
    "refused_leader_alive": 0,
    "dropped_ticks": 0,
    "timeout_ticks_at_kill": 12,
    "fired_timeout_ticks": 12,
}
IDLE = TRACE | {"pre_vote_rounds": 0, "fired_timeout_ticks": 10}  # its last fire: stale
TOP = TRACE | {"timeout_ticks_at_kill": 16, "fired_timeout_ticks": 16}


def set_traces(kd: dict, first: dict, second: dict = IDLE) -> None:
    a, b = list(kd["survivors"])
    kd["survivors"] = {a: dict(first), b: dict(second)}


def cap(blocks: dict, arm: str) -> None:
    for key in arm_keys(arm):
        for f in blocks[key]["failovers"]:
            f["failover_ms"] = min(f["failover_ms"], 99.9)


def set_slow(blocks: dict, arm: str, n: int, top: int = 0) -> list[tuple[tuple[int, int], int]]:
    """Exactly n kills of 150 ms in the arm, spread over its six blocks: the first `top`
    with top-of-range traces, the rest with a clean fire at 12 ticks (unexplained without
    evidence). Every other kill of the arm is under 100 ms."""
    cap(blocks, arm)
    keys, out = arm_keys(arm), []
    for j in range(n):
        key, i = keys[j % 6], 20 + 3 * (j // 6)
        blocks[key]["failovers"][i]["failover_ms"] = 150.0
        set_traces(blocks[key]["kill_detail"][i], TOP if j < top else TRACE)
        out.append((key, i))
    return out


def stall(blocks, probes, key, i, d_ns=50_000_000, kind="sync", at_ns=0) -> None:
    t = blocks[key]["failovers"][i]["t_kill_ns"] + at_ns
    if kind == "sync":
        probes[key[0]].append({"type": "sync", "t_ns": t, "d_ns": d_ns})
    else:
        probes[key[0]].append({"type": "late", "t_ns": t, "late_ns": d_ns})


def pss(**kw) -> dict:
    base = {"t_ms": 10.0, "late_us": 0, "pass_us": 60_000, "role": "F", "cpu_us": 100}
    return base | {p: 0 for p in fs.DISK_PARTS} | {"step_us": 0, "send_us": 0} | kw


def disk_during(blocks, key, i) -> None:
    kd = blocks[key]["kill_detail"][i]
    kd["slow_passes"] = {survivor(kd): [pss(append_us=59_000)]}


TK = 5 * 10**12


def one(fo=150.0, a=TRACE, b=IDLE, passes=None, survivors=None) -> tuple[dict, dict]:
    f = {"kill": 1, "failover_ms": fo, "t_kill_ns": TK, "election_ms": 140.0}
    kd = {
        "kill": 1,
        "killed": 0,
        "survivors": survivors if survivors is not None else {"1": dict(a), "2": dict(b)},
        "slow_passes": passes or {"1": [], "2": []},
    }
    return f, kd


def cls(f, kd, syncs=(), lates=()) -> str:
    return fs.classify(f, kd, list(syncs), list(lates))["class"]


# -- R1: each key and count -----------------------------------------------------------


@pytest.mark.parametrize(
    "edit",
    [
        ("partial", True),
        ("commit", "0" * 40),
        ("fsync", True),
        ("raft_files", "v1"),
        ("raft_transport", "grpc"),
        ("client", "binary"),
        ("faults", "mixed"),
        ("replicas", 5),
        ("tick_ms", 10),
        ("slow_pass_ms", 10),
    ],
)
def test_r1_refuses_each_configuration_key(edit):
    blocks, probes = data()
    blocks[(0, 1)][edit[0]] = edit[1]  # async
    h = held(scored(blocks, probes))
    assert h["async_R1_three_runners_1000_kills_complete"] is False
    assert h["sync_R1_three_runners_1000_kills_complete"] is True


def edit_ab(key, value):
    def f(d):
        d["ab"][key] = value

    return f


def drop_last(field):
    def f(d):
        del d[field][-1]

    return f


def set_failover(i, key, value):
    def f(d):
        d["failovers"][i][key] = value

    return f


@pytest.mark.parametrize(
    "edit",
    [
        edit_ab("run", 2),
        edit_ab("block", 2),
        edit_ab("arm", "sync"),
        edit_ab("host", None),
        edit_ab("gh_run_id", None),
        drop_last("kills"),
        drop_last("failovers"),
        drop_last("kill_detail"),
        set_failover(10, "error", "no leader"),
        set_failover(10, "failover_ms", None),
        set_failover(10, "term_before", None),
        set_failover(10, "term_after", None),
        set_failover(10, "t_kill_ns", None),
    ],
)
def test_r1_refuses_each_stamp_count_and_untimed_kill(edit):
    blocks, probes = data()
    edit(blocks[(0, 1)])  # runner 0 block 1: async
    out = scored(blocks, probes)
    assert out["blocks"]["0-1"]["problems"]
    assert held(out)["async_R1_three_runners_1000_kills_complete"] is False
    assert held(out)["sync_R1_three_runners_1000_kills_complete"] is True


def test_completeness_gates_r2_e1_e2_e3_b_m1_m3():
    blocks, probes = data()
    set_slow(blocks, "async", 0)
    out = scored(blocks, probes)
    assert held(out)["async_R2_every_failover_under_100ms"] is True
    blocks[(0, 1)]["commit"] = "0" * 40
    h = held(scored(blocks, probes))
    for c in ("R2_every_failover_under_100ms", "E1_between_kill_elections_no_worse"):
        assert h[f"async_{c}"] is False
    assert h["async_E2_within_failover_elections_no_worse"] is False
    assert h["async_E3_terms_per_kill_no_worse"] is False
    blocks, probes = data()
    picked = set_slow(blocks, "async", 5)
    for key, i in picked:
        stall(blocks, probes, key, i)
    h = held(scored(blocks, probes))
    assert h["async_B_over_100ms_in_band"] and h["async_M1_slow_kills_are_disk_or_top"]
    assert h["async_M3_disk_evidence_is_specific"] is True
    blocks[(0, 1)]["commit"] = "0" * 40
    h = held(scored(blocks, probes))
    assert h["async_B_over_100ms_in_band"] is False
    assert h["async_M1_slow_kills_are_disk_or_top"] is False
    assert h["async_M3_disk_evidence_is_specific"] is None


# -- R2: exactly 100.0 ms is slow; one slow kill fails it ------------------------------


def test_a_kill_of_exactly_100_ms_is_slow_and_one_fails_r2():
    blocks, probes = data()
    set_slow(blocks, "async", 0)
    blocks[(1, 0)]["failovers"][30]["failover_ms"] = 100.0
    out = scored(blocks, probes)
    assert out["arms"]["async"]["over_100ms"] == 1
    assert [k["kill"] for k in out["blocks"]["1-0"]["slow_kills"]] == [30]
    assert held(out)["async_R2_every_failover_under_100ms"] is False
    assert out["row_met"]["async"] is False
    blocks[(1, 0)]["failovers"][30]["failover_ms"] = 99.99
    out = scored(blocks, probes)
    assert out["row_met"]["async"] is True and out["blocks"]["1-0"]["slow_kills"] == []


# -- R3, R4, R5 decide the row; R5's parts --------------------------------------------


@pytest.mark.parametrize(
    "key,value",
    [
        ("lost_acknowledged", 1),
        ("duplicate_accepts", 1),
        ("reordered_acknowledged", 1),
        ("inputs_identical_across_replicas", False),
        ("events_identical_across_replicas", False),
        ("logs_replay_identically", False),
        ("logs_replay_identically", None),
        ("history_gaps", {"inputs": [], "events": [7]}),
        ("history_gaps", {"inputs": [7], "events": []}),
    ],
)
def test_each_safety_part_alone_breaks_the_row(key, value):
    blocks, probes = data()
    set_slow(blocks, "async", 0)
    assert scored(blocks, probes)["row_met"]["async"] is True
    blocks[(2, 2)]["check"][key] = value  # runner 2 block 2: async
    out = scored(blocks, probes)
    assert out["row_met"]["async"] is False
    assert held(out)["async_R1_three_runners_1000_kills_complete"] is True
    assert held(out)["async_R2_every_failover_under_100ms"] is True


# -- E2, E3, E4: bounds and strictness ------------------------------------------------


def add_within(d: dict, kill: int, n: int) -> None:
    """n extra elections inside failover `kill` (later kills shift with it)."""
    add_terms(d, kill, n)
    d["failovers"][kill]["term_after"] += n


def test_e2_holds_at_12_and_fails_at_13():
    blocks, probes = data()
    add_within(blocks[(0, 0)], 50, 7)  # sync: 5 + 7
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["within_failovers"] == 12
    assert held(out)["sync_E2_within_failover_elections_no_worse"] is True
    add_within(blocks[(0, 0)], 60, 1)
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["within_failovers"] == 13
    assert held(out)["sync_E2_within_failover_elections_no_worse"] is False


def test_e3_holds_at_1_0247_and_fails_at_1_025():
    blocks, probes = data()
    add_terms(blocks[(0, 0)], 10, 31)  # sync: span 3000 + 43 + 31 = 3074 -> 1.0247
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["terms_per_kill"] == 1.0247
    assert held(out)["sync_E3_terms_per_kill_no_worse"] is True
    add_terms(blocks[(0, 0)], 20, 1)  # 3075 / 3000 = 1.025
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["terms_per_kill"] == 1.025
    assert held(out)["sync_E3_terms_per_kill_no_worse"] is False


def test_e4_allows_exactly_two_more_in_one_order():
    blocks, probes = data()
    add_terms(blocks[(0, 1)], 10, 2)  # async, sync_first pair: async + 2 there
    add_terms(blocks[(0, 3)], 10, 2)  # sync, async_first pair: pooled even
    out = scored(blocks, probes)
    ex = out["claims"]["E4_async_elects_no_more_than_sync"]["figure"]
    assert ex["sync_first"][0] == ex["sync_first"][1] + 2
    assert held(out)["E4_async_elects_no_more_than_sync"] is True


def test_e4_counts_within_failover_elections_per_order_and_pooled():
    blocks, probes = data()
    add_within(blocks[(0, 1)], 10, 3)  # async within + 3 in sync_first order
    add_terms(blocks[(0, 3)], 10, 3)  # sync between + 3 in async_first: pooled even
    assert held(scored(blocks, probes))["E4_async_elects_no_more_than_sync"] is False
    blocks, probes = data()
    add_within(blocks[(0, 1)], 10, 1)  # async within + 1: pooled worse by one
    assert held(scored(blocks, probes))["E4_async_elects_no_more_than_sync"] is False


# -- the bands and the ratio ----------------------------------------------------------


@pytest.mark.parametrize(
    "arm,n,inside",
    [
        ("sync", 2, False),
        ("sync", 3, True),
        ("sync", 45, True),
        ("sync", 46, False),
        ("async", 1, False),
        ("async", 2, True),
        ("async", 35, True),
        ("async", 36, False),
    ],
)
def test_every_band_edge(arm, n, inside):
    blocks, probes = data()
    set_slow(blocks, arm, n)
    out = scored(blocks, probes)
    assert out["arms"][arm]["over_100ms"] == n
    assert held(out)[f"{arm}_B_over_100ms_in_band"] is inside


@pytest.mark.parametrize(
    "n_sync,n_async,want",
    [
        (10, 3, True),  # 0.3
        (10, 2, False),  # 0.2
        (31, 9, False),  # 0.29
        (100, 100, True),  # 1.0
        (100, 101, False),  # 1.01
        (5, 5, True),  # scored at the minimum
        (4, 1, None),  # void under it
    ],
)
def test_every_ratio_edge(n_sync, n_async, want):
    blocks, probes = data()
    set_slow(blocks, "sync", n_sync)
    set_slow(blocks, "async", n_async)
    assert held(scored(blocks, probes))["B3_async_to_sync_ratio_in_band"] is want


# -- M1: the allowance, read strictly --------------------------------------------------


@pytest.mark.parametrize(
    "n,allowed",
    [(0, 2), (5, 2), (19, 2), (20, 2), (21, 2), (29, 2), (30, 3), (31, 3), (39, 3), (45, 4)],
)
def test_m1_allowance_is_max_2_and_floor_of_10_percent(n, allowed):
    assert fs.other_allowed(n) == allowed


@pytest.mark.parametrize(
    "n,k,kind,want",
    [
        (5, 2, "unexplained", True),
        (5, 3, "unexplained", False),
        (20, 2, "unexplained", True),
        (20, 3, "unexplained", False),
        (21, 3, "unexplained", False),  # ceil would allow 3
        (29, 3, "unexplained", False),
        (30, 3, "unexplained", True),
        (30, 4, "unexplained", False),
        (31, 4, "unexplained", False),
        (20, 3, "cpu", False),
        (20, 2, "cpu", True),
        (20, 3, "unclassified", False),
    ],
)
def test_m1_counts_cpu_unexplained_and_unclassified(n, k, kind, want):
    blocks, probes = data()
    picked = set_slow(blocks, "sync", n)
    for j, (key, i) in enumerate(picked):
        if j >= k:
            stall(blocks, probes, key, i)  # disk
        elif kind == "cpu":
            stall(blocks, probes, key, i, kind="late")
        elif kind == "unclassified":
            kd = blocks[key]["kill_detail"][i]
            kd["survivors"][list(kd["survivors"])[1]] = None
    out = scored(blocks, probes)
    assert out["claims"]["sync_M1_slow_kills_are_disk_or_top"]["figure"]["other"] == k
    assert held(out)["sync_M1_slow_kills_are_disk_or_top"] is want


# -- M2: the floor claim's parameters --------------------------------------------------


def m2(n, top, probe, by_pass=0, silent=False):
    blocks, probes = data()
    picked = set_slow(blocks, "async", n, top=top)
    not_top = picked[top:]
    for key, i in not_top[:probe]:
        stall(blocks, probes, key, i)
    for key, i in not_top[probe : probe + by_pass]:
        disk_during(blocks, key, i)
    if silent:
        lo, hi = t_kill(1, 100), t_kill(1, 120)  # runner 2 block 1 is async
        probes[2] = [x for x in probes[2] if not (lo <= x["t_ns"] <= hi)]
    out = scored(blocks, probes)
    return out["claims"]["M2_async_floor_is_the_disk"]


@pytest.mark.parametrize(
    "args,want",
    [
        ((4, 0, 2), True),  # half exactly: 2 of 4
        ((4, 0, 1), False),
        ((3, 0, 3), None),  # under FLOOR_MIN
        ((5, 0, 2), False),  # 2 of 5 is under half (a third would pass)
        ((5, 1, 2), True),  # the top kill is left out: 2 of 4
        ((4, 0, 0, 2), False),  # disk by a pass is not a probe stall
        ((4, 0, 4, 0, True), False),  # the probe went silent in an async block
    ],
)
def test_m2_edges(args, want):
    assert m2(*args)["held"] is want


# -- M3: integers, exact edge, minimum, coverage, vacuous ------------------------------


def m3(n_slow, slow_disk, fast_disk, silent=False):
    blocks, probes = data()
    picked = set_slow(blocks, "sync", n_slow)
    for key, i in picked[:slow_disk]:
        stall(blocks, probes, key, i)
    slow_set = set(picked)
    fast = [(key, i) for key in arm_keys("sync") for i in range(500) if (key, i) not in slow_set]
    for key, i in fast[:fast_disk]:
        stall(blocks, probes, key, i)
    if silent:
        lo, hi = t_kill(0, 100), t_kill(0, 120)  # runner 0 block 0 is sync
        probes[0] = [x for x in probes[0] if not (lo <= x["t_ns"] <= hi)]
    return scored(blocks, probes)["claims"]["sync_M3_disk_evidence_is_specific"]


def test_m3_holds_at_exactly_three_times_and_fails_past_it():
    c = m3(20, 3, 149)  # 3 / 20 = 0.15 = 3 x 149 / 2,980
    assert c["figure"]["slow"] == [3, 20] and c["figure"]["fast"] == [149, 2980]
    assert c["held"] is True and c["vacuous"] is False
    assert m3(20, 3, 150)["held"] is False


def test_m3_minimum_coverage_and_vacuous_flag():
    c = m3(4, 4, 0)
    assert c["held"] is True and c["vacuous"] is False  # disk evidence on slow kills only
    assert m3(3, 3, 0)["held"] is None
    assert m3(20, 10, 0, silent=True)["held"] is False
    c = m3(14, 0, 0)
    assert c["held"] is True and c["vacuous"] is True  # no disk evidence in either group
    c = m3(14, 0, 1)
    assert c["held"] is False and c["vacuous"] is False


# -- the classifier, unit by unit ------------------------------------------------------


def test_classifier_disk_pass_thresholds():
    p = {"1": [], "2": []}
    assert cls(*one(passes=p | {"1": [pss(pass_us=20_000, append_us=20_000, cpu_us=0)]})) == "disk"
    assert cls(*one(passes=p | {"1": [pss(pass_us=19_999, append_us=19_999, cpu_us=0)]})) != "disk"
    assert cls(*one(passes=p | {"1": [pss(append_us=30_000)]})) == "disk"  # half the pass
    assert cls(*one(passes=p | {"1": [pss(append_us=29_999)]})) == "unexplained"
    assert cls(*one(passes=p | {"1": [pss(append_us=59_000, cpu_us=29_499)]})) == "disk"
    assert cls(*one(passes=p | {"1": [pss(append_us=59_000, cpu_us=29_500)]})) == "unexplained"
    for part in fs.DISK_PARTS:
        assert cls(*one(passes=p | {"2": [pss(**{part: 59_000})]})) == "disk"


def test_classifier_cpu_pass_thresholds():
    p = {"1": [], "2": []}
    assert cls(*one(passes=p | {"1": [pss(step_us=60_000, cpu_us=30_000)]})) == "cpu"
    assert cls(*one(passes=p | {"1": [pss(step_us=60_000, cpu_us=29_999)]})) == "unexplained"
    assert cls(*one(passes=p | {"1": [pss(pass_us=20_000, cpu_us=20_000)]})) == "cpu"
    assert cls(*one(passes=p | {"1": [pss(pass_us=19_999, cpu_us=19_999)]})) == "unexplained"
    # disk wins over cpu
    both = [pss(step_us=60_000, cpu_us=60_000), pss(append_us=59_000)]
    assert cls(*one(passes=p | {"1": both})) == "disk"


def test_classifier_pass_window_and_rule_three():
    p = {"1": [], "2": []}
    dp = pss(append_us=59_000)
    assert cls(*one(passes=p | {"1": [dp | {"t_ms": 150.0}]})) == "disk"  # starts at the end
    assert cls(*one(passes=p | {"1": [dp | {"t_ms": 150.1}]})) == "unexplained"
    assert cls(*one(passes=p | {"1": [dp | {"t_ms": -60.0}]})) == "disk"  # ends at the kill
    assert cls(*one(passes=p | {"1": [dp | {"t_ms": -200.0}]})) == "unexplained"
    stretched = TRACE | {"timeout_ticks_at_kill": 18}
    assert cls(*one(a=stretched, passes=p | {"1": [dp | {"t_ms": -200.0}]})) == "disk"
    assert (
        cls(
            *one(a=TRACE | {"timeout_ticks_at_kill": 17}, passes=p | {"1": [dp | {"t_ms": -200.0}]})
        )
        == "unexplained"
    )
    # the stretch and the pass must be the same survivor's
    assert cls(*one(a=stretched, passes=p | {"2": [dp | {"t_ms": -200.0}]})) == "unexplained"
    # a cpu pass before the kill is no rule-three evidence
    cp = pss(step_us=60_000, cpu_us=60_000, t_ms=-200.0)
    assert cls(*one(a=stretched, passes=p | {"1": [cp]})) == "unexplained"
    # the pass must reach into the 500 ms before the kill
    assert cls(*one(a=stretched, passes=p | {"1": [dp | {"t_ms": -560.0}]})) == "disk"
    assert cls(*one(a=stretched, passes=p | {"1": [dp | {"t_ms": -560.1}]})) == "unexplained"
    # the killed replica's passes never count
    assert cls(*one(passes={"0": [dp], "1": [], "2": []})) == "unexplained"


def test_classifier_probe_window():
    lo, hi = TK, TK + 150_000_000
    s = 20_000_000
    assert cls(*one(), syncs=[(lo, lo + s)]) == "disk"
    assert cls(*one(), syncs=[(hi - 1, hi - 1 + s)]) == "disk"
    assert cls(*one(), syncs=[(hi, hi + s)]) == "unexplained"  # starts as it ends
    assert cls(*one(), syncs=[(lo - s, lo)]) == "unexplained"  # ends at the kill
    assert cls(*one(), syncs=[(hi + 1_000_000, hi + 1_000_000 + s)]) == "unexplained"
    assert cls(*one(), lates=[(lo + 1, lo + 1 + s)]) == "cpu"
    assert cls(*one(), syncs=[(lo, lo + s)], lates=[(lo, lo + s)]) == "disk"
    got = fs.classify(*one(), [(lo + 95_000_000, lo + 96_000_000)], [])
    assert got["probe_stall_past_90ms"] is True
    got = fs.classify(*one(), [(lo + 10_000_000, lo + 80_000_000)], [])
    assert got["probe_stall_past_90ms"] is False


def test_probe_intervals_start_at_exactly_20_ms():
    lines = [
        {"type": "sync", "t_ns": 0, "d_ns": 20_000_000},
        {"type": "sync", "t_ns": 1, "d_ns": 19_999_999},
        {"type": "late", "t_ns": 2, "late_ns": 20_000_000},
        {"type": "late", "t_ns": 3, "late_ns": 19_999_999},
    ]
    assert fs.probe_intervals(lines, "sync") == [(0, 20_000_000)]
    assert fs.probe_intervals(lines, "late") == [(2, 20_000_002)]


@pytest.mark.parametrize(
    "change,want",
    [
        ({}, "top"),
        ({"fired_timeout_ticks": 15}, "top"),
        ({"fired_timeout_ticks": 17}, "top"),
        ({"fired_timeout_ticks": 14}, "unexplained"),
        ({"fired_timeout_ticks": 18}, "unexplained"),
        ({"pre_vote_rounds": 2}, "unexplained"),
        ({"refused_leader_alive": 1}, "unexplained"),
        ({"timeout_ticks_at_kill": 17}, "top"),
        ({"timeout_ticks_at_kill": 18}, "unexplained"),
        ({"dropped_ticks": 3}, "top"),
        ({"dropped_ticks": 4}, "unexplained"),
    ],
)
def test_classifier_top_of_range_rule(change, want):
    assert cls(*one(a=TOP | change)) == want


def test_classifier_top_rule_reads_both_survivors():
    assert cls(*one(a=TOP, b=IDLE | {"refused_leader_alive": 1})) == "unexplained"
    assert cls(*one(a=TOP, b=IDLE | {"timeout_ticks_at_kill": 18})) == "unexplained"
    assert cls(*one(a=TOP, b=IDLE | {"dropped_ticks": 4})) == "unexplained"
    assert cls(*one(a=TOP, b=TOP | {"fired_timeout_ticks": 14})) == "unexplained"  # min 14
    assert (
        cls(*one(a=TOP | {"fired_timeout_ticks": 15}, b=TOP | {"fired_timeout_ticks": 17})) == "top"
    )
    assert cls(*one(a=IDLE, b=IDLE)) == "unexplained"  # nobody fired
    # cpu evidence comes before top
    cp = pss(step_us=60_000, cpu_us=60_000)
    assert cls(*one(a=TOP, passes={"1": [cp], "2": []})) == "cpu"


def test_a_missing_survivor_trace_is_unclassified_never_disk_or_top():
    dp = pss(append_us=59_000)
    s = 20_000_000
    for survivors in ({"1": dict(TOP), "2": None}, {"1": None, "2": None}, {"1": dict(TOP)}, {}):
        f, kd = one(survivors=survivors, passes={"1": [dp], "2": [dp]})
        got = fs.classify(f, kd, [(TK, TK + s), (TK + 95_000_000, TK + 200_000_000)], [])
        assert got["class"] == "unclassified"
        assert got["disk_by_pass"] is False and got["disk_by_probe"] is False
        assert got["probe_stall_past_90ms"] is False  # a stall past 90 ms is not carried
    f, kd = one()
    assert cls(f, {}) == "unclassified"  # no kill_detail entry


def test_a_missing_trace_counts_slow_and_never_as_fast_disk_evidence():
    blocks, probes = data()
    kd = blocks[(0, 0)]["kill_detail"][3]  # a fast sync kill
    kd["survivors"][list(kd["survivors"])[0]] = None
    stall(blocks, probes, (0, 0), 3)
    out = scored(blocks, probes)
    assert out["arms"]["sync"]["fast_kills_with_disk_evidence"] == 0
    k = first_slow(1, 0)
    kd = blocks[(1, 0)]["kill_detail"][k]  # async
    kd["survivors"][list(kd["survivors"])[1]] = None
    stall(blocks, probes, (1, 0), k)
    out = scored(blocks, probes)
    assert slow_kill_out(out, 1, 0, k)["class"] == "unclassified"
    assert out["arms"]["async"]["over_100ms"] == 14
    assert out["arms"]["async"]["slow_classes"]["unclassified"] == 1


# -- the probe: coverage edges ---------------------------------------------------------


def test_probe_covers_edges():
    start = {"type": "start", "t_ns": 0}
    beats = [{"type": "beat", "t_ns": t * 10**9} for t in range(1, 30)]
    lines = [start, *beats]
    assert fs.probe_covers(lines, 0, 29 * 10**9) is True
    assert fs.probe_covers(lines, 0, 29 * 10**9 + 1) is False  # stopped before the end
    assert fs.probe_covers(beats, 2 * 10**9, 20 * 10**9) is False  # no start line
    assert fs.probe_covers([start | {"t_ns": 1}, *beats], 0, 20 * 10**9) is False
    gap = [start, *[b for b in beats if not (5 * 10**9 < b["t_ns"] < 16 * 10**9)]]
    assert fs.probe_covers(gap, 0, 29 * 10**9) is False  # 11 s silent
    ok = [start, *[b for b in beats if not (5 * 10**9 < b["t_ns"] < 15 * 10**9)]]
    assert fs.probe_covers(ok, 0, 29 * 10**9) is True  # 10 s exactly


def test_a_probe_that_stopped_early_does_not_cover_the_last_block():
    blocks, probes = data()
    probes[0] = [x for x in probes[0] if x["t_ns"] < t_kill(3, 400)]
    out = scored(blocks, probes)
    assert out["blocks"]["0-0"]["probe_covers_block"] is True
    assert out["blocks"]["0-3"]["probe_covers_block"] is False


# -- addendum: the probe is its runner's; a runner names one CPU model -----------------


def test_a_probe_of_another_runner_is_refused():
    blocks, probes = data()
    probes[0], probes[1] = probes[1], probes[0]
    out = scored(blocks, probes)
    assert any("not this runner's" in p for p in out["blocks"]["0-0"]["problems"])
    h = held(out)
    assert not h["sync_R1_three_runners_1000_kills_complete"]
    assert not h["async_R1_three_runners_1000_kills_complete"]
    for key in ("host", "gh_run_id", "matrix_run", "cpu_model"):
        blocks, probes = data()
        probes[2][0][key] = "other"
        out = scored(blocks, probes)
        assert all(out["blocks"][f"2-{b}"]["problems"] for b in range(4)), key
        assert not out["blocks"]["0-0"]["problems"]


def test_a_probe_without_its_start_line_is_refused_and_a_missing_one_is_not():
    blocks, probes = data()
    probes[1] = probes[1][1:]
    out = scored(blocks, probes)
    assert any("no start line" in p for p in out["blocks"]["1-2"]["problems"])
    blocks, probes = data()
    probes[1] = None
    out = scored(blocks, probes)
    assert out["blocks"]["1-2"]["problems"] == []
    assert out["blocks"]["1-2"]["probe_covers_block"] is False


def test_a_runners_blocks_must_name_one_cpu_model():
    blocks, probes = data()
    blocks[(1, 3)]["cpu_model"] = "Another CPU"
    out = scored(blocks, probes)
    for b in range(4):
        assert any("CPU models" in p for p in out["blocks"][f"1-{b}"]["problems"])
    assert out["blocks"]["0-0"]["problems"] == []
    blocks, probes = data()
    for b in range(4):
        blocks[(2, b)]["cpu_model"] = None
    probes[2][0]["cpu_model"] = None
    assert all(scored(blocks, probes)["blocks"][f"2-{b}"]["problems"] for b in range(4))


# -- the timeout table of the addendum -------------------------------------------------


def test_the_timeout_table_reproduces():
    spec2 = importlib.util.spec_from_file_location(
        "failover_timeout_table", REPO / "scripts" / "failover_timeout_table.py"
    )
    tt = importlib.util.module_from_spec(spec2)
    spec2.loader.exec_module(tt)
    t = tt.table(tt.DEFAULT)
    assert t["clean_kills"] == 2589
    got = {k: (v["kills"], v["at_least_95ms"], v["at_least_100ms"]) for k, v in t["rows"].items()}
    assert {k: got[k] for k in ("14", "15", "16", "17")} == {
        "14": (337, 0, 0),
        "15": (234, 2, 0),
        "16": (153, 2, 1),
        "17": (45, 8, 1),
    }
    assert t["rows"]["16"]["failover_max_ms"] == 104.5
    assert t["rows"]["17"]["failover_max_ms"] == 105.2


@pytest.mark.parametrize("key", ["host", "gh_run_id"])
def test_a_block_must_carry_its_host_and_run_id_even_without_a_probe(key):
    blocks, probes = data()
    probes[0] = None  # no probe to compare with: the stamp alone decides
    assert scored(blocks, probes)["blocks"]["0-1"]["problems"] == []
    del blocks[(0, 1)]["ab"][key]
    out = scored(blocks, probes)
    assert out["blocks"]["0-1"]["problems"][0] == "ab stamp names no host or run id"
    assert held(out)["async_R1_three_runners_1000_kills_complete"] is False


def test_every_block_carries_the_scored_run_id():
    """Addendum 2: all three runners' blocks carry one run id, the one given as --run."""
    blocks, probes = data()
    assert held(fs.score(blocks, probes, [], "1", SHA))["sync_R1_three_runners_1000_kills_complete"]
    out = fs.score(blocks, probes, [], "2", SHA)  # another run's id
    assert all(x["problems"] for x in out["blocks"].values())
    blocks[(2, 0)]["ab"]["gh_run_id"] = "9"  # runner 2's sync block from another run
    probes[2][0]["gh_run_id"] = "9"  # with its probe, so only the run id check sees it
    for b in (1, 2, 3):
        blocks[(2, b)]["ab"]["gh_run_id"] = "9"
    out = scored(blocks, probes)
    assert out["blocks"]["2-0"]["problems"] == ["ab run id is not the scored run 1"]
    assert out["blocks"]["0-0"]["problems"] == []
    assert not held(out)["sync_R1_three_runners_1000_kills_complete"]
