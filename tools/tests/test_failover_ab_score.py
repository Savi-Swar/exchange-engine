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
        ab={"run": run, "block": block, "arm": arm, "order": list(fs.ORDER[run % 2]), "rc": 0},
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
    lines = [{"type": "start", "t_ns": T0 - 10 * 10**9, "cpu_model": SRC[run]["cpu_model"]}]
    t = T0 - 5 * 10**9
    while t < end:
        lines.append({"type": "beat", "t_ns": t, "syncs": 1, "hist_us": {}})
        t += 5 * 10**9
    lines.append({"type": "stop", "t_ns": end, "syncs": 2, "hist_us": {}})
    return lines


def data() -> tuple[dict, dict]:
    blocks = {(r, b): make_block(r, b) for r in range(3) for b in range(4)}
    probes = {r: make_probe(r) for r in range(3)}
    return blocks, probes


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
