"""scripts/scaling_score.py: the shard-scaling run's claims, from made-up cells shaped like
scripts/ten_shards_cell.py output."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location(
    "scaling_score", REPO / "scripts" / "scaling_score.py"
)
sc = importlib.util.module_from_spec(spec)
sys.modules["scaling_score"] = sc
spec.loader.exec_module(sc)

C = "c" * 40
T0 = 1_800_000_000_000  # ms
COUNT = int(sc.RATE * sc.SECONDS)


def cell(c: int, rates: dict[int, float] | None = None, model: str = "AMD EPYC 9V74") -> dict:
    """Cell c answering at 1.5M/s in every round it runs (rates overrides per round)."""
    rows = []
    for k, n in enumerate(sc.ORDER):
        start_ms = T0 + 45_000 * k
        if c >= n:
            rows.append(
                {
                    "round": k,
                    "cells": n,
                    "rate": sc.RATE,
                    "seconds": sc.SECONDS,
                    "idle": True,
                    "start_unix_ms": start_ms,
                }
            )
            continue
        rate = (rates or {}).get(k, 1_500_000.0)
        secs = COUNT / rate
        rows.append(
            {
                "round": k,
                "cells": n,
                "rate": sc.RATE,
                "count": COUNT,
                "seconds": sc.SECONDS,
                "idle": False,
                "start_unix_ms": start_ms,
                "loadgen_rc": 0,
                "replay": {"identical": True},
                "loadgen": {
                    "messages": COUNT,
                    "errors": 0,
                    "status_frames": 0,
                    "seconds": secs,
                    "start_unix_ns": start_ms * 1_000_000,
                    "end_unix_ns": start_ms * 1_000_000 + int(secs * 1e9),
                },
            }
        )
    return {
        "kind": "ten-shards-cell",
        "cell": c,
        "cpu_model": model,
        "rounds_spec": [{"cells": n, "rate": sc.RATE, "seconds": sc.SECONDS} for n in sc.ORDER],
        "rounds": rows,
    }


def cells() -> dict[int, dict]:
    return {c: cell(c) for c in range(10)}


def held(cs, n=10) -> dict:
    return {k: v["held"] for k, v in sc.score(cs, n, "1", C)["claims"].items()}


def test_rounds_spec_matches_the_prediction_table():
    assert sc.ROUNDS == (
        "1@2500000x4,2@2500000x4,4@2500000x4,6@2500000x4,8@2500000x4,10@2500000x4,"
        "10@2500000x4,8@2500000x4,6@2500000x4,4@2500000x4,2@2500000x4,1@2500000x4"
    )
    assert [sc.first_n(c) for c in range(10)] == [1, 2, 4, 4, 6, 6, 8, 8, 10, 10]


def test_steady_cells_hold_every_claim():
    s = sc.score(cells(), 10, "1", C)
    assert s["row_met"] and all(v["held"] for v in s["claims"].values())
    assert len(s["cell_ratios"]) == 8 and s["min_ratio"] == 1.0
    p = {x["n"]: x for x in s["per_n"]}
    assert p[10]["sum_of_cell_rates"] == [15_000_000.0, 15_000_000.0]
    assert p[4]["rounds"] == [2, 9] and len(p[6]["cpu_models"]) == 6


def test_a_cell_slowed_at_n10_breaks_claim_3_at_the_bound():
    cs = cells()
    # cell 3 first runs at N = 4 (rounds 2 and 9); its N = 10 rounds are 5 and 6
    cs[3] = cell(3, {5: 1_425_000.0, 6: 1_425_000.0})  # exactly 0.95: holds
    assert held(cs)["3_no_shard_slowed_by_more_shards"]
    cs[3] = cell(3, {5: 1_424_000.0, 6: 1_425_000.0})  # mean just under 0.95
    h = held(cs)
    assert not h["3_no_shard_slowed_by_more_shards"] and h["1_every_round_complete"]
    assert not sc.score(cs, 10, "1", C)["row_met"]


def test_the_bound_is_judged_unrounded():
    cs = cells()
    cs[3] = cell(3, {5: 1_424_926.5, 6: 1_424_926.5})  # 0.949951: rounds to 0.95, still under
    s = sc.score(cs, 10, "1", C)
    assert s["cell_ratios"][3]["ratio"] == 0.95
    assert not s["claims"]["3_no_shard_slowed_by_more_shards"]["held"]


def test_a_row_with_no_rate_is_neither_saturated_nor_kept():
    cs = cells()
    cs[0]["rounds"][0]["loadgen"]["seconds"] = 0
    h = held(cs)
    assert not h["2_every_cell_saturated"] and not h["3_no_shard_slowed_by_more_shards"]


def test_an_extra_running_cell_makes_the_round_incomplete():
    cs = cells()
    other = cell(0)["rounds"][4]  # a running row of round 4 (N = 8)
    cs[9]["rounds"][4] = {**other}
    assert not held(cs)["1_every_round_complete"]


def test_a_missing_start_time_breaks_claim_4():
    cs = cells()
    del cs[2]["rounds"][3]["loadgen"]["start_unix_ns"]
    assert not held(cs)["4_rounds_started_together"]


def test_the_last_running_cell_is_checked_for_saturation():
    cs = cells()
    cs[0] = cell(0, {0: 0.995 * sc.RATE})  # N = 1: cell 0 is the only (and last) cell
    assert not held(cs)["2_every_cell_saturated"]
    cs = cells()
    cs[9] = cell(9, {5: 0.995 * sc.RATE})  # N = 10: cell 9 is the last
    assert not held(cs)["2_every_cell_saturated"]


def test_ratio_is_mean_over_mean_not_per_round():
    cs = cells()
    cs[0] = cell(0, {0: 1_600_000.0, 11: 1_400_000.0, 5: 1_500_000.0, 6: 1_500_000.0})
    r0 = sc.score(cs, 10, "1", C)["cell_ratios"][0]
    assert r0["ratio"] == 1.0 and r0["first_n"] == 1
    assert held(cs)["3_no_shard_slowed_by_more_shards"]  # per round, 1.5 / 1.6 = 0.9375 fails


def test_a_cell_answering_at_the_offered_rate_is_not_saturated():
    cs = cells()
    cs[2] = cell(2, {7: 0.99 * sc.RATE})
    assert not held(cs)["2_every_cell_saturated"]
    cs[2] = cell(2, {7: 0.989 * sc.RATE})
    assert held(cs)["2_every_cell_saturated"]


def test_start_skew_over_50_ms_breaks_claim_4():
    cs = cells()
    cs[5]["rounds"][5]["loadgen"]["start_unix_ns"] += 50_000_000
    assert held(cs)["4_rounds_started_together"]
    cs[5]["rounds"][5]["loadgen"]["start_unix_ns"] += 1
    assert not held(cs)["4_rounds_started_together"]


def test_missing_or_spoiled_cells_make_the_run_incomplete():
    for spoil in (
        lambda cs: cs.pop(9),
        lambda cs: cs[4]["rounds"][3].update(loadgen_rc=1),
        lambda cs: cs[4]["rounds"][3]["loadgen"].update(errors=1),
        lambda cs: cs[4]["rounds"][3].update(replay={"identical": False}),
        lambda cs: cs[0]["rounds_spec"].pop(),
        lambda cs: cs[0]["rounds_spec"][0].update(rate=2_000_000),
    ):
        cs = cells()
        spoil(cs)
        h = held(cs)
        assert not h["1_every_round_complete"] and not any(h.values()), spoil
    assert not any(held(cells(), n=9).values())


def test_build_then_check_and_check_catches_an_edit(tmp_path):
    paths = []
    for c, d in cells().items():
        (tmp_path / f"cell-{c}.json").write_text(json.dumps(d))
        paths.append(str(tmp_path / f"cell-{c}.json"))
    out = tmp_path / "score.json"
    assert sc.main(["build", str(out), "--cells", "10", "--run", "7", "--commit", C, *paths]) == 0
    assert sc.main(["check", str(out)]) == 0
    doc = json.loads(out.read_text())
    for edit in (
        lambda d: d["raw"]["3"]["rounds"][5]["loadgen"].update(seconds=99.0),
        lambda d: d["claims"]["3_no_shard_slowed_by_more_shards"].update(held=False),
        lambda d: d.update(row_met=False),
        lambda d: d["per_n"][0].update(cpu_models=["x"]),
    ):
        bad = copy.deepcopy(doc)
        edit(bad)
        out.write_text(json.dumps(bad))
        assert sc.main(["check", str(out)]) == 1
