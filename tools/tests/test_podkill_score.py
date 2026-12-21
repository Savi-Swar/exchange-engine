"""scripts/podkill_score.py: the pod-kill run's claims, from made-up cells."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "podkill_score", REPO / "scripts" / "podkill_score.py"
)
ps = importlib.util.module_from_spec(spec)
sys.modules["podkill_score"] = ps
spec.loader.exec_module(ps)


def kill(ready: float, stopped: float) -> dict:
    return {
        "old_not_ready": stopped,
        "old_stopped": stopped,
        "gone": stopped + 0.4,
        "new_seen": stopped + 0.4,
        "scheduled": stopped + 0.4,
        "running": ready - 1.0,
        "ready": ready,
    }


def block(arm: str, first: float) -> dict:
    """KILLS kills; the first `first` s, the rest 2.2 s (base) or 2.0 s (change)."""
    rest, stopped = (2.2, 0.40) if arm == "base" else (2.0, 0.25)
    return {"label": arm, "kills": [kill(first, stopped)] + [kill(rest, stopped)] * (ps.KILLS - 1)}


def made_raw(first: dict | None = None, orders: dict | None = None) -> dict:
    raw = {}
    for c in range(ps.CELLS):
        order = (orders or ps.ORDERS)[c]
        names = [f"block-{i}-{ps.ARMS[a]}.json" for i, a in enumerate(order)]
        raw[str(c)] = {
            "cell": {
                "cell": c,
                "order": order,
                "base_commit": ps.BASE_COMMIT,
                "change_commit": "x",
                "blocks": names,
                "cpu_model": "Intel(R) Xeon(R) 6975P-C",
            },
            "blocks": {
                n: block(ps.ARMS[a], (first or {}).get(ps.ARMS[a], 3.6))
                for n, a in zip(names, order, strict=True)
            },
        }
    return raw


def held(raw: dict) -> dict:
    return {k: v["held"] for k, v in ps.score(raw, "1", "x")["claims"].items()}


def test_the_predicted_shape_holds_every_claim():
    assert all(held(made_raw()).values())
    s = ps.score(made_raw(), "1", "x")
    assert s["arms"]["change"]["kills"] == ps.CELLS * 2 * ps.KILLS
    assert s["arms"]["change"]["median_s"] == 2.0 and s["arms"]["base"]["median_s"] == 2.2


def test_one_kill_at_5_s_misses_the_target_and_4_99_does_not():
    raw = made_raw()
    raw["3"]["blocks"]["block-0-change.json"]["kills"][7]["ready"] = 5.0
    assert not held(raw)["1_change_every_kill_under_5s"]
    raw["3"]["blocks"]["block-0-change.json"]["kills"][7]["ready"] = 4.99
    assert held(raw)["1_change_every_kill_under_5s"]
    raw["0"]["blocks"]["block-0-base.json"]["kills"][3]["ready"] = 7.11
    h = held(raw)
    assert not h["5_base_every_kill_under_5s"] and h["1_change_every_kill_under_5s"]


def test_faster_must_hold_in_each_order_by_0_1_s():
    raw = made_raw()
    for c in ("1", "3"):  # the BAAB cells: change no faster than base there
        for b in raw[c]["blocks"].values():
            if b["label"] == "change":
                for k in b["kills"][1:]:
                    k["ready"] = 2.11
    s = ps.score(raw, "1", "x")["claims"]["2_change_recovers_sooner_each_order"]
    assert s["orders"]["ABBA"]["held"] and not s["orders"]["BAAB"]["held"] and not s["held"]
    for c in ("1", "3"):
        for b in raw[c]["blocks"].values():
            if b["label"] == "change":
                for k in b["kills"][1:]:
                    k["ready"] = 2.1  # exactly 0.1 s below base's 2.2: held
    assert held(raw)["2_change_recovers_sooner_each_order"]


def test_old_pod_stop_is_scored_on_its_own_phase():
    raw = made_raw()
    for d in raw.values():
        for b in d["blocks"].values():
            if b["label"] == "change":
                for k in b["kills"]:
                    k["old_stopped"] = 0.35
    h = held(raw)
    assert not h["3_old_pod_stops_sooner_each_order"] and h["2_change_recovers_sooner_each_order"]


def test_first_kill_slowest_needs_12_of_16_blocks():
    raw = made_raw()
    blocks = [b for d in raw.values() for b in d["blocks"].values()]
    for b in blocks[:4]:
        b["kills"][0]["ready"] = 1.5  # first no longer the slowest: 12 of 16 left
    assert held(raw)["4_first_kill_slowest_of_its_block"]
    blocks[4]["kills"][0]["ready"] = 1.5
    assert not held(raw)["4_first_kill_slowest_of_its_block"]


def test_a_missing_or_misplaced_block_or_kill_fails_every_claim():
    for spoil in (
        lambda r: r.pop("2"),
        lambda r: r["1"]["blocks"].pop("block-2-base.json"),
        lambda r: r["0"]["blocks"]["block-3-base.json"]["kills"].pop(),
        lambda r: r["0"]["cell"].update(order="BAAB"),
        lambda r: r["0"]["cell"].update(base_commit="0" * 40),
        lambda r: r["2"]["cell"].update(change_commit="y"),  # a cell built from another commit
        lambda r: r["1"]["cell"].update(warm_s=30),  # a warm-node cell
        lambda r: r["2"]["blocks"]["block-1-change.json"].update(label="base"),
        lambda r: r["3"]["blocks"]["block-1-base.json"]["kills"][4].update(ready=None),
    ):
        raw = made_raw()
        spoil(raw)
        assert not any(held(raw).values())


def test_build_then_check_and_check_catches_an_edit(tmp_path):
    raw = made_raw()
    for c, d in raw.items():
        cd = tmp_path / "cells" / f"cell-{c}"
        cd.mkdir(parents=True)
        (cd / "cell.json").write_text(json.dumps(d["cell"]))
        for n, b in d["blocks"].items():
            (cd / n).write_text(json.dumps(b))
    out = tmp_path / "score.json"
    assert ps.main(["build", str(out), "--run", "9", "--commit", "x", str(tmp_path / "cells")]) == 0
    doc = json.loads(out.read_text())
    assert doc["raw"] == raw and all(c["held"] for c in doc["claims"].values())
    assert ps.main(["check", str(out)]) == 0
    for edit in (
        lambda d: d["raw"]["1"]["blocks"]["block-0-change.json"]["kills"][2].update(ready=6.0),
        lambda d: d["arms"]["base"].update(median_s=2.3),  # a figure outside the claims
        lambda d: d["cpu_models"].append("Intel(R) Xeon(R) Platinum 8370C"),
        lambda d: d.update(complete=False),
    ):
        bad = copy.deepcopy(doc)
        edit(bad)
        out.write_text(json.dumps(bad))
        assert ps.main(["check", str(out)]) == 1


def test_a_cell_in_the_other_order_fails_every_claim_even_with_matching_labels():
    """Cell 0 run BAAB (change, base, base, change, labelled so) instead of its ABBA: the
    labels agree with the order, so only the order check can catch it."""
    raw = made_raw(orders={**ps.ORDERS, 0: "BAAB"})
    labels = [raw["0"]["blocks"][n]["label"] for n in raw["0"]["cell"]["blocks"]]
    assert labels == ["change", "base", "base", "change"]
    assert not any(held(raw).values())


def test_a_first_kill_tied_with_its_blocks_slowest_counts_as_the_slowest():
    """Claim 4's tie rule: kill 0 equal to the block's slowest is "the slowest"."""
    raw = made_raw()
    blocks = [b for d in raw.values() for b in d["blocks"].values()]
    for b in blocks[:5]:
        b["kills"][0]["ready"] = b["kills"][1]["ready"]  # tied with the other 29
    c4 = ps.score(raw, "1", "x")["claims"]["4_first_kill_slowest_of_its_block"]
    assert c4["first_slowest"] == 16 and c4["held"]
    for b in blocks[:5]:
        b["kills"][0]["ready"] -= 0.001  # now below: 11 of 16
    assert not held(raw)["4_first_kill_slowest_of_its_block"]
