"""scripts/podkill_warm_score.py: the warm-node pod-kill run's claims, from made-up cells."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "podkill_warm_score", REPO / "scripts" / "podkill_warm_score.py"
)
ws = importlib.util.module_from_spec(spec)
sys.modules["podkill_warm_score"] = ws
spec.loader.exec_module(ws)
ps = ws.ps


def kill(ready: float, stopped: float) -> dict:
    return {
        "old_not_ready": stopped,
        "old_stopped": stopped,
        "gone": stopped + 0.3,
        "new_seen": stopped + 0.3,
        "scheduled": stopped + 0.3,
        "running": ready - 1.0,
        "ready": ready,
    }


def block(arm: str) -> dict:
    """KILLS kills: base 2.2 s, change 2.0 s, but kill 1 a little slower than kill 0."""
    rest, stopped = (2.2, 0.40) if arm == "base" else (2.0, 0.20)
    ks = [kill(rest, stopped) for _ in range(ps.KILLS)]
    ks[1] = kill(rest + 0.1, stopped)
    ks[0] = {**ks[0], "delete_unix_s": 1031.0}  # 31 s after the rollout
    return {"label": arm, "rollout_done_unix_s": 1000.0, "kills": ks}


def made_raw(warm_s: int = ws.WARM_S) -> dict:
    raw = {}
    for c in range(ps.CELLS):
        order = ps.ORDERS[c]
        names = [f"block-{i}-{ps.ARMS[a]}.json" for i, a in enumerate(order)]
        raw[str(c)] = {
            "cell": {
                "cell": c,
                "order": order,
                "warm_s": warm_s,
                "base_commit": ps.BASE_COMMIT,
                "change_commit": "x",
                "blocks": names,
                "cpu_model": "AMD EPYC 9V74 80-Core Processor",
            },
            "blocks": {n: block(ps.ARMS[a]) for n, a in zip(names, order, strict=True)},
        }
    return raw


def held(raw: dict) -> dict:
    return {k: v["held"] for k, v in ws.score(raw, "1", "x")["claims"].items()}


def blocks(raw: dict, arm: str | None = None) -> list[dict]:
    return [b for d in raw.values() for b in d["blocks"].values() if arm in (None, b["label"])]


def test_the_predicted_shape_holds_every_claim():
    assert all(held(made_raw()).values())
    s = ws.score(made_raw(), "1", "x")
    assert s["complete"] and s["warm_s"] == 30
    assert s["claims"]["4_first_kills_within_0_5s_of_later_kills"]["first_slowest"] == 0


def test_a_kill_at_5_s_misses_the_row_and_4_99_does_not():
    raw = made_raw()
    blocks(raw, "change")[5]["kills"][0]["ready"] = 5.0
    h = held(raw)
    assert not h["1_change_every_kill_under_5s_after_warmup"]
    assert (
        not h["2_change_every_first_kill_under_3_5s"]
        and h["5_base_every_kill_under_5s_after_warmup"]
    )
    blocks(raw, "change")[5]["kills"][0]["ready"] = 4.99
    assert held(raw)["1_change_every_kill_under_5s_after_warmup"]
    blocks(raw, "base")[0]["kills"][9]["ready"] = 5.0
    assert not held(raw)["5_base_every_kill_under_5s_after_warmup"]


def test_every_change_first_kill_must_be_under_3_5_s():
    raw = made_raw()
    blocks(raw, "change")[7]["kills"][0]["ready"] = 3.5
    assert not held(raw)["2_change_every_first_kill_under_3_5s"]
    blocks(raw, "change")[7]["kills"][0]["ready"] = 3.49
    assert held(raw)["2_change_every_first_kill_under_3_5s"]
    blocks(raw, "base")[0]["kills"][0]["ready"] = 4.0  # base's first kills are not claim 2's
    assert held(raw)["2_change_every_first_kill_under_3_5s"]


def test_first_kills_median_at_most_0_5_s_above_the_later_kills():
    raw = made_raw()  # later kills: 224 at 2.0, 8 at 2.1, 224 at 2.2, 8 at 2.3; median 2.15
    c4 = ws.score(raw, "1", "x")["claims"]["4_first_kills_within_0_5s_of_later_kills"]
    assert (c4["first_kills"], c4["later_kills"]) == (16, 464) and c4["held"]
    assert round(c4["later_median_s"], 3) == 2.15
    for b in blocks(raw):
        b["kills"][0]["ready"] = 2.65  # first kills' median 2.65: exactly 0.5 s above
    assert held(raw)["4_first_kills_within_0_5s_of_later_kills"]
    for b in blocks(raw):
        b["kills"][0]["ready"] = 2.651
    c4 = ws.score(raw, "1", "x")["claims"]["4_first_kills_within_0_5s_of_later_kills"]
    assert not c4["held"] and c4["first_slowest"] == 16


def test_recovery_sooner_needs_0_1_s_in_each_order():
    raw = made_raw()
    for c in ("1", "3"):
        for b in raw[c]["blocks"].values():
            if b["label"] == "change":
                for k in b["kills"]:
                    k["ready"] = round(k["ready"] + 0.11, 3)  # 2.11 vs 2.2: under 0.1 s
    s = ws.score(raw, "1", "x")["claims"]["3_change_recovers_sooner_each_order"]
    assert s["orders"]["ABBA"]["held"] and not s["orders"]["BAAB"]["held"] and not s["held"]


def test_a_cold_missing_or_misplaced_run_fails_every_claim():
    for spoil in (
        lambda r: [d["cell"].update(warm_s=0) for d in r.values()],  # the cold run
        lambda r: r["2"]["cell"].update(warm_s=10),
        lambda r: r["2"]["cell"].pop("warm_s"),
        lambda r: r.pop("3"),
        lambda r: r["1"]["blocks"].pop("block-2-base.json"),
        lambda r: r["0"]["blocks"]["block-3-base.json"]["kills"].pop(),
        lambda r: r["0"]["cell"].update(order="BAAB"),
        lambda r: r["0"]["cell"].update(base_commit="0" * 40),
        lambda r: r["2"]["cell"].update(change_commit="y"),
        lambda r: r["2"]["blocks"]["block-1-change.json"].update(label="base"),
        lambda r: r["3"]["blocks"]["block-1-base.json"]["kills"][4].update(ready=None),
        # the wait not shown: rollout time missing, or kill 0 under 30 s after it
        lambda r: r["1"]["blocks"]["block-0-change.json"].pop("rollout_done_unix_s"),
        lambda r: r["2"]["blocks"]["block-3-base.json"]["kills"][0].pop("delete_unix_s"),
        lambda r: r["0"]["blocks"]["block-2-change.json"]["kills"][0].update(
            delete_unix_s=1029.999
        ),
    ):
        raw = made_raw()
        spoil(raw)
        assert not any(held(raw).values())


def test_the_cold_scorer_refuses_a_warm_run():
    raw = made_raw()
    assert not ps.score(raw, "1", "x")["complete"]
    assert ps.score(made_raw(warm_s=0), "1", "x")["complete"]


def test_build_then_check_and_check_catches_an_edit(tmp_path):
    raw = made_raw()
    for c, d in raw.items():
        cd = tmp_path / "cells" / f"cell-{c}"
        cd.mkdir(parents=True)
        (cd / "cell.json").write_text(json.dumps(d["cell"]))
        for n, b in d["blocks"].items():
            (cd / n).write_text(json.dumps(b))
    out = tmp_path / "score.json"
    assert ws.main(["build", str(out), "--run", "9", "--commit", "x", str(tmp_path / "cells")]) == 0
    doc = json.loads(out.read_text())
    assert doc["raw"] == raw and all(c["held"] for c in doc["claims"].values())
    assert ws.main(["check", str(out)]) == 0
    for edit in (
        lambda d: d["raw"]["1"]["blocks"]["block-0-change.json"]["kills"][2].update(ready=6.0),
        lambda d: d["arms"]["base"].update(median_s=2.3),
        lambda d: d["claims"]["2_change_every_first_kill_under_3_5s"].update(held=False),
        lambda d: d.update(warm_s=0),
    ):
        bad = copy.deepcopy(doc)
        edit(bad)
        out.write_text(json.dumps(bad))
        assert ws.main(["check", str(out)]) == 1


def test_the_wait_is_kill_0_after_the_rollout_and_30_s_exactly_counts():
    raw = made_raw()
    s = ws.score(raw, "1", "x")
    assert s["first_kill_after_rollout_s"] == [31.0] * 16 and s["complete"]
    raw["3"]["blocks"]["block-1-base.json"]["kills"][0]["delete_unix_s"] = 1030.0
    assert ws.score(raw, "1", "x")["complete"]


def test_the_gap_is_rounded_to_the_ms():
    """2.003 - 1.503 is 0.5000000000000002 in floating point: 0.500 to the ms, held."""
    raw = made_raw()
    for b in blocks(raw):
        for k in b["kills"][1:]:
            k["ready"] = 1.503
        b["kills"][0]["ready"] = 2.003
    c4 = ws.score(raw, "1", "x")["claims"]["4_first_kills_within_0_5s_of_later_kills"]
    assert 2.003 - 1.503 > 0.5 and c4["gap_s"] == 0.5 and c4["held"]


def test_the_gap_uses_medians_not_means():
    """One slow first kill moves the mean of the 16 past the bound but not the median."""
    raw = made_raw()
    for b in blocks(raw):
        b["kills"][0]["ready"] = 2.0
    blocks(raw, "base")[0]["kills"][0]["ready"] = 13.0  # mean 2.6875, 0.54 above 2.15
    c4 = ws.score(raw, "1", "x")["claims"]["4_first_kills_within_0_5s_of_later_kills"]
    assert c4["first_median_s"] == 2.0 and c4["held"]


def test_the_wait_is_rounded_to_the_ms_as_delete_unix_s_is():
    """The rollout time has ns, delete_unix_s ms: a true 30 s wait can subtract to 29.9996."""
    raw = made_raw()
    b = raw["2"]["blocks"]["block-1-change.json"]
    b["rollout_done_unix_s"] = 1797852697.4874
    b["kills"][0]["delete_unix_s"] = 1797852727.487  # 29.9996: 30.000 to the ms
    s = ws.score(raw, "1", "x")
    assert s["complete"] and 30.0 in s["first_kill_after_rollout_s"]
    b["kills"][0]["delete_unix_s"] = round(1797852697.4874 + 29.9994, 4)  # 29.999 to the ms
    assert not ws.score(raw, "1", "x")["complete"]
