"""The committed scored pod-kill run: `podkill_score.py check` recomputes it from its raw
cells, and the claims and figures the outcome in bench/predictions/2026-12-21-podkill.md
and the README quote hold. The literals here are those quoted figures; this test does
not read the docs."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FILE = REPO / "bench/results/podkill-score-50772755866.json"
spec = importlib.util.spec_from_file_location(
    "podkill_score", REPO / "scripts" / "podkill_score.py"
)
ps = importlib.util.module_from_spec(spec)
sys.modules["podkill_score"] = ps
spec.loader.exec_module(ps)

D = json.loads(FILE.read_text())
COMMIT = "d3fd34cee8ce7814135d931b63abad9cde305d69"


def test_check_recomputes_the_committed_file():
    assert ps.main(["check", str(FILE)]) == 0
    assert ps.score(D["raw"], D["run"], D["commit"]) == {k: v for k, v in D.items() if k != "raw"}


def test_the_run_is_complete_on_the_merged_commit():
    assert (D["run"], D["commit"], D["complete"]) == ("50772755866", COMMIT, True)
    cells = {c: d["cell"] for c, d in D["raw"].items()}
    assert {c: (x["order"], x["change_commit"], x["base_commit"]) for c, x in cells.items()} == {
        "0": ("ABBA", COMMIT, ps.BASE_COMMIT),
        "1": ("BAAB", COMMIT, ps.BASE_COMMIT),
        "2": ("ABBA", COMMIT, ps.BASE_COMMIT),
        "3": ("BAAB", COMMIT, ps.BASE_COMMIT),
    }
    assert {c: x["cpu_model"] for c, x in cells.items()} == {
        "0": "AMD EPYC 9V45 96-Core Processor",
        "1": "AMD EPYC 9V74 80-Core Processor",
        "2": "Intel(R) Xeon(R) 6975P-C",
        "3": "AMD EPYC 9V74 80-Core Processor",
    }


def test_three_of_five_claims_held():
    c = D["claims"]
    assert {k: v["held"] for k, v in c.items()} == {
        "1_change_every_kill_under_5s": False,
        "2_change_recovers_sooner_each_order": True,
        "3_old_pod_stops_sooner_each_order": True,
        "4_first_kill_slowest_of_its_block": True,
        "5_base_every_kill_under_5s": False,
    }
    o2, o3 = (
        c["2_change_recovers_sooner_each_order"]["orders"],
        c["3_old_pod_stops_sooner_each_order"]["orders"],
    )
    assert [
        round(o2[o][k], 2) for o in ("ABBA", "BAAB") for k in ("change_median_s", "base_median_s")
    ] == [
        1.92,
        2.65,
        2.71,
        2.92,
    ]
    assert [
        round(o3[o][k], 2) for o in ("ABBA", "BAAB") for k in ("change_median_s", "base_median_s")
    ] == [
        0.13,
        0.41,
        0.29,
        0.43,
    ]
    assert c["4_first_kill_slowest_of_its_block"]["first_slowest"] == 16


def test_the_quoted_figures():
    a = D["arms"]
    figures = {
        arm: (
            a[arm]["kills"],
            a[arm]["over_target"],
            round(a[arm]["max_s"], 2),
            round(a[arm]["median_s"], 2),
            round(a[arm]["phase_median_s"]["old_stopped"], 2),
            round(a[arm]["later_kills_max_s"], 2),
        )
        for arm in ("change", "base")
    }
    assert figures == {
        "change": (240, 6, 6.04, 1.96, 0.20, 4.27),
        "base": (240, 5, 7.33, 2.89, 0.42, 4.10),
    }


def test_every_kill_of_5_s_or_more_is_a_first_kill():
    later = [
        k["ready"] for d in D["raw"].values() for b in d["blocks"].values() for k in b["kills"][1:]
    ]
    assert len(later) == 464 and max(later) < ps.TARGET_S
    first = [b["kills"][0]["ready"] for d in D["raw"].values() for b in d["blocks"].values()]
    assert sum(r >= ps.TARGET_S for r in first) == 11 == 6 + 5
