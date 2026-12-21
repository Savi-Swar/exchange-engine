"""The committed warm-node pod-kill run: `podkill_warm_score.py check` recomputes it from its
raw cells, and the claims and figures the outcome in bench/predictions/2026-12-21-podkill-warm.md
and the README quote hold. The literals here are those quoted figures; this test does not read
the docs."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FILE = REPO / "bench/results/podkill-warm-score-50795854026.json"
spec = importlib.util.spec_from_file_location(
    "podkill_warm_score", REPO / "scripts" / "podkill_warm_score.py"
)
ws = importlib.util.module_from_spec(spec)
sys.modules["podkill_warm_score"] = ws
spec.loader.exec_module(ws)
ps = ws.ps

D = json.loads(FILE.read_text())
COMMIT = "517e3ba3a6149d1b09b6729a5c1a761b3de00da0"


def test_check_recomputes_the_committed_file():
    assert ws.main(["check", str(FILE)]) == 0
    assert ws.score(D["raw"], D["run"], D["commit"]) == {k: v for k, v in D.items() if k != "raw"}


def test_the_run_is_complete_warm_and_on_the_merged_commit():
    assert (D["run"], D["commit"], D["complete"], D["warm_s"]) == ("50795854026", COMMIT, True, 30)
    cells = {c: d["cell"] for c, d in D["raw"].items()}
    assert {
        c: (x["order"], x["warm_s"], x["change_commit"], x["base_commit"]) for c, x in cells.items()
    } == {
        "0": ("ABBA", 30, COMMIT, ps.BASE_COMMIT),
        "1": ("BAAB", 30, COMMIT, ps.BASE_COMMIT),
        "2": ("ABBA", 30, COMMIT, ps.BASE_COMMIT),
        "3": ("BAAB", 30, COMMIT, ps.BASE_COMMIT),
    }
    assert {c: x["cpu_model"] for c, x in cells.items()} == {
        "0": "Intel(R) Xeon(R) 6973P-C",
        "1": "Intel(R) Xeon(R) 6975P-C",
        "2": "AMD EPYC 9V74 80-Core Processor",
        "3": "AMD EPYC 9V45 96-Core Processor",
    }
    waits = D["first_kill_after_rollout_s"]
    assert len(waits) == 16 and (min(waits), max(waits)) == (30.159, 30.274)


def test_four_of_five_claims_held():
    c = D["claims"]
    assert {k: v["held"] for k, v in c.items()} == {
        "1_change_every_kill_under_5s_after_warmup": True,
        "2_change_every_first_kill_under_3_5s": False,
        "3_change_recovers_sooner_each_order": True,
        "4_first_kills_within_0_5s_of_later_kills": True,
        "5_base_every_kill_under_5s_after_warmup": True,
    }
    first = c["2_change_every_first_kill_under_3_5s"]["first_kill_s"]
    assert len(first) == 8 and [r for r in first if r >= ws.FIRST_UNDER_S] == [4.143]
    o = c["3_change_recovers_sooner_each_order"]["orders"]
    assert [o[x][k] for x in ("ABBA", "BAAB") for k in ("change_median_s", "base_median_s")] == [
        2.0525,
        2.6385,
        1.922,
        2.597,
    ]
    c4 = c["4_first_kills_within_0_5s_of_later_kills"]
    assert (c4["first_kills"], c4["later_kills"], c4["gap_s"], c4["first_slowest"]) == (
        16,
        464,
        0.449,
        4,
    )


def test_the_quoted_figures():
    a = D["arms"]
    figures = {
        arm: (
            a[arm]["kills"],
            a[arm]["over_target"],
            round(a[arm]["max_s"], 2),
            round(a[arm]["median_s"], 2),
            round(min(a[arm]["first_kill_s"]), 2),
            round(max(a[arm]["first_kill_s"]), 2),
            round(a[arm]["phase_median_s"]["old_stopped"], 3),
        )
        for arm in ("change", "base")
    }
    assert figures == {
        "change": (240, 0, 4.14, 1.93, 1.86, 4.14, 0.137),
        "base": (240, 0, 4.28, 2.62, 2.11, 3.56, 0.406),
    }


def test_every_kill_is_under_5_s_and_the_slowest_change_first_kill_is_on_the_9v74():
    ready = [
        k["ready"] for d in D["raw"].values() for b in d["blocks"].values() for k in b["kills"]
    ]
    assert len(ready) == 480 and max(ready) < ps.TARGET_S
    slow = [
        (d["cell"]["cpu_model"], b["kills"][0]["ready"])
        for d in D["raw"].values()
        for b in d["blocks"].values()
        if b["label"] == "change" and b["kills"][0]["ready"] >= 3.0
    ]
    assert sorted(slow) == [
        ("AMD EPYC 9V74 80-Core Processor", 3.095),
        ("AMD EPYC 9V74 80-Core Processor", 4.143),
    ]
