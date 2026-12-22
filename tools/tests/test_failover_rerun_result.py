"""The scored rerun of the failover row with the Raft TCP sender fixed (run 50984031518,
bench/predictions/2026-12-21-failover-stale-tcp.md): both checks recompute, the row is
not met with claim 2 the only row miss, the mechanism claims hold except M3, and the
figures the outcome and README quote are the files'."""

from __future__ import annotations

import importlib.util
import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RUN = "50984031518"
SCORE = REPO / f"bench/results/failover-row-score-{RUN}.json"
PREVOTE = REPO / f"bench/results/failover-prevote-{RUN}.json"
PREDICTION = REPO / "bench/predictions/2026-12-21-failover-stale-tcp.md"
FILES = [REPO / f"bench/results/soaks-kills1000-{RUN}-{i}.json" for i in range(3)]


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


fs = load("failover_row_score")
pv = load("failover_prevote_report")
D = json.loads(SCORE.read_text())
SET = json.loads(PREVOTE.read_text())["sets"]["scored-fsync-on-3d87352"]
RUNS = [json.loads(f.read_text()) for f in FILES]


def kills(d: dict) -> list[dict]:
    return [k for k in d["kill_detail"] if k.get("failover_ms") is not None]


def stalled(k: dict) -> bool:
    return any(s["dropped_ticks"] > 0 for s in k["survivors"].values())


def test_both_files_recompute_against_this_prediction():
    assert fs.main(["check", str(SCORE)]) == 0
    assert pv.main(["check", str(PREVOTE)]) == 0
    assert D["prediction"] == "bench/predictions/2026-12-21-failover-stale-tcp.md"
    assert D["commit"] == "3d87352b40a3788c6455d8c0552b9ccc8bda1ce6"
    assert D["files"] == [f.name for f in FILES]
    assert SET["files"] == [f.name for f in FILES]


def test_row_missed_on_claim_2_only():
    held = {k: v["held"] for k, v in D["claims"].items()}
    assert held.pop("2_every_failover_under_100ms") is False
    assert all(held.values())
    assert D["row_met"] is False
    assert D["under_100ms_total"] == 2986 and D["failovers_total"] == 3000
    assert [r["under_bound"] for r in D["runs"]] == [998, 991, 997]
    assert D["acknowledged_total"] == 3503372


def test_mechanism_claims():
    shares = [r["second_round"] / r["kills_traced"] for r in SET["runs"]]
    assert all(s <= 0.12 for s in shares)  # M1
    assert SET["second_round_total"] == 213 and SET["kills_traced_total"] == 3000
    assert SET["second_round_share"] == 0.071  # M2: at most 9%
    slow = [k for d in RUNS for k in kills(d) if k["failover_ms"] >= 100]
    assert len(slow) == SET["over_100ms_total"] == 14
    assert sum(stalled(k) for k in slow) == 12  # M3 missed: 12 of 14
    assert sum(r["over_100ms_dropped_ticks"] for r in SET["runs"]) == 12
    median = statistics.median(k["failover_ms"] for d in RUNS for k in kills(d))
    assert round(median, 1) == 67.3 < 72  # M4


def test_the_two_slow_kills_without_a_stall():
    d = RUNS[0]
    plain = [k for k in kills(d) if k["failover_ms"] >= 100 and not stalled(k)]
    assert [k["kill"] for k in plain] == [252, 980]
    assert [k["failover_ms"] for k in plain] == [104.5, 105.2]
    assert [k["election_ms"] for k in plain] == [94.7, 84.1]
    for k in plain:
        assert max(s["pre_vote_rounds"] for s in k["survivors"].values()) == 1
        assert not any(s["refused_leader_alive"] for s in k["survivors"].values())
    fired = [sorted(s["fired_timeout_ticks"] for s in k["survivors"].values()) for k in plain]
    assert fired == [[16, 17], [0, 17]]


def test_quoted_figures():
    text = PREDICTION.read_text()
    worst = RUNS[1]["kill_detail"][12]
    assert worst["kill"] == 12 and worst["failover_ms"] == D["failover_max_ms"] == 1065.6
    drops = [s["dropped_ticks"] for s in worst["survivors"].values()]
    rounds = [s["pre_vote_rounds"] for s in worst["survivors"].values()]
    assert drops == [51, 108] and rounds == [10, 5]
    assert "(51 and 108 dropped ticks)" in text and "10 and 5\npre-vote rounds" in text
    assert [sum(stalled(k) for k in kills(d)) for d in RUNS] == [12, 31, 11]
    assert "Survivor stall kills 12, 31 and 11 of each 1,000" in text
    for i, r in enumerate(D["runs"]):
        row = f"| {i} | "
        line = next(x for x in text.splitlines() if x.startswith(row))
        assert (
            f"| {r['under_bound']} | {r['failover_median_ms']} ms | {r['failover_p99_ms']} ms |"
            in line
        )


def test_readme_keeps_the_row_not_met():
    readme = (REPO / "README.md").read_text()
    row = next(
        x
        for x in readme.splitlines()
        if x.startswith("| Failover, kill to the next accepted order")
    )
    assert "**not met**" in row and "**2,986 of 3,000**" in row
    assert "2,994 of 3,000" in row  # the fsync-off figure stays beside it


def test_the_runner_draw_is_named_beside_the_figure():
    assert not any("9V74" in m for m in D["cpu_models"])
    assert "**No job drew an AMD EPYC 9V74.**" in PREDICTION.read_text()
    readme = (REPO / "README.md").read_text()
    row = next(x for x in readme.splitlines() if x.startswith("| Failover, kill to the next"))
    assert "No runner was an AMD EPYC 9V74" in row
