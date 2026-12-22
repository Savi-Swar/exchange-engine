"""The committed failover row run (50874261080, bench/predictions/2026-12-21-failover.md):
`failover_row_score.py check` and `failover_prevote_report.py check` recompute both files
from the raw runs, the row is not met with claim 2 the only miss, and the README keeps the
row not met with the fsync-off figure beside this run (Addendum 1)."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCORE = REPO / "bench/results/failover-row-score-50874261080.json"
PREVOTE = REPO / "bench/results/failover-prevote-50874261080.json"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO / "scripts" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


fs = load("failover_row_score")
pv = load("failover_prevote_report")
D = json.loads(SCORE.read_text())
P = json.loads(PREVOTE.read_text())


def test_both_files_recompute():
    assert fs.main(["check", str(SCORE)]) == 0
    assert pv.main(["check", str(PREVOTE)]) == 0


def test_prevote_check_fails_on_a_tampered_copy(tmp_path):
    for path, value in (("second_round_total", 1381), ("over_100ms_equal_commit_total", 284)):
        bad = json.loads(PREVOTE.read_text())
        bad["sets"]["scored-fsync-on-bfb5d50"][path] = value
        f = tmp_path / "tampered.json"
        f.write_text(json.dumps(bad))
        assert pv.main(["check", str(f)]) == 1


def test_run_commit_and_files():
    assert (D["run"], D["commit"]) == ("50874261080", "bfb5d508d297f433387b3476ab7e2d4f3b9d693f")
    assert D["files"] == [f"soaks-kills1000-50874261080-{i}.json" for i in range(3)]
    assert P["sets"]["scored-fsync-on-bfb5d50"]["files"] == D["files"]


def test_row_missed_on_claim_2_only():
    held = {k: c["held"] for k, c in D["claims"].items()}
    assert not D["row_met"]
    assert [k for k, h in held.items() if not h] == ["2_every_failover_under_100ms"]
    assert [r["under_bound"] for r in D["runs"]] == [842, 822, 862]
    assert (D["under_100ms_total"], D["failovers_total"]) == (2526, 3000)
    assert all(r["fsync"] is True and not r["partial"] for r in D["runs"])
    assert len(set(D["cpu_models"])) == 3


def test_quoted_figures():
    med = [r["failover_median_ms"] for r in D["runs"]]
    p99 = [r["failover_p99_ms"] for r in D["runs"]]
    mx = [r["failover_max_ms"] for r in D["runs"]]
    assert (min(med), max(med), min(p99), max(p99)) == (79.7, 82.5, 155.8, 170.7)
    assert (min(mx), max(mx)) == (172.4, 448.5)
    assert D["acknowledged_total"] == 3534247
    assert all(
        r["lost_acknowledged"] == r["duplicate_accepts"] == r["reordered_acknowledged"] == 0
        for r in D["runs"]
    )


def test_second_pre_vote_rounds_against_the_earlier_runs():
    s = P["sets"]
    now, on, off = s["scored-fsync-on-bfb5d50"], s["fsync-on-e40da1f"], s["fsync-off-48ec449"]
    assert (now["over_100ms_total"], now["over_100ms_second_round_total"]) == (474, 469)
    assert now["over_100ms_total"] == D["failovers_total"] - D["under_100ms_total"]
    assert (now["second_round_total"], on["second_round_total"], off["second_round_total"]) == (
        1380,
        215,
        206,
    )
    assert all(x["kills_traced_total"] == 3000 for x in (now, on, off))
    # the slow kills are slow in the election: the client adds under 10 ms (median)
    assert all(r["over_100ms_election_median_ms"] > 100 for r in now["runs"])
    assert all(r["over_100ms_after_election_median_ms"] < 10 for r in now["runs"])


def test_kill_rows_counts_a_second_round_from_either_survivor():
    def kill(fo, el, a, b):
        sv = {
            str(i): {"pre_vote_rounds": r, "refused_leader_alive": 0, "dropped_ticks": 0}
            for i, r in ((1, a), (2, b))
        }
        return {"failover_ms": fo, "election_ms": el, "survivors": sv}

    d = {
        "kill_detail": [
            kill(70.0, 65.0, 1, 0),
            kill(130.0, 125.0, 0, 2),
            kill(99.9, 95.0, 2, 2),
            kill(100.0, 96.0, 1, 1),  # exactly the bound: over, as the scorer counts it
            {"failover_ms": None, "election_ms": None, "survivors": {}},
        ],
        "failovers": [
            {"kill": 0, "positions_before": {"1": [5, 9], "2": [5, 8]}},
            {"kill": 1, "positions_before": {"1": [5, 9], "2": [4, 9]}},
        ],
    }
    for i, k in enumerate(d["kill_detail"]):
        k["kill"] = i
    s = pv.file_summary(d)
    assert (s["kills_traced"], s["second_round"], s["over_100ms"], s["under_100ms"]) == (4, 2, 2, 2)
    assert s["over_100ms_second_round"] == 1
    assert s["over_100ms_after_election_median_ms"] == 4.5
    # equal commit index (first field), not equal messages; kills with no positions are not counted
    assert (s["under_100ms_equal_commit"], s["over_100ms_equal_commit"]) == (1, 0)
    assert pv.equal_commit(None, ["1", "2"]) is None


def test_commit_index_equality_in_slow_and_fast_kills():
    now = P["sets"]["scored-fsync-on-bfb5d50"]
    assert (now["over_100ms_equal_commit_total"], now["over_100ms_total"]) == (285, 474)
    assert (now["under_100ms_equal_commit_total"], now["under_100ms_total"]) == (1323, 2526)
    assert P["sets"]["fsync-on-e40da1f"]["over_100ms_equal_commit_total"] is None


def test_readme_keeps_the_row_not_met_with_the_fsync_off_figure_beside():
    text = (REPO / "README.md").read_text()
    row = next(ln for ln in text.splitlines() if ln.startswith("| Failover, kill to the next"))
    assert "**not met**" in row
    # since the rerun (2026-12-22) the row leads with it; this run's result stays in
    # Failover tail, and every paragraph that states it gives the fsync-off figure too
    assert "Fsync off (`48ec449`, 2026-12-07)" in row and "2,994 of 3,000" in row
    paras = [p for p in text.split("\n\n") if "2,526 of 3,000" in p]
    assert paras
    assert all("2,994 of 3,000" in p for p in paras)
    assert "pre-registered on the current code: not met" in text
