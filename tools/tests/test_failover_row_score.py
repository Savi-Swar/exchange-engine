"""scripts/failover_row_score.py on the committed fsync-on run of 12-08 (48072445941, the
last 3 x 1,000 kills, before the reorder check existed) and on edits of it: every claim must
be able to fail, and the row is met only when all five hold in all three runs."""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "failover_row_score", REPO / "scripts" / "failover_row_score.py"
)
fs = importlib.util.module_from_spec(spec)
sys.modules["failover_row_score"] = fs
spec.loader.exec_module(fs)

FILES = [f"soaks-kills1000-48072445941-{i}.json" for i in range(3)]
OLD = [json.loads((REPO / "bench/results" / f).read_text()) for f in FILES]
SHA = OLD[0]["commit"]


def runs(reordered: int | None = 0) -> list[dict]:
    rs = copy.deepcopy(OLD)
    for r in rs:
        r["check"]["reordered_acknowledged"] = reordered
    return rs


def held(rs: list[dict], commit: str = SHA) -> dict[str, bool]:
    out = fs.score(rs, FILES[: len(rs)], "1", commit)
    assert out["row_met"] == all(c["held"] for c in out["claims"].values())
    return {k: c["held"] for k, c in out["claims"].items()}


def test_the_12_08_runs_meet_every_claim_but_the_reorder_check_they_did_not_have():
    h = held(runs(None))
    assert h == {
        "1_three_runs_of_1000_complete": True,
        "2_every_failover_under_100ms": True,
        "3_none_lost_or_accepted_twice": True,
        "4_none_reordered": False,
        "5_logs_identical_and_replayed": True,
    }
    out = fs.score(runs(0), FILES, "1", SHA)
    assert out["row_met"] and out["under_100ms_total"] == 3000 and out["failovers_total"] == 3000


def test_one_reordered_order_in_one_run_fails_claim_4():
    rs = runs(0)
    rs[2]["check"]["reordered_acknowledged"] = 1
    assert held(rs)["4_none_reordered"] is False


@pytest.mark.parametrize("ms", [100.0, 100.1, 322.6])
def test_a_failover_at_or_over_100ms_fails_claim_2(ms):
    rs = runs()
    rs[1]["failovers"][500]["failover_ms"] = ms
    h = held(rs)
    assert h["2_every_failover_under_100ms"] is False and h["1_three_runs_of_1000_complete"]


def test_99_9_ms_is_under():
    rs = runs()
    rs[1]["failovers"][500]["failover_ms"] = 99.9
    assert held(rs)["2_every_failover_under_100ms"]


def test_a_kill_with_no_failover_fails_claims_1_and_2():
    rs = runs()
    rs[0]["failovers"][7] = {"kill": 7, "error": "no leader before kill"}
    h = held(rs)
    assert not h["1_three_runs_of_1000_complete"] and not h["2_every_failover_under_100ms"]
    rs = runs()
    del rs[0]["failovers"][-1]  # a run that stopped at 999 kills
    assert not held(rs)["1_three_runs_of_1000_complete"]


@pytest.mark.parametrize(
    "edit",
    [
        lambda r: r.update(fsync=False),
        lambda r: r.update(fsync="async"),
        lambda r: r.update(kills=r["kills"][:999]),
        lambda r: r.update(commit="0" * 40),
        lambda r: r.update(partial=True),
    ],
)
def test_another_configuration_or_commit_fails_claim_1(edit):
    rs = runs()
    edit(rs[1])
    assert not held(rs)["1_three_runs_of_1000_complete"]


def test_two_runs_or_four_are_not_the_registered_run():
    assert not any(held(runs()[:2]).values())
    four = runs() + runs()[:1]
    out = fs.score(four, FILES + FILES[:1], "1", SHA)
    assert not out["row_met"]
    assert not out["claims"]["1_three_runs_of_1000_complete"]["held"]
    assert not out["claims"]["2_every_failover_under_100ms"]["held"]


@pytest.mark.parametrize("key", ["lost_acknowledged", "duplicate_accepts"])
def test_a_lost_or_twice_accepted_order_fails_claim_3(key):
    rs = runs()
    rs[0]["check"][key] = 1
    assert not held(rs)["3_none_lost_or_accepted_twice"]


@pytest.mark.parametrize(
    "edit",
    [
        lambda c: c.update(inputs_identical_across_replicas=False),
        lambda c: c.update(events_identical_across_replicas=False),
        lambda c: c.update(logs_replay_identically=None),
        lambda c: c.update(logs_replay_identically=False),
        lambda c: c.update(history_gaps={"inputs": [[3, 4]], "events": []}),
        lambda c: c.update(history_gaps={"inputs": [], "events": [[3, 4]]}),
    ],
)
def test_logs_that_differ_or_do_not_replay_fail_claim_5(edit):
    rs = runs()
    edit(rs[2]["check"])
    assert not held(rs)["5_logs_identical_and_replayed"]


def test_check_recomputes_and_refuses_an_edited_score(tmp_path, monkeypatch):
    d = tmp_path / "results"
    d.mkdir()
    for f, r in zip(FILES, runs(), strict=True):
        (d / f).write_text(json.dumps(r))
    monkeypatch.setattr(fs, "RESULTS", d)
    out = tmp_path / "score.json"
    assert fs.main(["build", str(out), "--run", "1", "--commit", SHA, *map(str, d.iterdir())]) == 0
    assert sorted(json.loads(out.read_text())["files"]) == FILES
    assert fs.main(["check", str(out)]) == 0
    good = out.read_text()
    for edit in (
        lambda b: b.update(row_met=not b["row_met"]),
        lambda b: b.update(under_100ms_total=2999),
        lambda b: b["runs"][1].update(failover_max_ms=1.0),
    ):
        bad = json.loads(good)
        edit(bad)
        out.write_text(json.dumps(bad))
        assert fs.main(["check", str(out)]) == 1


def test_prediction_option_is_recorded_and_checked(tmp_path, monkeypatch):
    d = tmp_path / "results"
    d.mkdir()
    for f, r in zip(FILES, runs(), strict=True):
        (d / f).write_text(json.dumps(r))
    monkeypatch.setattr(fs, "RESULTS", d)
    out = tmp_path / "score.json"
    files = [str(d / f) for f in FILES]
    assert fs.main(["build", str(out), "--run", "1", "--commit", SHA, *files]) == 0
    assert json.loads(out.read_text())["prediction"] == fs.PREDICTION
    other = "bench/predictions/2026-12-21-failover-stale-tcp.md"
    args = ["build", str(out), "--run", "1", "--commit", SHA, "--prediction", other, *files]
    assert fs.main(args) == 0
    built = json.loads(out.read_text())
    assert built["prediction"] == other and built["files"] == FILES
    assert fs.main(["check", str(out)]) == 0
    built["prediction"] = fs.PREDICTION
    out.write_text(json.dumps(built))
    assert fs.main(["check", str(out)]) == 0  # check scores against what the file names
