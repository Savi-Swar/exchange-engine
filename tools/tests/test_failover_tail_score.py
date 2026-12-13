"""scripts/failover_tail_score.py: the redirect prediction's verdicts."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "failover_tail_score", REPO / "scripts" / "failover_tail_score.py"
)
ft = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ft)


def test_a_leader_unknown_answer_followed_by_a_long_quiet_is_a_stall():
    tl = [[10.0, "connect", "r2"], [14.4, "not_leader", "from r2 -> -1"], [544.1, "drop", "x"]]
    assert ft.stalls_after_leader_unknown(tl) == 1
    tl[2][0] = 20.0
    assert ft.stalls_after_leader_unknown(tl) == 0


def test_a_gap_across_the_elided_middle_is_not_counted():
    tl = [[14.4, "not_leader", "from r2 -> -1"], ["...", 50], [544.1, "drop", "x"]]
    assert ft.stalls_after_leader_unknown(tl) == 0


def test_the_baseline_campaign_misses_the_tail_claims():
    p = REPO / "bench/results/binrepl-campaign-gha-49056414081-20261213.json"
    s = ft.score(json.loads(p.read_text()))
    assert s["got"]["over_300"] == 300 and s["got"]["p90"] == 553.8
    assert s["held"]["R1_campaign_safety_7_of_7"]
    assert not s["held"]["R2_at_most_10_of_1000_over_300ms"]


def test_check_catches_an_edited_tail_block(tmp_path, monkeypatch):
    monkeypatch.setattr(ft.br, "score_campaign", lambda runners: {"held_count": 7})
    p = tmp_path / "c.json"
    p.write_text(json.dumps(campaign([70.0] * 4)))
    assert ft.main(["write", str(p)]) == 0
    assert ft.main(["check", str(p)]) == 0
    e = json.loads(p.read_text())
    e["tail"]["got"]["median"] = 1.0
    p.write_text(json.dumps(e))
    assert ft.main(["check", str(p)]) == 1


TL = [[1.0, "connect", "r0"], [3.0, "not_leader", "from r0 -> 1"], [4.0, "connect", "r1"]]


def campaign(ms: list[float], timeline=TL) -> dict:
    fos = [{"failover_ms": v, "election_ms": v - 6, "client_timeline": timeline} for v in ms]
    return {"runners": [{"runs": [{"failovers": fos}]}]}


def held(d: dict, monkeypatch) -> dict:
    monkeypatch.setattr(ft.br, "score_campaign", lambda runners: {"held_count": 7})
    return ft.score(d)["held"]


def fast(n: int = 1000) -> list[float]:
    return [60.0 + (k % 50) for k in range(n)]  # median 84.5, p99 109, max 109


def test_a_fast_campaign_holds_every_tail_claim(monkeypatch):
    assert all(held(campaign(fast()), monkeypatch).values())


def test_r2_needs_all_1000_failovers(monkeypatch):
    assert not held(campaign(fast(999)), monkeypatch)["R2_at_most_10_of_1000_over_300ms"]


def test_r3_checks_the_p99_not_only_the_p90(monkeypatch):
    ms = fast()[:980] + [340.0] * 9 + [400.0] * 11  # p90 under 200, p99 400
    h = held(campaign(ms), monkeypatch)
    assert not h["R3_p90_at_most_200ms_and_p99_at_most_350ms"]
    assert h["R2_at_most_10_of_1000_over_300ms"] is False  # 20 over 300


def test_r5_bound_is_85ms(monkeypatch):
    ms = [90.0] * 1000
    assert not held(campaign(ms), monkeypatch)["R5_median_at_most_85ms"]


def test_r6_needs_a_timeline_for_every_failover(monkeypatch):
    d = campaign(fast())
    d["runners"][0]["runs"][0]["failovers"][7] = {"failover_ms": 70.0, "election_ms": 64.0}
    assert not held(d, monkeypatch)["R6_no_stall_after_a_leader_unknown_answer"]


def test_only_a_leader_unknown_answer_starts_a_stall():
    named = [[3.0, "not_leader", "from r0 -> 1"], [300.0, "connect", "r1"]]
    assert ft.stalls_after_leader_unknown(named) == 0
    unknown = [[3.0, "not_leader", "from r0 -> -1"], [300.0, "connect", "r1"]]
    assert ft.stalls_after_leader_unknown(unknown) == 1


def test_the_committed_campaign_files_match_their_scores():
    for name in (
        "binrepl-campaign-gha-49056414081-20261213.json",
        "redirect-campaign-gha-49082075045-20261213.json",
    ):
        assert ft.main(["check", str(REPO / "bench/results" / name)]) == 0, name


def test_r4_bound_is_450ms(monkeypatch):
    ms = fast()
    ms[3] = 450.0
    assert held(campaign(ms), monkeypatch)["R4_max_at_most_450ms"]
    ms[3] = 450.1
    assert not held(campaign(ms), monkeypatch)["R4_max_at_most_450ms"]
