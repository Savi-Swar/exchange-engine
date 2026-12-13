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
    if not p.exists():
        return  # the baseline file lands with this prediction's outcome
    s = ft.score(json.loads(p.read_text()))
    assert s["got"]["over_300"] == 300 and s["got"]["p90"] == 553.8
    assert s["held"]["R1_campaign_safety_7_of_7"]
    assert not s["held"]["R2_at_most_10_of_1000_over_300ms"]


def test_check_catches_an_edited_tail_block(tmp_path):
    fo = {"failover_ms": 70.0, "election_ms": 65.0, "client_timeline": [[1.0, "connect", "r0"]]}
    run = {"failovers": [fo] * 4}
    d = {"runners": [{"runs": [run]}]}
    ft.br.score_campaign = lambda runners: {"held_count": 7}
    p = tmp_path / "c.json"
    p.write_text(json.dumps(d))
    assert ft.main(["write", str(p)]) == 0
    assert ft.main(["check", str(p)]) == 0
    e = json.loads(p.read_text())
    e["tail"]["got"]["median"] = 1.0
    p.write_text(json.dumps(e))
    assert ft.main(["check", str(p)]) == 1
