"""scripts/loggrow_score.py: the claims of bench/predictions/2026-12-16-raft-log-growth.md."""

from __future__ import annotations

import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("lgs", REPO / "scripts" / "loggrow_score.py")
lgs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lgs)


def hist(at: dict[int, int]) -> list[int]:
    h = [0] * 24
    for b, n in at.items():
        h[b] = n
    return h


def row(arm, first, pair, step_buckets, stalls=0, p99_us=200.0, cpu=1.0, seq=None, ok=True):
    """step_buckets: per replica, {bucket: passes during the run}."""
    iv = [{"max_us": 1500.0 if i < stalls else 100.0} for i in range(max(stalls, 1) + 2)]
    if seq is not None:
        iv[0]["slowest"] = [{"sym": 7, "seq": seq, "rtt_us": 6000.0}]
    return {
        "arm": arm,
        "first": first,
        "pair": pair,
        "raft_before": [{"raft_stages": {"step": {"hist": hist({11: 1})}}} for _ in step_buckets],
        "raft_after": [
            {
                "raft_stages": {
                    "step": {
                        "hist": hist(
                            {b: n + (b == 11) for b, n in s.items()} | {11: s.get(11, 0) + 1}
                        )
                    }
                }
            }
            for s in step_buckets
        ],
        "cpu_timeline": {"intervals": iv},
        "loadgen": {
            "rtt": {"p99_ns": p99_us * 1e3},
            "achieved_rate": 25000.0,
            "errors": 0 if ok else 3,
        },
        "replicas_total": {"cpu": cpu},
        "elections_during_run": 0,
        "converged": True,
        "log_reproduced": True,
    }


def ab(base_step, change_step, **kw):
    rows = []
    for pair, first in ((0, "base"), (1, "change")):
        rows.append(row("base", first, pair, [{11: base_step}] * 3, **kw.get("base", {})))
        rows.append(row("change", first, pair, [{11: change_step}] * 3, **kw.get("change", {})))
    return {"rows": rows}


def test_step_passes_count_from_the_bucket_up_and_subtract_before():
    r = row("base", "base", 0, [{11: 2, 13: 1}, {12: 4}, {}])
    assert lgs.step_passes(r, lgs.B_1MS) == [3, 4, 0]
    assert lgs.step_passes(r, lgs.B_4MS) == [1, 0, 0]


def test_claim_1_needs_half_in_each_run_order():
    s = lgs.score_ab(ab(8, 4), v45=False)
    assert s["ratio_step_1ms"] == {"base": 0.5, "change": 0.5}
    assert s["claim_1_step_1ms_at_most_0.50"] is True
    s = lgs.score_ab(ab(8, 5), v45=False)
    assert s["claim_1_step_1ms_at_most_0.50"] is False
    assert "claim_2_stall_intervals_at_most_0.85" not in s


def test_the_9v45_claims_bound_stalls_and_every_change_p99():
    d = ab(8, 2, base={"stalls": 10, "p99_us": 400.0}, change={"stalls": 8, "p99_us": 390.0})
    s = lgs.score_ab(d, v45=True)
    assert s["claim_2_stall_intervals_at_most_0.85"] is True
    assert s["claim_3_p99_ratio_1.00_and_every_change_run_500us"] is True
    d = ab(8, 2, base={"stalls": 10, "p99_us": 600.0}, change={"stalls": 9, "p99_us": 510.0})
    s = lgs.score_ab(d, v45=True)
    assert s["claim_2_stall_intervals_at_most_0.85"] is False  # 0.9
    assert s["claim_3_p99_ratio_1.00_and_every_change_run_500us"] is False  # 510 > 500


def test_claim_4_and_soundness():
    s = lgs.score_ab(ab(8, 2, change={"cpu": 1.05}), v45=False)
    assert s["claim_4_no_harm_cpu_1.03_p99_1.10"] is False
    s = lgs.score_ab(ab(8, 2, change={"ok": False}), v45=False)
    assert s["claim_6_sound"] is False


def test_claim_5_wants_the_doublings_gone_in_every_replica():
    def off(change_4ms, base_4ms=2, change_seq=None):
        rows = []
        for pair, first in ((0, "base"), (1, "change")):
            rows.append(row("base", first, pair, [{13: base_4ms}] * 3, stalls=1, seq=16383))
            rows.append(
                row("change", first, pair, [{13: change_4ms}] * 3, stalls=1, seq=change_seq)
            )
        return {"rows": rows}

    s = lgs.score_images_off(off(1))
    assert s["rows_with_2_17_stall"] == {"base": 2, "change": 0}
    assert s["claim_5_doublings_vanish"] is True
    assert lgs.score_images_off(off(2))["claim_5_doublings_vanish"] is False
    assert lgs.score_images_off(off(0, base_4ms=1))["claim_5_doublings_vanish"] is False
    assert lgs.score_images_off(off(0, change_seq=16383))["claim_5_doublings_vanish"] is False


def test_the_committed_summary_is_what_the_committed_result_gives():
    """The committed pair: an edit to either file, or to a verdict rule, fails here."""
    src = REPO / "bench" / "results" / "loggrow-ab-gha-49815716716-20261216.json"
    assert lgs.main(["loggrow_score.py", "check", str(src)]) == 0
