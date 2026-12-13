"""scripts/binrepl_score.py: the replicated binary A/B and failover campaign verdicts."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "binrepl_score", REPO / "scripts" / "binrepl_score.py"
)
bs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bs)

# arm -> (replicas cpu cores, leader cpu cores, rtt p99 ns) at 25,000/s
SHAPE = {"base": (1.5, 0.8, 900_000), "change": (1.0, 0.3, 300_000)}


def row(cell, arm, pair, first, rate=25_000, tick=50, **kw):
    rep, lead, p = SHAPE[arm]
    lg = {
        "mode": "binary" if arm == "change" else "stream",
        "binary_client": "shared" if arm == "change" else "none",
        "achieved_rate": kw.get("achieved", rate),
        "offered_rate": rate,
        "errors": kw.get("errors", 0),
        "status_frames": kw.get("status", 0),
        "streams_failed": 0,
        "rtt": {"p99_ns": kw.get("p99", p), "p50_ns": 50_000, "p999_ns": 2 * p},
        "response_time": {"p99_ns": p},
    }
    return {
        "cell": cell,
        "arm": arm,
        "pair": pair,
        "first": first,
        "replicas": 3,
        "leader": 0,
        "leader_after": kw.get("leader_after", 0),
        "elections_during_run": kw.get("elections", 0),
        "raft_after": [{"append_gap_max_us": kw.get("gap", 20_000), "append_delay_max_us": 900}]
        * 3,
        "server_args": ["--binary-port", "50711"]
        + ([] if tick == 5 else ["--raft-tick-ms", str(tick)]),
        "converged": True,
        "log_reproduced": kw.get("log", True),
        "machine_busy_cores": kw.get("busy", 3.0),
        "server_threads": {"total": {"cpu": lead, "runq_wait": 0.1}},
        "replicas_total": {"cpu": rep, "runq_wait": 0.3, "threads": 60},
        "loadgen_threads": {"total": {"cpu": 0.5, "runq_wait": 0.05}},
        "loadgen": lg,
    }


def result(over=None, tick=50):
    over = over or {}
    rows = []
    for cell, rate in ((bs.C25, 25_000), (bs.C50, 50_000)):
        for pair in range(6):
            first = "base" if pair % 2 == 0 else "change"
            for arm in ("base", "change"):
                rows.append(
                    over.get((cell, arm, pair), row(cell, arm, pair, first, rate=rate, tick=tick))
                )
    return {"rows": rows}


def test_an_election_or_the_wrong_tick_makes_a_run_unsound():
    for kw in ({"elections": 1}, {"tick": 5}, {"status": 3}):
        r = result({(bs.C25, "base", 0): row(bs.C25, "base", 0, "base", **kw)})
        assert not bs.score_ab(r)["held"]["7_every_run_sound"], kw


def test_the_default_tick_cell_scores_elections_and_their_cause():
    churn = {
        (bs.C25, "change", p): row(
            bs.C25,
            "change",
            p,
            "base" if p % 2 == 0 else "change",
            tick=5,
            elections=1,
            gap=90_000,
            status=1000,
        )
        for p in (1, 4)
    }
    s = bs.score_churn(result(churn, tick=5))
    assert s["held_count"] == 3, s["held"]
    assert s["runs_with_an_election"][f"{bs.C25}/change"] == 2
    # An election without a 50 ms gap fails E2; no election at all fails E1 and E2.
    churn[(bs.C25, "change", 4)]["raft_after"] = [{"append_gap_max_us": 30_000}] * 3
    h = bs.score_churn(result(churn, tick=5))["held"]
    assert not h["E2_every_run_with_an_election_had_an_append_gap_of_50ms"]
    h = bs.score_churn(result(tick=5))["held"]
    assert not h["E1_an_election_in_some_binary_25k_run"]
    assert not h["E2_every_run_with_an_election_had_an_append_gap_of_50ms"]
    assert h["E3_every_run_converged_and_replayed"]


def test_the_expected_shape_holds_all_eight():
    s = bs.score_ab(result())
    assert s["held_count"] == 8, s["held"]
    assert s["ratios_by_first_arm"]["base"]["leader_cpu_25"] == 0.375


def test_one_slow_binary_run_fails_the_every_run_targets_only():
    r = result({(bs.C25, "change", 3): row(bs.C25, "change", 3, "change", p99=600_000)})
    h = bs.score_ab(r)["held"]
    assert not h["6_binary_rtt_p99_25k_under_500us_every_run"]
    assert h["5_binary_rtt_p99_25k_under_1ms_every_run"]
    assert h["4_rtt_p99_25k_at_most_0.5x"]


def test_a_ratio_must_hold_in_both_first_arm_groups():
    # Binary arm slower only in the change-first pairs (odd pairs here).
    over = {
        (bs.C25, "change", p): row(bs.C25, "change", p, "change", p99=800_000) for p in (1, 3, 5)
    }
    s = bs.score_ab(result(over))
    assert s["ratios_by_first_arm"]["base"]["rtt_p99_25"] <= 0.5
    assert not s["held"]["4_rtt_p99_25k_at_most_0.5x"]


def test_leader_change_error_or_short_rate_makes_a_run_unsound():
    for kw in ({"leader_after": 1}, {"errors": 1}, {"log": False}):
        r = result({(bs.C50, "base", 2): row(bs.C50, "base", 2, "base", rate=50_000, **kw)})
        assert not bs.score_ab(r)["held"]["7_every_run_sound"], kw
    # A gRPC run short of the offered rate is data, not unsound; a binary one fails 3 and 7.
    r = result({(bs.C50, "base", 2): row(bs.C50, "base", 2, "base", rate=50_000, achieved=30_000)})
    assert bs.score_ab(r)["held"]["7_every_run_sound"]
    r = result(
        {(bs.C50, "change", 2): row(bs.C50, "change", 2, "base", rate=50_000, achieved=40_000)}
    )
    h = bs.score_ab(r)["held"]
    assert not h["3_binary_achieves_99pct_every_run"] and not h["7_every_run_sound"]


def test_starvation_label_follows_median_busy_cores():
    over = {(bs.C25, "change", p): row(bs.C25, "change", p, "x", busy=3.7) for p in range(6)}
    for p in range(6):
        over[(bs.C25, "change", p)]["first"] = "base" if p % 2 == 0 else "change"
    s = bs.score_ab(result(over))
    assert s["binary_25k_cpu_starved"] and s["binary_25k_median_busy_cores"] == 3.7
    assert not bs.score_ab(result())["binary_25k_cpu_starved"]


def chaos_run(seed, lost=0, timeouts=5, dup=2, abandoned=0, kills=50, err=False):
    fos = [
        {"t_kill_s": 1.0 + k, "fault": "kill" if k % 2 else "isolate-kill", "failover_ms": 60.0}
        for k in range(kills)
    ]
    if err:
        fos[-1] = {"kill": kills - 1, "error": "no leader before kill"}
    return {
        "seed": seed,
        "failovers": fos,
        "check": {
            "acknowledged": 1000,
            "lost_acknowledged": lost,
            "duplicate_accepts": 0,
            "inputs_identical_across_replicas": True,
            "events_identical_across_replicas": True,
            "history_gaps": {"inputs": [], "events": []},
            "logs_replay_identically": True,
        },
        "binary_client": {
            "commit_timeout_ms": 100 if seed % 2 == 0 else 2000,
            "acked_new": 998,
            "acked_as_duplicate": dup,
            "rejected_new_other": 0,
            "timeout": timeouts if seed % 2 == 0 else 0,
            "not_leader": 10,
            "dropped_in_flight": 20,
            "abandoned": abandoned,
        },
    }


def runners(**kw):
    return [
        {"run": str(r), "cpu_model": "x", "runs": [chaos_run(5 * r + s, **kw) for s in range(1, 6)]}
        for r in range(4)
    ]


def test_campaign_shape_holds_all_seven_and_a_lost_ack_fails_c1():
    s = bs.score_campaign(runners())
    assert s["held_count"] == 7, s["held"]
    assert s["totals"]["failures"] == 1000 and s["totals"]["isolate_kills"] == 500
    rs = runners()
    rs[2]["runs"][3] = chaos_run(14, lost=1)
    h = bs.score_campaign(rs)["held"]
    assert (
        not h["C1_no_lost_acknowledged_order"]
        and not h["C3_every_run_logs_identical_gapless_and_replay"]
    )


def test_campaign_needs_every_run_and_failure():
    rs = runners()
    rs[0]["runs"].pop()
    h = bs.score_campaign(rs)["held"]
    assert (
        not h["C1_no_lost_acknowledged_order"]
        and not h["C4_every_failure_elects_and_the_client_recovers"]
    )
    h = bs.score_campaign(runners(err=True))["held"]
    assert not h["C4_every_failure_elects_and_the_client_recovers"]
    h = bs.score_campaign(runners(timeouts=0))["held"]
    assert not h["C5_timeout_and_duplicate_paths_exercised"]
    h = bs.score_campaign(runners(abandoned=1))["held"]
    assert not h["C6_nothing_abandoned"]


def test_build_and_check_round_trip(tmp_path):
    ab = tmp_path / "x" / "y" / "offload.log"
    ab.parent.mkdir(parents=True)
    ab.write_text(
        "MODEL: Test CPU\n"
        + f"==AB_JSON_BEGIN tick5\n{json.dumps(result(tick=5))}\n==AB_JSON_END\n"
        + f"==AB_JSON_BEGIN tick50\n{json.dumps(result())}\n==AB_JSON_END\n"
    )
    out = tmp_path / "ab.json"
    assert bs.main(["ab-build", str(out), "c" * 40, "doc.md", str(ab)]) == 0
    assert bs.main(["check", str(out)]) == 0
    d = json.loads(out.read_text())
    assert d["runners"][0]["cells"]["tick50"]["scored"]["held_count"] == 8
    d["runners"][0]["cells"]["tick5"]["result"]["rows"][0]["elections_during_run"] = 2
    out.write_text(json.dumps(d))
    assert bs.main(["check", str(out)]) == 1
    cl = tmp_path / "c" / "d" / "offload.log"
    cl.parent.mkdir(parents=True)
    text = "MODEL: Test CPU\n" + "".join(
        f"==CHAOS_JSON_BEGIN {r['seed']}\n{json.dumps(r)}\n==CHAOS_JSON_END\n"
        for r in runners()[0]["runs"]
    )
    cl.write_text(text)
    out2 = tmp_path / "camp.json"
    assert bs.main(["campaign-build", str(out2), "c" * 40, "doc.md", str(cl)]) == 0
    assert bs.main(["check", str(out2)]) == 0
    d = json.loads(out2.read_text())
    d["scored"]["held_count"] = 99
    out2.write_text(json.dumps(d))
    assert bs.main(["check", str(out2)]) == 1


def test_claim_1_bound_is_0_8x():
    over = {}
    for cell, rate in ((bs.C25, 25_000),):
        for p in range(6):
            r = row(cell, "change", p, "base" if p % 2 == 0 else "change", rate=rate)
            r["replicas_total"] = dict(r["replicas_total"], cpu=1.275)  # 0.85x of base's 1.5
            over[(cell, "change", p)] = r
    h = bs.score_ab(result(over))["held"]
    assert not h["1_replicas_cpu_per_order_25k_at_most_0.8x"]


def test_claim_3_needs_99pct_not_95():
    r = row(bs.C50, "change", 2, "base", rate=50_000, achieved=48_500)  # 97%
    h = bs.score_ab(result({(bs.C50, "change", 2): r}))["held"]
    assert not h["3_binary_achieves_99pct_every_run"]


def test_claims_5_and_8_target_is_1ms():
    r = row(bs.C25, "change", 1, "change", p99=1_500_000)
    h = bs.score_ab(result({(bs.C25, "change", 1): r}))["held"]
    assert not h["5_binary_rtt_p99_25k_under_1ms_every_run"]
    r = row(bs.C50, "change", 1, "change", rate=50_000, p99=1_500_000)
    h = bs.score_ab(result({(bs.C50, "change", 1): r}))["held"]
    assert not h["8_binary_rtt_p99_50k_under_1ms_every_run"]


def test_c2_needs_every_run_and_no_duplicate_accept():
    rs = runners()
    rs[1]["runs"].pop()
    assert not bs.score_campaign(rs)["held"]["C2_no_duplicate_accept"]
    rs = runners()
    rs[3]["runs"][0]["check"]["duplicate_accepts"] = 1
    assert not bs.score_campaign(rs)["held"]["C2_no_duplicate_accept"]


def test_the_committed_result_files_match_their_scores():
    for name in (
        "binrepl-ab-gha-49056379841-20261213.json",
        "binrepl-campaign-gha-49056414081-20261213.json",
        "redirect-campaign-gha-49082075045-20261213.json",
    ):
        assert bs.main(["check", str(REPO / "bench/results" / name)]) == 0, name


def _leader_cpu(cpu: float) -> dict:
    over = {}
    for p in range(6):
        r = row(bs.C25, "change", p, "base" if p % 2 == 0 else "change")
        r["server_threads"] = {"total": {"cpu": cpu, "runq_wait": 0.1}}
        over[(bs.C25, "change", p)] = r
    return bs.score_ab(result(over))


def test_claim_2_bound_is_0_6x():
    s = _leader_cpu(0.48)  # 0.48 / 0.8 = 0.6
    assert s["ratios_by_first_arm"]["base"]["leader_cpu_25"] == 0.6
    assert s["held"]["2_leader_cpu_per_order_25k_at_most_0.6x"]
    s = _leader_cpu(0.488)  # 0.61
    assert not s["held"]["2_leader_cpu_per_order_25k_at_most_0.6x"]


def test_claim_6_target_is_500us():
    r = row(bs.C25, "change", 1, "change", p99=499_999)
    assert bs.score_ab(result({(bs.C25, "change", 1): r}))["held"][
        "6_binary_rtt_p99_25k_under_500us_every_run"
    ]
    r = row(bs.C25, "change", 1, "change", p99=500_000)
    assert not bs.score_ab(result({(bs.C25, "change", 1): r}))["held"][
        "6_binary_rtt_p99_25k_under_500us_every_run"
    ]
