"""scripts/raft_stage_report.py: a run's share of each Raft-loop step, and its quantiles."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "raft_stage_report", REPO / "scripts" / "raft_stage_report.py"
)
rs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rs)

NAMES = ["pass", "step", "append", "rewrite", "send", "apply", "queue", "commit", "hold", "call"]


def stage(count=0, sum_ns=0, at=None):
    """`at`: {bucket: count}; the rest of `count` goes to bucket 5."""
    hist = [0] * 24
    for b, c in (at or {}).items():
        hist[b] = c
    hist[5] += count - sum(hist)
    return {"count": count, "sum_ns": sum_ns, "hist": hist}


def info(counts=None, **stages):
    return {"raft_stages": {n: stages.get(n, stage()) for n in NAMES}, **(counts or {})}


def counts(appends_built, entries_built, appends_sent, entries_sent, coalesced):
    return {
        "appends_built": appends_built,
        "entries_built": entries_built,
        "appends_sent": appends_sent,
        "entries_sent": entries_sent,
        "appends_coalesced": coalesced,
    }


def row(arm="base", pair=0, lead=0, before=None, after=None, **kw):
    zero = info()
    return {
        "cell": kw.get("cell", rs.C25),
        "arm": arm,
        "pair": pair,
        "first": "base" if pair % 2 == 0 else "change",
        "replicas": 3,
        "leader": lead,
        "leader_after": kw.get("leader_after", lead),
        "elections_during_run": 0,
        "log_reproduced": True,
        "replicas_total": {"cpu": 2.0},
        "raft_before": before or [zero, zero, zero],
        "raft_after": after or [zero, zero, zero],
        "loadgen": {
            "seconds": 20.0,
            "errors": 0,
            "achieved_rate": 25_000,
            "offered_rate": 25_000,
            "rtt": {"p50_ns": 500_000, "p99_ns": 1_500_000, "p999_ns": 4_000_000},
        },
    }


LEADER = info(
    **{
        "pass": stage(100_000, 4_000_000_000),
        "step": stage(100_000, 1_000_000_000),
        "append": stage(50_000, 500_000_000, at={11: 3, 13: 1}),
        "rewrite": stage(5, 10_000_000, at={11: 5}),
        "send": stage(60_000, 300_000_000),
        "apply": stage(50_000, 1_500_000_000),
        "queue": stage(500_000, 20_000_000_000, at={3: 400_000, 9: 99_000, 12: 1_000}),
        "commit": stage(500_000, 150_000_000_000, at={9: 495_000, 10: 4_500, 12: 500}),
        "hold": stage(80_000, 8_000_000_000, at={6: 60_000, 8: 19_900, 11: 100}),
        "call": stage(80_000, 16_000_000_000, at={8: 79_000, 9: 1_000}),
    },
    counts=counts(1_000_000, 9_000_000, 80_000, 1_250_000, 920_000),
)
FOLLOWER = info(
    **{
        "pass": stage(80_000, 2_000_000_000),
        "step": stage(80_000, 500_000_000),
        "append": stage(40_000, 400_000_000),
        "send": stage(40_000, 100_000_000),
        "apply": stage(40_000, 800_000_000),
    }
)


def test_delta_is_after_minus_before_per_bucket():
    before = info(append=stage(10, 1_000, at={2: 4}))
    after = info(append=stage(25, 9_000, at={2: 5, 11: 2}))
    d = rs.delta(before, after)["append"]
    assert (d["count"], d["sum_ns"]) == (15, 8_000)
    assert (d["hist"][2], d["hist"][11], d["hist"][5]) == (1, 2, 12)
    assert rs.delta(None, after)["append"] == after["raft_stages"]["append"]
    assert rs.delta(before, None) == {}


@pytest.mark.parametrize(
    "hist,q,want",
    [
        ([0] * 24, 0.5, None),
        ([10, 0, 0], 0.99, 1),  # under 1 us: its edge is 1 us
        ([0, 99, 1], 0.99, 2),  # the 99th of 100 is still in bucket 1
        ([0, 98, 2], 0.99, 4),
        ([0, 999, 0, 1], 0.999, 2),
        ([0, 998, 0, 2], 0.999, 8),
        ([0, 1, 1], 0.5, 2),
    ],
)
def test_a_quantile_is_the_upper_edge_of_its_bucket(hist, q, want):
    assert rs.quantile_us(hist, q) == want


def test_long_ones_start_at_the_1024_us_bucket():
    h = [0] * 24
    h[10], h[11], h[23] = 7, 2, 1
    assert rs.long_ones(h) == 3


def test_a_run_is_split_into_the_leader_and_the_followers():
    s = rs.run_summary(row(lead=1, after=[FOLLOWER, LEADER, FOLLOWER]))
    assert s["orders"] == 500_000
    lead = s["leader"]
    assert lead["passes"] == 100_000 and lead["busy_share"] == 0.2  # 4 s of 20 s
    assert lead["us_per_order"] == {
        "pass": 8.0,
        "step": 2.0,
        "append": 1.0,
        "rewrite": 0.02,
        "send": 0.6,
        "apply": 3.0,
    }
    assert lead["mean_us"]["append"] == 10.0 and lead["mean_us"]["rewrite"] == 2000.0
    assert lead["mean_us"]["commit"] == 300.0
    assert lead["at_least_1ms"]["append"] == 4 and lead["at_least_1ms"]["rewrite"] == 5
    assert lead["queue_us_at_most"] == {"p50": 8, "p99": 512, "p999": 4096}
    assert lead["commit_us_at_most"] == {"p50": 512, "p99": 512, "p999": 1024}
    assert len(s["followers"]) == 2
    f = s["followers"][0]
    assert f["us_per_order"]["append"] == 0.8  # per order the leader answered
    assert f["mean_us"]["rewrite"] is None and f["commit_us_at_most"]["p50"] is None
    assert s["rtt_ms"] == {"p50": 0.5, "p99": 1.5, "p999": 4.0}


def test_the_senders_steps_and_the_entry_counts_are_per_leader():
    zero = info(counts=counts(0, 0, 0, 0, 0))
    s = rs.run_summary(row(before=[zero, zero, zero], after=[LEADER, FOLLOWER, FOLLOWER]))
    lead = s["leader"]
    assert lead["mean_us"]["hold"] == 100.0 and lead["mean_us"]["call"] == 200.0
    assert lead["at_least_1ms"]["hold"] == 100 and lead["at_least_1ms"]["call"] == 0
    assert lead["hold_us_at_most"] == {"p50": 64, "p99": 256, "p999": 2048}
    assert lead["call_us_at_most"] == {"p50": 256, "p99": 512, "p999": 512}
    assert s["leader_entries_per_order"] == {
        "appends_built": 2.0,
        "entries_built": 18.0,
        "appends_sent": 0.16,
        "entries_sent": 2.5,
        "appends_coalesced": 1.84,
    }
    res = {"rows": [row(before=[zero, zero, zero], after=[LEADER, FOLLOWER, FOLLOWER])]}
    c = rs.cell_summary(res, rs.C25)
    assert c["leader_entries_per_order_median"]["entries_built"] == 18.0
    assert c["leader"]["call_us_at_most"]["p99"] == [512, 512]
    assert c["follower"]["mean_us_median"]["call"] is None  # this follower sent nothing


def test_a_build_without_sender_steps_or_counts_still_reports_the_loop():
    old = json.loads(json.dumps(LEADER))
    for k in ("hold", "call"):
        del old["raft_stages"][k]
    for k in list(old):
        if k != "raft_stages":
            del old[k]
    s = rs.run_summary(row(after=[old, FOLLOWER, FOLLOWER]))
    assert s["leader"]["us_per_order"]["append"] == 1.0
    assert s["leader"]["mean_us"]["call"] is None
    assert s["leader"]["call_us_at_most"] == {"p50": None, "p99": None, "p999": None}
    assert s["leader_entries_per_order"] is None
    c = rs.cell_summary({"rows": [row(after=[old, FOLLOWER, FOLLOWER])]}, rs.C25)
    assert c["leader_entries_per_order_median"] is None


def test_a_run_counts_only_what_it_added():
    half = json.loads(json.dumps(LEADER))
    for st in half["raft_stages"].values():
        st["count"] //= 2
        st["sum_ns"] //= 2
        st["hist"] = [c // 2 for c in st["hist"]]
    for k in rs.COUNTERS:
        half[k] //= 2
    zero = info()
    s = rs.run_summary(row(before=[half, zero, zero], after=[LEADER, FOLLOWER, FOLLOWER]))
    assert s["leader"]["passes"] == 50_000 and s["orders"] == 250_000
    assert s["leader_entries_per_order"]["entries_sent"] == 2.5  # half of both


def test_runs_without_stages_or_with_a_new_leader_are_left_out():
    after = [LEADER, FOLLOWER, FOLLOWER]
    assert rs.run_summary(row(after=[LEADER, FOLLOWER, None])) is None
    assert rs.run_summary(row(after=[LEADER, FOLLOWER, {"term": 1}])) is None
    assert rs.run_summary(row(after=after, leader_after=2)) is None
    res = {"rows": [row(after=after), row(arm="change", after=after, leader_after=1)]}
    c = rs.cell_summary(res, rs.C25)
    assert (c["rows"], c["runs_with_stages"], c["sound_rows"]) == (2, 1, 2)


def result():
    rows = []
    for cell in (rs.C25, rs.C50):
        for p in range(6):
            for arm in ("base", "change"):
                rows.append(row(arm, p, after=[LEADER, FOLLOWER, FOLLOWER], cell=cell))
    return {"rows": rows, "base_args": ["--x"], "change_args": ["--x"]}


def test_a_cell_reports_medians_and_spreads_over_its_runs():
    s = rs.summarize(result())
    c = s["cells"][rs.C25]
    assert c["runs_with_stages"] == 12 and len(c["runs"]) == 12
    assert c["leader"]["us_per_order_median"]["append"] == 1.0
    assert c["follower"]["us_per_order_median"]["append"] == 0.8
    assert c["leader"]["at_least_1ms_per_run"]["rewrite"] == [5, 5]
    assert c["leader"]["commit_us_at_most"]["p999"] == [1024, 1024]
    assert c["rtt_ms"]["p99"] == [1.5, 1.5]
    assert s["aa_ratio_by_first_arm"]["base"]["rtt_p99_25"] == 1.0


def test_build_and_check_round_trip(tmp_path, capsys):
    log = tmp_path / "77" / "o1" / "offload.log"
    log.parent.mkdir(parents=True)
    sha = "ab" * 20
    body = (
        f"BUILD_OK\n{sha}\nMODEL: AMD EPYC 7763\n" + "==AB_JSON_BEGIN tick50\n{}\n==AB_JSON_END\n"
    )
    log.write_text(body.format(json.dumps(result())))
    out = tmp_path / "r.json"
    assert rs.main(["build", str(out), "abc", "doc", str(log)]) == 0
    assert "12 of 12 runs" in capsys.readouterr().out
    d = json.loads(out.read_text())
    assert d["runners"][0]["run"] == "77" and d["runners"][0]["built_commit"] == sha
    assert (d["_doc"], d["commit"]) == ("doc", "abc")
    assert rs.main(["check", str(out)]) == 0
    d["runners"][0]["stages"]["cells"][rs.C25]["leader"]["us_per_order_median"]["append"] = 9
    out.write_text(json.dumps(d))
    assert rs.main(["check", str(out)]) == 1


def test_build_refuses_arms_that_differ(tmp_path):
    log = tmp_path / "78" / "o1" / "offload.log"
    log.parent.mkdir(parents=True)
    r = result()
    r["change_args"] = ["--y"]
    log.write_text(f"MODEL: m\n==AB_JSON_BEGIN tick50\n{json.dumps(r)}\n==AB_JSON_END\n")
    with pytest.raises(SystemExit, match="not an A/A"):
        rs.main(["build", str(tmp_path / "r.json"), "abc", "doc", str(log)])
