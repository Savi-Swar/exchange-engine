"""The committed log-rewrite profile (bench/results/rewrite-profile-gha-49404714310-20261214.json)
is what scripts/rewrite_profile_report.py gives on its own raw rows, and DESIGN.md
17.5's numbers are its ranges."""

from __future__ import annotations

import importlib.util
import json
import statistics
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RESULT = REPO / "bench" / "results" / "rewrite-profile-gha-49404714310-20261214.json"
sys.path.insert(0, str(REPO / "scripts"))
spec = importlib.util.spec_from_file_location(
    "rewrite_profile_report", REPO / "scripts" / "rewrite_profile_report.py"
)
rp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rp)
CELLS = (rp.C25, rp.C50)


def test_every_profile_block_is_the_reports_on_the_raw_rows():
    assert rp.main(["check", str(RESULT)]) == 0


def summaries(who: str) -> list[dict]:
    d = json.loads(RESULT.read_text())
    return [x["profile"][c][who] for x in d["runners"] for c in CELLS]


def replica_runs() -> list[dict]:
    d = json.loads(RESULT.read_text())
    return [
        rep
        for x in d["runners"]
        for c in CELLS
        for r in x["profile"][c]["runs"]
        for rep in (r["leader"], *r["followers"])
    ]


def span(xs) -> tuple[float, float]:
    return min(xs), max(xs)


def test_the_numbers_design_quotes():
    d = json.loads(RESULT.read_text())
    assert len(d["runners"]) == 5
    assert all(x["built_commit"] == d["commit"] for x in d["runners"])
    # An A/A at tick 50: on every runner both arms ran the same flags.
    for x in d["runners"]:
        res = x["result"]
        assert res["base_args"] == res["change_args"], x["run"]
        assert "--raft-tick-ms 50" in res["change_args"], x["run"]
        assert "--raft-stop-and-wait" not in res["change_args"], x["run"]
        assert res["base_loadgen_args"] == res["change_loadgen_args"], x["run"]
    reps = replica_runs()
    assert all(r is not None and r["rewrites"] > 0 for r in reps)
    assert (len(reps), sum(r["rewrites"] for r in reps)) == (180, 1020)
    runs = [r for x in d["runners"] for c in CELLS for r in x["profile"][c]["runs"]]
    assert len(runs) == 60 and sum(r["elections"] for r in runs) == 0
    both = summaries("leader") + summaries("followers")
    share = [w["parts_us_median"]["write"] / w["wall_us_median"] for w in both]
    assert [round(100 * v) for v in span(share)] == [69, 88]
    lead, foll = summaries("leader"), summaries("followers")
    assert [round(v) for v in span([w["wall_us_median"] for w in lead])] == [338, 1153]
    assert [round(v) for v in span([w["wall_us_median"] for w in foll])] == [393, 1759]
    ent = span([w["entries_median"] for w in both])
    assert round(ent[0]) == 976 and 3098 < ent[1] < 3099.5
    assert [round(v) for v in span([w["kib_median"] for w in both])] == [61, 194]
    assert max(r["voluntary_switches"] for r in reps) <= 0.2
    cpu = lambda ws: [w["cpu_us_median"] / w["wall_us_median"] for w in ws]  # noqa: E731
    assert [round(100 * v) for v in span(cpu(lead))] == [90, 99]
    assert [round(100 * v) for v in span(cpu(foll))] == [61, 95]
    inv = span([w["involuntary_switches_median"] for w in foll])
    assert round(inv[0], 1) == 0.8 and round(inv[1]) == 6
    # Single replica-runs, beside the medians.
    one = lambda rs, k: span([r[k] for r in rs])  # noqa: E731
    lead_runs = [r["leader"] for x in d["runners"] for c in CELLS for r in x["profile"][c]["runs"]]
    foll_runs = [
        f
        for x in d["runners"]
        for c in CELLS
        for r in x["profile"][c]["runs"]
        for f in r["followers"]
    ]
    lcpu = [r["cpu_us"] / r["wall_us"] for r in lead_runs]
    fcpu = [r["cpu_us"] / r["wall_us"] for r in foll_runs]
    assert [round(100 * v) for v in span(lcpu)] == [84, 100]
    assert [round(100 * v) for v in span(fcpu)] == [37, 100]
    assert one(reps, "involuntary_switches")[1] == 16
    # The seven parts against the loop's own time for the step, per replica-run.
    cover = []
    for x in d["runners"]:
        for row in x["result"]["rows"]:
            for b, a in zip(row["raft_before"], row["raft_after"], strict=True):
                st = rp.rs.delta(b, a)
                timed = sum(st["rewrite_" + p]["sum_ns"] for p in rp.PARTS)
                cover.append(timed / st["rewrite"]["sum_ns"])
    assert len(cover) == 180
    assert [round(100 * v) for v in span(cover)] == [78, 100]
    part = lambda p: span([w["parts_us_median"][p] for w in both])  # noqa: E731
    assert [round(v) for v in part("create")] == [36, 77]
    assert [round(v) for v in part("aside")] == [14, 33]
    assert [round(v) for v in part("rename")] == [4, 16]
    assert [round(v) for v in part("flush")] == [4, 24]
    assert part("close")[1] < 10 and part("open")[1] < 10


def test_the_rewrite_is_too_small_to_matter_for_orders():
    """DESIGN 17.5's reason for not changing it: the leader's rewrite time per run,
    the orders that arrive during it, and the A/A's own spread in RTT p99."""
    d = json.loads(RESULT.read_text())
    share, orders, p99 = [], [], []
    for x in d["runners"]:
        rows = x["result"]["rows"]
        for row in rows:
            lead = row["leader"]
            st = rp.rs.delta(row["raft_before"][lead], row["raft_after"][lead])
            sec = st["rewrite"]["sum_ns"] / 1e9
            share.append(100 * sec / row["loadgen"]["seconds"])
            orders.append(sec * row["loadgen"]["achieved_rate"])
            assert row["loadgen"]["messages"] == 600_000
        for c in CELLS:
            med = {
                arm: statistics.median(
                    r["loadgen"]["rtt"]["p99_ns"]
                    for r in rows
                    if r["cell"] == c and r["arm"] == arm
                )
                for arm in ("base", "change")
            }
            p99.append(med["change"] / med["base"])
    assert [round(v, 3) for v in span(share)] == [0.008, 0.061]
    assert [round(v) for v in span(orders)] == [46, 368]
    assert [round(v, 2) for v in span(p99)] == [0.88, 1.24]


def test_the_46ms_p999_did_not_come_back():
    """DESIGN 17.5: main's path in runs with no election and no leader change,
    the pipelined A/B's change arm and both arms of this profile."""
    pipe = json.loads((RESULT.parent / "pipeline-ab-gha-49334040036-20261214.json").read_text())
    prof = json.loads(RESULT.read_text())
    p999 = [
        r["loadgen"]["rtt"]["p999_ns"] / 1e6
        for d, arms in ((pipe, ("change",)), (prof, ("base", "change")))
        for x in d["runners"]
        for r in x["result"]["rows"]
        if r["arm"] in arms and r["elections_during_run"] == 0 and r["leader"] == r["leader_after"]
    ]
    assert len(p999) == 132
    top = sorted(p999, reverse=True)
    assert round(top[0], 1) == 46.1 and round(top[1], 1) == 10.5
    assert round(statistics.median(p999), 1) == 3.0
