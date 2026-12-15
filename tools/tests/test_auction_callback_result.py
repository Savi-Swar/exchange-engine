"""The committed callback A/B result: its summaries recompute from its arms, every
prediction scores as the outcome in bench/predictions/2026-12-15-auction-callback.md
says, and the figures README.md and DESIGN.md 11.2 quote hold. The literals here
are the quoted figures; this test does not read the docs."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FILE = REPO / "bench/results/callback-auction-ab-gha-49619212732-20261215.json"
spec = importlib.util.spec_from_file_location(
    "auction_callback_ab_report", REPO / "scripts" / "auction_callback_ab_report.py"
)
ab = importlib.util.module_from_spec(spec)
sys.modules["auction_callback_ab_report"] = ab
spec.loader.exec_module(ab)

D = json.loads(FILE.read_text())
R = D["runners"]
CELLS = D["unscored_threads"]
CHANGE = "fd4ba887b76006d3e15b70f4eed2259ad9a51f07"
BASE = "f41ceb243708fc76661bc441601d94e78f13c0dd"


def span(xs):
    xs = list(xs)
    return min(xs), max(xs)


def arms(arm):
    return [a for x in R for k, a in x["summary"]["arms"].items() if k.endswith(arm)]


def test_every_summary_recomputes_and_every_run_finished():
    assert [x["run"] for x in R] == ["49619212732", "49619240461", "49619267006"]
    assert [x["run"] for x in CELLS] == ["49620505896", "49620531214"]
    for x in R + CELLS:
        assert x["command_rc"] == 0, x["run"]
        assert (x["built_commit"], x["base_commit"]) == (CHANGE, BASE), x["run"]
        assert all(a["result"]["partial"] is False for a in x["arm_results"])
    for x in R:
        assert ab.summarize(x["arm_results"]) == x["summary"], x["run"]
    for x in CELLS:
        assert ab.thread_rows(x["arm_results"]) == x["rows"], x["run"]
    assert sorted(x["cpu_model"] for x in R) == [
        "AMD EPYC 7763 64-Core Processor",
        "Intel(R) Xeon(R) 6975P-C",
        "Intel(R) Xeon(R) 6975P-C",
    ]


def test_the_score_per_runner():
    for x in R:
        s = x["summary"]["score"]
        held = [k for k in s if k.startswith("p") and isinstance(s[k], bool) and s[k]]
        assert held == [
            "p1_churn_gone",
            "p2_cpu_falls",
            "p3_ceiling_rises",
            "p4_transport_bound",
            "p6_no_latency_cost",
            "p7_same_answers",
        ], x["run"]
        assert s["p5_two_core_stop_lifts"] is False and s["fixed_rate_kept"] is True


def test_quoted_ratios_and_rates():
    S = [x["summary"]["score"] for x in R]
    cpu = span(v for s in S for v in s["cpu_ratio_per_pair"].values())
    ceil = span(v for s in S for v in s["ceiling_ratio_per_pair"].values())
    assert cpu == (0.5473, 0.6504) and ceil == (1.4376, 1.6624)
    assert span(s["p6_rtt_ratio_of_medians"] for s in S) == (0.3749, 0.6759)
    ch, ba = arms("change"), arms("base")
    assert span(a["ceiling_per_s"] for a in ch) == (34028.7, 48884.8)
    assert span(a["ceiling_per_s"] for a in ba) == (20610, 33683.7)
    assert span(a["fixed_server_cpu_us_per_auction"] for a in ch) == (40.375, 65.25)
    assert span(a["fixed_server_cpu_us_per_auction"] for a in ba) == (73.5, 100.625)
    assert span(a["ceiling_server_cores"] for a in ch) == (1.188, 1.217)
    assert span(a["ceiling_server_cores"] for a in ba) == (1.952, 2.008)
    assert max(a["forks_per_auction_max"] for a in ch) == 0.001
    assert min(a["forks_per_auction_min"] for a in ba) == 0.2553


def test_change_cost_at_its_ceiling():
    """Machine CPU per auction at the change's ceiling: 62.0 to 91.2 µs, so the
    cheapest runner's 4 CPUs carry about 64,000/s; server 24.4 to 35.1 µs."""
    tot, srv, gthreads = [], [], []
    for x in R:
        for a in x["arm_results"]:
            if a["arm"] != "change":
                continue
            g = [r for r in a["result"]["rounds"] if r["offered_per_s"] in (40_000, 80_000)]
            top = max(g, key=lambda r: r["achieved_per_s"])
            tot.append(top["machine_busy_cores"] / top["achieved_per_s"] * 1e6)
            srv.append(top["server_cpu_us_per_auction"])
            gthreads += [r["server_threads"]["nexting_thread"]["cores"] for r in g]
    assert (round(min(tot), 1), round(max(tot), 1)) == (62.0, 91.2)
    assert round(4 / (min(tot) / 1e6), -3) == 64_000
    assert span(srv) == (24.438, 35.125)
    assert span(gthreads) == (0.853, 0.928)


def test_the_thread_cell():
    best = {(x["cpu_model"][:14], r["arm"], r["threads"]): 0.0 for x in CELLS for r in x["rows"]}
    for x in CELLS:
        for r in x["rows"]:
            k = (x["cpu_model"][:14], r["arm"], r["threads"])
            best[k] = max(best[k], r["achieved_per_s"])
    assert best[("Intel(R) Xeon(", "change", 64)] == 50320.6
    assert best[("Intel(R) Xeon(", "change", 256)] == 54052.6
    assert best[("AMD EPYC 9V45 ", "change", 64)] == 68916.4
    assert best[("AMD EPYC 9V45 ", "change", 128)] == 72043.6
    assert best[("AMD EPYC 9V45 ", "change", 256)] == 63829.3
    assert best[("Intel(R) Xeon(", "base", 256)] == 35801.3
    assert best[("AMD EPYC 9V45 ", "base", 64)] == 39547.3
    rows = [r for x in CELLS for r in x["rows"]]
    assert all(r["errors"] == 0 and r["replay_identical"] for r in rows)
    assert span(r["server_cpu_cores"] for r in rows if r["arm"] == "change") == (1.047, 1.227)
    p50 = {
        (x["cpu_model"][:4], r["arm"], r["threads"]): r["rtt_p50_us"]
        for x in CELLS
        for r in x["rows"]
    }
    assert (p50[("Inte", "change", 64)], p50[("Inte", "change", 256)]) == (1245, 4718)
    assert (p50[("AMD ", "change", 64)], p50[("AMD ", "change", 256)]) == (884, 3932)


def test_every_ceiling_has_all_64_calls_in_flight():
    """At each arm's ceiling the rate is 0.95 to 0.99 of threads / RTT p50."""
    ratios = []
    for x in R:
        for a in x["arm_results"]:
            g = [r for r in a["result"]["rounds"] if r["offered_per_s"] in (40_000, 80_000)]
            top = max(g, key=lambda r: r["achieved_per_s"])
            ratios.append(top["achieved_per_s"] * top["rtt_us"]["p50"] / 1e6 / top["threads"])
    assert len(ratios) == 18
    assert (round(min(ratios), 2), round(max(ratios), 2)) == (0.95, 0.99), span(ratios)


def test_derived_figures_the_docs_quote():
    """38.9 µs: the cheapest server plus load-generator CPU per auction over the
    change's rounds at 40,000/s and up; 4 CPUs / that = about 100,000/s. 8%: the
    larger rise from 64 to 256 threads on the two thread-cell runners."""
    costs = [
        r["server_cpu_us_per_auction"] + r["loadgen_cpu_us_per_auction"]
        for x in R + CELLS
        for a in x["arm_results"]
        if a["arm"] == "change"
        for r in a["result"]["rounds"]
        if r["offered_per_s"] >= 40_000
    ]
    assert round(min(costs), 1) == 38.9
    assert 100_000 <= 4 / (min(costs) / 1e6) < 105_000
    rises = []
    for x in CELLS:
        best = {
            t: max(
                r["achieved_per_s"] for r in x["rows"] if r["arm"] == "change" and r["threads"] == t
            )
            for t in (64, 128, 256)
        }
        rises.append(max(best.values()) / best[64])
    assert 1.07 < max(rises) < 1.08


def test_cpu_fields_agree_with_each_other_in_every_round():
    """Independent fields cross-check the CPU accounting in all 78 rounds, as the
    verifier did on the ceiling result: CPU per auction x completed / wall equals
    the cores figure within 0.0005 (server and load generator), and the machine's
    busy cores are within -0.01 to +0.2 of server plus load generator."""
    rounds = [r for x in R + CELLS for a in x["arm_results"] for r in a["result"]["rounds"]]
    assert len(rounds) == 78
    for r in rounds:
        for cores, per in (
            ("server_cpu_cores", "server_cpu_us_per_auction"),
            ("loadgen_cpu_cores", "loadgen_cpu_us_per_auction"),
        ):
            assert abs(r[per] * r["ok"] / r["wall_s"] / 1e6 - r[cores]) <= 0.0005, r
        rest = r["machine_busy_cores"] - r["server_cpu_cores"] - r["loadgen_cpu_cores"]
        assert -0.01 <= rest <= 0.2, r
