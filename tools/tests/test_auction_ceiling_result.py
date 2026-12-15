"""The committed auction ceiling result: its summaries recompute from its rounds,
and the figures README.md and DESIGN.md 11 quote hold over every runner. The
literals here are the quoted figures; this test does not read the docs."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
FILE = REPO / "bench/results/ceiling-auction-gha-49431811810-20261215.json"
spec = importlib.util.spec_from_file_location(
    "auction_ceiling_report", REPO / "scripts" / "auction_ceiling_report.py"
)
rep = importlib.util.module_from_spec(spec)
sys.modules["auction_ceiling_report"] = rep
spec.loader.exec_module(rep)

D = json.loads(FILE.read_text())
R = D["runners"]
SWEEP = [x for x in R if "inproc" in x["summary"]]
GRPC_ROUNDS = [r for x in R for r in x["result"]["rounds"] if r["layer"] == "grpc"]


def span(xs):
    xs = list(xs)
    return min(xs), max(xs)


def test_every_summary_recomputes_and_every_run_finished():
    assert len(R) == 9 and len(SWEEP) == 4
    for x in R:
        assert rep.summarize(x["result"]) == x["summary"], x["run"]
        assert x["command_rc"] == 0 and len(x["built_commit"]) == 40, x["run"]
        assert x["result"]["cpus"] == 4 and x["result"]["partial"] is False
    assert len(GRPC_ROUNDS) == 122
    assert all(r["rc"] == 0 and r["errors"] == 0 for r in GRPC_ROUNDS)
    assert all(r["ok"] == r["sent"] for r in GRPC_ROUNDS)


def test_the_core_alone_clears_1m_per_second_on_one_cpu():
    one = span(x["summary"]["inproc"]["one_process_per_s"] for x in SWEEP)
    assert (round(one[0]), round(one[1])) == (1_356_080, 1_831_483)
    four = span(x["summary"]["inproc"]["aggregate_per_s"] for x in SWEEP)
    assert (round(four[0]), round(four[1])) == (3_659_834, 5_119_711)
    assert all(x["summary"]["inproc"]["processes"] == 4 for x in SWEEP)
    us = span(x["summary"]["inproc"]["one_process_cpu_us_per_auction"] for x in SWEEP)
    assert (round(us[0], 2), round(us[1], 2)) == (0.54, 0.73)


def test_the_grpc_ceiling_and_its_cpu():
    g = [x["summary"]["grpc"] for x in R]
    assert span(round(s["ceiling_per_s"]) for s in g) == (21_994, 35_579)
    assert span(round(s["server_cores"], 2) for s in g) == (1.85, 2.01)
    assert span(round(s["loadgen_cores"], 2) for s in g) == (1.08, 1.30)
    assert span(s["machine_busy_cores"] for s in g) == (3.065, 3.354)  # 3.1 to 3.4
    assert span(round(s["server_cpu_us_per_auction"]) for s in g) == (52, 86)
    assert span(round(s["loadgen_cpu_us_per_auction"]) for s in g) == (31, 59)
    both = span(x["summary"]["cores_for_1m"]["grpc_server_and_loadgen"] for x in R)
    assert both == (82.8, 145.0)
    # The server never used more than about 2 of the 4 CPUs in any round.
    assert max(r["server_cpu_cores"] for r in GRPC_ROUNDS) < 2.05


def test_1m_per_second_cannot_fit_on_4_cpus_over_unary_grpc():
    best = min(x["summary"]["cores_for_1m"]["grpc_server_and_loadgen"] for x in R)
    assert 4 / (best * 1e-6) < 48_400  # all 4 CPUs busy at the cheapest cost seen
    server = min(x["summary"]["cores_for_1m"]["grpc_server_only"] for x in R)
    assert 4 / (server * 1e-6) < 76_700  # the server alone on all 4
    # The engine's own work is under 1% of the server's CPU per auction.
    for x in SWEEP:
        c = x["summary"]["cores_for_1m"]
        assert c["inproc_core"] / c["grpc_server_only"] < 0.01, x["run"]


def test_where_the_servers_time_goes():
    alive = [x["summary"]["threads_alive_share_of_server_cpu"] for x in R[4:]]
    assert span(a for a, _ in alive)[0] == 0.152 and span(b for _, b in alive)[1] == 0.237
    forks = [x["summary"]["forks_per_auction"] for x in R if "forks_per_auction" in x["summary"]]
    assert len(forks) == 2
    assert (min(f[0] for f in forks), max(f[1] for f in forks)) == (0.2421, 0.435)
    perf = [p["shares"] for x in R for p in x["summary"].get("perf", [])]
    assert len(perf) == 6
    assert span(p["kernel"] for p in perf) == (35.62, 41.52)
    assert span(p["grpc"] for p in perf) == (35.16, 42.75)
    assert span(p["absl"] for p in perf) == (12.63, 15.85)
    assert all("auction_server" not in p for p in perf)  # under perf's 0.5% cut


def test_the_design_profile_figures():
    """DESIGN.md 11.1 figures not pinned above."""
    assert max(r["server_cpu_cores"] for r in GRPC_ROUNDS) == 2.029
    idle = span(4 - x["summary"]["grpc"]["machine_busy_cores"] for x in R)
    assert (round(idle[0], 1), round(idle[1], 1)) == (0.6, 0.9)
    assert round(4 / 52.219e-6, -2) == 76_600
    assert min(x["summary"]["cores_for_1m"]["grpc_server_only"] for x in R) == 52.2
    # Offering more than 40,000/s raised the rate by at most 8% per thread count.
    worst = 0.0
    for x in R:
        cells: dict = {}
        for r in x["result"]["rounds"]:
            if r["layer"] == "grpc":
                cells.setdefault((r["threads"], r["rep"]), {})[r["offered_per_s"]] = r[
                    "achieved_per_s"
                ]
        for v in cells.values():
            above = [a for o, a in v.items() if o > 40_000]
            if 40_000 in v and above:
                worst = max(worst, max(above) / v[40_000])
    assert 1.07 < worst <= 1.08
    get_id = [
        float(line.split("%")[0])
        for r in GRPC_ROUNDS
        if r.get("perf")
        for line in r["perf"]["by_sym"]
        if "GraphCycles::GetId" in line
    ]
    assert len(get_id) == 6 and span(get_id) == (2.56, 4.39)


def test_runners_models_commits_and_each_four_process_aggregate():
    """Each run's CPU model and built commit, the file's top commit, and every
    four-process aggregate, not only the quoted range (mutants F4, F6, F7, F12)."""
    x7, xf, xb = (
        "5793832e5ab9ed3a2c6811d8752836277bdf2adb",
        "f63b2df5b393da207e074df4c3081200a9c6da06",
        "bbb1e26ec59ac79b4ad4f6505573cd913e45f316",
    )
    xeon, v74, e7763, v45 = (
        "Intel(R) Xeon(R) 6975P-C",
        "AMD EPYC 9V74 80-Core Processor",
        "AMD EPYC 7763 64-Core Processor",
        "AMD EPYC 9V45 96-Core Processor",
    )
    assert D["commit"] == xb
    assert [(x["run"], x["result"]["cpu_model"], x["built_commit"]) for x in R] == [
        ("49431811810", xeon, x7),
        ("49431831453", v74, x7),
        ("49431849633", e7763, x7),
        ("49431868595", xeon, x7),
        ("49433928441", xeon, xf),
        ("49433947667", xeon, xf),
        ("49433967898", xeon, xf),
        ("49435326685", v45, xb),
        ("49435346234", xeon, xb),
    ]
    assert [x["summary"]["inproc"]["aggregate_per_s"] for x in SWEEP] == [
        5082185.5,
        4384160.5,
        3659833.6,
        5119711.4,
    ]
    assert all(x["summary"]["inproc"]["processes"] == 4 for x in SWEEP)
