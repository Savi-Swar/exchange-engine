"""handoff-matrix: the cell list, the summary over repeats, and one real smoke
run of handoff_bench when the plain build has it."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from exchange_tools import handoff

REPO = Path(__file__).resolve().parents[2]
BENCH = REPO / "build" / "src" / "tools" / "handoff_bench"


def fake_run(cell: dict, rep: int, ops: float, p99: int) -> dict:
    hist = {"p50": 100, "p90": 150, "p99": p99, "p999": 2 * p99, "max": 10 * p99, "mean": 120.0}
    r = {
        "cell": handoff.key(cell),
        "rep": rep,
        "orders_per_sec": ops,
        "rtt_ns": hist,
        "response_ns": hist,
        "cpu_cores_busy": 1.5,
        "ctx_switches": {"voluntary": 3, "involuntary": 4},
        "complete": True,
        "results_match": True,
    }
    if cell["mode"] == "mutex":
        r["lock_wait"] = {
            "share_of_producer_time": 0.25,
            "contended_frac": 0.5,
            "hist_ns": dict(hist),
        }
    return r


def test_cells_cover_every_mode_producer_count_and_load():
    cs = handoff.cells()
    keys = {handoff.key(c) for c in cs}
    assert len(keys) == len(cs)
    assert len(cs) == 3 * 4 * 3 + 2 * 4
    assert "mutex/futex/w1/open-100k/p8" in keys
    assert "ring/yield/w8/closed/p4" in keys
    assert all(c["window"] == 1 for c in cs if c["mode"] == "mutex")
    assert {c["load"] for c in handoff.cells(quick=True)} == {"closed"}


def test_argv_passes_wait_and_window_only_to_the_ring():
    m, r = handoff.cells()[0], handoff.cells()[-1]
    am = handoff.argv_for("b", "in", m, "abc", 3.0)
    ar = handoff.argv_for("b", "in", r, "abc", 3.0)
    assert "--wait" not in am and "--window" not in am
    assert ar[ar.index("--wait") + 1] == r["wait"] and ar[ar.index("--window") + 1] == "8"


def test_summary_reports_median_and_spread_per_cell():
    cs = handoff.cells(quick=True)[:2]  # mutex p1, mutex p2
    runs = [fake_run(cs[0], i, ops, 1000 + i) for i, ops in enumerate([3e6, 1e6, 2e6])]
    s = handoff.summarise(cs, runs)
    assert len(s) == 1  # the cell without runs is left out
    assert s[0]["orders_per_sec"] == {"median": 2e6, "min": 1e6, "max": 3e6, "n": 3}
    assert s[0]["rtt_ns"]["p99"]["median"] == 1001
    assert s[0]["lock_wait"]["share_of_producer_time"]["median"] == 0.25
    md = handoff.markdown({"summary": s})
    assert "| mutex/futex/w1/closed/p1 | 2.00 (1.00 to 3.00) |" in md
    assert "25 (25 to 25) %" in md


@pytest.mark.skipif(not BENCH.is_file(), reason="plain build with handoff_bench not found")
def test_smoke_matrix_on_the_fixture(tmp_path):
    out = tmp_path / "h.json"
    rc = handoff.main(
        [
            "--bin", str(BENCH),
            "--input", str(REPO / "fixtures" / "flow_20k.bin"),
            "--repeat", "1",
            "--quick",
            "--seconds-cap", "0.5",
            "--out", str(out),
        ]
    )  # fmt: skip
    d = json.loads(out.read_text())
    assert rc == 0, d["failures"]
    assert d["kind"] == "handoff" and "books" not in d  # not a bench/README result
    assert len(d["runs"]) == len(handoff.cells(quick=True))
    assert all(r["results_match"] for r in d["runs"])
