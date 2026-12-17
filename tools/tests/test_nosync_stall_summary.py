"""The committed no-sync stall summary is what scripts/nosync_stall_summary.py builds
from the committed raw measurements, and it holds the figures the docs quote."""

from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location(
    "nosync_stall_summary", REPO / "scripts" / "nosync_stall_summary.py"
)
ns = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ns)


def test_committed_summary_equals_the_raw_files():
    assert json.loads(ns.OUT.read_text()) == ns.summary()


def test_injected_stalls_hit_every_round_and_clean_rounds_rarely():
    rows = ns.summary()["rows"]
    clean = [r for r in rows if r["variant"] == "clean"]
    assert len(clean) == 40 and sum(r["over_20ms"] > 0 for r in clean) == 2
    assert sorted(round(x / 1e3, 1) for r in clean for x in r["over_20ms_us"]) == [24.8, 65.7]
    for v, lo, hi in (("inject90", 91.1, 101.1), ("inject30", 28.8, 40.9)):
        rs = [r for r in rows if r["variant"] == v]
        vals = [x / 1e3 for r in rs for x in r["over_20ms_us"]]
        assert len(rs) == 12 and all(r["over_20ms"] >= 5 for r in rs), v
        assert (round(min(vals), 1), round(max(vals), 1)) == (lo, hi), v


def test_the_load_skip_run_log_holds_the_counts_flakes_md_quotes():
    """mac_load_skip_runs.log: 10 runs as the machine was all skipped the paced test
    (0 failed), then 3 runs with CI=true ran it and passed."""
    log = (ns.RAW / "mac_load_skip_runs.log").read_text()
    runs = [line for line in log.splitlines() if line.startswith("run ")]
    local = [line for line in runs if not line.startswith("run ci-")]
    ci = [line for line in runs if line.startswith("run ci-")]
    assert len(local) == 10 and all(line.endswith("rc=0 paced skipped") for line in local)
    loads = [
        float(x)
        for x in re.findall(r"1-minute load ([0-9.]+) is above 5\.0 \(half of 10 cores\)", log)
    ]
    assert len(loads) == 10 and (min(loads), max(loads)) == (11.13, 19.47)
    assert log.count("    5 passed, 4 skipped in") == 10  # the injected-stall tests passed
    assert len(ci) == 3 and all(line.endswith("rc=0 paced ran x2, passed") for line in ci)
    for kind in ("unreplicated", "replicated"):
        assert log.count(f"    paced stall test ran: 1 rounds ({kind})") == 3
    assert log.count("    7 passed, 2 skipped in") == 3
    before = [float(re.search(r"load_1m_before=([0-9.]+)", line)[1]) for line in ci]
    after = [float(re.search(r"load_1m_after=([0-9.]+)", line)[1]) for line in ci]
    assert (before[0], after[-1]) == (13.79, 6.59)
    row = next(
        line
        for line in (REPO / "tools/tests/evidence/flakes.md").read_text().splitlines()
        if "test_paced_submits_do_not_stall_with_no_subscriber" in line
    )
    for quoted in (
        "0 of 10 failed; the paced test skipped in 10 of 10, at load 11.1 to 19.5",
        "the two injected-stall tests passed 10 of 10",
        "load 13.8 falling to 6.6: the paced test ran and passed 3 of 3",
        "Of the 53 values the verifier's log kept (of 249), 52 were 20.0 to 33.8 ms",
        "**Fixed locally by load skip; CI unchanged.**",
    ):
        assert quoted in row, quoted
