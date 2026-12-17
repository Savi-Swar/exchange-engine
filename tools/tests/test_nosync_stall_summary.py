"""The committed no-sync stall summary is what scripts/nosync_stall_summary.py builds
from the committed raw measurements, and it holds the figures the docs quote."""

from __future__ import annotations

import importlib.util
import json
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
