"""The results site is built only from committed JSON; missing inputs say so."""

from __future__ import annotations

import json
from pathlib import Path

from exchange_tools.site import build

REPO = Path(__file__).resolve().parents[2]


def test_build_from_committed_results(tmp_path):
    index = build(REPO / "bench" / "results", tmp_path, commit="abcdef0123")
    page = index.read_text()
    assert "exchange-engine: measured results" in page
    assert "abcdef0" in page
    # Each committed result kind shows its numbers, read from the JSON, not typed in.
    chaos = sorted((REPO / "bench" / "results").glob("chaos-*.json"))
    if chaos:
        c = json.loads(chaos[-1].read_text())
        assert str(c["failover_ms"]["median"]) in page
        assert f"{c['check']['acknowledged']:,}" in page
    pacing = sorted((REPO / "bench" / "results").glob("pacing-*.json"))
    if pacing:
        p = json.loads(pacing[-1].read_text())
        assert f"{p['within_1pct']}/{p['total']}" in page
    assert (tmp_path / ".nojekyll").exists()


def test_empty_results_are_honest(tmp_path):
    empty = tmp_path / "none"
    empty.mkdir()
    page = build(empty, tmp_path / "out", commit=None).read_text()
    for s in (
        "No in-process benchmark recorded yet",
        "No end-to-end run recorded yet",
        "No chaos run recorded yet",
        "No pacing simulation recorded yet",
        "No competition recorded yet",
    ):
        assert s in page


def test_high_load_is_flagged(tmp_path):
    results = tmp_path / "r"
    results.mkdir()
    (results / "2026-01-01T000000+0000.json").write_text(
        json.dumps(
            {
                "timestamp_utc": "2026-01-01T00:00:00Z",
                "commit": "deadbeef",
                "machine": {"cpu": "Test", "cores": 10, "load_avg_1m": 42.0},
                "repeat": 3,
                "input": {"name": "x.bin", "messages": 1000, "kind": "synthetic"},
                "books": {
                    "fast": {
                        "msgs_per_sec_median": 1_000_000,
                        "msgs_per_sec_spread_pct": 10,
                        "p50_ns_median": 42,
                        "p99_ns_median": 500,
                        "p999_ns_median": 1500,
                    }
                },
                "determinism": {"fast": {"identical": True}},
            }
        )
    )
    page = build(results, tmp_path / "out", commit=None).read_text()
    assert "lower bound, not a benchmark" in page
    assert "1,000,000" in page
