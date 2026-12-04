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


def _chaos(failovers, **extra):
    return {
        "utc": "2026-12-03T00:00:00+00:00",
        "replicas": 3,
        "kills": len(failovers),
        "tick_ms": 5,
        "fsync": False,
        "load_avg_1m_before": 1.0,
        "load_avg_1m_after": 1.0,
        "failover_ms": {"n": 0, "min": 0, "median": 0, "p90": 0, "max": 0},
        "failovers": failovers,
        "check": {
            "acknowledged": 10,
            "lost_acknowledged": 0,
            "duplicate_accepts": 0,
            "retried_duplicate_rejects": 0,
            "inputs_identical_across_replicas": True,
            "events_identical_across_replicas": True,
            "logs_replay_identically": True,
        },
        **extra,
    }


def test_chaos_old_metric_drops_old_leader_acks_and_counts_extra_elections(tmp_path):
    results = tmp_path / "r"
    results.mkdir()
    fos = [
        {"term_before": 1, "term_after": 2, "failover_ms": 0.1},  # old-leader ack, not a failover
        {"term_before": 2, "term_after": 3, "failover_ms": 80.0},
        {"term_before": 8, "term_after": 9, "failover_ms": 90.0},
        {"term_before": 9, "term_after": 10, "failover_ms": 100.0},
    ]
    (results / "chaos-20261203T000000Z.json").write_text(json.dumps(_chaos(fos)))
    page = build(results, tmp_path / "out", commit=None).read_text()
    assert "<td>3 failovers (ms)</td><td>80.0</td><td>90.0</td>" in page
    assert "1 sub-millisecond" in page and "Provisional" in page
    assert "<td>elections between kills (restarted replicas)</td><td>5</td>" in page


def test_chaos_new_metric_is_used_as_recorded(tmp_path):
    results = tmp_path / "r"
    results.mkdir()
    fos = [
        {"term_before": 1, "term_after": 2, "failover_ms": 0.9},
        {"term_before": 2, "term_after": 3, "failover_ms": 70.0},
    ]
    d = _chaos(fos, failover_definition="kill to first success of a call started after the kill")
    (results / "chaos-20261203T000000Z.json").write_text(json.dumps(d))
    page = build(results, tmp_path / "out", commit=None).read_text()
    assert "<td>2 failovers (ms)</td><td>0.9</td>" in page
    assert "sub-millisecond" not in page
    assert "<td>elections between kills (restarted replicas)</td><td>0</td>" in page


def test_auction_and_scale_sections_render_from_their_json(tmp_path):
    from test_auction_bench import result as auction_result
    from test_scale import result as scale_result

    results = tmp_path / "results"
    results.mkdir()
    (results / "auction-20261203T230000Z.json").write_text(json.dumps(auction_result()))
    (results / "scale-20261203T230000Z.json").write_text(json.dumps(scale_result()))
    page = build(results, tmp_path / "site", None).read_text()
    assert "<td>2</td><td>7,800,000</td><td>±1.3%</td>" in page
    assert "<td>4</td><td>36,000,000</td><td>90%</td>" in page
    assert "<svg viewBox=" in page and "<polyline points=" in page
    assert "DIFFERENT" in page  # the failed replay row is shown, not hidden
