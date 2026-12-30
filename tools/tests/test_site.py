"""The results site is built only from committed JSON; missing inputs say so."""

from __future__ import annotations

import json
import re
import types
from pathlib import Path

import pytest

from exchange_tools import site
from exchange_tools.site import build

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "bench" / "results"
SRC = re.compile(r'<code class="src" data-kind="([^"]+)">([^<]+)</code>')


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
    assert "<td>4</td><td>36,000,000</td><td>90%</td>" in page
    assert "<svg viewBox=" in page and "<polyline points=" in page
    # The first auction format (one Mac, 2026-12-04) is named as an earlier run with its
    # load, not shown as the section's result: later runs answer the question.
    assert '<code class="src-earlier">auction-20261203T230000Z.json</code>' in page
    assert "Earlier service run, 2026-12-03T23:00:00+00:00 on Apple M4" in page


# -- each section shows the newest committed result of its kind -----------------------


def test_each_section_shows_the_newest_result_of_its_kind(tmp_path):
    """The Verifier 4 audit (2026-12-29) found the page showing Dec 3-4 files under old
    name prefixes while later runs were committed. Every file a section shows as its
    result must be the newest of its kind by the time or run id the file records, and
    every kind with a committed result must be shown."""
    page = build(RESULTS, tmp_path, None).read_text()
    shown = SRC.findall(page)
    assert shown
    for kind, name in shown:
        runs = site.of_kind(RESULTS, kind)
        newest = max(runs, key=lambda d: d["_key"])
        older = [d["_file"] for d in runs if d["_key"] < newest["_key"]]
        assert name == newest["_file"], f"{kind}: shows {name}, newest is {newest['_file']}"
        assert name not in older
    kinds_shown = {k for k, _ in shown}
    for kind in site.KINDS:
        if site.of_kind(RESULTS, kind):
            assert kind in kinds_shown, f"{kind} has committed results but is not shown"


def test_the_audits_later_runs_are_in_the_kinds_the_page_reads():
    """The runs the audit named as missing belong to a kind the page reads, so the
    test above holds the page to them (or to anything newer)."""
    named = {
        "e2e-grpc": "m4-3shard-grpc-submsec-20261229.json",
        "failover-row": "failover-row-score-50984031518.json",
        "compete-week": "week100m-score-gha-51413915693.json",
        "auction-1m": "eba1-auction-1m-gha-50266799034-50266822357-50266846485-20261218.json",
        "auction-ceiling": "ceiling-auction-gha-49431811810-20261215.json",
    }
    for kind, name in named.items():
        runs = site.of_kind(RESULTS, kind)
        mine = next(d for d in runs if d["_file"] == name)
        assert site.newest(RESULTS, kind)["_key"] >= mine["_key"]


def test_recorded_fields_are_read_from_the_file():
    load = lambda n: json.loads((RESULTS / n).read_text())  # noqa: E731
    d = load("m4-3shard-grpc-submsec-20261229.json")
    assert site.recorded_utc(d) == min(
        site.datetime.fromisoformat(r["machine_before"]["time"]) for r in d["rows"]
    )
    old = load("e2e-2026-12-04T025610+0000.json")
    assert site.recorded_utc(old) == site.datetime.fromisoformat(old["timestamp_utc"])
    eba = load("eba1-auction-1m-gha-50266799034-50266822357-50266846485-20261218.json")
    assert site.recorded_run(eba) == max(int(r["run"]) for r in eba["runners"])
    floor = load("failover-floor-score-8ca9afd.json")
    assert site.recorded_run(floor) == max(int(x) for x in floor["dispatches"])
    assert site.recorded_run(load("failover-row-score-50984031518.json")) == 50984031518


def _m4_rows(time: str, rtt_ns: int) -> dict:
    row = {
        "client": "cb",
        "arm": "engine",
        "run": 0,
        "block": 0,
        "machine_before": {"time": time},
        "logs_replay_identical": [True, True, True],
        "loadgen": {"achieved_rate": 1000.0, "rtt": {"p99_ns": rtt_ns}, "errors": 0},
    }
    return {
        "cpu_model": "Test",
        "commit": "f" * 40,
        "shards": 3,
        "rate": 1000,
        "clients": {"cb": ["--stream-client", "callback"]},
        "rows": [row],
    }


def test_the_newest_is_picked_by_the_recorded_time_not_the_name(tmp_path):
    results = tmp_path / "r"
    results.mkdir()
    # by name "z" sorts last; by the recorded time "b" is newer
    (results / "m4-3shard-grpc-z-20261231.json").write_text(
        json.dumps(_m4_rows("2026-12-01T00:00:00Z", 110_592))
    )
    (results / "m4-3shard-grpc-b-20261201.json").write_text(
        json.dumps(_m4_rows("2026-12-30T00:00:00Z", 221_184))
    )
    (results / "failover-row-score-9.json").write_text(json.dumps({"run": "9"}))
    (results / "failover-row-score-10.json").write_text(json.dumps({"run": "10"}))
    page = site.section_e2e(results)
    assert '<code class="src" data-kind="e2e-grpc">m4-3shard-grpc-b-20261201.json</code>' in page
    # bucket lower edges as loadgen writes them; the engine arm prints the upper edge
    assert "229.4 µs" in page and "114.7 µs" not in page
    assert '<code class="src-earlier">m4-3shard-grpc-z-20261231.json</code>' in page
    assert site.newest(results, "failover-row")["_file"] == "failover-row-score-10.json"


def test_a_file_of_a_kind_without_its_order_field_fails_the_build(tmp_path):
    results = tmp_path / "r"
    results.mkdir()
    (results / "failover-row-score-x.json").write_text(json.dumps({"row_met": True}))
    with pytest.raises(ValueError, match="no recorded run"):
        build(results, tmp_path / "out", None)


# -- only fields the file has are rendered ---------------------------------------------

# Fields some committed files lack, read with .get, each rendered as honest words.
OPTIONAL_FIELDS = {
    "commit": "chaos runs before the field existed: rendered 'not recorded'",
    "inproc": "gRPC-only ceiling runners: rendered 'not measured'",
    "logs_replay_identical": "the echo arm writes no shard log: rendered 'n/a'",
}


def test_every_field_a_section_renders_exists_in_its_source(tmp_path, monkeypatch):
    """Build from every committed result with JSON objects that record each .get of a
    key the object does not have. The competition line read logs_replayed_identically
    (the file has logs_replay_identically) and trades, seconds and md_dropped (the file
    has none of them), and printed 'None s', '0 trades' and 'no'."""
    missing: dict[str, int] = {}

    class Recording(dict):
        def get(self, k, default=None):
            if k not in self:
                missing[k] = missing.get(k, 0) + 1
            return super().get(k, default)

    shim = types.SimpleNamespace(
        loads=lambda s: json.loads(s, object_hook=Recording),
        JSONDecodeError=json.JSONDecodeError,
    )
    monkeypatch.setattr(site, "json", shim)
    page = build(RESULTS, tmp_path, None).read_text()
    assert set(missing) <= set(OPTIONAL_FIELDS), sorted(set(missing) - set(OPTIONAL_FIELDS))
    text = re.sub(r"<[^>]+>", " ", re.sub(r"<style>.*?</style>", " ", page, flags=re.S))
    for word in ("None", "nan", "null", "undefined"):
        assert not re.search(rf"\b{word}\b", text), word
    assert "not rerun yet" not in page


def test_the_competition_line_reads_the_files_own_keys(tmp_path):
    results = tmp_path / "r"
    results.mkdir()
    (results / "compete-diag-1.json").write_text(
        json.dumps(
            {
                "run_id": 1,
                "bots": 200,
                "messages": 820626,
                "msgs_per_s": 1360,
                "logs_replay_identically": True,
            }
        )
    )
    page = build(results, tmp_path / "out", None).read_text()
    assert "logs replayed identically: yes" in page
    for absent in ("trades", "market data dropped", "None", " s, "):
        assert absent not in page, absent
    committed = build(RESULTS, tmp_path / "c", None).read_text()
    diag = json.loads((RESULTS / "compete-diag-48055683838.json").read_text())
    assert diag["logs_replay_identically"] is True
    assert "logs replayed identically: yes" in committed


def test_the_scored_week_and_failover_rows_are_on_the_page(tmp_path):
    page = build(RESULTS, tmp_path, None).read_text()
    w = json.loads((RESULTS / "week100m-score-gha-51413915693.json").read_text())
    assert f"{w['summary']['week']['new_orders']:,} new orders" in page
    f = site.newest(RESULTS, "failover-row")
    assert f"{f['under_100ms_total']:,} of {f['failovers_total']:,} under" in page
