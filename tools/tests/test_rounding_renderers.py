"""The README block renderers and the results site round against the engine.

Each expectation is worked out here with math.floor / math.ceil from the committed
JSON, not with exchange_tools.rounding, so a renderer that goes back to nearest
rounding (or to the wrong direction) fails.
"""

from __future__ import annotations

import json
import math
import statistics
from pathlib import Path

import pytest

from exchange_tools import auction_bench, bench, e2e, mdfanout, scale, site, soak, zones
from exchange_tools.histogram_edges import edges
from exchange_tools.readme_check import BLOCK, chaos_block, pacing_block
from exchange_tools.site import fmt_int, fmt_ns, load_all

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "bench" / "results"
BENCH = RESULTS / "2026-12-05T215246+0000.json"  # the README's bench block
E2E = RESULTS / "e2e-2026-12-04T025610+0000.json"  # the README's e2e block


def j(p: Path) -> dict:
    return json.loads(p.read_text())


def floor(x: float, d: int = 0) -> str:
    return f"{math.floor(x * 10**d) / 10**d:,.{d}f}"


def ceil(x: float, d: int = 0) -> str:
    return f"{math.ceil(x * 10**d) / 10**d:,.{d}f}"


def readme_block(name: str) -> str:
    return {m.group(1): m.group(2) for m in BLOCK.finditer((REPO / "README.md").read_text())}[name]


# -- helpers ------------------------------------------------------------------
def test_fmt_int_needs_a_direction_only_when_it_rounds():
    assert fmt_int(152346) == "152,346" and fmt_int(20.0) == "20"
    with pytest.raises(ValueError, match="give favourable"):
        fmt_int(20001.4)
    assert fmt_int(20001.4, "low") == "20,002" and fmt_int(20001.6, "high") == "20,001"


def test_latencies_round_up():
    assert fmt_ns(48.2) == "49 ns" and fmt_ns(1201) == "1.3 µs" and fmt_ns(1_000_001) == "1.01 ms"
    assert fmt_ns(1201, "high") == "1.2 µs"  # a baseline's latency rounds down
    assert bench.fmt_ns(48.2) == "49 ns" and bench.fmt_ns(1201) == "1.21 µs"
    assert mdfanout.fmt_us(99.01) == "99.1 µs" and mdfanout.fmt_us(1200.2) == "1,201 µs"


# -- README blocks ------------------------------------------------------------
def test_bench_block_fast_book_against_itself_map_baseline_opposite():
    """The fast (array) book rounds against the engine; the map book is MapLevels, the
    std::map baseline, so its rates round up and its latencies down. Noise floors round up
    for both."""
    d = j(BENCH)
    out = bench.markdown(d)
    assert out == readme_block("bench")
    for book, s in d["books"].items():
        row = next(ln for ln in out.splitlines() if ln.startswith(f"| {book} |"))
        rate, lat = (ceil, floor) if book == "map" else (floor, ceil)
        assert f"| {rate(s['msgs_per_sec_median'])} |" in row
        assert f"±{ceil(s['msgs_per_sec_spread_pct'] / 2, 1)}% " in row
        lo, hi = rate(s["msgs_per_sec_min"]), rate(s["msgs_per_sec_max"])
        assert f"({lo} to {hi})" in row
        assert f"| {lat(1e9 / s['msgs_per_sec_median'])} ns |" in row  # mean per message
        top = lat(s["max_ns_median"] / 1000, 2).replace(",", "")
        assert f"| {top} µs |" in row
    # the map book's fastest run is 15,469,193.5/s, its mean 65.11 ns, its max 598,625 ns
    assert "| map | 15,358,442 | ±1.1% (15,155,777 to 15,469,194) | 65 ns |" in out
    assert "| 598.62 µs |" in out
    # ours print the bucket's upper edge, the baseline its lower edge: in the committed
    # record every run read the same bucket, so 208 -> 216 and 288 -> 304 for the fast book
    fast = next(ln for ln in out.splitlines() if ln.startswith("| fast |"))
    assert "| 50 ns | 44 ns | 216 ns | 304 ns | 608.65 µs |" in fast
    assert "| 65 ns | 42 ns | 208 ns | 288 ns | 598.62 µs |" in out
    assert "the fast book's p50, p99 and p99.9 are bucket upper edges" in out
    # the committed medians are whole (a median of 11 runs); a half-way one still rounds
    d["books"]["fast"]["msgs_per_sec_median"] = 20_363_675.5
    d["books"]["map"]["msgs_per_sec_median"] = 15_358_442.5
    out = bench.markdown(d)
    assert "| fast | 20,363,675 |" in out and "| map | 15,358,443 |" in out


def test_e2e_block_engine_against_itself_echo_as_the_control():
    """The engine row rounds against the engine; the echo row is the control the README
    subtracts ("the difference between the rows is what matching ... cost"), so it rounds
    the other way: achieved up, latencies down."""
    d = j(E2E)
    out = e2e.markdown(d)
    assert out == readme_block("e2e")
    s, e = d["summary"], d["echo_summary"]
    # ours: the median of the runs' bucket upper edges (loadgen writes lower edges)
    up50 = statistics.median(edges(r["loadgen"]["rtt"]["p50_ns"])[1] for r in d["runs"])
    p50 = ceil(up50 / 1000, 2).replace(",", "")
    assert up50 > s["rtt_p50_ns"]
    assert f"| {floor(s['achieved_rate_median'])} | {p50} µs |" in out
    assert "| 3670.02 µs | 130023.43 µs |" in out  # 3,670,016 and 130,023,424 ns, the upper edges
    echo = next(ln for ln in out.splitlines() if ln.startswith("| echo"))
    p50 = floor(e["rtt_p50_ns"] / 1000, 2).replace(",", "")
    top = floor(e["rtt_max_ns"] / 1000, 2).replace(",", "")
    assert f"| {ceil(e['achieved_rate_median'])} | {p50} µs |" in echo
    assert f"| {top} µs |" in echo
    assert "| 146,925 | 2097.15 µs |" in echo  # 146,924.5/s and 2,097,152 ns


def test_scale_auction_and_pacing_blocks():
    sc = j(sorted(RESULTS.glob("scale-*.json"))[-1])
    out = scale.markdown(sc)
    assert out == readme_block("scale")
    one = sc["rows"][0]["aggregate_msgs_per_sec"] / sc["rows"][0]["shards"]
    for r in sc["rows"]:
        eff = 100 * r["aggregate_msgs_per_sec"] / (r["shards"] * one)
        assert f"| {r['aggregate_msgs_per_sec']:,} | {floor(eff)}% |" in out
    au = j(sorted(RESULTS.glob("auction-*.json"))[-1])
    out = auction_bench.markdown(au)
    assert out == readme_block("auction")
    for r in au["service"]:
        assert f"| {r['offered_rate']:,} | {floor(r['auctions_per_s'])} |" in out
    pacing = load_all(RESULTS, "pacing-")
    out = pacing_block(pacing)
    assert out == readme_block("pacing")
    for d in pacing:
        assert f"| {ceil(100 * d['worst_dev'], 2)}% | {ceil(100 * d['mean_abs_dev'], 2)}% |" in out


def test_chaos_block_failover_times_round_up():
    c = load_all(RESULTS, "chaos-")[-1]
    out = chaos_block(c)
    assert out == readme_block("chaos")
    f, _, _ = site.chaos_stats(c)
    ms = sorted(x["failover_ms"] for x in c["failovers"] if x.get("failover_ms") is not None)
    ms = [m for m in ms if m >= 1.0]
    assert f["max"] == float(ceil(ms[-1], 1)) and f["min"] == float(ceil(ms[0], 1))
    # the newest committed run's times are whole tenths, so nearest would pass on it alone
    kills = [10.01, 20.01, 30.041, 40.01, 50.01]
    d = {"failover_definition": "first success after the kill", "failovers": []}
    d["failovers"] = [{"failover_ms": v} for v in kills]
    f, _, _ = site.chaos_stats(d)
    assert (f["min"], f["median"], f["p90"], f["max"]) == (10.1, 30.05, 40.1, 50.1)


def test_zones_soak_and_fanout_renderers():
    z = {
        "_file": "zones-sim-x.json",
        "seed": 1,
        "failures_per_layout": 10,
        "election_timeout_ms": [150, 300],
        "heartbeat_ms": 50,
        "delay_ms": {"intra_zone": [1, 2], "cross_zone_extra": [10, 20]},
        "layouts": [
            {
                "layout": "3 zones",
                "failover_ms": {"p50": 101.01, "p99": 201.01, "max": 301.01, "n": 10},
                "commit_ms": {"p50": 2.001, "p99": 3.001},
                "extra_elections": 0,
                "violations": 0,
            }
        ],
    }
    assert "| 101.1 / 201.1 / 301.1 ms |" in zones.markdown(z)
    assert "| 2.01 / 3.01 ms |" in zones.markdown(z)
    s = {
        "_file": "soak-x.json",
        "shards": 3,
        "seconds": 7200,
        "offered_rate": 1000,
        "commit": "abcdef0",
        "machine": {"load_avg_1m": 1.0},
        "achieved_rate": 999.9,
        "check": {"client_ok": 1, "logged": 1, "client_errors": 0, "reproduced": 3},
        "timeline": [{"rss_mb": [10.1, 10.2]}, {"rss_mb": [12.1, 12.01]}],
    }
    out = soak.markdown(s)
    assert "| 999 orders/s |" in out and "| 11 MB to 13 MB |" in out
    # the committed fan-out results predate achieved_rate, so the sent range is synthetic
    assert mdfanout.sent({"achieved_rate": [636.9, 999.5]}) == "636 to 999"
    assert mdfanout.sent({"achieved_rate": [1999.5, 2000.0]}) == "1,999 to 2,000"
    assert mdfanout.sent({}) == ""


# -- the site -----------------------------------------------------------------
def test_site_rounds_like_the_blocks(tmp_path):
    page = site.build(RESULTS, tmp_path, commit="abcdef0").read_text()
    b = site.newest(RESULTS, "bench")
    for book, s in b["books"].items():
        rate = ceil if book == "map" else floor  # the map book is the baseline
        assert f"<td>{site.esc(book)}</td><td>{rate(s['msgs_per_sec_median'])}</td>" in page
        assert f"<td>±{ceil(s['msgs_per_sec_spread_pct'] / 2, 1)}%</td>" in page
    for d in load_all(RESULTS, "pacing-"):
        assert f"<td>{ceil(100 * d['mean_abs_dev'], 2)}%</td>" in page
    # a bare fmt_int of a fraction raises, so building the page at all shows that every
    # whole-number figure on it was given a direction


def test_percentages_are_scaled_in_decimal():
    """100 * 0.0057 is 0.5700000000000001 in float, which a ceiling prints as 0.58; the
    renderers scale through rounding.scaled (Verifier 3 on PR 243, the same float trap)."""
    run = {
        "advertisers": 20,
        "seed": 1,
        "days": 7,
        "per_day": 1_000_000,
        "interval": 5000,
        "within_1pct": 140,
        "total": 140,
        "worst_dev": 0.0057,
        "mean_abs_dev": 0.0057,
        "overspent": 0,
        "load_avg": [1.0],
    }
    assert "| 0.57% | 0.57% |" in pacing_block([run])
    # a signed deviation rounds away from zero, still from its decimal value
    assert "| -0.57% | 0.57% |" in pacing_block([dict(run, worst_dev=-0.0057)])


def site_ns(ns: float, rnd) -> str:
    """site.fmt_ns's units, worked out with floor or ceil."""
    if ns < 1_000:
        return f"{rnd(ns)} ns"
    if ns < 1_000_000:
        return f"{rnd(ns / 1000, 1).replace(',', '')} µs"
    return f"{rnd(ns / 1e6, 2)} ms"


def test_site_echo_rows_are_the_control():
    """The site's echo rows round as the README's do: the control's rate up, its latencies
    down, so engine minus echo is never narrowed."""
    d = dict(j(E2E), _file=E2E.name)
    html = site.e2e_summary_html(d)
    e, s = d["echo_summary"], d["summary"]
    engine, echo = html.split("echo reference")
    assert f"<td>{ceil(e['achieved_rate_median'])}</td>" in echo  # 146,924.5/s
    assert f"<td>{site_ns(e['rtt_p50_ns'], floor)}</td>" in echo  # 2,097,152 ns: 2.09 ms
    assert f"<td>{floor(s['achieved_rate_median'])}</td>" in engine
    up50 = statistics.median(edges(r["loadgen"]["rtt"]["p50_ns"])[1] for r in d["runs"])
    assert f"<td>{site_ns(up50, ceil)}</td>" in engine  # ours: the bucket upper edge
    q = next(
        x
        for x in site.of_kind(RESULTS, "e2e-grpc")
        if x["_file"].startswith("m4-3shard-grpc-quiet")
    )
    rows = {tr.split("</tr>")[0] for tr in site.e2e_rows_html(q).split("<tr>")[1:]}
    seen = set()
    for r in q["rows"]:
        lg = r["loadgen"]
        head = (
            f"<td>{site.esc(r['client'])}</td><td>{site.esc(r['arm'])}</td>"
            f"<td>{r.get('block', r['run'])}</td>"
        )
        echo_arm = r["arm"] == "echo"
        v = lg["rtt"]["p99_ns"] if echo_arm else edges(lg["rtt"]["p99_ns"])[1]
        p99s = site_ns(v, floor if echo_arm else ceil)
        rate = (ceil if r["arm"] == "echo" else floor)(lg["achieved_rate"])
        want = f"{head}<td>{rate}</td><td>{p99s}</td>"
        assert any(row.startswith(want) for row in rows), (r["arm"], p99s)
        seen.add(r["arm"])
    assert seen == {"echo", "engine"}


def test_site_bench_table_map_book_is_the_baseline(tmp_path):
    """The site's bench table: the array book rounds against the engine, the map book (the
    std::map baseline) the other way. The committed medians are whole, so half-way ones."""
    d = j(BENCH)
    d["timestamp_utc"] = "2099-01-01T00:00:00+00:00"
    for book, b in d["books"].items():
        b["msgs_per_sec_median"] = 20_363_675.5 if book == "fast" else 15_358_442.5
        b["p50_ns_median"], b["p99_ns_median"] = 41.5, 207.5
    (tmp_path / "2099-01-01T000000+0000.json").write_text(json.dumps(d))
    html = site.section_bench(tmp_path)
    assert "<td>fast</td><td>20,363,675</td>" in html  # rate down
    assert "<td>map</td><td>15,358,443</td>" in html  # baseline rate up
    fast = html[html.index("<td>fast</td>") :].split("</tr>")[0]
    base = html[html.index("<td>map</td>") :].split("</tr>")[0]
    # ours at the bucket's upper edge: 41.5 + 2 and 207.5 + 8 ns (the widths at the largest
    # runs' 42 and 208), rounded up; the baseline at its median of lower edges, rounded down
    assert "<td>44 ns</td><td>216 ns</td>" in fast
    assert "<td>41 ns</td><td>207 ns</td>" in base
    html = site.section_bench(REPO / "bench/results")  # the committed record
    fast = html[html.index("<td>fast</td>") :].split("</tr>")[0]
    base = html[html.index("<td>map</td>") :].split("</tr>")[0]
    assert "<td>44 ns</td><td>216 ns</td><td>304 ns</td>" in fast
    assert "<td>42 ns</td><td>208 ns</td><td>288 ns</td>" in base
    assert "p99.9 are histogram bucket upper edges, the map baseline's bucket lower edges" in html
