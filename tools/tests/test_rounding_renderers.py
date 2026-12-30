"""The README block renderers and the results site round against the engine.

Each expectation is worked out here with math.floor / math.ceil from the committed
JSON, not with exchange_tools.rounding, so a renderer that goes back to nearest
rounding (or to the wrong direction) fails.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from exchange_tools import auction_bench, bench, e2e, mdfanout, scale, site, soak, zones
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
def test_bench_block_rates_down_noise_and_latency_up():
    d = j(BENCH)
    out = bench.markdown(d)
    assert out == readme_block("bench")
    for book, s in d["books"].items():
        row = next(ln for ln in out.splitlines() if ln.startswith(f"| {book} |"))
        assert f"| {floor(s['msgs_per_sec_median'])} |" in row
        assert f"±{ceil(s['msgs_per_sec_spread_pct'] / 2, 1)}% " in row
        lo, hi = floor(s["msgs_per_sec_min"]), floor(s["msgs_per_sec_max"])
        assert f"({lo} to {hi})" in row
        assert f"| {ceil(1e9 / s['msgs_per_sec_median'])} ns |" in row  # mean per message
    assert "15,469,193" in out  # the map book's fastest run, 15,469,193.5/s
    # the committed medians are whole (a median of 11 runs); a half-way one still rounds down
    d["books"]["fast"]["msgs_per_sec_median"] = 20_363_675.5
    assert "| fast | 20,363,675 |" in bench.markdown(d)


def test_e2e_block_achieved_down_latency_up_echo_too():
    d = j(E2E)
    out = e2e.markdown(d)
    assert out == readme_block("e2e")
    s, e = d["summary"], d["echo_summary"]
    for x in (s, e):
        p50 = ceil(x["rtt_p50_ns"] / 1000, 2).replace(",", "")
        assert f"| {floor(x['achieved_rate_median'])} | {p50} µs |" in out
    assert "| 146,924 |" in out  # the echo arm's 146,924.5/s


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
    f = j(sorted(RESULTS.glob("mdfanout-gha-*.json"))[-1])
    out = mdfanout.markdown(f)
    for s in f.get("summary") or []:
        if s.get("achieved_rate"):
            a = s["achieved_rate"]
            assert f"| {floor(a[0])} to {floor(a[1])} |" in out


# -- the site -----------------------------------------------------------------
def test_site_rounds_like_the_blocks(tmp_path):
    page = site.build(RESULTS, tmp_path, commit="abcdef0").read_text()
    b = site.newest(RESULTS, "bench")
    for book, s in b["books"].items():
        assert f"<td>{site.esc(book)}</td><td>{floor(s['msgs_per_sec_median'])}</td>" in page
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
