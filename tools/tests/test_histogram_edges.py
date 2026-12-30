"""histogram_edges mirrors src/exchange/histogram.h: its source text, its own unit test's
values, and the percentiles a committed result file holds."""

import json
import re
from pathlib import Path

import pytest

from exchange_tools.histogram_edges import (
    BUCKETS,
    SUB,
    TPN_HALF_STEP,
    bucket,
    edges,
    lower_bound,
    tick_edges,
)

REPO = Path(__file__).resolve().parents[2]
HEADER = REPO / "src/exchange/histogram.h"


def _body(src: str, signature: str) -> str:
    start = src.index(signature)
    open_ = src.index("{", start)
    depth, i = 0, open_
    while True:
        depth += {"{": 1, "}": -1}.get(src[i], 0)
        if depth == 0:
            return " ".join(src[open_ : i + 1].split())
        i += 1


def test_the_header_still_has_the_formula_mirrored_here():
    src = HEADER.read_text()
    assert re.search(r"static constexpr int kSub = 16;", src)
    assert re.search(r"static constexpr int kBuckets = 16 \+ \(64 - 4\) \* kSub;", src)
    assert _body(src, "static int bucket(uint64_t v)") == (
        "{ if (v < 16) return static_cast<int>(v); int e = 63 - std::countl_zero(v); "
        "// v >= 16 so e >= 4 int sub = static_cast<int>((v >> (e - 4)) & 15); "
        "return 16 + (e - 4) * kSub + sub; }"
    )
    assert _body(src, "static uint64_t lower_bound(int b)") == (
        "{ if (b < 16) return static_cast<uint64_t>(b); int e = (b - 16) / kSub + 4; "
        "int sub = (b - 16) % kSub; return static_cast<uint64_t>(16 + sub) << (e - 4); }"
    )
    assert "if (acc >= target) return lower_bound(b);" in src  # percentiles are lower edges
    assert (SUB, BUCKETS) == (16, 976)


def test_round_trip_and_widths_over_every_bucket():
    for b in range(BUCKETS - 1):
        lo, hi = lower_bound(b), lower_bound(b + 1)
        assert bucket(lo) == b and bucket(hi - 1) == b and hi > lo
        if b >= 16:  # 1/16 of a power of two: true value up to 1/(16 + sub) above, 3.2% to 6.25%
            assert 1 / 31 <= (hi - lo) / lo <= 1 / 16


def test_the_cpp_unit_test_values():  # tests/histogram_test.cpp
    for v in (0, 1, 15, 16, 17, 31, 32, 1000, 123456789):
        b = bucket(v)
        assert lower_bound(b) <= v < lower_bound(b + 1)
    assert lower_bound(bucket(1000)) == 992  # h.percentile(100) after recording 1..1000


def test_edges_of_reported_values():
    assert edges(327680) == (327680, 344064)  # row 33's 0.328 ms
    assert edges(253952) == (253952, 262144)
    assert edges(7) == (7, 8)
    with pytest.raises(ValueError, match="not a bucket lower edge"):
        edges(327681)
    with pytest.raises(ValueError, match="whole number"):
        edges(327680.5)


def test_every_committed_rtt_percentile_is_a_lower_edge():
    d = json.loads((REPO / "bench/results/pipeline-ab-gha-49334040036-20261214.json").read_text())
    seen = 0
    for r in d["runners"]:
        for row in r["result"]["rows"]:
            for k, v in row["loadgen"]["rtt"].items():
                if k in ("p50_ns", "p90_ns", "p99_ns", "p999_ns"):
                    assert edges(v)[0] == v
                    seen += 1
    assert seen > 100


T2T = REPO / "src/itch/t2t_main.cpp"
TSC = REPO / "src/itch/tsc.h"
BX2 = REPO / "bench/results/itch-t2t-bx-2-20261224.json"


def _to_ns(ticks: int, tpn: float) -> int:
    """TscRate::to_ns: llround(ticks / ticks_per_ns), halves away from zero."""
    q = ticks / tpn
    return int(q + 0.5)


def test_the_tick_conversion_mirrored_here_is_the_producers():
    tsc = " ".join(TSC.read_text().split())
    assert (
        "uint64_t to_ns(uint64_t ticks) const { return static_cast<uint64_t>("
        "std::llround(static_cast<double>(ticks) / ticks_per_ns)); }" in tsc
    )
    src = T2T.read_text()
    assert "s.p50 = r.to_ns(h.percentile(50));" in src  # from_hist: a lower edge, to ns
    assert "s.p99 = r.to_ns(h.percentile(99));" in src
    assert '\\"ticks_per_ns\\": %.6f, ' in src  # the rate is written to 6 decimals


def test_tick_edges_of_the_handler_figures():
    """The tick-to-trade handler's per-message p50 and p99 (150 and 419 ns at 2.445388
    ticks/ns) each come from exactly one tick bucket: [368, 384) and [1024, 1088)."""
    tpn = json.loads(BX2.read_text())["attempts"][0]["result"]["tsc"]["ticks_per_ns"]
    assert tpn == 2.445388 and TPN_HALF_STEP == 5e-7
    for ns, lo_t, hi_t in ((150, 368, 384), (419, 1024, 1088)):
        assert edges(lo_t) == (lo_t, hi_t) and _to_ns(lo_t, tpn) == ns
        lo, hi = tick_edges(ns, tpn)
        assert lo == lo_t / (tpn + TPN_HALF_STEP)  # the same float operations
        assert hi == hi_t / (tpn - TPN_HALF_STEP)
        assert lo <= ns + 0.5 and hi > ns
    assert (round(tick_edges(150, tpn)[1], 2), round(tick_edges(419, tpn)[1], 2)) == (
        157.03,
        444.92,
    )


def test_every_committed_handler_percentile_has_one_tick_bucket():
    """Each per-message percentile in the committed record is some tick lower edge
    converted by to_ns at the record's rate, and tick_edges finds that bucket."""
    d = json.loads(BX2.read_text())
    tpn = d["attempts"][0]["result"]["tsc"]["ticks_per_ns"]
    for g in ("inline_first", "ring_first"):
        s = d["attempts"][0]["result"]["pooled"][g]["per_message_inline"]
        for k in ("p50", "p90", "p99", "p999"):
            lo, hi = tick_edges(s[k], tpn)
            b = bucket(round(lo * tpn))
            assert _to_ns(lower_bound(b), tpn) == s[k]
            assert hi == lower_bound(b + 1) / (tpn - TPN_HALF_STEP)


def test_tick_edges_refuses_what_it_cannot_place():
    with pytest.raises(ValueError, match="not one"):
        tick_edges(152, 2.445388)  # between buckets: no tick lower edge converts to it
    with pytest.raises(ValueError, match="fits 0 tick buckets"):
        tick_edges(151, 2.445388)  # 368 ticks is 150.49 ns, which to_ns rounds to 150, not 151
    with pytest.raises(ValueError, match="fits 0 tick buckets"):
        tick_edges(156, 2.445388)  # 384 ticks is 157.03 ns, which to_ns rounds to 157, not 156
    with pytest.raises(ValueError, match="not one"):
        tick_edges(3, 2.445388)  # buckets narrower than a nanosecond: several fit
    with pytest.raises(ValueError, match="whole number"):
        tick_edges(150.5, 2.445388)
