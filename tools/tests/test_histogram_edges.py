"""histogram_edges mirrors src/exchange/histogram.h: its source text, its own unit test's
values, and the percentiles a committed result file holds."""

import json
import re
from pathlib import Path

import pytest

from exchange_tools.histogram_edges import BUCKETS, SUB, bucket, edges, lower_bound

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
