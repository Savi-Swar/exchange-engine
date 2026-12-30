"""Bucket edges of the C++ LatencyHistogram (src/exchange/histogram.h).

The histogram reports a percentile as the lower edge of the bucket that holds it.
Above 16 ns a bucket is 1/16 of a power of two wide, so the true value lies in
[lower, upper): the true value can be above the reported one by up to 1/(16 + sub)
of it, between 1/31 (3.2%) and 1/16 (6.25%). These functions mirror histogram.h line
for line; a test pins them to its source text and to values the instrument wrote.
"""

from __future__ import annotations

SUB = 16  # LatencyHistogram::kSub
BUCKETS = 16 + (64 - 4) * SUB  # LatencyHistogram::kBuckets


def bucket(v: int) -> int:
    """LatencyHistogram::bucket."""
    if v < 16:
        return v
    e = v.bit_length() - 1  # 63 - countl_zero(v)
    sub = (v >> (e - 4)) & 15
    return 16 + (e - 4) * SUB + sub


def lower_bound(b: int) -> int:
    """LatencyHistogram::lower_bound."""
    if b < 16:
        return b
    e = (b - 16) // SUB + 4
    sub = (b - 16) % SUB
    return (16 + sub) << (e - 4)


def edges(reported: int) -> tuple[int, int]:
    """(lower, upper) of the bucket a reported percentile is the lower edge of; the
    true value is at least lower and below upper. ValueError when `reported` is not
    a lower edge, so it did not come from the histogram as written."""
    v = int(reported)
    if v != reported or v < 0:
        raise ValueError(f"{reported!r} is not a whole number of nanoseconds")
    b = bucket(v)
    if lower_bound(b) != v:
        raise ValueError(
            f"{reported} ns is not a bucket lower edge (bucket {b} starts at {lower_bound(b)})"
        )
    return v, lower_bound(b + 1)


TPN_HALF_STEP = 5e-7  # t2t_main.cpp writes ticks_per_ns with %.6f


def tick_edges(ns: int, ticks_per_ns: float, half: float = TPN_HALF_STEP) -> tuple[float, float]:
    """Bucket edges, in ns, of a percentile a LatencyHistogram of TSC ticks reported
    and t2t_main.cpp's from_hist() converted: TscRate::to_ns is llround(ticks /
    ticks_per_ns), and the record keeps only that ns value and ticks_per_ns to 6
    decimals. The tick bucket is the one whose lower edge L converts to `ns` for some
    rate within the written precision; there must be exactly one, else ValueError
    (near zero, where buckets are narrower than a nanosecond, several fit). Returns
    (L / fastest rate, upper / slowest rate): the true value lies inside."""
    v = int(ns)
    if v != ns or v < 0:
        raise ValueError(f"{ns!r} is not a whole number of nanoseconds")
    slow, fast = ticks_per_ns - half, ticks_per_ns + half
    found = []
    for b in range(BUCKETS - 1):
        lo = lower_bound(b)
        if lo / slow < v - 0.5:
            continue
        if lo / fast >= v + 0.5:
            break
        found.append(b)
    if len(found) != 1:
        raise ValueError(
            f"{ns} ns at {ticks_per_ns} ticks/ns fits {len(found)} tick buckets, not one"
        )
    b = found[0]
    return lower_bound(b) / fast, lower_bound(b + 1) / slow


def width(v: float) -> int:
    """Width in ns of the LatencyHistogram bucket that holds v."""
    b = bucket(int(v))
    return lower_bound(b + 1) - lower_bound(b)


def median_edge(median: float, largest: float, favourable: str) -> float:
    """A median over runs of a histogram percentile (each run's value a bucket lower
    edge), printed at the edge that rounds against the engine. For our own latency
    (favourable low) the median plus the bucket width at the runs' largest value: at
    least the median of the runs' upper edges, since widths only grow with the value,
    and equal to it when every run reads the same bucket. For a baseline (high) the
    median itself, a median of lower edges, so at or below the true median."""
    if favourable == "high":
        return median
    return median + width(largest)
