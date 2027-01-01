"""The tick-to-trade figures name where their clock starts.

"Message start to order encoded" (220 to 230 ns p50, 481 ns p99) starts before the handler
decodes the message that moved the touch. The same run also recorded "packet received to
order encoded", which starts when `recv` returned the packet in the handler thread. That is
not the packet's arrival at the machine: the time a packet waited in the socket is in
neither figure, only in loopback. The row, the section and prediction 3's section print
both clocks from the committed records and say where each starts."""

import json
import math
import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
R2 = REPO / "bench/results/itch-t2t-bx-2-20261224.json"
R3 = REPO / "bench/results/itch-t2t-bx-3-20261229.json"
ROW = "| **Tick to trade, ITCH 5.0 over loopback UDP**"
SECTION = "### Tick to trade on the BX day: ITCH 5.0 over loopback UDP (2026-12-24)"
SECTION3 = (
    "### Tick to trade, prediction 3: a changed ring arm, send moved to a third thread (2026-12-29)"
)


def readme() -> list[str]:
    return (REPO / "README.md").read_text().splitlines()


def flat(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def row() -> str:
    rows = [x for x in readme() if x.startswith(ROW)]
    assert len(rows) == 1
    return rows[0]


def section(heading: str) -> str:
    ls = readme()
    i = ls.index(heading)
    j = next(k for k in range(i + 1, len(ls)) if ls[k].startswith("#"))
    return flat("\n".join(ls[i + 1 : j]))


def pooled(path: Path, arm: str, stage: str, q: str) -> tuple[int, int]:
    p = json.loads(path.read_text())["attempts"][0]["result"]["pooled"]
    return p["inline_first"][arm][stage][q], p["ring_first"][arm][stage][q]


def us_up(ns: int) -> str:
    """Our own latency in µs, two decimals, rounded up (against us)."""
    return f"{math.ceil(ns / 10) / 100:.2f}"


def ns(v: int) -> str:
    return f"{v:,}"


def test_the_packet_clock_is_stamped_when_recv_returns_in_the_handler_thread():
    pred = flat((REPO / "bench/predictions/2026-12-24-itch-t2t.md").read_text())
    assert "1. **packet received**: `recv` returned the packet, in the handler thread;" in pred
    src = (REPO / "src/itch/t2t_main.cpp").read_text()
    assert re.search(
        r"recv\(feed_rx, buf\.data\(\), buf\.size\(\), MSG_DONTWAIT\);\n"
        r"\s+if \(n <= 0\) \{\n[^}]*\}\n\s+const uint64_t t1 = stamp\(\);",
        src,
    )
    assert "packet_to_encoded.push_back(s.t5 - s.t1);" in src


def test_the_row_gives_both_clocks_with_their_starts():
    r = row()
    s50 = pooled(R2, "inline", "start_to_encoded", "p50")
    s99 = pooled(R2, "inline", "start_to_encoded", "p99")
    assert s99[0] == s99[1]
    assert (
        "inline, from message start (the handler starting the message that moved the touch) "
        f"to order encoded **{min(s50)} to {max(s50)} ns p50, {s99[0]} ns p99**: in-process "
        "handler and strategy cost, not wire-to-wire." in r
    )
    p50 = sorted(pooled(R2, "inline", "packet_to_encoded", "p50"))
    p99 = sorted(pooled(R2, "inline", "packet_to_encoded", "p99"))
    assert (
        "From packet received (`recv` returned the packet in the handler thread, not the "
        "packet's arrival at the machine) to order encoded, inline, same run: "
        f"p50 {us_up(p50[0])} to {us_up(p50[1])} µs, p99 {us_up(p99[0])} to {us_up(p99[1])} µs, "
        "reported, not a claim;" in r
    )
    assert (
        "Time the packet waited in the socket before `recv` is in neither figure, only in "
        "loopback." in r
    )


def test_the_section_gives_both_clocks_with_their_starts():
    s = section(SECTION)
    s50 = pooled(R2, "inline", "start_to_encoded", "p50")
    s99 = pooled(R2, "inline", "start_to_encoded", "p99")
    assert (
        "- **Inline, message start to order encoded** (the clock starts before the handler "
        f"decodes the message that moved the touch): p50 {s50[0]} and {s50[1]} ns, "
        f"p99 {s99[0]} ns." in s
    )
    p50 = pooled(R2, "inline", "packet_to_encoded", "p50")
    p99 = pooled(R2, "inline", "packet_to_encoded", "p99")
    assert (
        "- **Inline, packet received to order encoded, reported, not a claim** (the clock "
        "starts when `recv` returned the packet in the handler thread; not when the packet "
        f"reached the machine): p50 {ns(p50[0])} and {ns(p50[1])} ns, "
        f"p99 {ns(p99[0])} and {ns(p99[1])} ns, same run." in s
    )
    assert "How much each part adds is not measured by this run." in s
    assert (
        "- **Neither clock starts at arrival**: the time a packet waited in the socket "
        "before `recv` returned is in neither figure; of the figures here only loopback "
        "includes it." in s
    )
    assert "481 ns is the in-process tail of the inline path from message start" in s


def test_the_section_states_the_structure_from_committed_counts():
    s = section(SECTION)
    inp = json.loads(R2.read_text())["attempts"][0]["result"]["input"]
    q = json.loads((REPO / "bench/results/itch-t2t-queue-model-20261229.json").read_text())
    v = q["sources"][0]["variants"][0]
    assert f"the day is {ns(inp['messages'])} messages in {ns(inp['packets'])} packets" in s
    assert (
        f"({ns(v['orders'])} orders a pass in {ns(v['packets_with_orders'])} packets, at most "
        f"{v['most_orders_in_a_packet']} in one" in s
    )
    i99 = pooled(R3, "inline", "packet_to_encoded", "p99")
    c99 = pooled(R3, "ring_send", "packet_to_encoded", "p99")
    assert (
        f"this span's p99 at {us_up(c99[0])} and {us_up(c99[1])} µs against inline's "
        f"{us_up(i99[0])} and {us_up(i99[1])} µs, but that arm also moved the strategy to "
        "another core." in s
    )


def test_prediction_3_names_both_clocks():
    s = section(SECTION3)
    i50 = pooled(R3, "inline", "packet_to_encoded", "p50")
    i99 = pooled(R3, "inline", "packet_to_encoded", "p99")
    c50 = pooled(R3, "ring_send", "packet_to_encoded", "p50")
    c99 = pooled(R3, "ring_send", "packet_to_encoded", "p99")
    assert (
        "- **Packet received to order encoded, recorded, not a claim** (the clock starts when "
        "`recv` returned the packet in the handler thread): "
        f"inline p50 {ns(i50[0])} and {ns(i50[1])} ns, p99 {ns(i99[0])} and {ns(i99[1])} ns; "
        f"the changed arm p50 {ns(c50[0])} and {ns(c50[1])} ns, "
        f"p99 {ns(c99[0])} and {ns(c99[1])} ns." in s
    )
    s50 = pooled(R3, "inline", "start_to_encoded", "p50")
    s99 = pooled(R3, "inline", "start_to_encoded", "p99")
    assert s50[0] == s50[1]
    assert (
        f"inline message start to order encoded p50 {s50[0]} ns, p99 {s99[0]} and {s99[1]} ns" in s
    )
