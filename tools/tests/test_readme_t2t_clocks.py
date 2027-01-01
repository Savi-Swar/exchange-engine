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


def section_lines(heading: str) -> list[str]:
    ls = readme()
    i = ls.index(heading)
    j = next(k for k in range(i + 1, len(ls)) if ls[k].startswith("#"))
    return ls[i + 1 : j]


def section(heading: str) -> str:
    return flat("\n".join(section_lines(heading)))


def bullet(heading: str, prefix: str) -> str:
    """The whole list item that starts with `prefix`, whitespace flattened."""
    ls = section_lines(heading)
    hits = [k for k, x in enumerate(ls) if x.startswith(prefix)]
    assert len(hits) == 1, prefix
    k = hits[0]
    out = [ls[k]]
    for x in ls[k + 1 :]:
        if not x.startswith("  ") or not x.strip():
            break
        out.append(x)
    return flat("\n".join(out))


def pooled(path: Path, arm: str, stage: str, q: str) -> tuple[int, int]:
    p = json.loads(path.read_text())["attempts"][0]["result"]["pooled"]
    return p["inline_first"][arm][stage][q], p["ring_first"][arm][stage][q]


def us_up(ns: int) -> str:
    """Our own latency in µs, two decimals, rounded up (against us)."""
    return f"{math.ceil(ns / 10) / 100:.2f}"


def ms_up(ns_: int) -> str:
    """Our own latency in ms, two decimals, rounded up (against us)."""
    return f"{math.ceil(ns_ / 10_000) / 100:.2f}"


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
    p50 = sorted(pooled(R2, "inline", "packet_to_encoded", "p50"))
    p99 = sorted(pooled(R2, "inline", "packet_to_encoded", "p99"))
    assert (
        "; inline, from message start (the handler starting the message that moved the touch) "
        f"to order encoded **{min(s50)} to {max(s50)} ns p50, {s99[0]} ns p99**: in-process "
        "handler and strategy cost, not wire-to-wire. "
        "From packet received (`recv` returned the packet in the handler thread, not the "
        "packet's arrival at the machine) to order encoded, inline, same run: "
        f"p50 {us_up(p50[0])} to {us_up(p50[1])} µs, p99 {us_up(p99[0])} to {us_up(p99[1])} µs, "
        "reported, not a claim; that span adds the packet's earlier messages and the blocking "
        "sends of earlier orders from the same packet, each part's share not measured. "
        "Time the packet waited in the socket before `recv` is in neither figure, only in "
        "loopback. Kernel context:" in r
    )


def test_the_section_gives_both_clocks_with_their_starts():
    s50 = pooled(R2, "inline", "start_to_encoded", "p50")
    s99 = pooled(R2, "inline", "start_to_encoded", "p99")
    assert bullet(SECTION, "- **Inline, message start to order encoded**") == (
        "- **Inline, message start to order encoded** (the clock starts before the handler "
        f"decodes the message that moved the touch): p50 {s50[0]} and {s50[1]} ns, "
        f"p99 {s99[0]} ns. These are in-process handler and strategy cost, not wire-to-wire."
    )
    f3 = json.loads(R3.read_text())["attempts"][0]["scored"]["figures"]
    fw = [f3[g]["inline_feed_wait_p99"] for g in ("inline_first", "ring_first")]
    assert bullet(SECTION, "- **Neither clock starts at arrival**") == (
        "- **Neither clock starts at arrival**: the time a packet waited in the socket "
        "before `recv` returned is in neither figure; of this run's figures only loopback "
        "includes it. Prediction 3's feed wait also holds it (from just before the sender's "
        "`sendto` to `recv` returning): "
        f"inline p99 {ms_up(fw[0])} and {ms_up(fw[1])} ms in that run (claim 7)."
    )
    s = section(SECTION)
    assert (
        "So 481 ns is the in-process tail of the inline path from message start, not an "
        "end-to-end tail." in s
    )


def test_feed_wait_spans_sendto_to_recv():
    pred = flat((REPO / "bench/predictions/2026-12-29-itch-t2t-3.md").read_text())
    assert (
        "**feed_wait** = stamp 1 of the order's packet (the handler thread's stamp right after "
        "`recv` returned it) minus the sender thread's stamp taken just before it called "
        "`sendto` for that packet." in pred
    )
    assert "the time the packet sat in the feed socket's queue" in pred


def test_the_packet_clock_bullet_states_structure_measure_and_gap():
    inp = json.loads(R2.read_text())["attempts"][0]["result"]["input"]
    q = json.loads((REPO / "bench/results/itch-t2t-queue-model-20261229.json").read_text())
    v = q["sources"][0]["variants"][0]
    p50 = pooled(R2, "inline", "packet_to_encoded", "p50")
    p99 = pooled(R2, "inline", "packet_to_encoded", "p99")
    f2 = json.loads(R2.read_text())["attempts"][0]["scored"]["figures"]
    send = [f2[g]["send_p50"] for g in ("inline_first", "ring_first")]
    i99 = pooled(R3, "inline", "packet_to_encoded", "p99")
    c99 = pooled(R3, "ring_send", "packet_to_encoded", "p99")
    assert bullet(SECTION, "- **Inline, packet received to order encoded") == (
        "- **Inline, packet received to order encoded, reported, not a claim** (the clock "
        "starts when `recv` returned the packet in the handler thread; not when the packet "
        f"reached the machine): p50 {ns(p50[0])} and {ns(p50[1])} ns, "
        f"p99 {ns(p99[0])} and {ns(p99[1])} ns, same run. "
        "By the code's structure the span holds what the handler thread did with the packet "
        "before the message that moved the touch: the earlier messages of the packet "
        f"(the day is {ns(inp['messages'])} messages in {ns(inp['packets'])} packets) and, "
        "inline, the decision, encoding and blocking send of every earlier order from the "
        f"same packet ({ns(v['orders'])} orders a pass in {ns(v['packets_with_orders'])} "
        f"packets, at most {v['most_orders_in_a_packet']} in one, by the queue model's "
        "deterministic replay of the same day and strategy, "
        "`bench/results/itch-t2t-queue-model-20261229.json`; the inline send call's p50 is "
        f"{us_up(send[0])} and {us_up(send[1])} µs). "
        "How much each part adds is not measured by this run. "
        "Prediction 3's run does not split it either: its changed arm, with the sends on a "
        f"third thread, had this span's p99 at {us_up(c99[0])} and {us_up(c99[1])} µs against "
        f"inline's {us_up(i99[0])} and {us_up(i99[1])} µs, but that arm also moved the "
        "strategy to another core."
    )


def test_the_first_prediction_says_where_packet_received_is_stamped():
    s = section(SECTION)
    assert (
        "with rdtsc stamps from packet received (`recv` returned, in the handler thread) to "
        "order sent." in s
    )


def test_prediction_3_names_both_clocks():
    i50 = pooled(R3, "inline", "packet_to_encoded", "p50")
    i99 = pooled(R3, "inline", "packet_to_encoded", "p99")
    c50 = pooled(R3, "ring_send", "packet_to_encoded", "p50")
    c99 = pooled(R3, "ring_send", "packet_to_encoded", "p99")
    assert bullet(SECTION3, "- **Packet received to order encoded") == (
        "- **Packet received to order encoded, recorded, not a claim** (the clock starts when "
        "`recv` returned the packet in the handler thread): "
        f"inline p50 {ns(i50[0])} and {ns(i50[1])} ns, p99 {ns(i99[0])} and {ns(i99[1])} ns; "
        f"the changed arm p50 {ns(c50[0])} and {ns(c50[1])} ns, "
        f"p99 {ns(c99[0])} and {ns(c99[1])} ns. "
        "The changed arm takes both the sends and the strategy off the handler thread, so the "
        "difference is not the sends' share."
    )
    s = section(SECTION3)
    s50 = pooled(R3, "inline", "start_to_encoded", "p50")
    s99 = pooled(R3, "inline", "start_to_encoded", "p99")
    assert s50[0] == s50[1]
    assert (
        f"inline message start to order encoded p50 {s50[0]} ns, p99 {s99[0]} and {s99[1]} ns" in s
    )
