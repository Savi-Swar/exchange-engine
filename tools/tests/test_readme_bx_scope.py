"""The book head-to-head's BX stream is not the whole BX day: it is the 24 stocks with the
most add orders (bench/predictions/2026-12-30-book-h2h.md, the bx stream), while the README
gives the whole day elsewhere as 29,156,757 messages. Every row, section, table and bullet
that reports a figure on that stream says so where it first names the BX day."""

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SCOPE = "the 24 stocks with the most add orders"
LEAD = "## Headline results"
ROWS = (
    "| **The matching core against Liquibook**: ",
    "| **The matching core against Liquibook, the rematch after the id-map change**",
    "| **The id map started small by default**",
)
SECTIONS = (
    "### The matching core against Liquibook on the BX day (2026-12-30)",
    "### The matching core against Liquibook, the rematch after the id-map change (2026-12-31)",
)
BULLETS = (
    "- **The BX day (",
    "- **Which classes carry a claim:**",
    "- **Throughput, BX day**",
)


def lines() -> list[str]:
    return (REPO / "README.md").read_text().splitlines()


def flat(text: str) -> str:
    return re.sub(r"\s+", " ", text)


def section(heading: str) -> list[str]:
    ls = lines()
    i = ls.index(heading)
    j = next(k for k in range(i + 1, len(ls)) if ls[k].startswith("#"))
    return ls[i + 1 : j]


def test_the_prediction_defines_the_stream_this_way():
    text = flat((REPO / "bench/predictions/2026-12-30-book-h2h.md").read_text())
    assert f"Nasdaq BX 2019-12-30, {SCOPE}" in text


def test_the_lead_states_the_scope_once_for_both_liquibook_sentences():
    ls = lines()
    i = ls.index(LEAD)
    intro = flat(" ".join(ls[i : next(k for k in range(i, len(ls)) if ls[k].startswith("| |"))]))
    s = intro.index("Liquibook was the faster book on the real day")
    r = intro.index("In the pre-registered rematch")
    assert SCOPE in intro[s:r]


def test_each_row_on_the_stream_states_the_scope():
    for start in ROWS:
        hits = [line for line in lines() if line.startswith(start)]
        assert len(hits) == 1, start
        first_bx = hits[0].index("BX day")
        assert SCOPE in hits[0][first_bx : first_bx + 120], start


def test_each_section_states_the_scope_beside_its_first_figures_and_above_its_table():
    for heading in SECTIONS:
        body = section(heading)
        t = next(k for k, x in enumerate(body) if x.startswith("|"))
        before = [x for x in body[:t] if x.strip()]
        above = before[-1]
        lead = flat(" ".join(before[:-1]))  # the prose before the table, not its definition line
        assert SCOPE in lead, heading
        assert above.startswith(("In the table,", "In the first table,")), heading
        assert f'"BX day" is {SCOPE}.' in above, heading


def test_each_bullet_on_the_stream_states_the_scope():
    for start in BULLETS:
        hits = [flat(x) for x in lines() if x.startswith(start)]
        assert len(hits) == 1, start
        assert SCOPE in hits[0][:160], start


ATTRIBUTION = "### Why add and match were slower than Liquibook's: the attribution (2026-12-30)"


def test_the_attribution_runs_bullet_states_the_scope():
    runs = [flat(x) for x in section(ATTRIBUTION) if x.startswith("- **Runs**:")]
    assert len(runs) == 1
    assert f"on BX ({SCOPE}) as in the scored run" in runs[0]
