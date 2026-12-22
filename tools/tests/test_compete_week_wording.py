"""The README's competition row against the roadmap's target of 100M NEW orders
(Control, 2026-12-22): the met week (run 48311845440) carried 100.05M order messages but
63,402,397 new orders, so the row reads partly met with both counts from the week file."""

from __future__ import annotations

import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
WEEK = json.loads((REPO / "bench/results/week-48311845440.json").read_text())


def test_row_gives_messages_and_new_orders_and_says_partly_met():
    readme = (REPO / "README.md").read_text()
    row = next(x for x in readme.splitlines() if x.startswith("| Simulated competition week ("))
    assert "target: 100M new orders, **partly met**" in row
    assert (
        f"**{WEEK['messages'] / 1e6:.2f}M order messages, {WEEK['new_orders']:,} new orders**"
        in row
    )
    assert WEEK["new_orders"] < 100_000_000 <= WEEK["messages"]
    flat = " ".join(readme.split())
    assert (
        f"It carried {WEEK['messages']:,} order messages with no incident, of which "
        f"{WEEK['new_orders']:,} were new orders" in flat
    )
    assert "**100,050,995 messages, no incident**" not in readme
