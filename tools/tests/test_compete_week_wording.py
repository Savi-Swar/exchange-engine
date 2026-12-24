"""The README's competition week against the roadmap's target of 100M NEW orders
(Control, 2026-12-22). The first met week (run 48311845440) carried 100.05M order
messages but 63,402,397 new orders, so it reads as history with both counts from its
week file. The headline row now reports the 100M-New-order week (run 51413915693),
pinned in test_compete_100m_result.py."""

from __future__ import annotations

import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
WEEK = json.loads((REPO / "bench/results/week-48311845440.json").read_text())


def test_the_earlier_week_stays_as_history_with_both_counts():
    readme = (REPO / "README.md").read_text()
    row = next(x for x in readme.splitlines() if x.startswith("| Simulated competition week ("))
    assert "48311845440" not in row and "partly met" not in row
    assert WEEK["new_orders"] < 100_000_000 <= WEEK["messages"]
    flat = " ".join(readme.split())
    assert ("Before the two-part days, the full week (run `48311845440` on main `5b51cfc`,") in flat
    assert (
        f"It carried {WEEK['messages']:,} order messages with no incident, of which "
        f"{WEEK['new_orders']:,} were new orders" in flat
    )
    assert "**100,050,995 messages, no incident**" not in readme
