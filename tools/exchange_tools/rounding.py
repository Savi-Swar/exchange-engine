"""Round measured figures against the engine.

A measured figure that has to be rounded is rounded the way that is unfavourable
to the engine, so a printed number never flatters it:

- ``high``: more is better for the engine (rates, speedups, a baseline's latency):
  round down.
- ``low``: less is better (latencies, costs, CPU per order, a baseline's rate):
  round up.
- ``small``: nearer zero is better (a signed error): round away from zero.
- ``none``: not the engine's result (the network's own ping, machine load, wall
  clock, properties of the data): round to nearest, as Python's ``round`` does.

readme-check, the README block renderers and the results site all round through
this module.
"""

from __future__ import annotations

from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_UP, Decimal

DIRECTIONS = ("high", "low", "small", "none")
_MODES = {"high": ROUND_FLOOR, "low": ROUND_CEILING, "small": ROUND_UP}


def rounded(value: float, decimals: int, favourable: str) -> Decimal:
    """The value at ``decimals`` places, rounded against the engine."""
    if favourable not in DIRECTIONS:
        raise ValueError(f"favourable {favourable!r} is not one of {', '.join(DIRECTIONS)}")
    q = Decimal(1).scaleb(-decimals)
    if favourable == "none":
        return Decimal(repr(round(float(value), decimals))).quantize(q)
    # repr gives the shortest decimal that round-trips, so 0.29 is 0.29, not 0.28999...
    return Decimal(repr(float(value))).quantize(q, rounding=_MODES[favourable])


def is_exact(value: float, decimals: int) -> bool:
    """True when the value needs no rounding at ``decimals`` places."""
    return rounded(value, decimals, "high") == rounded(value, decimals, "low")


def fmt(value: float, decimals: int, favourable: str, *, grouping: bool = False) -> str:
    """The rounded value as printed: ``fmt(0.2541, 3, "low")`` is ``"0.255"``."""
    r = rounded(value, decimals, favourable)
    return f"{r:,.{decimals}f}" if grouping else f"{r:.{decimals}f}"
