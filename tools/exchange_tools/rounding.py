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

Which tag a figure takes is decided by the statement it backs, rounded against that
statement:

- A baseline the engine is compared against (an earlier path, gRPC, the std::map
  book) takes the opposite tag to its metric.
- A figure a held claim or a stated conclusion rests on rounds against it, even
  when it is not the engine's own result; a signed effect that supports a held
  claim rounds toward zero.
- An echo-arm figure is the control only where the README sets it against the
  engine (matching = engine - echo, "the tail is not matching"): then its latency
  rounds down and its rate up. Where a frozen prediction scores the echo row
  itself against a bound, it is a measured row and rounds against that claim
  (latency up). Ranges that mix engine and echo runs take the engine's tags.

readme-check, the README block renderers and the results site all round through
this module.
"""

from __future__ import annotations

from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_EVEN, ROUND_UP, Context, Decimal

DIRECTIONS = ("high", "low", "small", "none")
Number = float | int | Decimal
_MODES = {"high": ROUND_FLOOR, "low": ROUND_CEILING, "small": ROUND_UP}
_FLOAT_DIGITS = Context(prec=15, rounding=ROUND_HALF_EVEN)


def exact(value: Number) -> Decimal:
    """The shortest decimal that round-trips the float, so 0.29 is 0.29, not 0.28999..."""
    return value if isinstance(value, Decimal) else Decimal(repr(float(value)))


def scaled(value: Number, scale: Number = 1.0) -> Decimal:
    """value x scale in decimal, to the 15 significant digits a float carries: 100000 x 1e-6
    is 0.1, where floats give 0.09999999999999999 (which would floor to 0.099), and
    150000 x 0.3333333333333333 is 50000, not 49999.99999999999995."""
    return (exact(value) * exact(scale)).normalize(_FLOAT_DIGITS)


def rounded(value: Number, decimals: int, favourable: str) -> Decimal:
    """The value at ``decimals`` places, rounded against the engine."""
    if favourable not in DIRECTIONS:
        raise ValueError(f"favourable {favourable!r} is not one of {', '.join(DIRECTIONS)}")
    q = Decimal(1).scaleb(-decimals)
    if favourable == "none":
        return Decimal(repr(round(float(value), decimals))).quantize(q)
    return exact(value).quantize(q, rounding=_MODES[favourable])


def is_exact(value: Number, decimals: int) -> bool:
    """True when the value needs no rounding at ``decimals`` places."""
    return rounded(value, decimals, "high") == rounded(value, decimals, "low")


def fmt(value: Number, decimals: int, favourable: str, *, grouping: bool = False) -> str:
    """The rounded value as printed: ``fmt(0.2541, 3, "low")`` is ``"0.255"``."""
    r = rounded(value, decimals, favourable)
    return f"{r:,.{decimals}f}" if grouping else f"{r:.{decimals}f}"
