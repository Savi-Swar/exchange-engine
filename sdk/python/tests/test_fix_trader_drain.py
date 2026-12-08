"""FixTrader waits out a slow gateway at the end of a session.

At 200 bots on a 4-core runner the FIX gateway answered up to ~1.2 s late. The trader
used to stop reading after one quiet second, so six traders logged out with reports
still queued and counted fewer accepted orders than the shard log (short by exactly
the orders in flight). It now reads until nothing is in flight or resting, within
FIX_DRAIN_S, and only then waits for a quiet second.
"""

from __future__ import annotations

from exchange_sdk import botproc
from exchange_sdk.fix import FixTimeout


class SlowGateway:
    """Answers each read only if the caller waits longer than `lag` seconds."""

    def __init__(self, reports: list[dict[int, bytes]], lag: float) -> None:
        self.reports, self.lag, self.waits = reports, lag, []
        self.sent: dict = {}

    def recv(self, timeout: float | None = None):
        self.waits.append(timeout)
        if not self.reports or timeout is None or timeout <= self.lag:
            raise FixTimeout("no FIX message within timeout")
        return self.reports.pop(0)


def trader(reports, lag: float) -> botproc.FixTrader:
    t = botproc.FixTrader.__new__(botproc.FixTrader)
    t.open, t.inflight = {"o1": ("SYM0", "1")}, {"n2", "x3"}
    t.sent = t.fills = t.volume = t.rejects = t.accepted = t.throttled = 0
    t.position = {}
    t.c = SlowGateway(reports, lag)
    return t


REPORTS = [
    {35: b"8", 11: b"n2", 150: b"0", 39: b"0"},  # the last new order, accepted
    {35: b"8", 11: b"x3", 41: b"o1", 150: b"4", 39: b"4"},  # the resting order's cancel
]


def test_reads_until_settled_when_the_gateway_lags_past_a_quiet_second():
    t = trader([dict(r) for r in REPORTS], lag=1.5)
    t._drain_until_settled(botproc.FIX_DRAIN_S)
    assert (t.accepted, t.inflight, t.open) == (1, set(), {})


def test_a_quiet_second_alone_missed_them():  # the old end of session, for contrast
    t = trader([dict(r) for r in REPORTS], lag=1.5)
    t._drain(1.0)
    assert (t.accepted, len(t.inflight), len(t.open)) == (0, 2, 1)


def test_gives_up_at_the_limit():
    t = trader([], lag=0)
    t._drain_until_settled(0.05)
    assert t.inflight == {"n2", "x3"}
    assert all(w <= 0.05 for w in t.c.waits)


def test_returns_at_once_when_nothing_is_pending():
    t = trader([], lag=0)
    t.inflight, t.open = set(), {}
    t._drain_until_settled(botproc.FIX_DRAIN_S)
    assert t.c.waits == []


class LogoutLate:
    """A gateway whose last reports arrive while the client waits for the Logout reply."""

    def __init__(self, late: list[dict[int, bytes]]) -> None:
        self.late, self.inbox = late, []

    def logout(self):
        self.inbox.extend(self.late)  # what FixClient.expect("5") parks on the way
        return {35: b"5"}


def test_reports_parked_while_logging_out_are_counted():
    t = trader([], lag=0)
    t.c = LogoutLate([dict(r) for r in REPORTS])
    t._logout_and_count()
    assert (t.accepted, t.inflight, t.open, t.c.inbox) == (1, set(), {}, [])
