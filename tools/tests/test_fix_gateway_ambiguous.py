"""A Submit that runs out of its deadline is an unknown outcome, never a reject.

Found by the competition ladder (run 47416057004): under load the gateway's Submit to
a shard hit its 2 s deadline, the gateway sent the FIX client a reject ("shard
unavailable"), and the shard applied the order anyway. The client believed it had no
order; a client that re-sends then holds two. The gateway now answers PendingNew
(150=A, 39=A) and reports the real outcome from the shard's drop copy, and a re-sent
ClOrdID is rejected as a duplicate.

Cancels and replaces work the same way: a timed-out cancel is PendingCancel
(150=6, 39=6) and a timed-out replace PendingReplace (150=E, 39=E); the drop copy's
Cancelled/Replaced/Rejected is then reported as the Submit response would have been,
or, if the order fills completely first, an OrderCancelReject "too late" (102=0).
A second cancel or replace while one is pending is rejected with 102=3.

The shard's test hook EXCHANGE_TEST_SUBMIT_DELAY_MS applies new orders and replaces of
quantity EXCHANGE_TEST_SUBMIT_DELAY_QTY (and every cancel, with
EXCHANGE_TEST_SUBMIT_DELAY_CANCELS=1) that much later, past the gateway's
--submit-deadline-ms. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import json
import os
import subprocess
from collections import namedtuple
from pathlib import Path

import pytest
from exchange_sdk.wire import iter_events
from test_fix_gateway_shutdown import GATEWAY, SERVER, free_port, wait_port

from exchange_tools import procstop
from exchange_tools.fixclient import FixClient

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

DEADLINE_MS, DELAY_MS, SLOW_QTY = 200, 700, 7  # only qty-7 orders are slow
ACCEPTED, REJECTED, TRADE, CANCELLED, REPLACED = 0, 1, 2, 3, 4
Ev = namedtuple("Ev", "type aux reserved symbol seq id1 id2 price qty")


def start(
    tmp_path: Path, slow_cancels: bool = False
) -> tuple[subprocess.Popen, subprocess.Popen, int, Path]:
    sp, gp = free_port(), free_port()
    logdir = tmp_path / "s"
    logdir.mkdir()
    env = os.environ | {
        "EXCHANGE_TEST_SUBMIT_DELAY_MS": str(DELAY_MS),
        "EXCHANGE_TEST_SUBMIT_DELAY_QTY": str(SLOW_QTY),
        "EXCHANGE_TEST_SUBMIT_DELAY_CANCELS": "1" if slow_cancels else "0",
    }
    s = subprocess.Popen(
        [str(SERVER), "--port", str(sp), "--shard", "0", "--shards", "1", "--symbols", "2"]
        + ["--log-dir", str(logdir)],
        env=env,
        stderr=subprocess.DEVNULL,
    )
    wait_port(sp)
    gw = subprocess.Popen(
        [str(GATEWAY), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "2"]
        + ["--submit-deadline-ms", str(DEADLINE_MS)],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    wait_port(gp)
    return s, gw, gp, logdir


def stop(s: subprocess.Popen, gw: subprocess.Popen, logdir: Path) -> tuple[dict, list]:
    killed = procstop.stop([("fix_gateway", gw)], 10)
    out, _ = gw.communicate()
    killed += procstop.stop([("exchange_server", s)], 10)
    assert not killed, killed
    events = [Ev(*e) for e in iter_events((logdir / "events.bin").read_bytes())]
    return json.loads(out.strip().splitlines()[-1]), events


def reports(c: FixClient, cl: str, quiet: float = 1.5) -> list[tuple[str, str, str]]:
    """Every ExecutionReport for ClOrdID `cl` until the line is quiet: (35, 150, 39)."""
    msgs = c.inbox + c.drain(quiet)
    c.inbox = []
    return [
        (m.get(35).decode(), (m.get(150) or b"").decode(), (m.get(39) or b"").decode())
        for m in msgs
        if (m.get(11) or b"").decode() == cl
    ]


def test_a_late_order_is_pending_then_resolved_once_and_a_resend_is_a_duplicate(tmp_path):
    s, gw, gp, logdir = start(tmp_path)
    try:
        a = FixClient("127.0.0.1", gp, sender="AMBIG", timeout=5)
        a.logon(reset=True)
        a.new_order("p1", "SYM0", "1", qty=SLOW_QTY, price=100)  # rests; applied 700 ms late
        pending = a.expect("8", **{"11": "p1"})
        order_id = int(pending.get(37)) % 2**64  # the gateway prints the id as int64
        rest = reports(a, "p1")
        a.new_order("p1", "SYM0", "1", qty=1, price=101)  # the client re-sends it
        dup = a.expect("8", **{"11": "p1"})
        stats, events = stop(s, gw, logdir)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    # One PendingNew, then exactly one outcome: New. No reject of the order itself.
    assert (pending.get(150), pending.get(39)) == (b"A", b"A"), pending
    assert rest == [("8", "0", "0")], rest
    assert (dup.get(150), dup.get(103)) == (b"8", b"6"), dup  # duplicate ClOrdID
    # One order on the shard: one Accepted for its id, and nothing else was entered.
    accepted = [e for e in events if e.type == ACCEPTED]
    assert [e.id1 for e in accepted] == [order_id], accepted
    assert stats["ambiguous_submits"] == 1, stats
    assert stats["pending_resolved"] == 1 and stats["pending_unresolved"] == 0, stats


def test_a_late_aggressor_reports_its_fill_once_to_both_sides(tmp_path):
    s, gw, gp, logdir = start(tmp_path)
    try:
        maker = FixClient("127.0.0.1", gp, sender="MAKER", timeout=5)
        maker.logon(reset=True)
        maker.new_order("m1", "SYM0", "2", qty=3, price=100)  # resting sell, on time
        maker.expect("8", **{"11": "m1", "150": "0"})
        taker = FixClient("127.0.0.1", gp, sender="TAKER", timeout=5)
        taker.logon(reset=True)
        taker.new_order("t1", "SYM0", "1", qty=SLOW_QTY, price=100)  # crosses 3, rests 4
        got = reports(taker, "t1")
        made = reports(maker, "m1")
        stats, events = stop(s, gw, logdir)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    # PendingNew, New, one partial fill of 3; never a reject.
    assert got == [("8", "A", "A"), ("8", "0", "0"), ("8", "F", "1")], got
    assert made == [("8", "F", "2")], made  # the maker hears of its fill exactly once
    trades = [e for e in events if e.type == TRADE]
    assert len(trades) == 1 and trades[0].qty == 3, trades
    assert stats["ambiguous_submits"] == 1 and stats["pending_unresolved"] == 0, stats


def test_an_order_on_time_is_not_pending(tmp_path):
    s, gw, gp, logdir = start(tmp_path)
    try:
        c = FixClient("127.0.0.1", gp, sender="ONTIME", timeout=5)
        c.logon(reset=True)
        c.new_order("o1", "SYM1", "2", qty=1, price=200)
        got = reports(c, "o1")
        stats, _ = stop(s, gw, logdir)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    assert got == [("8", "0", "0")], got
    assert stats["ambiguous_submits"] == 0, stats


def app(c: FixClient, quiet: float = 1.5) -> list[tuple[str, ...]]:
    """Every ER / cancel reject until quiet: (35, 11, 41, 150, 39, 102), '' if absent."""
    msgs = c.inbox + c.drain(quiet)
    c.inbox = []
    tags = (35, 11, 41, 150, 39, 102)
    return [
        tuple((m.get(t) or b"").decode() for t in tags) for m in msgs if m.get(35) in (b"8", b"9")
    ]


def run(tmp_path, slow_cancels, body):
    """Start shard + gateway, run body(gp), stop; returns (body's result, stats, events)."""
    s, gw, gp, logdir = start(tmp_path, slow_cancels)
    try:
        out = body(gp)
        stats, events = stop(s, gw, logdir)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    return out, stats, events


def logon(gp: int, sender: str) -> FixClient:
    c = FixClient("127.0.0.1", gp, sender=sender, timeout=5)
    c.logon(reset=True)
    return c


def test_a_late_cancel_is_pending_then_cancelled_once(tmp_path):
    def body(gp):
        a = logon(gp, "LATECXL")
        a.new_order("o1", "SYM0", "1", qty=2, price=100)
        a.expect("8", **{"11": "o1", "150": "0"})
        a.cancel("c1", "o1", "SYM0", "1")  # applied 700 ms late
        pending = a.expect("8", **{"11": "c1"})
        a.cancel("c2", "o1", "SYM0", "1")  # while c1 is pending
        return pending, app(a)

    (pending, got), stats, events = run(tmp_path, True, body)
    assert (pending.get(150), pending.get(39), pending.get(41)) == (b"6", b"6", b"o1"), pending
    # c2 is refused (102=3: already pending), then c1's outcome: Cancelled, exactly once.
    assert got == [("9", "c2", "o1", "", "6", "3"), ("8", "c1", "o1", "4", "4", "")], got
    assert len([e for e in events if e.type == CANCELLED]) == 1, events
    assert stats["ambiguous_cancels"] == 1 and stats["pending_x_resolved"] == 1, stats
    assert stats["pending_x_unresolved"] == 0 and stats["pending_x_too_late"] == 0, stats
    assert stats["pending_x_refusals"] == 1, stats  # c2


def test_a_late_cancel_that_loses_to_a_fill_is_too_late(tmp_path):
    def body(gp):
        maker = logon(gp, "CXLMAKER")
        maker.new_order("m1", "SYM0", "2", qty=3, price=100)
        maker.expect("8", **{"11": "m1", "150": "0"})
        maker.cancel("mc", "m1", "SYM0", "2")  # applied 700 ms late: after the fill
        maker.expect("8", **{"11": "mc", "150": "6"})
        taker = logon(gp, "CXLTAKER")
        taker.new_order("t1", "SYM0", "1", qty=3, price=100)  # on time: fills all 3
        return app(maker), app(taker)

    (made, took), stats, events = run(tmp_path, True, body)
    # The fill, then the pending cancel's answer: too late (102=0), order filled (39=2).
    assert made == [("8", "m1", "", "F", "2", ""), ("9", "mc", "m1", "", "2", "0")], made
    assert ("8", "t1", "", "F", "2", "") in took, took
    assert [e.type for e in events].count(CANCELLED) == 0, events
    assert stats["pending_x_too_late"] == 1 and stats["pending_x_unresolved"] == 0, stats


def test_a_late_replace_is_pending_then_replaced_once(tmp_path):
    def body(gp):
        a = logon(gp, "LATEREP")
        a.new_order("o1", "SYM1", "1", qty=2, price=100)
        a.expect("8", **{"11": "o1", "150": "0"})
        a.replace("r1", "o1", "SYM1", "1", qty=SLOW_QTY, price=101)  # applied 700 ms late
        pending = a.expect("8", **{"11": "r1"})
        a.replace("r2", "o1", "SYM1", "1", qty=3, price=101)  # while r1 is pending
        # The replacement itself, while its replace is pending: a cancel or replace of
        # r1 reaching the shard first would be UnknownOrder, so the gateway refuses it.
        a.cancel("c0", "r1", "SYM1", "1")
        a.replace("r3", "r1", "SYM1", "1", qty=4, price=102)
        got = app(a)
        a.cancel("c1", "r1", "SYM1", "1")  # the replacement is a normal order afterwards
        return pending, got, app(a)

    (pending, got, cancelled), stats, events = run(tmp_path, False, body)
    assert (pending.get(150), pending.get(39), pending.get(41)) == (b"E", b"E", b"o1"), pending
    assert got == [
        ("9", "r2", "o1", "", "E", "3"),
        ("9", "c0", "r1", "", "E", "3"),
        ("9", "r3", "r1", "", "E", "3"),
        ("8", "r1", "o1", "5", "0", ""),
    ], got
    assert cancelled == [("8", "c1", "r1", "4", "4", "")], cancelled
    assert [e.type for e in events].count(REPLACED) == 1, events
    assert stats["ambiguous_replaces"] == 1 and stats["pending_x_resolved"] == 1, stats
    assert stats["pending_x_unresolved"] == 0, stats
    assert stats["pending_x_refusals"] == 3, stats  # r2, c0, r3


def test_a_late_replace_that_crosses_reports_its_fill_once_to_both_sides(tmp_path):
    def body(gp):
        maker = logon(gp, "REPMAKER")
        maker.new_order("m1", "SYM0", "2", qty=3, price=100)
        maker.expect("8", **{"11": "m1", "150": "0"})
        taker = logon(gp, "REPTAKER")
        taker.new_order("t1", "SYM0", "1", qty=2, price=99)
        taker.expect("8", **{"11": "t1", "150": "0"})
        taker.replace("t2", "t1", "SYM0", "1", qty=SLOW_QTY, price=100)  # crosses 3, rests 4
        return app(taker), app(maker)

    (took, made), stats, events = run(tmp_path, False, body)
    assert took == [
        ("8", "t2", "t1", "E", "E", ""),
        ("8", "t2", "t1", "5", "0", ""),
        ("8", "t2", "", "F", "1", ""),
    ], took
    assert made == [("8", "m1", "", "F", "2", "")], made
    trades = [e for e in events if e.type == TRADE]
    assert len(trades) == 1 and trades[0].qty == 3, trades
    assert stats["ambiguous_replaces"] == 1 and stats["pending_x_unresolved"] == 0, stats


def test_a_late_replace_the_engine_rejects_leaves_the_order_as_it_was(tmp_path):
    def body(gp):
        maker = logon(gp, "REJMAKER")
        maker.new_order("m1", "SYM0", "2", qty=10, price=100)
        maker.expect("8", **{"11": "m1", "150": "0"})
        taker = logon(gp, "REJTAKER")
        taker.new_order("t1", "SYM0", "1", qty=8, price=100)  # fills 8 of 10
        taker.expect("8", **{"11": "t1", "150": "F"})
        maker.expect("8", **{"11": "m1", "150": "F"})
        maker.replace("m2", "m1", "SYM0", "2", qty=SLOW_QTY, price=100)  # 7 <= 8 filled
        got = app(maker)
        maker.cancel("mc", "m1", "SYM0", "2")  # the original order still stands
        return got, app(maker)

    (got, cancelled), stats, events = run(tmp_path, False, body)
    assert [g[:4] for g in got] == [("8", "m2", "m1", "E"), ("9", "m2", "m1", "")], got
    assert cancelled == [("8", "mc", "m1", "4", "4", "")], cancelled
    assert [e.type for e in events].count(REPLACED) == 0, events
    assert stats["ambiguous_replaces"] == 1 and stats["pending_x_resolved"] == 1, stats
    assert stats["pending_x_unresolved"] == 0, stats


def test_a_cancel_or_replace_of_a_pending_new_order_is_refused_until_it_resolves(tmp_path):
    # Found by the verifier: a cancel sent at once reached the shard before the late
    # order, came back UnknownOrder and was reported as 39=2 (filled); the order then
    # went live. The gateway now refuses it with 39=A without sending it to the shard.
    s, gw, gp, logdir = start(tmp_path)
    try:
        a = FixClient("127.0.0.1", gp, sender="PENDCXL", timeout=5)
        a.logon(reset=True)
        a.new_order("p1", "SYM0", "1", qty=SLOW_QTY, price=100)
        a.expect("8", **{"11": "p1", "150": "A"})
        a.cancel("c1", "p1", "SYM0", "1")
        refused_cxl = a.expect("9", **{"11": "c1"})
        a.replace("r1", "p1", "SYM0", "1", qty=3, price=100)
        refused_rep = a.expect("9", **{"11": "r1"})
        a.expect("8", **{"11": "p1", "150": "0"})  # the late order's outcome
        a.cancel("c2", "p1", "SYM0", "1")  # now a normal cancel
        done = a.expect("8", **{"11": "c2"})
        stats, events = stop(s, gw, logdir)
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
    for m, to in ((refused_cxl, b"1"), (refused_rep, b"2")):
        assert (m.get(39), m.get(102), m.get(434)) == (b"A", b"99", to), m
    assert (done.get(150), done.get(39)) == (b"4", b"4"), done
    # The shard saw the order and the one cancel that was sent: no replace, no reject.
    assert [e.type for e in events] == [ACCEPTED, CANCELLED], events
    assert stats["pending_refusals"] == 2 and stats["pending_unresolved"] == 0, stats
