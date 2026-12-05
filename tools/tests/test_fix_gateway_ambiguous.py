"""A Submit that runs out of its deadline is an unknown outcome, never a reject.

Found by the competition ladder (run 47416057004): under load the gateway's Submit to
a shard hit its 2 s deadline, the gateway sent the FIX client a reject ("shard
unavailable"), and the shard applied the order anyway. The client believed it had no
order; a client that re-sends then holds two. The gateway now answers PendingNew
(150=A, 39=A) and reports the real outcome from the shard's drop copy, and a re-sent
ClOrdID is rejected as a duplicate.

The shard's test hook EXCHANGE_TEST_SUBMIT_DELAY_MS applies new orders of quantity
EXCHANGE_TEST_SUBMIT_DELAY_QTY that much later, past the gateway's
--submit-deadline-ms. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
from collections import namedtuple
from pathlib import Path

import pytest
from exchange_sdk.wire import iter_events
from test_fix_gateway_shutdown import GATEWAY, SERVER, free_port, wait_port

from exchange_tools.fixclient import FixClient

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

DEADLINE_MS, DELAY_MS, SLOW_QTY = 200, 700, 7  # only qty-7 orders are slow
ACCEPTED, REJECTED, TRADE, CANCELLED = 0, 1, 2, 3
Ev = namedtuple("Ev", "type aux reserved symbol seq id1 id2 price qty")


def start(tmp_path: Path) -> tuple[subprocess.Popen, subprocess.Popen, int, Path]:
    sp, gp = free_port(), free_port()
    logdir = tmp_path / "s"
    logdir.mkdir()
    env = os.environ | {
        "EXCHANGE_TEST_SUBMIT_DELAY_MS": str(DELAY_MS),
        "EXCHANGE_TEST_SUBMIT_DELAY_QTY": str(SLOW_QTY),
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
    gw.send_signal(signal.SIGTERM)
    out, _ = gw.communicate(timeout=10)
    s.send_signal(signal.SIGTERM)
    s.wait(timeout=10)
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
