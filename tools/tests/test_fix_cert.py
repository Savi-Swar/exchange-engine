"""FIX 4.4 gateway certification against the simplefix reference client.

Starts one shard and one gateway, then runs the scenarios a counterparty's
onboarding checklist would: session layer (logon, heartbeat, test request,
sequence gap and resend, too-low sequence, logout) and order layer (ack, fill on
both sides, partial fill, cancel, replace keeping cumulative quantity, IOC
remainder, market order, rejects with reasons, cancel rejects).

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time
from pathlib import Path

import pytest
from exchange_sdk.ports import free_port

from exchange_tools.fixclient import FixClient, FixTimeout, fields
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
GATEWAY = BUILD / "src" / "server" / "fix_gateway"

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)


def wait_port(port: int, timeout: float = 10) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} never opened")


@pytest.fixture(scope="module")
def venue(tmp_path_factory):
    logdir = tmp_path_factory.mktemp("shard0")
    sp, gp = free_port(), free_port()
    shard = subprocess.Popen(
        [
            str(SERVER),
            "--port",
            str(sp),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            "4",
            "--log-dir",
            str(logdir),
        ],
        stderr=subprocess.DEVNULL,
    )
    wait_port(sp)
    gw = subprocess.Popen(
        [str(GATEWAY), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "4"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    wait_port(gp)
    yield {"fix_port": gp, "grpc_port": sp, "logdir": logdir}
    killed = stop([("fix_gateway", gw)], 5)
    out, err = gw.communicate()
    killed += stop([("exchange_server", shard)], 5)
    assert not killed, (killed, err)
    stats = json.loads(out.strip().splitlines()[-1])
    assert stats["rpc_errors"] == 0, err
    # Every order the gateway forwarded is in the shard's log and replays identically.
    replay = BUILD / "src" / "replay" / "replay"
    if replay.is_file():
        rep = subprocess.run(
            [
                str(replay),
                str(logdir / "input.bin"),
                "--symbols",
                "4",
                "--out",
                str(logdir / "re.bin"),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        assert (logdir / "re.bin").read_bytes() == (logdir / "events.bin").read_bytes(), rep.stdout


_counter = [0]


def client(venue, sender: str = "BOT1", **kw) -> FixClient:
    c = FixClient("127.0.0.1", venue["fix_port"], sender=sender, **kw)
    c.logon(reset=True)
    return c


def cid() -> str:
    _counter[0] += 1
    return f"c{_counter[0]}"


# ---- session layer -------------------------------------------------------


def test_logon_echoes_heartbeat_and_sequence(venue):
    c = FixClient("127.0.0.1", venue["fix_port"], sender="LOGON1", heartbeat=7)
    lg = c.logon(reset=True)
    f = fields(lg)
    assert f[108] == "7" and f[49] == "EXCHANGE" and f[56] == "LOGON1" and f[34] == "1"
    assert f[141] == "Y"
    c.logout()
    c.close()


def test_first_message_not_logon_is_dropped(venue):
    c = FixClient("127.0.0.1", venue["fix_port"], sender="RUDE")
    c.send("0", [])
    m = c.recv()
    assert fields(m)[35] == "5"  # Logout
    with pytest.raises((ConnectionError, FixTimeout)):
        c.recv(1.0)
    c.close()


def test_test_request_is_answered_with_matching_id(venue):
    c = client(venue, sender="TR1")
    c.send("1", [(112, "ping-42")])
    hb = c.expect("0")
    assert fields(hb)[112] == "ping-42"
    c.logout()
    c.close()


def test_gateway_sends_heartbeats_and_test_request_when_idle(venue):
    c = client(venue, sender="IDLE1", heartbeat=1)
    c.auto_admin = False
    seen = {fields(m)[35] for m in [c.recv(3.0) for _ in range(2)]}
    assert "0" in seen or "1" in seen
    # Answer the pending TestRequest (if any) so the session survives.
    c.auto_admin = True
    c.logout()
    c.close()


def test_sequence_gap_triggers_resend_request_and_recovers(venue):
    c = client(venue, sender="GAP1")
    skipped = c.seq  # we will skip this number and the next
    o = cid()
    order = [(11, o), (55, "SYM0"), (54, "1"), (38, 5), (40, "2"), (44, 90), (59, "1")]
    c.send("D", order, seq=skipped + 2)  # arrives with a gap of 2
    rr = fields(c.expect("2"))
    assert rr[7] == str(skipped) and rr[16] == "0"
    # Gap-fill the two skipped numbers, then resend the order as PossDup.
    c.send("4", [(123, "Y"), (36, skipped + 2)], seq=skipped, poss_dup=True)
    c.send("D", order, seq=skipped + 2, poss_dup=True)
    c.seq = skipped + 3
    er = fields(c.expect("8"))
    assert er[150] == "0" and er[11] == o
    c.cancel(cid(), o, "SYM0", "1")
    assert fields(c.expect("8"))[150] == "4"
    c.logout()
    c.close()


def test_sequence_too_low_is_fatal(venue):
    c = client(venue, sender="LOW1")
    c.send("0", [], seq=1)  # already used by Logon
    m = c.recv()
    assert fields(m)[35] == "5" and "too low" in fields(m)[58]
    c.close()


def test_resend_request_replays_execution_reports_with_possdup(venue):
    c = client(venue, sender="RS1")
    o = cid()
    c.new_order(o, "SYM1", "1", qty=3, price=80)
    first = fields(c.expect("8"))
    c.send("2", [(7, 1), (16, 0)])
    gap = fields(c.recv())  # SequenceReset-GapFill covering the Logon
    assert gap[35] == "4" and gap[123] == "Y" and gap[43] == "Y" and gap[34] == "1"
    dup = fields(c.recv())
    assert dup[35] == "8" and dup[43] == "Y" and dup[11] == o and dup[34] == first[34]
    assert dup[122] == first[52]
    c.logout()
    c.close()


def test_logout_handshake(venue):
    c = client(venue, sender="BYE1")
    lo = c.logout()
    assert lo is not None and fields(lo)[35] == "5"
    c.close()


# ---- order layer ---------------------------------------------------------


def test_limit_order_ack(venue):
    c = client(venue, sender="ACK1")
    o = cid()
    c.new_order(o, "SYM2", "2", qty=10, price=120)
    f = fields(c.expect("8"))
    assert f[150] == "0" and f[39] == "0" and f[11] == o and f[151] == "10" and f[14] == "0"
    assert f[55] == "SYM2" and f[54] == "2" and f[44] == "120" and f[40] == "2"
    assert f[37] != "NONE"
    c.logout()
    c.close()


def test_fill_reports_both_sides_partial_then_full(venue):
    maker = client(venue, sender="MAKER")
    taker = client(venue, sender="TAKER")
    m = cid()
    maker.new_order(m, "SYM3", "1", qty=10, price=100)
    assert fields(maker.expect("8"))[150] == "0"
    t1 = cid()
    taker.new_order(t1, "SYM3", "2", qty=4, price=100)
    tf = fields(taker.expect("8", **{"150": "F"}))
    assert tf[39] == "2" and tf[32] == "4" and tf[31] == "100" and tf[14] == "4" and tf[151] == "0"
    mf = fields(maker.expect("8", **{"150": "F"}))
    assert mf[39] == "1" and mf[32] == "4" and mf[14] == "4" and mf[151] == "6" and mf[11] == m
    t2 = cid()
    taker.new_order(t2, "SYM3", "2", qty=6, price=99)  # crosses at maker price 100
    tf2 = fields(taker.expect("8", **{"150": "F"}))
    assert tf2[31] == "100" and tf2[39] == "2" and tf2[6] == "100.0000"
    mf2 = fields(maker.expect("8", **{"150": "F"}))
    assert mf2[39] == "2" and mf2[14] == "10" and mf2[151] == "0"
    maker.logout()
    taker.logout()
    maker.close()
    taker.close()


def test_taker_sees_new_then_fills_then_ioc_cancel(venue):
    maker = client(venue, sender="MK2")
    taker = client(venue, sender="TK2")
    maker.new_order(cid(), "SYM0", "2", qty=5, price=200)
    maker.expect("8")
    o = cid()
    taker.new_order(o, "SYM0", "1", qty=8, price=200, tif="3")
    new = fields(taker.expect("8"))
    assert new[150] == "0"
    fill = fields(taker.expect("8"))
    assert fill[150] == "F" and fill[32] == "5" and fill[39] == "1"
    cx = fields(taker.expect("8"))
    assert cx[150] == "4" and cx[39] == "4" and cx[14] == "5" and cx[151] == "0"
    assert "IOC" in cx[58]
    maker.logout()
    taker.logout()
    maker.close()
    taker.close()


def test_market_order_sweeps_and_reports_avg_price(venue):
    maker = client(venue, sender="MK3")
    taker = client(venue, sender="TK3")
    maker.new_order(cid(), "SYM1", "2", qty=2, price=300)
    maker.expect("8")
    maker.new_order(cid(), "SYM1", "2", qty=2, price=310)
    maker.expect("8")
    taker.new_order(cid(), "SYM1", "1", qty=4)  # market
    fills = [fields(taker.expect("8", **{"150": "F"})) for _ in range(2)]
    assert [f[31] for f in fills] == ["300", "310"]
    assert fills[-1][6] == "305.0000" and fills[-1][39] == "2" and fills[-1][40] == "1"
    maker.logout()
    taker.logout()
    maker.close()
    taker.close()


def test_cancel_resting_order(venue):
    c = client(venue, sender="CX1")
    o = cid()
    c.new_order(o, "SYM2", "1", qty=7, price=50)
    c.expect("8")
    k = cid()
    c.cancel(k, o, "SYM2", "1")
    f = fields(c.expect("8"))
    assert f[150] == "4" and f[39] == "4" and f[11] == k and f[41] == o and f[151] == "0"
    # Second cancel: the order is gone.
    c.cancel(cid(), o, "SYM2", "1")
    r = fields(c.expect("9"))
    assert r[434] == "1" and r[102] == "1" and r[41] == o
    c.logout()
    c.close()


def test_replace_price_and_qty_keeps_cumqty(venue):
    maker = client(venue, sender="MK4")
    taker = client(venue, sender="TK4")
    o = cid()
    maker.new_order(o, "SYM3", "1", qty=10, price=60)
    maker.expect("8")
    taker.new_order(cid(), "SYM3", "2", qty=3, price=60)
    taker.expect("8", **{"150": "F"})
    maker.expect("8", **{"150": "F"})
    r = cid()
    maker.replace(r, o, "SYM3", "1", qty=12, price=61)
    f = fields(maker.expect("8"))
    assert f[150] == "5" and f[39] == "1" and f[11] == r and f[41] == o
    assert f[38] == "12" and f[44] == "61" and f[14] == "3" and f[151] == "9"
    # Replace below filled quantity is rejected with a cancel reject.
    maker.replace(cid(), r, "SYM3", "1", qty=2, price=61)
    rj = fields(maker.expect("9"))
    assert rj[434] == "2" and rj[41] == r and "filled" in rj[58]
    # Replace of an unknown order.
    maker.replace(cid(), "nope", "SYM3", "1", qty=2, price=61)
    rj2 = fields(maker.expect("9"))
    assert rj2[434] == "2" and rj2[102] == "1"
    maker.cancel(cid(), r, "SYM3", "1")
    assert fields(maker.expect("8"))[150] == "4"
    maker.logout()
    taker.logout()
    maker.close()
    taker.close()


def test_replace_that_crosses_fills(venue):
    maker = client(venue, sender="MK5")
    taker = client(venue, sender="TK5")
    taker.new_order(cid(), "SYM0", "2", qty=4, price=500)
    taker.expect("8")
    o = cid()
    maker.new_order(o, "SYM0", "1", qty=4, price=400)
    maker.expect("8")
    r = cid()
    maker.replace(r, o, "SYM0", "1", qty=4, price=500)
    rep = fields(maker.expect("8"))
    assert rep[150] == "5"
    fill = fields(maker.expect("8"))
    assert fill[150] == "F" and fill[11] == r and fill[39] == "2" and fill[31] == "500"
    assert fields(taker.expect("8", **{"150": "F"}))[39] == "2"
    maker.logout()
    taker.logout()
    maker.close()
    taker.close()


@pytest.mark.parametrize(
    "fields_in, reason, text",
    [
        ([(55, "SYM9"), (54, "1"), (38, 1), (40, "2"), (44, 10)], "1", "unknown symbol"),
        ([(55, "SYM0"), (54, "7"), (38, 1), (40, "2"), (44, 10)], "99", "Side"),
        ([(55, "SYM0"), (54, "1"), (38, 0), (40, "2"), (44, 10)], "99", "OrderQty"),
        ([(55, "SYM0"), (54, "1"), (38, 1), (40, "2")], "99", "Price"),
        ([(55, "SYM0"), (54, "1"), (38, 1), (40, "2"), (44, 10), (59, "6")], "99", "TimeInForce"),
        ([(55, "SYM0"), (54, "1"), (38, 1), (40, "2"), (44, 1 << 20)], "3", "band"),
    ],
)
def test_new_order_rejects(venue, fields_in, reason, text):
    c = client(venue, sender="RJ" + text[:3].upper())
    o = cid()
    c.send("D", [(11, o), *fields_in, (60, "20260101-00:00:00.000")])
    f = fields(c.expect("8"))
    assert f[150] == "8" and f[39] == "8" and f[11] == o and f[103] == reason and text in f[58]
    assert f[37] == "NONE"
    c.logout()
    c.close()


def test_duplicate_clordid_rejected(venue):
    c = client(venue, sender="DUP1")
    o = cid()
    c.new_order(o, "SYM1", "1", qty=1, price=10)
    c.expect("8")
    c.new_order(o, "SYM1", "1", qty=1, price=10)
    f = fields(c.expect("8"))
    assert f[150] == "8" and f[103] == "6"
    c.cancel(cid(), o, "SYM1", "1")
    c.expect("8")
    c.logout()
    c.close()


def test_unsupported_message_gets_business_reject(venue):
    c = client(venue, sender="BIZ1")
    c.send("V", [(262, "req1")])  # MarketDataRequest is not served over FIX
    f = fields(c.expect("j"))
    assert f[372] == "V" and f[380] == "3"
    c.logout()
    c.close()


def test_self_trade_prevention_cancels_resting(venue):
    c = client(venue, sender="STP1")
    a = cid()
    c.new_order(a, "SYM2", "1", qty=5, price=70)
    c.expect("8")
    b = cid()
    c.new_order(b, "SYM2", "2", qty=5, price=70)
    msgs = [fields(c.expect("8")) for _ in range(2)]  # b accepted, a cancelled; b rests
    kinds = {(m[11], m[150]) for m in msgs}
    assert kinds == {(b, "0"), (a, "4")}
    stp = [m for m in msgs if m[11] == a][0]
    assert "self-trade" in stp[58]
    c.cancel(cid(), b, "SYM2", "2")
    c.expect("8")
    c.logout()
    c.close()


def test_comp_id_of_the_form_a_number_trades_as_that_account(venue):
    # The simulated competition runs FIX bots next to gRPC bots and ranks them from
    # the shard log, so it must know which account a FIX session trades as. A
    # SenderCompID "A<n>" (n in 1..65279) is account n; other CompIDs are allocated.
    # Checked live: account 4242's drop copy must carry the FIX order's events.
    import queue
    import threading

    from exchange_sdk.client import ExchangeClient, Heartbeat

    dc = ExchangeClient([f"127.0.0.1:{venue['grpc_port']}"], account=4242)
    got: queue.Queue = queue.Queue()
    holder: list = []

    def listen():
        try:
            for e in dc.executions(cancel_holder=holder, heartbeats=True):
                got.put(e)
        except Exception:  # noqa: BLE001  cancelled at the end
            pass

    threading.Thread(target=listen, daemon=True).start()
    first = got.get(timeout=5)  # subscribed once a heartbeat arrives
    assert isinstance(first, Heartbeat)
    c = client(venue, sender="A4242")
    c.new_order(cid(), "SYM3", "1", qty=2, price=55)
    c.expect("8")
    deadline = time.monotonic() + 5
    seen = []
    while time.monotonic() < deadline:
        try:
            e = got.get(timeout=0.5)
        except queue.Empty:
            continue
        if not isinstance(e, Heartbeat):
            seen.append(e)
            break
    for call in holder:
        call.cancel()
    c.logout()
    c.close()
    assert seen and seen[0].symbol == 3 and seen[0].price == 55


def test_resting_fix_order_filled_by_a_grpc_client_gets_a_fill_report(venue):
    # Found by the simulated competition: the gateway only saw events from its own
    # Submit calls, so a FIX order resting on the book that a gRPC client traded
    # against filled without the FIX session ever hearing of it. The gateway now
    # also reads each shard's execution stream for fills on its resting orders.
    from exchange_sdk.client import BUY, IOC, ExchangeClient

    c = client(venue, sender="A4300")
    rest = cid()
    c.new_order(rest, "SYM1", "2", qty=4, price=88)  # sell 4 @ 88, rests
    c.expect("8", **{"39": "0"})
    taker = ExchangeClient([f"127.0.0.1:{venue['grpc_port']}"], account=4301)
    taker.new(1, BUY, 3, 88, IOC)  # buys 3 of them over gRPC
    fill = fields(c.expect("8", timeout=3, **{"150": "F"}))
    assert fill[11] == rest and fill[32] == "3" and fill[31] == "88" and fill[39] == "1"
    taker.new(1, BUY, 1, 88, IOC)
    done = fields(c.expect("8", timeout=3, **{"150": "F"}))
    assert done[32] == "1" and done[39] == "2"
    c.logout()
    c.close()
