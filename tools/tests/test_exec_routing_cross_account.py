"""Drop-copy routing when one account cancels or replaces another's order.

Written against the server's old per-order `own_` map (it passes on 5bafb78)
and kept for the build that routes from the book's per-event owners instead
(DESIGN.md 16): every event about an order goes to the order's owner, whoever
sent the message; a Cancel or Replace naming an id that is not resting goes to
nobody. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import subprocess

import grpc
import pytest
from exchange_sdk.ports import free_port
from test_exec_stream import ACCEPTED, CANCELLED, REJECTED, REPLACED, SERVER, TRADE, Sub, submit

from exchange_tools.pb import exchange_pb2_grpc as rpc
from exchange_tools.procstop import stop

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

A, B, C = 21, 22, 23


@pytest.fixture(scope="module")
def shard(tmp_path_factory):
    port = free_port()
    p = subprocess.Popen(
        [
            str(SERVER),
            "--port",
            str(port),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            "2",
            "--log-dir",
            str(tmp_path_factory.mktemp("s0")),
        ],
        stderr=subprocess.DEVNULL,
    )
    chan = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(chan).result(timeout=10)
    yield rpc.ExchangeStub(chan)
    killed = stop([("exchange_server", p)], 5)
    assert not killed, killed


@pytest.fixture
def subs(shard):
    s = {A: Sub(shard, [A]), B: Sub(shard, [B]), "all": Sub(shard, [])}
    yield s
    for v in s.values():
        v.close()


def types(evs):
    return [e.type for e in evs]


def test_another_accounts_cancel_goes_to_the_owner(shard, subs):
    submit(shard, kind=0, side=0, symbol=0, order_id=5001, account=A, price=100, qty=10)
    ev = submit(shard, kind=1, symbol=0, order_id=5001, account=B)
    assert types(ev) == [CANCELLED]
    assert types(subs[A].events(2)) == [ACCEPTED, CANCELLED]
    assert subs[B].events(1, timeout=0.5) == []


def test_another_accounts_replace_and_its_fills_go_to_the_owner(shard, subs):
    submit(shard, kind=0, side=0, symbol=1, order_id=5002, account=A, price=100, qty=10)
    ev = submit(
        shard, kind=2, symbol=1, order_id=5003, orig_order_id=5002, account=B, price=101, qty=10
    )
    assert types(ev) == [REPLACED]
    ev = submit(shard, kind=0, side=1, symbol=1, order_id=5101, account=C, price=101, qty=4)
    assert types(ev) == [ACCEPTED, TRADE]
    got = subs[A].events(3)
    assert types(got) == [ACCEPTED, REPLACED, TRADE]
    assert got[2].id1 == 5003 and got[2].qty == 4
    assert subs[B].events(1, timeout=0.5) == []

    # Rejected replaces of A's resting order (5003: 6 left, 4 filled) sent by B
    # go to A, the owner of the order they name.
    for kw in (
        dict(order_id=5004, price=0, qty=10),  # BadPrice
        dict(order_id=5002, price=101, qty=10),  # a remembered id: DuplicateOrder
        dict(order_id=5005, price=101, qty=4),  # not above the filled 4: BadReplaceQty
    ):
        ev = submit(shard, kind=2, symbol=1, orig_order_id=5003, account=B, **kw)
        assert types(ev) == [REJECTED], kw
        got = subs[A].events(1)
        assert types(got) == [REJECTED], kw
        assert subs[B].events(1, timeout=0.3) == [], kw


def test_cancel_or_replace_of_an_id_not_resting_goes_to_nobody(shard, subs):
    ev = submit(shard, kind=1, symbol=0, order_id=5999, account=B)
    assert types(ev) == [REJECTED]
    ev = submit(
        shard, kind=2, symbol=0, order_id=5997, orig_order_id=5998, account=B, price=100, qty=1
    )
    assert types(ev) == [REJECTED]
    for s in subs.values():
        assert s.events(1, timeout=0.5) == []


@pytest.fixture(scope="module")
def risky(tmp_path_factory):
    port = free_port()
    p = subprocess.Popen(
        [
            str(SERVER),
            "--port",
            str(port),
            "--shard",
            "0",
            "--shards",
            "1",
            "--symbols",
            "2",
            "--log-dir",
            str(tmp_path_factory.mktemp("r0")),
            "--max-order-qty",
            "50",
        ],
        stderr=subprocess.DEVNULL,
    )
    chan = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(chan).result(timeout=10)
    yield rpc.ExchangeStub(chan)
    killed = stop([("exchange_server", p)], 5)
    assert not killed, killed


def test_risk_rejects_route_like_book_rejects(risky):
    """A reject from the risk layer, before the book sees the message: a New's
    goes to its sender, a Replace's to the owner of the order it names."""
    s = {A: Sub(risky, [A]), B: Sub(risky, [B])}
    try:
        submit(risky, kind=0, side=0, symbol=0, order_id=6001, account=A, price=100, qty=10)
        ev = submit(
            risky,
            kind=2,
            symbol=0,
            order_id=6002,
            orig_order_id=6001,
            account=B,
            price=100,
            qty=500,
        )
        assert types(ev) == [REJECTED]
        assert types(s[A].events(2)) == [ACCEPTED, REJECTED]
        assert s[B].events(1, timeout=0.5) == []
        ev = submit(risky, kind=0, side=0, symbol=0, order_id=6003, account=B, price=100, qty=500)
        assert types(ev) == [REJECTED]
        assert types(s[B].events(1)) == [REJECTED]
        assert s[A].events(1, timeout=0.5) == []
    finally:
        for v in s.values():
            v.close()
