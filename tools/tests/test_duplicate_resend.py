"""A New re-sent with the id of an order that already filled is rejected as a
duplicate, on a standalone shard and through Raft on a replicated one.

chaos48 (commit c27cddb) saw one order id accepted twice. c27cddb rejected a
reused id only while the order rested, so a client retry whose first copy had
already filled was accepted again. The engine's id history (#13) remembers
filled, cancelled and replaced-away ids; tests/id_history_test.cpp pins that at
the book. These tests pin it end to end: the standalone server's answer, the Raft
leader's, a new leader's after the old one is killed (its history comes from
applying the replicated log), and the event logs of all three replicas. A
standalone shard is not checked across a restart: it starts with an empty book
(README, "restarted shard").

Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import subprocess
import time

import grpc
import pytest
from test_replication import (
    ACCEPTED,
    DUPLICATE_ORDER,
    REJECTED,
    SERVER,
    Cluster,
    accepted_counts,
    free_port,
    not_leader_hint,
)

from exchange_tools import procstop
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

TRADE = 2  # EventType
MAKER = (1 << 48) | 7  # account 1's id layout, as the SDK builds it
TAKER = (2 << 48) | 1


def new(order_id: int, account: int, side: int) -> pb.OrderRequest:
    return pb.OrderRequest(
        kind=0, side=side, symbol=0, order_id=order_id, account=account, price=100, qty=1
    )


MAKER_BUY = new(MAKER, 1, 0)
TAKER_SELL = new(TAKER, 2, 1)


def assert_duplicate(events, order_id: int) -> None:
    assert len(events) == 1, events
    e = events[0]
    assert (e.type, e.aux, e.id1) == (REJECTED, DUPLICATE_ORDER, order_id), e


def assert_filled_pair(maker_ev, taker_ev) -> None:
    assert [e.type for e in maker_ev] == [ACCEPTED], maker_ev  # rests
    assert taker_ev[0].type == ACCEPTED, taker_ev
    assert TRADE in [e.type for e in taker_ev], taker_ev  # both sides filled


class Standalone:
    def __init__(self, log_dir):
        self.log_dir, self.port = log_dir, free_port()
        self.proc: subprocess.Popen | None = None

    def start(self):
        self.proc = subprocess.Popen(
            [
                str(SERVER),
                "--port",
                str(self.port),
                "--shard",
                "0",
                "--shards",
                "1",
                "--symbols",
                "2",
                "--log-dir",
                str(self.log_dir),
            ],
            stderr=subprocess.DEVNULL,
        )
        chan = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        grpc.channel_ready_future(chan).result(timeout=10)
        self.stub = rpc.ExchangeStub(chan)

    def submit(self, req):
        return self.stub.Submit(req, timeout=3.0).events

    def stop(self) -> list[str]:
        """Stops the server; a line for it if it needed the kill (procstop.stop)."""
        if self.proc is None:
            return []
        killed = procstop.stop([("exchange_server", self.proc)], 10)
        self.proc = None
        return killed


def test_a_filled_orders_id_resent_is_a_duplicate(tmp_path):
    s = Standalone(tmp_path)
    s.start()
    try:
        assert_filled_pair(s.submit(MAKER_BUY), s.submit(TAKER_SELL))
        assert_duplicate(s.submit(MAKER_BUY), MAKER)  # the chaos48 case: a filled maker
        assert_duplicate(s.submit(TAKER_SELL), TAKER)
    finally:
        killed = s.stop()
    assert not killed, killed


def send_following_leader(c: Cluster, req, timeout: float = 10.0):
    """Submit to whichever replica leads, following not-leader hints and retrying a
    timeout or a dropped connection with the same request. Returns the answer and
    whether an earlier attempt may have been applied."""
    end = time.time() + timeout
    i, maybe_applied, trace = 0, False, []
    while time.time() < end:
        try:
            return c.stubs[i].Submit(req, timeout=1.0).events, maybe_applied
        except grpc.RpcError as e:
            trace.append((i, e.code().name))
            hint = not_leader_hint(e)
            if hint is None:
                maybe_applied = True
            i = c.addrs.index(hint) if hint in c.addrs else (i + 1) % c.n
            time.sleep(0.005)
    raise AssertionError(f"no replica answered within {timeout}s: {trace}\n{c.diagnose()}")


def first_answer(c: Cluster, req):
    """The answer to a first send. A retry of a send that landed is itself a
    duplicate; the event-log counts at the end check that the order went in once."""
    ev, maybe_applied = send_following_leader(c, req)
    if maybe_applied and ev[0].type == REJECTED and ev[0].aux == DUPLICATE_ORDER:
        return None
    return ev


def test_a_filled_orders_id_resent_through_raft_is_a_duplicate(tmp_path):
    c = Cluster(tmp_path)
    for i in range(3):
        c.start(i)
    try:
        c.leader()
        maker_ev, taker_ev = first_answer(c, MAKER_BUY), first_answer(c, TAKER_SELL)
        if maker_ev is not None and taker_ev is not None:
            assert_filled_pair(maker_ev, taker_ev)
        assert_duplicate(send_following_leader(c, MAKER_BUY)[0], MAKER)
        assert_duplicate(send_following_leader(c, TAKER_SELL)[0], TAKER)

        c.wait_converged()
        old = c.leader()
        c.kill(old)  # a new leader's history comes from applying the replicated log
        assert_duplicate(send_following_leader(c, MAKER_BUY)[0], MAKER)
        assert_duplicate(send_following_leader(c, TAKER_SELL)[0], TAKER)
        assert c.leader() != old

        c.start(old)
        c.wait_converged()
        commits = [c.info(i).commit_index for i in range(3)]
        killed = c.stop()
        assert not killed, killed
        events = c.logs("events.bin")
        assert len(set(events)) == 1, "event logs differ across replicas\n" + c.explain(commits)
        accepted = accepted_counts(events[0])
        assert accepted.get(MAKER) == 1 and accepted.get(TAKER) == 1, accepted
        assert accepted_counts(events[0], TRADE), "the pair never traded"
        dups = accepted_counts(events[0], REJECTED)
        assert dups.get(MAKER, 0) >= 2 and dups.get(TAKER, 0) >= 2, dups
    finally:
        killed = c.stop()
    assert not killed, killed
