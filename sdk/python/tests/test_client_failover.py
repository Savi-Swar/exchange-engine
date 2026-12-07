"""How ExchangeClient._submit moves between replicas while a group has no leader.

Fake stubs stand in for three replicas: a dead one fails without answering (no
"leader" metadata, as a refused connection does), a live follower refuses with
the leader it believes in, and the leader answers. time.sleep is recorded, not
slept."""

import grpc
import pytest

from exchange_sdk import client as client_mod
from exchange_sdk.client import ExchangeClient, retry_delay
from exchange_sdk.pb import exchange_pb2 as pb


class Rpc(grpc.RpcError):
    def __init__(self, code, md):
        self._code, self._md = code, md

    def code(self):
        return self._code

    def trailing_metadata(self):
        return self._md


class Replica:
    """state: 'dead', ('follower', hint) or 'leader'."""

    def __init__(self, name, log):
        self.name, self.log, self.state = name, log, "dead"

    def Submit(self, req, timeout):
        self.log.append(self.name)
        if self.state == "dead":
            raise Rpc(grpc.StatusCode.UNAVAILABLE, ())
        if self.state == "leader":
            return pb.OrderResponse()
        raise Rpc(grpc.StatusCode.UNAVAILABLE, (("leader", self.state[1]),))


@pytest.fixture
def group(monkeypatch):
    clock = [0.0]
    sleeps = []

    def sleep(s):
        sleeps.append(s)
        clock[0] += s

    monkeypatch.setattr(client_mod.time, "sleep", sleep)
    monkeypatch.setattr(client_mod.time, "monotonic", lambda: clock[0])
    addrs = ["a:1", "b:1", "c:1"]
    c = ExchangeClient(["|".join(addrs)], account=1, timeout=5.0)
    log = []
    reps = [Replica(a, log) for a in addrs]
    c._shard_stubs[0] = reps
    return c, reps, log, sleeps, clock


def submit(c):
    return c._submit(pb.OrderRequest(kind=1, symbol=0, order_id=1))


def test_a_hint_naming_a_replica_that_just_failed_is_not_followed(group):
    c, (a, b, cc), log, sleeps, _ = group
    # a (the old leader) is dead; b and c still name it until one of them wins.
    b.state = cc.state = ("follower", "a:1")
    wins_after = {"n": 0}
    orig = cc.Submit

    def c_submit(req, timeout):
        wins_after["n"] += 1
        if wins_after["n"] == 3:
            cc.state = "leader"
        return orig(req, timeout)

    cc.Submit = c_submit
    submit(c)
    # a once, then b and c alternate (never back to a on b's or c's hint)
    assert log == ["a:1", "b:1", "c:1", "b:1", "c:1", "b:1", "c:1"]
    assert c._leader[0] == 2


def test_a_hint_to_a_live_replica_is_followed(group):
    c, (a, b, cc), log, _, _ = group
    a.state = ("follower", "c:1")
    cc.state = "leader"
    submit(c)
    assert log == ["a:1", "c:1"] and c.redirects == 1


def test_a_failed_replica_is_tried_again_after_the_down_window(group):
    c, (a, b, cc), log, sleeps, clock = group
    # a died and came back as leader; b and c keep naming it
    b.state = cc.state = ("follower", "a:1")
    t_back = client_mod.DOWN_FOR_S + 0.05

    def a_submit(req, timeout):
        log.append("a:1")
        if clock[0] >= t_back:
            return pb.OrderResponse()
        raise Rpc(grpc.StatusCode.UNAVAILABLE, ())

    a.Submit = a_submit
    submit(c)
    assert log[-1] == "a:1" and log.count("a:1") >= 2
    # a failure just before it came back holds it off for one more window at most
    assert clock[0] < t_back + client_mod.DOWN_FOR_S + client_mod.RETRY_MAX_S


def test_retries_start_fine_and_grow_to_the_cap():
    assert retry_delay(0) == pytest.approx(0.001)
    assert retry_delay(1) == pytest.approx(0.00105)
    # 100 ms of retries take about 37 attempts, so the gap there is about 6 ms
    total, k = 0.0, 0
    while total < 0.1:
        total += retry_delay(k)
        k += 1
    assert 30 <= k <= 45 and retry_delay(k) < 0.008
    assert retry_delay(1000) == client_mod.RETRY_MAX_S
