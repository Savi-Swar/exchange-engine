"""SubscribeExecutions (drop copy): fills on resting orders reach their owner.

Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import os
import queue
import subprocess
import threading
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

ACCEPTED, REJECTED, TRADE, CANCELLED, REPLACED, STATUS = 0, 1, 2, 3, 4, 5
RESTING, DONE, FENCED = 0, 1, 2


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


class Sub:
    def __init__(self, stub, accounts):
        self.q: queue.Queue = queue.Queue()
        self.call = stub.SubscribeExecutions(pb.ExecutionRequest(accounts=accounts))
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()
        time.sleep(0.3)  # registered before orders flow

    def _run(self):
        try:
            for batch in self.call:
                for e in batch.events:
                    self.q.put(e)
        except grpc.RpcError:
            pass

    def events(self, n, timeout=3.0):
        out = []
        end = time.time() + timeout
        while len(out) < n and time.time() < end:
            try:
                out.append(self.q.get(timeout=max(0.01, end - time.time())))
            except queue.Empty:
                break
        return out

    def close(self):
        self.call.cancel()


def submit(stub, **kw):
    return stub.Submit(pb.OrderRequest(**kw)).events


def test_resting_owner_gets_fill_and_only_its_events(shard):
    a7, a8 = Sub(shard, [7]), Sub(shard, [8])
    try:
        ev = submit(shard, kind=0, side=0, symbol=0, order_id=1001, account=7, price=100, qty=10)
        assert ev[0].type == ACCEPTED
        # Account 8 aggresses; the fill must reach account 7 via the stream.
        ev = submit(shard, kind=0, side=1, symbol=0, order_id=2001, account=8, price=100, qty=4)
        assert [e.type for e in ev] == [ACCEPTED, TRADE]
        got7 = a7.events(2)
        assert [e.type for e in got7] == [ACCEPTED, TRADE]
        assert got7[1].id1 == 1001 and got7[1].id2 == 2001 and got7[1].qty == 4
        got8 = a8.events(2)
        assert [e.type for e in got8] == [ACCEPTED, TRADE]
        assert got8[0].id1 == 2001
        # Cancel the remainder: only 7 hears about it.
        ev = submit(shard, kind=1, symbol=0, order_id=1001)
        assert ev[0].type == CANCELLED and ev[0].qty == 6
        assert [e.type for e in a7.events(1)] == [CANCELLED]
        assert a8.events(1, timeout=0.5) == []
    finally:
        a7.close()
        a8.close()


def test_replace_keeps_ownership_and_all_accounts_filter(shard):
    a9, everyone = Sub(shard, [9]), Sub(shard, [])
    try:
        submit(shard, kind=0, side=0, symbol=1, order_id=3001, account=9, price=50, qty=5)
        submit(shard, kind=2, symbol=1, order_id=3002, orig_order_id=3001, price=51, qty=8)
        submit(shard, kind=0, side=1, symbol=1, order_id=4001, account=10, price=51, qty=8)
        got = a9.events(3)
        assert [e.type for e in got] == [ACCEPTED, REPLACED, TRADE]
        assert got[2].id1 == 3002 and got[2].qty == 8
        # Rejected cancel of an unknown id is attributed to nobody but the caller.
        ev = submit(shard, kind=1, symbol=1, order_id=999)
        assert ev[0].type == REJECTED
        assert a9.events(1, timeout=0.5) == []
        # The all-accounts subscriber sees every attributed event, not the orphan reject.
        assert [e.type for e in everyone.events(4)] == [ACCEPTED, REPLACED, ACCEPTED, TRADE]
        assert everyone.events(1, timeout=0.5) == []
    finally:
        a9.close()
        everyone.close()


def test_status_answers_the_caller_only_and_fences_a_late_new(shard):
    """DESIGN.md 14.3: Status goes through the shard like an order; the answer is
    in the caller's Submit response and never on the drop copy."""
    everyone = Sub(shard, [])
    try:
        submit(shard, kind=0, side=0, symbol=0, order_id=5001, account=11, price=40, qty=3)
        (ev,) = submit(shard, kind=3, symbol=0, order_id=5001)
        assert (ev.type, ev.aux, ev.qty, ev.price) == (STATUS, RESTING, 3, 40)
        submit(shard, kind=1, symbol=0, order_id=5001)
        assert submit(shard, kind=3, symbol=0, order_id=5001)[0].aux == DONE
        (ev,) = submit(shard, kind=3, symbol=0, order_id=5002)
        assert (ev.type, ev.aux, ev.id2) == (STATUS, FENCED, 0)
        # The fenced id's late original is a duplicate (reason 2), and so is a reused one.
        for oid in (5002, 5001):
            (rej,) = submit(
                shard, kind=0, side=0, symbol=0, order_id=oid, account=11, price=40, qty=1
            )
            assert (rej.type, rej.aux) == (REJECTED, 2)
        got = everyone.events(8, timeout=1.0)
        assert STATUS not in [e.type for e in got]
        assert [e.type for e in got] == [ACCEPTED, CANCELLED, REJECTED, REJECTED]
    finally:
        everyone.close()


def _start(args: list[str], tmp_path: Path) -> subprocess.Popen:
    tmp_path.mkdir(parents=True, exist_ok=True)
    return subprocess.Popen(
        [str(SERVER), "--port", str(free_port()), "--log-dir", str(tmp_path), *args],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_startup_refuses_a_history_shorter_than_the_retry_window(tmp_path):
    """DESIGN.md 14.2: an --id-history that would forget an id before a retry of it
    could arrive (N < peak New rate x retry window) is refused at startup, with
    the size that would do. The same N starts once the declared rate allows it."""
    p = _start(["--id-history", "11999"], tmp_path)  # defaults: 2,000/s x 6 s = 12,000
    _, err = p.communicate(timeout=10)
    assert p.returncode == 2, err
    assert "--id-history 11999" in err and "use --id-history >= 12000" in err, err
    # Bounds on the inputs (a day, 1e9/s), and a window no N up to 2^30 can cover.
    for bad in (
        ["--retry-window-ms", "0"],
        ["--retry-window-ms", "86400001"],
        ["--peak-new-rate", "0"],
        ["--peak-new-rate", "1000000001"],
    ):
        q = _start(bad, tmp_path)
        q.communicate(timeout=10)
        assert q.returncode == 2, bad
    q = _start(["--peak-new-rate", "1000000000", "--retry-window-ms", "86400000"], tmp_path)
    _, err = q.communicate(timeout=10)
    assert q.returncode == 2 and "no history size covers that window" in err, err
    p = _start(["--id-history", "12000"], tmp_path / "a")  # exactly the minimum
    p2 = _start(["--id-history", "11999", "--peak-new-rate", "1000"], tmp_path / "b")
    try:
        time.sleep(1.0)
        assert p.poll() is None and p2.poll() is None, (p.returncode, p2.returncode)
    finally:
        killed = stop([("exchange_server a", p), ("exchange_server b", p2)], 10)
    assert not killed, killed
