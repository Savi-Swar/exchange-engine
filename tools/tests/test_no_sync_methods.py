"""The server registers no sync gRPC method, and an order client with no subscriber
does not stall.

With SubscribeMarketData on the callback API and the other methods sync (main from
PR 84 to this change), gRPC 1.51 left a sync reply waiting ~90 ms about once a
second whenever no callback stream was active: 9 of 1,000 Submits at 100/s, from
the Python SDK and the C++ client alike, on an unreplicated shard; 14 to 18 Submits
over 20 ms on a replicated one (bench/predictions/2026-12-11-no-sync-grpc.md).
Every method now runs on the callback API; serve() refuses a service with a sync
method, and on Linux the server has no sync-server thread at all.

Each kind of shard runs: the Python SDK at 100 orders/s for 5 s with no market-data
or drop-copy subscriber, and no Submit may take more than 20 ms in at least one of up
to 4 such rounds. The stall came about once a second, so it puts Submits over 20 ms in
every round. A loaded Mac puts them in some rounds, not every round: 1 to 87 Submits
over 20 ms in a failing round, most of them 20 to 34 ms, while most rounds stay clean
(tools/tests/evidence/flakes.md, tools/tests/evidence/nosync_stall_rounds.json).

Detection limit: the test catches a stall present in every round, as the gRPC 1.51
stall was (about once a second for as long as the server ran). It misses a stall that
clears in any one of the 4 rounds: a 90 ms stall once a second in the first round only
passed. The old single-round test failed on the first Submit over 20 ms.
test_a_90_ms_stall_in_every_round_fails_the_check runs the check itself against a
90 ms stall once a second (the server's EXCHANGE_TEST_SUBMIT_DELAY_* hook on every
100th order); test_a_round_detects_an_injected_stall runs one round with a 30 ms one.
Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk import ExchangeClient
from exchange_sdk.client import BUY, SELL
from exchange_sdk.ports import free_port

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

RATE = 100  # orders/s
ORDERS = 500  # 5 s; the stall came about once a second
LIMIT_US = 20_000
ROUNDS = 4  # the test passes at the first round with no Submit over LIMIT_US


class Shard:
    """One unreplicated shard, or three replicas of one; `target` is the SDK's."""

    def __init__(self, root: Path, replicated: bool):
        n = 3 if replicated else 1
        self.ports = [free_port() for _ in range(n)]
        addrs = [f"127.0.0.1:{p}" for p in self.ports]
        self.target = "|".join(addrs)
        self.procs = []
        for i, port in enumerate(self.ports):
            d = root / f"r{i}"
            d.mkdir(parents=True)
            extra = ["--replicas", ",".join(addrs), "--replica-id", str(i)] if replicated else []
            self.procs.append(
                subprocess.Popen(
                    [str(SERVER), "--port", str(port), "--symbols", "2", "--log-dir", str(d)]
                    + extra,
                    stderr=(d / "stderr.log").open("wb"),
                )
            )
        self.root = root

    def stderr(self) -> str:
        return "\n".join(
            (self.root / f"r{i}" / "stderr.log").read_text(errors="replace")[-1500:]
            for i in range(len(self.procs))
        )

    def close(self) -> None:
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            p.wait(timeout=15)


@pytest.fixture(params=["unreplicated", "replicated"])
def shard(request, tmp_path):
    s = Shard(tmp_path, request.param == "replicated")
    yield s
    s.close()
    for p in s.procs:
        assert p.returncode in (0, -15), s.stderr()


def ready_client(shard: Shard) -> ExchangeClient:
    """An SDK client whose first order was accepted (the replicas elected a leader)."""
    c = ExchangeClient([shard.target], account=7, timeout=5.0)
    end = time.monotonic() + 15
    while True:
        try:
            c.new(symbol=0, side=BUY, qty=1, price=90)
            return c
        except Exception:
            assert time.monotonic() < end, f"no order accepted\n{shard.stderr()}"
            time.sleep(0.1)


def paced_round(c: ExchangeClient, slow_qty: int = 0) -> list[tuple[int, int]]:
    """ORDERS Submits at RATE; returns (index, us) of each one over LIMIT_US. With
    slow_qty, every 100th order (one a second) has that qty, for the delay hook."""
    took = []
    t0 = time.perf_counter()
    for i in range(ORDERS):
        due = t0 + i / RATE
        while (now := time.perf_counter()) < due:
            time.sleep(due - now)
        a = time.perf_counter()
        qty = slow_qty if slow_qty and i % 100 == 50 else 1
        c.new(symbol=0, side=BUY if i % 2 else SELL, qty=qty, price=100)
        took.append((time.perf_counter() - a) * 1e6)
    return [(i, round(us)) for i, us in enumerate(took) if us > LIMIT_US]


def rounds_until_clean(c: ExchangeClient, slow_qty: int = 0) -> list[list[tuple[int, int]]]:
    """Paced rounds until one has no Submit over LIMIT_US, at most ROUNDS."""
    rounds = []
    while len(rounds) < ROUNDS and (not rounds or rounds[-1]):
        rounds.append(paced_round(c, slow_qty))
    return rounds


def check_no_stall(rounds: list[list[tuple[int, int]]]) -> None:
    assert not rounds[-1], f"every one of {ROUNDS} rounds of {ORDERS} had a Submit over " + (
        f"{LIMIT_US} us: " + "; ".join(f"{len(r)} slow, first {r[:5]}" for r in rounds)
    )


def test_paced_submits_do_not_stall_with_no_subscriber(shard):
    c = ready_client(shard)
    rounds = rounds_until_clean(c)
    c.close()
    check_no_stall(rounds)


def stalled_shard(tmp_path, monkeypatch, ms: int) -> Shard:
    """An unreplicated shard whose qty-7 orders are applied `ms` late (test hook)."""
    monkeypatch.setenv("EXCHANGE_TEST_SUBMIT_DELAY_MS", str(ms))
    monkeypatch.setenv("EXCHANGE_TEST_SUBMIT_DELAY_QTY", "7")
    return Shard(tmp_path, replicated=False)


def test_a_90_ms_stall_in_every_round_fails_the_check(tmp_path, monkeypatch):
    """The stall the test guards against, once a second in every round: all ROUNDS
    rounds see it and check_no_stall fails (about 20 s)."""
    s = stalled_shard(tmp_path, monkeypatch, 90)
    try:
        c = ready_client(s)
        rounds = rounds_until_clean(c, slow_qty=7)
        c.close()
    finally:
        s.close()
    assert len(rounds) == ROUNDS, rounds
    for r in rounds:
        assert [i for i, _ in r if i % 100 == 50] == [50, 150, 250, 350, 450], r
    with pytest.raises(AssertionError, match=f"every one of {ROUNDS} rounds"):
        check_no_stall(rounds)


def test_a_round_detects_an_injected_stall(tmp_path, monkeypatch):
    """One round on an unreplicated shard with a 30 ms stall once a second (the
    server's EXCHANGE_TEST_SUBMIT_DELAY_* hook): every stalled Submit is over LIMIT_US."""
    s = stalled_shard(tmp_path, monkeypatch, 30)
    try:
        c = ready_client(s)
        slow = paced_round(c, slow_qty=7)
        c.close()
    finally:
        s.close()
    assert [i for i, _ in slow if i % 100 == 50] == [50, 150, 250, 350, 450], slow


def _stub(shard: Shard, i: int = 0):
    return rpc.ExchangeStub(grpc.insecure_channel(f"127.0.0.1:{shard.ports[i]}"))


@pytest.mark.skipif(not Path("/proc/self/task").is_dir(), reason="Linux /proc only")
def test_no_sync_server_thread_after_every_method(shard):
    """gRPC starts its sync-server threads (grpcpp_sync_ser) only for a service with a
    sync method, so none may exist after every method (and Raft's Step) has run."""
    c = ready_client(shard)
    feed = _stub(shard).SubscribeMarketData(pb.MarketDataRequest(symbols=[0, 1]), timeout=5)
    next(feed)  # the snapshot batch
    for i in range(20):
        c.new(symbol=1, side=BUY if i % 2 else SELL, qty=1, price=200)
    for i in range(len(shard.procs)):
        _stub(shard, i).Info(pb.InfoRequest(), timeout=5)
    ex = _stub(shard).SubscribeExecutions(pb.ExecutionRequest(), timeout=1)
    with pytest.raises(grpc.RpcError):
        for _ in ex:  # runs until the 1 s deadline (heartbeats on a callback stream)
            pass
    reqs = [
        pb.OrderRequest(
            kind=pb.OrderRequest.NEW,
            side=pb.OrderRequest.BUY,
            symbol=0,
            order_id=9_000 + k,
            account=3,
            price=80,
            qty=1,
            client_tag=k,
        )
        for k in range(5)
    ]
    leader = next(
        i
        for i in range(len(shard.procs))
        if _stub(shard, i).Info(pb.InfoRequest(), timeout=5).role in ("leader", "standalone")
    )
    got = [r.client_tag for r in _stub(shard, leader).SubmitStream(iter(reqs), timeout=10)]
    assert got == list(range(5))
    feed.cancel()
    c.close()
    for p in shard.procs:
        names = [(t / "comm").read_text().strip() for t in Path(f"/proc/{p.pid}/task").iterdir()]
        assert "grpcpp_sync_ser" not in names, sorted(set(names))
