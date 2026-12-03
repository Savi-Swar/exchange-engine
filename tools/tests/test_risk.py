"""Pre-trade risk limits in the shard: rejects with reasons 8..11, log replays.

Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import hashlib
import os
import socket
import subprocess
from pathlib import Path

import grpc
import pytest

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
REPLAY = BUILD / "src" / "replay" / "replay"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

ACCEPTED, REJECTED, TRADE = 0, 1, 2
R_ORDER_QTY, R_NOTIONAL, R_POSITION, R_OPEN_ORDERS = 8, 9, 10, 11
LIMITS = [
    "--max-order-qty",
    "100",
    "--max-notional",
    "1000000",
    "--max-position",
    "250",
    "--max-open-orders",
    "3",
]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def shard(tmp_path_factory):
    log_dir = tmp_path_factory.mktemp("risk")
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
            str(log_dir),
            *LIMITS,
        ],
        stderr=subprocess.DEVNULL,
    )
    chan = grpc.insecure_channel(f"127.0.0.1:{port}")
    grpc.channel_ready_future(chan).result(timeout=10)
    yield rpc.ExchangeStub(chan), log_dir, p
    if p.poll() is None:
        p.terminate()
        p.wait(timeout=5)


def new(stub, oid, side, price, qty, account=1, symbol=0):
    req = pb.OrderRequest(
        kind=pb.OrderRequest.NEW,
        side=side,
        symbol=symbol,
        order_id=oid,
        account=account,
        price=price,
        qty=qty,
    )
    return stub.Submit(req, timeout=5).events


def test_order_qty_notional_and_open_order_limits(shard):
    stub, _, _ = shard
    ev = new(stub, 1, pb.OrderRequest.BUY, 100, 101)
    assert [(e.type, e.aux) for e in ev] == [(REJECTED, R_ORDER_QTY)]
    ev = new(stub, 2, pb.OrderRequest.BUY, 20_000, 60)  # 1.2M notional > 1M
    assert [(e.type, e.aux) for e in ev] == [(REJECTED, R_NOTIONAL)]
    for oid in (3, 4, 5):
        assert new(stub, oid, pb.OrderRequest.BUY, 100, 10)[0].type == ACCEPTED
    ev = new(stub, 6, pb.OrderRequest.BUY, 100, 10)  # fourth open order
    assert [(e.type, e.aux) for e in ev] == [(REJECTED, R_OPEN_ORDERS)]


def test_position_limit_counts_resting_same_side_qty(shard):
    stub, _, _ = shard
    # Account 2: resting 200 buy + new 60 buy = worst case 260 > 250.
    assert new(stub, 10, pb.OrderRequest.BUY, 100, 100, account=2, symbol=1)[0].type == ACCEPTED
    assert new(stub, 11, pb.OrderRequest.BUY, 100, 100, account=2, symbol=1)[0].type == ACCEPTED
    ev = new(stub, 12, pb.OrderRequest.BUY, 100, 60, account=2, symbol=1)
    assert [(e.type, e.aux) for e in ev] == [(REJECTED, R_POSITION)]
    # Opposite side is fine: a sell reduces the worst-case long.
    ev = new(stub, 13, pb.OrderRequest.SELL, 100, 60, account=3, symbol=1)
    assert any(e.type == TRADE for e in ev)


def test_log_replays_identically_with_the_same_limits(shard):
    stub, log_dir, proc = shard
    info = stub.Info(pb.InfoRequest(), timeout=5)
    assert info.messages >= 10
    # Logs are block-buffered and flushed on shutdown: stop the shard, then
    # replay its input with and without the limits.
    proc.terminate()
    proc.wait(timeout=5)
    same = subprocess.run(
        [
            str(REPLAY),
            str(log_dir / "input.bin"),
            "--symbols",
            "2",
            "--out",
            str(log_dir / "r1.bin"),
            *LIMITS,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert same.returncode == 0, same.stderr
    other = subprocess.run(
        [
            str(REPLAY),
            str(log_dir / "input.bin"),
            "--symbols",
            "2",
            "--out",
            str(log_dir / "r2.bin"),
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert other.returncode == 0, other.stderr
    live = hashlib.sha256((log_dir / "events.bin").read_bytes()).hexdigest()
    assert hashlib.sha256((log_dir / "r1.bin").read_bytes()).hexdigest() == live
    assert hashlib.sha256((log_dir / "r2.bin").read_bytes()).hexdigest() != live, (
        "without limits the rejects become accepts"
    )
