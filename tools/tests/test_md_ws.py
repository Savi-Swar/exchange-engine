"""Websocket market data gateway: snapshot first, then every delta and trade in order.

Starts one shard and md_ws_gateway in front of it; drives orders over gRPC;
reads the websocket with the `websockets` library and compares against the
shard's own gRPC stream. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import threading
from pathlib import Path

import grpc
import pytest
import websockets
from exchange_sdk.ports import free_port

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
GATEWAY = BUILD / "src" / "server" / "md_ws_gateway"

pytestmark = pytest.mark.skipif(not GATEWAY.is_file(), reason="gRPC build not found")


def wait_port(port: int, timeout: float = 10.0) -> None:
    import time

    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    raise TimeoutError(f"port {port} not open")


# writers=2: the two clients of a test land on different writer threads
# (connection i on writer i mod K), so both must still see the same sequence.
@pytest.fixture(scope="module", params=[1, 2], ids=["writers1", "writers2"])
def venue(tmp_path_factory, request):
    gport, wport = free_port(), free_port()
    shard = subprocess.Popen(
        [
            str(SERVER),
            "--port",
            str(gport),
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
    chan = grpc.insecure_channel(f"127.0.0.1:{gport}")
    grpc.channel_ready_future(chan).result(timeout=10)
    gw = subprocess.Popen(
        [
            str(GATEWAY),
            "--port",
            str(wport),
            "--targets",
            f"127.0.0.1:{gport}",
            "--symbols",
            "2",
            "--depth",
            "5",
            "--writers",
            str(request.param),
        ],
        stderr=subprocess.DEVNULL,
    )
    wait_port(wport)
    yield rpc.ExchangeStub(chan), wport, chan
    killed = stop([("md_ws_gateway", gw)], 5) + stop([("exchange_server", shard)], 5)
    assert not killed, killed


def submit(stub, oid, side, price, qty, symbol=0, account=1):
    req = pb.OrderRequest(
        kind=pb.OrderRequest.NEW,
        side=side,
        symbol=symbol,
        order_id=oid,
        account=account,
        price=price,
        qty=qty,
    )
    return stub.Submit(req, timeout=5)


async def read_until(ws, pred, timeout=5.0):
    msgs = []
    async with asyncio.timeout(timeout):
        while True:
            m = json.loads(await ws.recv())
            msgs.append(m)
            if pred(m, msgs):
                return msgs


def test_snapshot_then_live_deltas_and_trades(venue):
    stub, wport, _ = venue
    # Seed the book before anyone connects: the snapshot must carry these levels.
    submit(stub, 1, pb.OrderRequest.BUY, 1000, 50)
    submit(stub, 2, pb.OrderRequest.BUY, 990, 70)
    submit(stub, 3, pb.OrderRequest.SELL, 1010, 40)
    import time

    time.sleep(0.3)  # let the gateway's reader apply them

    async def scenario():
        async with websockets.connect(f"ws://127.0.0.1:{wport}/?symbols=0") as ws:
            snap = await read_until(ws, lambda m, _: m["t"] == "snapshot_end" and m["s"] == 0)
            assert snap[0]["t"] == "snapshot_begin"
            levels = [m for m in snap if m["t"] == "snap"]
            assert {(m["side"], m["px"], m["qty"]) for m in levels} == {
                ("b", 1000, 50),
                ("b", 990, 70),
                ("s", 1010, 40),
            }
            # Live: an aggressive sell trades 30 at 1000 and leaves 20 on the bid.
            await asyncio.get_running_loop().run_in_executor(
                None, submit, stub, 4, pb.OrderRequest.SELL, 1000, 30, 0, 2
            )  # account 2: a self-trade would cancel the bid instead
            # The shard emits the level change and the trade in one batch, in
            # either order: wait until both have arrived.
            live = await read_until(
                ws,
                lambda m, msgs: (
                    any(x["t"] == "trade" for x in msgs)
                    and any(x["t"] == "l2" and x["px"] == 1000 and x["qty"] == 20 for x in msgs)
                ),
            )
            trades = [m for m in live if m["t"] == "trade"]
            assert (
                trades
                and trades[0]["px"] == 1000
                and trades[0]["qty"] == 30
                and trades[0]["side"] == "s"
            )
            seqs = [m["seq"] for m in live if m["t"] in ("l2", "trade")]
            assert seqs == sorted(seqs)
            # Symbol 1 is not subscribed: an order there must not show up.
            await asyncio.get_running_loop().run_in_executor(
                None, submit, stub, 5, pb.OrderRequest.BUY, 500, 10, 1
            )
            await asyncio.get_running_loop().run_in_executor(
                None, submit, stub, 6, pb.OrderRequest.BUY, 980, 10, 0
            )
            more = await read_until(ws, lambda m, _: m["t"] == "l2" and m["px"] == 980)
            assert all(m.get("s", 0) == 0 for m in more)
            # Ping is answered (library handles pong); close handshake completes.
            await ws.ping()

    asyncio.run(scenario())


def test_two_clients_see_the_same_sequence_as_grpc(venue):
    stub, wport, chan = venue
    grpc_updates = []

    def grpc_reader():
        for batch in rpc.ExchangeStub(chan).SubscribeMarketData(
            pb.MarketDataRequest(symbols=[1]), timeout=10
        ):
            for u in batch.updates:
                if u.type in (0, 1):
                    grpc_updates.append((u.seq, u.type, u.side, u.price, u.qty))
            if len(grpc_updates) >= 6:
                return

    async def scenario():
        async with (
            websockets.connect(f"ws://127.0.0.1:{wport}/?symbols=1") as a,
            websockets.connect(f"ws://127.0.0.1:{wport}/?symbols=1") as b,
        ):
            await read_until(a, lambda m, _: m["t"] == "snapshot_end")
            await read_until(b, lambda m, _: m["t"] == "snapshot_end")
            t = threading.Thread(target=grpc_reader, daemon=True)
            t.start()
            await asyncio.sleep(0.2)
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, submit, stub, 10, pb.OrderRequest.SELL, 600, 10, 1)
            await loop.run_in_executor(None, submit, stub, 11, pb.OrderRequest.SELL, 610, 10, 1)
            await loop.run_in_executor(
                None, submit, stub, 12, pb.OrderRequest.BUY, 610, 15, 1, 2
            )  # trades 10@600, 5@610
            pred = lambda m, msgs: sum(1 for x in msgs if x["t"] in ("l2", "trade")) >= 6  # noqa: E731
            ma = await read_until(a, pred)
            mb = await read_until(b, pred)
            t.join(timeout=5)
            ws_a = [
                (
                    m["seq"],
                    0 if m["t"] == "l2" else 1,
                    0 if m["side"] == "b" else 1,
                    m["px"],
                    m["qty"],
                )
                for m in ma
                if m["t"] in ("l2", "trade")
            ]
            ws_b = [
                (
                    m["seq"],
                    0 if m["t"] == "l2" else 1,
                    0 if m["side"] == "b" else 1,
                    m["px"],
                    m["qty"],
                )
                for m in mb
                if m["t"] in ("l2", "trade")
            ]
            assert ws_a == ws_b
            assert ws_a[: len(grpc_updates)] == grpc_updates[: len(ws_a)]
            assert any(u[1] == 1 and u[3] == 600 and u[4] == 10 for u in ws_a)

    asyncio.run(scenario())
