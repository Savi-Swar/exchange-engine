"""A restarted shard is usable again within ~0.5 s of coming back, for clients that saw it die.

gRPC's default reconnect backoff starts at 1 s and grows x1.6 per failed attempt up to
120 s, and every channel to the same address shares it. A client that watched a shard
stay down for 10 s would make its next attempt up to ~6 s after the shard is back (and
up to ~17 s after 30 s down), so a recovered replica or shard was unreachable for longer
than the failover it recovered from. Venue clients now cap it at 500 ms
(src/server/channel_args.h, exchange_sdk/client.py CHANNEL_OPTIONS).

Three clients, each kept connected while the shard is SIGKILLed, left down for DOWN_S,
and restarted on the same port:
- the websocket gateway (C++, its reader resubscribes every 200 ms): time from the
  restarted shard accepting connections to the next heartbeat a websocket client gets
  (the shard sends one every 200 ms on an idle market-data stream);
- the FIX gateway (C++, one channel per shard for its whole life): time to the first
  order it does not reject as "shard unavailable" (an IOC sent every 50 ms);
- the Python SDK's ExchangeClient: time to its first answered Info.

Evidence of the old behaviour (gateway built without the cap, SDK with gRPC's defaults):
tools/tests/evidence/reconnect_backoff.md. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import signal
import subprocess
import time

import grpc
import pytest
import websockets
from exchange_sdk.client import ExchangeClient
from test_fix_gateway_shutdown import BUILD, SERVER, free_port, shard, wait_port

from exchange_tools.fixclient import FixClient
from exchange_tools.procstop import stop

WSGW = BUILD / "src" / "server" / "md_ws_gateway"
FIXGW = BUILD / "src" / "server" / "fix_gateway"

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and WSGW.is_file() and FIXGW.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

DOWN_S = 10.0  # long enough that gRPC's default backoff would wait seconds past the restart
BOUND_S = 2.0  # capped: <= 0.5 s backoff (+20% jitter) + a 200 ms resubscribe + a heartbeat


def kill(p: subprocess.Popen) -> None:
    p.send_signal(signal.SIGKILL)
    p.wait()


def test_websocket_gateway_resumes_soon_after_a_shard_restart(tmp_path):
    sp, wp = free_port(), free_port()
    srv = shard(sp, tmp_path / "a")
    gw = subprocess.Popen(
        [str(WSGW), "--port", str(wp), "--targets", f"127.0.0.1:{sp}", "--symbols", "2"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    async def scenario() -> float:
        nonlocal srv
        async with websockets.connect(f"ws://127.0.0.1:{wp}/?symbols=0,1") as ws:

            async def heartbeat(timeout: float) -> None:
                end = time.monotonic() + timeout
                while True:
                    m = await asyncio.wait_for(ws.recv(), max(0.01, end - time.monotonic()))
                    if json.loads(m).get("t") == "heartbeat":
                        return

            await heartbeat(10)  # the feed is live
            kill(srv)
            await asyncio.sleep(DOWN_S)
            while True:  # drain anything sent before the kill
                try:
                    await asyncio.wait_for(ws.recv(), 0.05)
                except TimeoutError:
                    break
            srv = shard(sp, tmp_path / "b")  # returns once the port accepts connections
            t_up = time.monotonic()
            await heartbeat(30)
            return time.monotonic() - t_up

    try:
        wait_port(wp)
        gap = asyncio.run(scenario())
    finally:
        killed = stop([("md_ws_gateway", gw)], 10)
        kill(srv)
    assert not killed, killed
    print(f"websocket gateway: first heartbeat {gap * 1000:.0f} ms after the restart")  # -s
    assert gap < BOUND_S, f"first heartbeat {gap:.2f} s after the shard was back"


def test_fix_gateway_routes_to_a_restarted_shard_soon(tmp_path):
    sp, gp = free_port(), free_port()
    srv = shard(sp, tmp_path / "a")
    gw = subprocess.Popen(
        [str(FIXGW), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "2"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    n = 0

    def order_reaches_shard(c: FixClient) -> bool:
        """One IOC; True unless the gateway rejected it for want of the shard."""
        nonlocal n
        n += 1
        cl = f"r{n}"
        c.new_order(cl, "SYM0", "1", qty=1, price=1, tif="3")
        er = c.expect("8", timeout=5, **{"11": cl})
        return er.get(150) != b"8"

    try:
        wait_port(gp)
        c = FixClient("127.0.0.1", gp, sender="RESTART", timeout=5)
        c.logon(reset=True)
        assert order_reaches_shard(c)
        kill(srv)
        end = time.monotonic() + DOWN_S
        while time.monotonic() < end:  # orders keep arriving while the shard is down
            assert not order_reaches_shard(c)
            time.sleep(0.2)
        srv = shard(sp, tmp_path / "b")
        t_up = time.monotonic()
        while not order_reaches_shard(c):
            assert time.monotonic() - t_up < 30
            time.sleep(0.05)
        gap = time.monotonic() - t_up
        c.logout()
    finally:
        killed = stop([("fix_gateway", gw)], 10)
        kill(srv)
    assert not killed, killed
    print(f"fix gateway: first order routed {gap * 1000:.0f} ms after the restart")  # -s
    assert gap < BOUND_S, f"first routed order {gap:.2f} s after the shard was back"


def test_sdk_client_reaches_a_restarted_shard_soon(tmp_path):
    sp = free_port()
    srv = shard(sp, tmp_path / "a")
    c = ExchangeClient([f"127.0.0.1:{sp}"], account=7, timeout=0.2)  # Info's deadline
    try:
        c.info(shard=0)  # connected
        kill(srv)
        end = time.monotonic() + DOWN_S
        while time.monotonic() < end:  # a client that keeps trying while the shard is down
            with contextlib.suppress(grpc.RpcError):
                c.info(shard=0)
            time.sleep(0.2)
        srv = shard(sp, tmp_path / "b")
        t_up = time.monotonic()
        while True:
            try:
                c.info(shard=0)
                break
            except grpc.RpcError:
                assert time.monotonic() - t_up < 30
                time.sleep(0.01)
        gap = time.monotonic() - t_up
    finally:
        kill(srv)
    print(f"sdk client: first answered Info {gap * 1000:.0f} ms after the restart")  # -s
    assert gap < BOUND_S, f"first answered Info {gap:.2f} s after the shard was back"
