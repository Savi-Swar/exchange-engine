"""replay --md and --loops (the in-process measurement of the market-data path
at a growing book) and Info.resting_orders (the server's count for the memory
per resting order). Skipped unless the builds exist."""

from __future__ import annotations

import json
import os
import subprocess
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
REPLAY = BUILD / "src" / "replay" / "replay"
FLOW = REPO / "fixtures" / "flow_20k.bin"


def run_replay(tmp_path, *flags):
    out = tmp_path / "r.json"
    subprocess.run(
        [str(REPLAY), str(FLOW), "--json", str(out), *flags], check=True, capture_output=True
    )
    return json.loads(out.read_text())


@pytest.mark.skipif(not REPLAY.is_file(), reason="replay not built")
def test_md_builds_updates_and_does_not_change_the_events(tmp_path):
    plain = run_replay(tmp_path, "--out", str(tmp_path / "a.bin"))
    md = run_replay(tmp_path, "--md", "--out", str(tmp_path / "b.bin"))
    assert (tmp_path / "a.bin").read_bytes() == (tmp_path / "b.bin").read_bytes()
    assert plain["md"] is False and md["md"] is True
    assert plain["runs"][0]["md_updates"] == 0
    assert md["runs"][0]["md_updates"] > 0
    assert md["runs"][0]["resting_orders"] == plain["runs"][0]["resting_orders"] > 0


@pytest.mark.skipif(not REPLAY.is_file(), reason="replay not built")
def test_loops_are_fresh_orders_so_the_book_grows(tmp_path):
    one = run_replay(tmp_path)
    three = run_replay(tmp_path, "--loops", "3")
    assert three["loops"] == 3
    assert three["messages"] == 3 * one["messages"]
    # Each pass uses new ids; what a pass leaves resting stays (later passes
    # trade against some of it, so the growth is at most 3x).
    r1, r3 = one["runs"][0]["resting_orders"], three["runs"][0]["resting_orders"]
    assert r1 < r3 <= 3 * r1


@pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")
def test_info_counts_resting_orders(tmp_path):
    port = free_port()
    (tmp_path / "s0").mkdir()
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
            str(tmp_path / "s0"),
        ],
        stderr=subprocess.DEVNULL,
    )
    try:
        chan = grpc.insecure_channel(f"127.0.0.1:{port}")
        grpc.channel_ready_future(chan).result(timeout=10)
        stub = rpc.ExchangeStub(chan)

        def resting():
            return stub.Info(pb.InfoRequest(), timeout=5).resting_orders

        def submit(**kw):
            stub.Submit(pb.OrderRequest(**kw), timeout=5)

        assert resting() == 0
        submit(kind=0, side=0, symbol=0, order_id=1, account=1, price=100, qty=5)
        submit(kind=0, side=1, symbol=1, order_id=2, account=1, price=100, qty=5)
        assert resting() == 2
        submit(kind=0, side=1, symbol=0, order_id=3, account=2, price=100, qty=5)  # fills order 1
        assert resting() == 1
        submit(kind=1, symbol=1, order_id=2, account=1)  # cancel
        assert resting() == 0
    finally:
        killed = stop([("exchange_server", p)], 5)
    assert not killed, killed
