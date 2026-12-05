"""The load generator measures what its header says (src/server/loadgen_main.cpp).

Against a fake venue that answers in about 2 ms and stalls once for 300 ms:
  * every message is sent once and acknowledged, nothing errors;
  * rtt (service time) barely notices the stall: one slow request out of 600;
  * response_time, timed from each message's intended send time, shows the queue
    that built up behind the stall. That is the coordinated-omission correction
    every end-to-end number depends on; a closed-loop timer would hide it.
Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import threading
import time
from concurrent import futures
from pathlib import Path

import grpc
import pytest

from exchange_tools import wire as w
from exchange_tools.gen_flow import write
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
LOADGEN = BUILD / "src" / "server" / "loadgen"

# The whole module is timing: the shared fixture paces loadgen at RATE msgs/s, and
# under background QoS each pacing sleep is coalesced (a 5 ms sleep wakes at about
# 73 ms), so the run outlives its 60 s timeout and every test errors in setup.
pytestmark = [
    pytest.mark.skipif(not LOADGEN.is_file(), reason="gRPC build not found"),
    pytest.mark.timing,
]

N, RATE, SERVICE_S, STALL_AT, STALL_S = 600, 400, 0.002, 200, 0.3


class SlowVenue(rpc.ExchangeServicer):
    def __init__(self):
        self.calls = 0
        self.lock = threading.Lock()

    def Submit(self, request, context):
        with self.lock:
            self.calls += 1
            k = self.calls
        time.sleep(STALL_S if k == STALL_AT else SERVICE_S)
        return pb.OrderResponse(
            events=[pb.Event(type=0, symbol=request.symbol, id1=request.order_id)]
        )


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def result(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("loadgen")
    msgs = [
        w.Message(w.NEW, w.BUY, w.GTC, 0, i + 1, 0, 1, 100, 1) for i in range(N)
    ]  # one symbol: one loadgen thread, so the stall delays everything behind it
    write(msgs, str(tmp / "in.bin"))
    venue = SlowVenue()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    rpc.add_ExchangeServicer_to_server(venue, server)
    port = free_port()
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()
    try:
        out = tmp / "lg.json"
        subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{port}",
                "--input",
                str(tmp / "in.bin"),
                "--rate",
                str(RATE),
                "--warmup",
                "0",
                "--json",
                str(out),
            ],
            check=True,
            capture_output=True,
            timeout=60,
        )
        return json.loads(out.read_text()), venue.calls
    finally:
        server.stop(0)


def test_every_message_sent_once_and_acknowledged(result):
    r, calls = result
    assert r["messages"] == N and calls == N
    assert r["errors"] == 0
    assert r["rtt"]["count"] == N and r["response_time"]["count"] == N


def test_rtt_is_service_time(result):
    r, _ = result
    ms = 1e6
    assert SERVICE_S * 1e3 <= r["rtt"]["p50_ns"] / ms < 20
    assert r["rtt"]["p99_ns"] / ms < 50  # one stalled request out of 600 is above p99
    assert r["rtt"]["max_ns"] / ms >= STALL_S * 1e3 * 0.9


def test_response_time_counts_the_queue_behind_a_stall(result):
    r, _ = result
    ms = 1e6
    # During the 300 ms stall about RATE * STALL_S = 120 messages fall due and wait.
    # Their response times run from ~300 ms down to ~0, so well over 1% exceed 100 ms.
    assert r["response_time"]["p99_ns"] / ms > 100
    assert r["response_time"]["p90_ns"] >= r["rtt"]["p90_ns"]
    assert r["max_behind_schedule_ns"] / ms >= STALL_S * 1e3 * 0.5
