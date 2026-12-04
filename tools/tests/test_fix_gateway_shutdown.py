"""The FIX gateway stops cleanly while a drop-copy reader is (re)subscribing.

Regression for a shutdown hang: a reader that had passed its stop check but not yet
registered its gRPC context missed run()'s cancel, then subscribed to a live shard
and blocked in Read forever, so join() never returned. The gateway's test hook
FIX_GATEWAY_TEST_REGISTER_DELAY_MS holds each (re)subscription inside that window.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
GATEWAY = BUILD / "src" / "server" / "fix_gateway"

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

HOLD_MS = 1500


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 10) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} never opened")


def shard(port: int, logdir: Path) -> subprocess.Popen:
    logdir.mkdir(parents=True, exist_ok=True)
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
            str(logdir),
        ],
        stderr=subprocess.DEVNULL,
    )
    wait_port(port)
    return p


def test_gateway_stops_while_a_reader_is_between_its_stop_check_and_registration(tmp_path):
    sp, gp = free_port(), free_port()
    s = shard(sp, tmp_path / "a")
    env = os.environ | {"FIX_GATEWAY_TEST_REGISTER_DELAY_MS": str(HOLD_MS)}
    gw = subprocess.Popen(
        [str(GATEWAY), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "2"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    s2 = None
    try:
        wait_port(gp, timeout=10)  # first subscription done (after one hold)
        # End the reader's stream: it waits 200 ms, passes its stop check, then holds.
        s.kill()
        s.wait()
        time.sleep(0.4)
        s2 = shard(sp, tmp_path / "b")  # live again by the time the reader registers
        gw.send_signal(signal.SIGTERM)  # stop while the reader is inside the hold
        t0 = time.monotonic()
        try:
            gw.wait(timeout=HOLD_MS / 1000 + 5)
        except subprocess.TimeoutExpired:
            gw.kill()
            pytest.fail("fix_gateway did not exit: a reader registered after shutdown and hung")
        assert gw.returncode == 0, gw.stderr.read()
        assert time.monotonic() - t0 < HOLD_MS / 1000 + 5
        assert "resubscribing" in gw.stderr.read()  # the reader really was reconnecting
    finally:
        for p in (gw, s, s2):
            if p is not None and p.poll() is None:
                p.kill()
