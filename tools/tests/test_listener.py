"""A gRPC server keeps accepting after a client resets its connection before the
server accepted it.

gRPC's EventEngine listener (posix_engine_listener.cc, gRPC 1.85.4 and master on
2026-12-10) shuts its acceptor down for good when accept() returns a connection
whose peer address it cannot turn into a URI ("Invalid address: Empty address").
On macOS a connection the client reset while it waited in the accept queue comes
back that way, so one such client left a server that never accepted again: its
existing connections kept working, every new channel failed. Found as a Raft
follower that never caught up after a 120 s SIGSTOP (the leader's reconnect
attempts piled up and died in its queue; scripts/pause_rejoin.py).

The servers accept their own connections (src/server/own_listener.h). Two paths
can take a reset socket out: OwnListener's pre-check (counted, "dropped" in the
listener line at exit) or gRPC's external-connection path, which closes it
("HandleExternalConnection: peer not connected"). On macOS, where the reset
socket has no peer, the test asserts one of them ran, so a regression in either
shows; gRPC's own listener ("Invalid address") must never appear. On Linux the
reset socket can still have its peer address and be handed over normally.
"""

from __future__ import annotations

import re
import signal
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools import procstop
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BIN = REPO / "build" / "src" / "server"
FRESH = [("grpc.use_local_subchannel_pool", 1)]

# every gRPC server in the repo, with the arguments it needs to start
SERVERS = {
    "exchange_server": lambda port, d: [
        "--port",
        str(port),
        "--shard",
        "0",
        "--shards",
        "1",
        "--symbols",
        "2",
        "--log-dir",
        str(d),
    ],
    "auction_server": lambda port, d: ["--port", str(port), "--log-dir", str(d)],
    "bidder_sim": lambda port, d: ["--port", str(port)],
}


def fresh_connect(addr: str, timeout: float = 1.0) -> str:
    """A brand-new connection through to an HTTP/2 session: "ok" or "timeout"."""
    with grpc.insecure_channel(addr, FRESH) as ch:
        try:
            grpc.channel_ready_future(ch).result(timeout=timeout)
            return "ok"
        except grpc.FutureTimeoutError:
            return "timeout"


def reset_before_accept(port: int) -> None:
    """A connection the kernel completed, reset (RST) before the process accepts it."""
    s = socket.create_connection(("127.0.0.1", port), timeout=2)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    s.close()


@pytest.mark.parametrize("name", sorted(SERVERS))
def test_a_connection_reset_before_accept_does_not_stop_the_server_accepting(tmp_path, name):
    server = BIN / name
    if not server.exists():
        pytest.skip("needs the gRPC build")
    port = free_port()
    addr = f"127.0.0.1:{port}"
    err = (tmp_path / "stderr.log").open("w")
    p = subprocess.Popen([str(server), *SERVERS[name](port, tmp_path)], stderr=err)
    try:
        end = time.time() + 10
        while fresh_connect(addr) != "ok":
            assert time.time() < end, "the server never answered"
            time.sleep(0.05)
        procstop.sigstop(p)  # stopped, so the connection waits in the accept queue
        try:
            for _ in range(3):
                reset_before_accept(port)
            time.sleep(0.2)
        finally:
            p.send_signal(signal.SIGCONT)
        got = [fresh_connect(addr, 2.0) for _ in range(3)]
        log = (tmp_path / "stderr.log").read_text(errors="replace")[-800:]
        assert got == ["ok"] * 3, f"new connections after the reset: {got}\n{log}"
    finally:
        p.send_signal(signal.SIGCONT)
        killed = stop([(name, p)], 10)
    assert not killed, killed
    err.close()
    log = (tmp_path / "stderr.log").read_text(errors="replace")
    assert "Invalid address" not in log, "gRPC's own listener accepted a connection"
    closed_by_grpc = log.count("peer not connected")
    m = re.search(r"listener: \d+ accepted, (\d+) dropped", log)
    dropped = int(m.group(1)) if m else 0
    print(
        f"{name}: {closed_by_grpc} closed by gRPC's external path, {dropped} dropped by OwnListener"
    )
    if sys.platform == "darwin":
        assert closed_by_grpc + dropped >= 1, f"no path took a reset socket out:\n{log[-800:]}"
