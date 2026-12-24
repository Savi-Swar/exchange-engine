"""One FIX session that pipelines orders must not starve the others.

Regression for a stall found by the competition diagnostics (run 47405530575):
the gateway's poll loop read a connection until the read came back short, so a
client that kept its socket full (FIX bots pipelined ~30k orders each) held the
single poll thread for the whole 600 s day; every other session timed out. Each
connection now gets one bounded read per poll pass.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import subprocess
import threading
import time

import pytest
from test_fix_gateway_shutdown import GATEWAY, SERVER, free_port, shard, wait_port

from exchange_tools.fixclient import FixClient

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()),
    reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
)

PIPELINED = 60_000  # A's backlog: several seconds of synchronous Submits
WAIT_S = 1.0  # B's logon must be answered within this while A is still sending


def test_a_pipelining_session_does_not_starve_a_new_one(tmp_path):
    sp, gp = free_port(), free_port()
    s = shard(sp, tmp_path / "s")
    gw = subprocess.Popen(
        [
            str(GATEWAY),
            "--port",
            str(gp),
            "--targets",
            f"127.0.0.1:{sp}",
            "--symbols",
            "2",
            "--max-msg-rate",
            "0",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    done, dropped = threading.Event(), threading.Event()
    t = None
    try:
        wait_port(gp)
        a = FixClient("127.0.0.1", gp, sender="FLOODA", timeout=60)
        a.logon(reset=True)

        def pipeline() -> None:  # never reads: replies pile up in the gateway's buffer
            try:
                for i in range(PIPELINED):
                    a.new_order(f"a{i}", "SYM0", "1", qty=1, price=1 + i % 50)
            except OSError:
                # The gateway closed A: as a slow consumer (16 MiB of unread replies),
                # or at teardown, when it is killed under a sender still running. The
                # thread used to die of it after the test (an unhandled thread
                # exception in grpc-build runs 51566325938 and 51566569562).
                dropped.set()
                return
            done.set()

        t = threading.Thread(target=pipeline, daemon=True)
        t.start()
        time.sleep(0.5)  # the gateway is now working through A's backlog
        assert not done.is_set(), "A finished too fast to open the window; raise PIPELINED"
        t0 = time.monotonic()
        b = FixClient("127.0.0.1", gp, sender="QUIETB", timeout=WAIT_S)
        b.logon(reset=True)  # FixTimeout if the gateway is stuck on A
        waited = time.monotonic() - t0
        print(f"QUIETB logon answered after {waited * 1000:.1f} ms")  # evidence file records it
        assert not done.is_set(), "A's sender finished before B was served: no starvation shown"
        assert not dropped.is_set(), "the gateway closed A before B was served"
        assert waited < WAIT_S, waited
        b.close()
    finally:
        for p in (gw, s):
            if p.poll() is None:
                p.kill()
        if t is not None:
            t.join(10)  # its socket fails once the gateway is gone
    assert t is None or not t.is_alive(), "A's sender outlived the gateway"
