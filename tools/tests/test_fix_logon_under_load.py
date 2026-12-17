"""A FIX logon is answered promptly while other sessions keep the gateway busy.

At the 200-bot rung (ladder run 47611799804) 21 FIX participants timed out on
logon: the gateway's poll thread did one blocking Submit per application message
for every ready session before it looked at a new connection, and on a starved
runner one pass took up to 5.9 s. Here a test hook slows every Submit to 10 ms and
twenty sessions pipeline 40 orders each (about 8 s of Submit work); a new session's
Logon must be answered within a quarter of that backlog (by design at most about
two reads' worth: the read in progress when it arrives, then it goes first; each
read is one session's 40 orders, a twentieth of the backlog), where it used to
wait for all of it. The bound is relative because the poll thread still blocks on
each Submit: on a slow machine (or under macOS background QoS, where the 10 ms
sleeps stretch) a read takes longer, and so does the logon.

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import json
import os
import subprocess
import time

import pytest
from exchange_sdk.ports import free_port

from exchange_tools.fixclient import FixClient
from exchange_tools.procstop import stop
from tests.test_fix_cert import GATEWAY, SERVER, wait_port


def _darwin_background() -> bool:
    """Running under macOS background QoS (taskpolicy -b): sleeps and timers stretch."""
    prio = getattr(os, "PRIO_DARWIN_PROCESS", None)
    return prio is not None and os.getpriority(prio, 0) != 0


pytestmark = [
    pytest.mark.skipif(
        not (SERVER.is_file() and GATEWAY.is_file()),
        reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)",
    ),
    # A timing test, like failover (CLAUDE.md): under background QoS the whole venue runs
    # several times slower, FIX heartbeat timers close idle sessions, and the run measures
    # the throttling. Linux CI and the Docker leg of ci-local run it.
    pytest.mark.skipif(_darwin_background(), reason="macOS background QoS (taskpolicy -b)"),
]

SUBMIT_DELAY_MS = 10
SESSIONS, ORDERS_EACH = 20, 40


def test_a_new_logon_is_answered_while_other_sessions_keep_the_gateway_busy(tmp_path):
    sp, gp = free_port(), free_port()
    (tmp_path / "s0").mkdir()
    shard = subprocess.Popen(
        [str(SERVER), "--port", str(sp), "--shard", "0", "--shards", "1", "--symbols", "4",
         "--log-dir", str(tmp_path / "s0")],
        stderr=subprocess.DEVNULL,
    )  # fmt: skip
    gw = None
    try:
        wait_port(sp)
        env = os.environ | {"FIX_GATEWAY_TEST_SUBMIT_DELAY_MS": str(SUBMIT_DELAY_MS)}
        gw = subprocess.Popen(
            [str(GATEWAY), "--port", str(gp), "--targets", f"127.0.0.1:{sp}", "--symbols", "4",
             "--max-msg-rate", "0"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
        )  # fmt: skip
        wait_port(gp)
        busy = []
        for i in range(SESSIONS):
            c = FixClient("127.0.0.1", gp, sender=f"LOAD{i}", timeout=30)
            c.logon(reset=True)
            busy.append(c)
        for i, c in enumerate(busy):  # pipelined: nobody reads until all are sent
            for k in range(ORDERS_EACH):
                c.new_order(f"l{i}-{k}", "SYM0", "1" if k % 2 else "2", 1, 9000 + k % 7)
        time.sleep(0.3)  # the gateway is now inside its Submit backlog
        late = FixClient("127.0.0.1", gp, sender="LATE", timeout=20)
        time.sleep(0.2)  # the gateway has accepted the connection; the Logon comes later
        t0 = time.monotonic()
        late.logon(reset=True)
        waited = time.monotonic() - t0
        print(f"late logon answered after {waited:.3f} s")
        # Every pipelined order is still answered (one deadline for all: a slowed
        # machine stretches the whole backlog, and this test is not about its length).
        end = time.monotonic() + 300
        for c in busy:
            acks = 0
            while acks < ORDERS_EACH and time.monotonic() < end:
                m = c.recv(max(0.01, end - time.monotonic()))
                acks += m.get(35) == b"8" and m.get(150) == b"0"
            assert acks == ORDERS_EACH
        for c in [*busy, late]:
            c.logout()
            c.close()
    finally:
        killed = []
        if gw is not None:
            killed += stop([("fix_gateway", gw)], 10)
            out, err = gw.communicate()
        killed += stop([("exchange_server", shard)], 5)
    assert not killed, killed
    stats = json.loads(out.strip().splitlines()[-1])
    assert stats["rpc_errors"] == 0, err
    assert stats["submits"] >= SESSIONS * ORDERS_EACH
    backlog_s = stats["submit_us_total"] / 1e6
    print(f"Submit backlog {backlog_s:.2f} s over {stats['submits']} Submits")
    msg = f"logon answered after {waited:.2f} s of a {backlog_s:.2f} s Submit backlog"
    assert waited < 0.25 * backlog_s, msg
