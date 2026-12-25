"""exchange_server exits promptly on SIGTERM: a pod's shard stops in milliseconds.

The main loop and the listener's accept thread both waited out a 200 ms timer before
they saw a stop (0.14 to 0.36 s from `kubectl delete pod` to the end of main, by the
server's own stderr lines, offload 50748965882). Both now wake on a self-pipe. With the
timers alone the exit takes 0 to 400 ms. With either wait put back alone, nine stops
spread evenly over its 200 ms period have a median near 100 ms (the accept thread's: 113.6
ms, offload 50751263679), so the bound is a median under 40 ms; the self-pipes give a few ms.

A SIGTERM to the process lands on the main thread, whose poll() then returns EINTR: that
alone wakes the main loop. The second test sends it to another thread instead (Linux,
tgkill), where only the self-pipe's byte wakes the main loop.

The last test lands a SIGTERM inside start-up: before the first port is bound, and once
every port listens but before the main loop (each server's test-only
--test-delay-*-bind-ms flag holds that window open). Until 2026-12-25 every server here
installed its handlers after its ports listened, so a harness that stopped a server as
soon as its port connected could kill it outright (no log flush; test_ten_shards' slow
shard flaked on exactly that).

Skipped unless the gRPC build exists (set EXCHANGE_BUILD or build into ./build).
"""

from __future__ import annotations

import ctypes
import os
import platform
import signal
import socket
import statistics
import subprocess
import sys
import time
from pathlib import Path

import pytest
from exchange_sdk.ports import free_port

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"

pytestmark = pytest.mark.skipif(
    not SERVER.is_file(), reason="gRPC build not found (cmake -DEXCHANGE_BUILD_GRPC=ON)"
)


N = 9  # stops, at evenly spaced points of the timers' period
PERIOD = 0.2


def wait_port(port: int, timeout: float = 10) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} never opened")


def to_process(pid: int) -> None:
    os.kill(pid, signal.SIGTERM)


def to_another_thread(pid: int) -> None:
    """SIGTERM to one thread that is not the main one and does not block it (tgkill)."""
    bit = 1 << (signal.SIGTERM - 1)
    tids = []
    for t in sorted(int(t) for t in os.listdir(f"/proc/{pid}/task") if int(t) != pid):
        status = Path(f"/proc/{pid}/task/{t}/status").read_text()
        blocked = int(
            next(ln for ln in status.splitlines() if ln.startswith("SigBlk:")).split()[1], 16
        )
        if not blocked & bit:
            tids.append(t)
    assert tids, f"no thread of {pid} but main takes SIGTERM"
    libc = ctypes.CDLL(None, use_errno=True)
    if hasattr(libc, "tgkill"):
        rc = libc.tgkill(pid, tids[0], int(signal.SIGTERM))
    else:
        rc = libc.syscall(
            {"x86_64": 234, "aarch64": 131}[platform.machine()], pid, tids[0], int(signal.SIGTERM)
        )
    assert rc == 0, os.strerror(ctypes.get_errno())


def one_stop(tmp: Path, i: int, send=to_process) -> float:
    port = free_port()
    err = tmp / f"s{i}.err"
    (tmp / f"log{i}").mkdir()  # the server does not create its log dir
    with err.open("w") as f:
        p = subprocess.Popen(
            [str(SERVER), "--port", str(port), "--shard", "0", "--shards", "1",
             "--symbols", "2", "--log-dir", str(tmp / f"log{i}")],
            stderr=f,
        )  # fmt: skip
    try:
        try:
            wait_port(port)
        except RuntimeError:
            raise AssertionError(err.read_text()[-1000:]) from None
        time.sleep(0.25 + i * PERIOD / N)  # SIGTERMs spread evenly over one 200 ms period
        t0 = time.monotonic()
        send(p.pid)
        rc = p.wait(timeout=10)
        took = time.monotonic() - t0
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
    assert rc == 0, err.read_text()[-1000:]
    assert "exchange_server shard 0 stopped" in err.read_text()
    return took


def test_sigterm_stops_the_server_within_40_ms(tmp_path):
    took = [one_stop(tmp_path, i) for i in range(N)]
    print("SIGTERM to exit, ms:", [round(t * 1000, 1) for t in took])
    assert statistics.median(took) < 0.04, [round(t * 1000, 1) for t in took]


@pytest.mark.skipif(sys.platform != "linux", reason="tgkill and /proc/<pid>/task: Linux")
def test_sigterm_to_another_thread_stops_the_server_within_40_ms(tmp_path):
    took = [one_stop(tmp_path, i, to_another_thread) for i in range(N)]
    print("SIGTERM to another thread to exit, ms:", [round(t * 1000, 1) for t in took])
    assert statistics.median(took) < 0.04, [round(t * 1000, 1) for t in took]


AUCTION = BUILD / "src" / "server" / "auction_server"
BIDDER = BUILD / "src" / "server" / "bidder_sim"
HOLD_MS = 1500  # the start-up window each case holds open


def wait_line(path: Path, text: str, p: subprocess.Popen, timeout: float = 30) -> None:
    end = time.monotonic() + timeout
    while text not in path.read_text(errors="replace"):
        assert p.poll() is None, path.read_text()[-1000:]
        assert time.monotonic() < end, f"{text!r} never printed"
        time.sleep(0.01)


CASES = [
    "exchange_server-after-bind",
    "exchange_server-before-bind",
    "exchange_server-replicated-after-bind",
    "auction_server-after-bind",
    "auction_server-before-bind",
    "bidder_sim-after-bind",
    "bidder_sim-before-bind",
]


@pytest.mark.parametrize("case", CASES)
def test_a_sigterm_during_start_up_ends_in_the_normal_shutdown(tmp_path, case):
    """SIGTERM the moment the last port connects (or, before-bind, while the server
    waits to bind): the server must exit 0 through its own shutdown, not die of the
    signal (-15, the order before 2026-12-25).

    Each server prints "test: hold over" when its hold ends. If that line is already
    there right after the SIGTERM, the signal may have landed after the window (the test
    stalled over a second between seeing the port and signalling), so the case is
    skipped: a skip is not a pass. Expected about never: 0 in every run so far."""
    port, bport = free_port(), free_port()
    also = ""
    hold = ["--test-delay-before-bind-ms" if "before" in case else "--test-delay-after-bind-ms",
            str(HOLD_MS)]  # fmt: skip
    if case.startswith("exchange_server"):
        (tmp_path / "log").mkdir()
        cmd = [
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
            str(tmp_path / "log"),
            "--binary-port",
            str(bport),
        ]
        last, stopped = bport, "exchange_server shard 0 stopped"
        if "replicated" in case:  # one replica of two, alone: its Raft host starts and stops
            peers = [free_port(), port]
            cmd += ["--replicas", ",".join(f"127.0.0.1:{q}" for q in reversed(peers)),
                    "--replica-id", "0",
                    "--raft-tcp", ",".join(f"127.0.0.1:{free_port()}" for _ in peers)]  # fmt: skip
            also = "replica 0: applied"  # the Raft host's stop line, before the last one
    elif case.startswith("auction_server"):
        cmd = [
            str(AUCTION),
            "--port",
            str(port),
            "--local-bidders",
            "2",
            "--binary-port",
            str(bport),
        ]
        last, stopped = bport, " auctions, "
    else:
        cmd = [str(BIDDER), "--port", str(port)]
        last, stopped = port, "bidder_sim: 0 requests"
    if not Path(cmd[0]).is_file():
        pytest.skip(f"{cmd[0]} not built")
    err = tmp_path / "err.txt"
    with err.open("w") as f:
        p = subprocess.Popen(cmd + hold, stderr=f)  # fmt: skip
    try:
        if "before" in case:
            wait_line(err, "ms before binding", p)  # in the window: no port bound yet
        else:
            wait_port(last, timeout=30)  # every port listens; the loop has not started
        p.send_signal(signal.SIGTERM)
        in_window = "test: hold over" not in err.read_text(errors="replace")
        rc = p.wait(timeout=30)  # a failure bound: the window is 1.5 s
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
    text = err.read_text(errors="replace")
    assert rc == 0, (rc, text[-1500:])
    assert stopped in text, text[-1500:]
    assert also in text, text[-1500:]
    if not in_window:
        pytest.skip("the hold was over before the SIGTERM was checked: where it landed is unknown")
