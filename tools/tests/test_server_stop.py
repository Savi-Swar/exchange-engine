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

The start-up tests land a SIGTERM or SIGINT inside start-up: before the first port is
bound, and once every port listens but before the main loop (each server's test-only
--test-delay-*-bind-ms flag holds that window open). Until 2026-12-25 every server here
installed its handlers after its ports listened, so a harness that stopped a server as
soon as its port connected could kill it outright (no log flush; test_ten_shards' slow
shard flaked on exactly that).

The handlers come no earlier than the last start-up wait that has no bound: a replica
whose rkv store is down retries its state load forever inside RaftHost's constructor,
and a signal there must still kill it (the store-down tests). No port is open while a
signal still kills the process; the store-down tests check that no port accepts then.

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


def default_sigint() -> None:
    """In the child before exec: SIGINT to its default action. A launcher that ignores
    SIGINT (some wrappers and shells' background jobs do) passes that on through exec,
    and a server that has not installed its handler yet would then ignore SIGINT
    instead of dying of it."""
    signal.signal(signal.SIGINT, signal.SIG_DFL)


def accepts(port: int) -> bool:
    try:
        socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
        return True
    except OSError:
        return False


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
    "exchange_server-replicated-before-bind",
    "auction_server-after-bind",
    "auction_server-before-bind",
    "bidder_sim-after-bind",
    "bidder_sim-before-bind",
]


SIGNALS = [signal.SIGTERM, signal.SIGINT]
STILL_RUNNING_S = 0.3  # in the hold a server runs ~1.5 s more; from the main loop it is gone in ms


@pytest.mark.parametrize("sig", SIGNALS, ids=lambda s: s.name)
@pytest.mark.parametrize("case", CASES)
def test_a_signal_during_start_up_ends_in_the_normal_shutdown(tmp_path, case, sig):
    """SIGTERM or SIGINT the moment the last port connects (or, before-bind, while the
    server waits to bind): the server must exit 0 through its own shutdown, not die of
    the signal (-15 or -2, the order before 2026-12-25).

    It must also still be running 0.3 s after the signal: the signal landed in the hold,
    not in the main loop (with the hold removed every case would still exit 0, since the
    signal would then reach the loop).

    Each server prints "test: hold over" when its hold ends. If that line is already
    there right after the signal, the signal may have landed after the window (the test
    stalled over a second between seeing the port and signalling), so the case is
    skipped: a skip is not a pass, and a case that skips again and again is a failure.
    Expected about never: 0 in every run so far. It shows in CI as a SKIPPED line in
    grpc-build's pytest output (-rs)."""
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
        ports = [port, bport]
        if "replicated" in case:  # one replica of two, alone: its Raft host starts and stops
            peers = [free_port(), port]
            raft = [free_port() for _ in peers]  # raft[0] is this replica's Raft TCP port
            cmd += ["--replicas", ",".join(f"127.0.0.1:{q}" for q in reversed(peers)),
                    "--replica-id", "0",
                    "--raft-tcp", ",".join(f"127.0.0.1:{q}" for q in raft)]  # fmt: skip
            ports.append(raft[0])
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
        ports = [port, bport]
    else:
        cmd = [str(BIDDER), "--port", str(port)]
        last, stopped = port, "bidder_sim: 0 requests"
        ports = [port]
    if not Path(cmd[0]).is_file():
        pytest.skip(f"{cmd[0]} not built")
    err = tmp_path / "err.txt"
    with err.open("w") as f:
        p = subprocess.Popen(cmd + hold, stderr=f, preexec_fn=default_sigint)  # fmt: skip
    try:
        if "before" in case:
            wait_line(err, "ms before binding", p)  # in the window: no port bound yet
            t_open = time.monotonic()
            # The handlers are in, so no port may accept yet: gRPC, binary, and a
            # replica's own Raft TCP port (its listener binds in RaftHost::start()).
            open_ports = [q for q in ports if accepts(q)]
            assert not open_ports, (open_ports, err.read_text(errors="replace")[-800:])
        else:
            wait_port(last, timeout=30)  # every port listens; the loop has not started
            t_open = time.monotonic()
        t0 = time.monotonic()
        p.send_signal(sig)
        in_window = "test: hold over" not in err.read_text(errors="replace")
        # The hold lasts 1.5 s from at most the moment the window was seen: over within
        # 0.5 s of that, it did not hold (a lost sleep), and that is a failure, not a skip.
        assert in_window or time.monotonic() - t_open >= 0.5, "the hold did not hold"
        time.sleep(STILL_RUNNING_S)
        running = p.poll() is None
        late = time.monotonic() - t0 > 1.0  # this test stalled: the hold may be over
        rc = p.wait(timeout=30)  # a failure bound: the window is 1.5 s
    finally:
        if p.poll() is None:
            p.kill()
            p.wait()
    text = err.read_text(errors="replace")
    assert rc == 0, (rc, text[-1500:])
    assert stopped in text, text[-1500:]
    assert also in text, text[-1500:]
    if not in_window or (not running and late):
        pytest.skip("the hold was over before the signal was checked: where it landed is unknown")
    assert running, f"gone {STILL_RUNNING_S} s after the signal: it missed the hold " + text[-800:]


def replica_cmd(tmp: Path, store: str) -> tuple[list[str], list[int]]:
    """One replica of two, alone, its Raft state in an rkv store; and its own ports."""
    port, bport, peer, raft0, raft1 = (free_port() for _ in range(5))
    (tmp / "log").mkdir()
    cmd = [str(SERVER), "--port", str(port), "--shard", "0", "--shards", "1", "--symbols", "2",
           "--log-dir", str(tmp / "log"), "--binary-port", str(bport),
           "--replicas", f"127.0.0.1:{port},127.0.0.1:{peer}", "--replica-id", "0",
           "--raft-tcp", f"127.0.0.1:{raft0},127.0.0.1:{raft1}", "--store", store]  # fmt: skip
    return cmd, [port, bport, raft0]


DIE_WITHIN_S = 3.0  # by the signal's default action: ms in every run so far; the bug hung 20 s+


@pytest.mark.parametrize("sig", SIGNALS, ids=lambda s: s.name)
@pytest.mark.parametrize("form", ["closed", "silent"])
def test_a_signal_while_the_store_is_down_still_kills_the_replica(tmp_path, form, sig):
    """A replica whose rkv store is down retries its state load forever (RkvLogStore::
    must(), inside RaftHost's constructor, before any port is bound). A signal then must
    kill it, as it always did: a stop handler installed before that wait only set a flag
    nothing read, and the replica ran on (still running 20 s after SIGTERM, offload
    51717225927's probe of the first handler placement).

    Two forms: a closed port (connect refused, then the client's backoff sleep), and a
    store that accepts and never answers (each attempt waits in poll() for up to 2 s).
    While the replica logs its retry line, none of its ports may accept: no port is open
    while a signal still kills the process."""
    silent = None
    if form == "silent":
        silent = socket.socket()
        silent.bind(("127.0.0.1", 0))
        silent.listen(64)  # the kernel completes the connects; nothing reads or answers
        store_port = silent.getsockname()[1]
    else:
        store_port = free_port()
    cmd, ports = replica_cmd(tmp_path, f"rkv://127.0.0.1:{store_port}/stoptest")
    err = tmp_path / "err.txt"
    try:
        with err.open("w") as f:
            p = subprocess.Popen(cmd, stderr=f, preexec_fn=default_sigint)
        try:
            wait_line(err, "still retrying", p)  # first logged after 5 s of retries
            open_ports = [q for q in ports if accepts(q)]
            t0 = time.monotonic()
            p.send_signal(sig)
            try:
                rc = p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                rc = None
            took = time.monotonic() - t0
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
    finally:
        if silent is not None:
            silent.close()
    text = err.read_text(errors="replace")
    assert not open_ports, (open_ports, text[-800:])
    assert rc == -sig, (rc, f"{took:.2f} s after the signal", text[-800:])
    assert took < DIE_WITHIN_S, (took, text[-800:])


RESUME_OFFSETS_S = [0.0, 0.01, 0.02, 0.05, 0.1, 0.2, 0.3]


def test_a_signal_during_a_resume_leaves_logs_a_restart_accepts(tmp_path):
    """SIGTERM a --resume start-up at points from spawn to the open port, again and again
    on one log dir; then a last --resume must start and stop cleanly. A signal before
    the handlers kills the process (during the replay, or in the one truncate of the
    logs to the replayed length); after them start-up runs to its normal shutdown.
    Either way the files are ones a restart replays."""
    log = tmp_path / "log"
    log.mkdir()
    port = free_port()
    base = [str(SERVER), "--port", str(port), "--shard", "0", "--shards", "1", "--symbols", "2",
            "--log-dir", str(log)]  # fmt: skip

    def start(extra: list[str], err: Path) -> subprocess.Popen:
        with err.open("w") as f:
            return subprocess.Popen(base + extra, stderr=f, preexec_fn=default_sigint)

    first = start([], tmp_path / "first.err")  # writes shard.meta and empty logs
    try:
        wait_port(port, timeout=30)
        first.send_signal(signal.SIGTERM)
        assert first.wait(timeout=30) == 0, (tmp_path / "first.err").read_text()[-800:]
    finally:
        if first.poll() is None:
            first.kill()
            first.wait()
    seen = []
    for i, after in enumerate(RESUME_OFFSETS_S):
        err = tmp_path / f"r{i}.err"
        p = start(["--resume"], err)
        try:
            time.sleep(after)
            p.send_signal(signal.SIGTERM)
            rc = p.wait(timeout=30)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
        assert rc in (0, -signal.SIGTERM), (after, rc, err.read_text()[-800:])
        seen.append(rc)
    last = start(["--resume"], tmp_path / "last.err")
    try:
        wait_port(port, timeout=30)
        last.send_signal(signal.SIGTERM)
        rc = last.wait(timeout=30)
    finally:
        if last.poll() is None:
            last.kill()
            last.wait()
    text = (tmp_path / "last.err").read_text(errors="replace")
    assert rc == 0, (seen, text[-800:])
    assert "exchange_server shard 0 stopped" in text, text[-800:]
    print("resume start-ups by offset, rc:", list(zip(RESUME_OFFSETS_S, seen, strict=True)))
