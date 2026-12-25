"""md_ws_gateway sends a closing connection's close frame without waiting for the next
batch from upstream. The connection is marked closing by a slow-consumer cut
(--max-buffer-bytes, close 1009), by the client's own close frame (the echo) or by a
socket error; the poll loop used to skip flush() for it, so its buffer, the close frame,
went out only with the next batch or heartbeat the gateway received (about 200 ms at
most while the shard is up). With the upstream connected but silent it never went out,
the connection was never closed, and the writer spun on POLLOUT (or POLLERR) at one
full core. Each test here silences the upstream with PR 84's stall file
(EXCHANGE_TEST_MD_STALL_FILE, md_publisher.h), then acts, then reads.

The gateway's sockets are read from /proc/<pid>/fd on Linux and lsof elsewhere; its CPU
only on Linux (/proc/<pid>/stat), so CI's Linux job is what runs the spin check. Needs
the gRPC build."""

from __future__ import annotations

import base64
import contextlib
import os
import re
import socket
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools import procstop
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
GATEWAY = BUILD / "src" / "server" / "md_ws_gateway"

needs_build = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()), reason="needs the gRPC build"
)
LINUX = sys.platform.startswith("linux")

CLOSE_1009 = b"\x88\x0f\x03\xf1slow consumer"  # the gateway's slow-consumer close frame
SNDBUF = "8192"  # EXCHANGE_TEST_WS_SNDBUF: the gateway's socket is full after a few KB
# The spin bound: the gateway's CPU over SPIN_WINDOW_S after the event. Measured on a
# hosted Linux runner (offload 51714840895): 1.00 core before the fix, 0.007 after.
SPIN_WINDOW_S = 2.0
SPIN_MAX_CORES = 0.3
# Bounds with margin for a slow hosted runner. A failing (unfixed) run waits them out.
SILENCE_S = 1.0  # after the stall file appears: past any heartbeat in flight (200 ms)
READ_S = 10.0  # for EOF once the client reads
SOCKETS_S = 5.0  # for the gateway to close a socket


def wait_port(port: int) -> None:
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"port {port} never opened")


class Venue:
    """One shard and a gateway in front of it with a small send buffer per client. The
    shard's market-data senders stop (no updates, no heartbeats) while `stall` exists."""

    def __init__(self, tmp: Path, extra: list[str]):
        self.log = tmp / "gw.log"
        self.stall = tmp / "stall"
        self.port, self.ws = free_port(), free_port()
        (tmp / "s0").mkdir()
        self.srv = subprocess.Popen(
            [str(SERVER), "--port", str(self.port), "--shards", "1", "--symbols", "2"]
            + ["--log-dir", str(tmp / "s0")],
            stderr=subprocess.DEVNULL,
            env={**os.environ, "EXCHANGE_TEST_MD_STALL_FILE": str(self.stall)},
        )
        self.chan = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        grpc.channel_ready_future(self.chan).result(timeout=10)
        self.stub = rpc.ExchangeStub(self.chan)
        self.gw = subprocess.Popen(
            [str(GATEWAY), "--port", str(self.ws), "--targets", f"127.0.0.1:{self.port}"]
            + ["--symbols", "2", *extra],
            stderr=self.log.open("w"),
            env={**os.environ, "EXCHANGE_TEST_WS_SNDBUF": SNDBUF},
        )
        wait_port(self.ws)
        time.sleep(0.3)  # the gateway's book has the shard's (empty) snapshot
        self.base_sockets = self.sockets()  # listener + upstream, no client yet
        self.next_id = 1

    def rest(self, n: int, price0: int) -> None:
        """n resting buys on symbol 0 at distinct prices (nothing trades): one L2
        update each. Pipelined, waited for at the end."""
        futs = []
        for i in range(n):
            req = pb.OrderRequest(
                kind=pb.OrderRequest.NEW,
                side=pb.OrderRequest.BUY,
                symbol=0,
                order_id=self.next_id,
                account=1,
                price=price0 + i,
                qty=10,
            )
            self.next_id += 1
            futs.append(self.stub.Submit.future(req, timeout=30))
        for f in futs:
            f.result()

    def silence(self) -> None:
        """Every update so far has reached the gateway; from now on nothing does."""
        time.sleep(0.5)
        self.stall.touch()
        time.sleep(SILENCE_S)

    def sockets(self) -> int:
        """The gateway's open sockets."""
        if LINUX:
            n = 0
            for f in Path(f"/proc/{self.gw.pid}/fd").iterdir():
                with contextlib.suppress(OSError):
                    n += os.readlink(f).startswith("socket:")
            return n
        out = subprocess.run(
            ["lsof", "-nP", "-a", "-p", str(self.gw.pid), "-i"],
            capture_output=True,
            text=True,
            timeout=30,
        ).stdout
        return max(0, len(out.splitlines()) - 1)

    def sockets_back_to_base(self, bound: float) -> float | None:
        """Seconds until the gateway has no client socket left, None if not within bound."""
        t0 = time.monotonic()
        while time.monotonic() - t0 < bound:
            if self.sockets() <= self.base_sockets:
                return time.monotonic() - t0
            time.sleep(0.05)
        return None

    def cpu_cores(self, window: float) -> float:
        """The gateway's CPU (user + system) over the next `window` seconds, in cores."""

        def ticks() -> int:
            f = Path(f"/proc/{self.gw.pid}/stat").read_text().rsplit(")", 1)[1].split()
            return int(f[11]) + int(f[12])

        t0, c0 = time.monotonic(), ticks()
        time.sleep(window)
        t1, c1 = time.monotonic(), ticks()
        return (c1 - c0) / os.sysconf("SC_CLK_TCK") / (t1 - t0)

    def close(self) -> str:
        self.stall.unlink(missing_ok=True)  # the gateway stops on SIGTERM once upstream speaks
        killed = procstop.stop([("md_ws_gateway", self.gw)], 10)
        killed += procstop.stop([("exchange_server", self.srv)], 10)
        self.chan.close()
        assert not killed, killed
        log = self.log.read_text()
        # CI runs this file again with the gateway's path set by environment: make sure the
        # gateway took it, or that run would test the default path twice.
        for var, word in (("EXCHANGE_WS_WRITER_WAIT", "wait"), ("EXCHANGE_WS_WRITE_MODE", "write")):
            if os.environ.get(var):
                assert f"{word} {os.environ[var]}" in log, f"{var} not taken: {log[-300:]}"
        return log


class StalledClient:
    """A websocket client with a small receive buffer that reads nothing until told."""

    def __init__(self, port: int):
        self.s = socket.socket()
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        self.s.connect(("127.0.0.1", port))
        self.s.settimeout(10)
        key = base64.b64encode(os.urandom(16)).decode()
        self.s.sendall(
            f"GET /?symbols=0 HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\n"
            f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n".encode()
        )
        buf = b""
        while b"\r\n\r\n" not in buf:
            b = self.s.recv(4096)
            assert b, "closed during the upgrade"
            buf += b
        head, rest = buf.split(b"\r\n\r\n", 1)
        assert head.startswith(b"HTTP/1.1 101"), head
        self.raw = bytearray(rest)

    def send_close(self) -> None:
        """A masked close frame, code 1000."""
        mask = os.urandom(4)
        payload = struct.pack(">H", 1000)
        body = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.s.sendall(bytes([0x88, 0x80 | len(payload)]) + mask + body)

    def ping_frame(self) -> bytes:
        """A masked ping with no payload."""
        return bytes([0x89, 0x80]) + os.urandom(4)

    def keep_sending(self, stop: threading.Event) -> None:
        """Pings every millisecond until stop, never blocking (a full socket drops them);
        ends early if the gateway has closed the connection (macOS, see the cut test)."""
        while not stop.is_set():
            try:
                self.s.send(self.ping_frame(), socket.MSG_DONTWAIT)
            except (BlockingIOError, InterruptedError):
                pass
            except (BrokenPipeError, ConnectionResetError):
                return
            time.sleep(0.001)

    def reset(self) -> None:
        """Close with SO_LINGER 0: an RST, whatever the gateway still has to send."""
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.s.close()

    def read_to_eof(self, timeout: float) -> bool:
        """Reads everything; True if the stream ended (EOF or reset) within timeout."""
        self.s.settimeout(0.5)
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                b = self.s.recv(1 << 16)
            except TimeoutError:
                continue
            except OSError:
                return True
            if not b:
                return True
            self.raw += b
        return False


def frames(b: bytes) -> list[tuple[int, bytes]]:
    """Server frames (unmasked) from the start of b; stops at a partial frame."""
    out, i = [], 0
    while i + 2 <= len(b):
        op, n, h = b[i] & 0x0F, b[i + 1] & 0x7F, 2
        if n == 126:
            if i + 4 > len(b):
                break
            n, h = int.from_bytes(b[i + 2 : i + 4], "big"), 4
        if i + h + n > len(b):
            break
        out.append((op, bytes(b[i + h : i + h + n])))
        i += h + n
    return out


def dropped(log: str) -> int:
    m = re.search(r"(\d+) dropped \(slow\)", log)
    assert m, log
    return int(m.group(1))


def assert_no_spin(v: Venue, why: str) -> None:
    if not LINUX:
        return  # /proc only; CI's Linux job runs it
    cores = v.cpu_cores(SPIN_WINDOW_S)
    assert cores < SPIN_MAX_CORES, f"gateway at {cores:.3f} cores over {SPIN_WINDOW_S} s: {why}"


@needs_build
@pytest.mark.parametrize("writers", [1, 2])
def test_a_cut_behind_a_full_socket_gets_1009_and_eof_with_the_upstream_silent(tmp_path, writers):
    """The client reads nothing. First ~480 KB of frames go out, under the 500,000-byte
    limit: the client's socket fills, its window closes, and the gateway's POLLOUT
    refills leave the send buffer full with no ACK left to come. Then ~600 KB more pass
    the limit, so the gateway cuts it with no room in the socket for the close frame
    (with frames still being ACKed, the 17 bytes can slip in at the cut, as they did on
    a 26.04 runner). With the upstream silent, the client then reads: the stream ends
    with the 1009 close frame and EOF, the gateway's socket for it is gone, and the
    gateway is idle."""
    v = Venue(tmp_path, ["--max-buffer-bytes", "500000", "--writers", str(writers)])
    try:
        slow = StalledClient(v.ws)
        v.rest(8000, 10000)
        time.sleep(1.0)  # the window closes and the send buffer stays full
        v.rest(10000, 18000)
        v.silence()
        ended = slow.read_to_eof(timeout=READ_S)
        why = f"read {len(slow.raw)} bytes, ends {bytes(slow.raw[-24:])!r}"
        assert ended, "no EOF after the cut: " + why
        assert bytes(slow.raw).endswith(CLOSE_1009), why
        took = v.sockets_back_to_base(SOCKETS_S)
        assert took is not None, f"the gateway kept the socket: {why}"
        assert_no_spin(v, why)
        slow.s.close()
    finally:
        log = v.close()
    assert dropped(log) == 1, log


@needs_build
def test_a_close_behind_a_full_socket_is_echoed_after_every_frame_with_the_upstream_silent(
    tmp_path,
):
    """The client reads nothing while 3,000 updates queue (under the limit). With the
    upstream silent it sends a close frame and reads on: every update, the close echo
    (1000), EOF, the gateway's socket gone and the gateway idle."""
    v = Venue(tmp_path, [])
    try:
        c = StalledClient(v.ws)
        v.rest(3000, 20000)
        v.silence()
        c.send_close()
        ended = c.read_to_eof(timeout=READ_S)
        got = frames(bytes(c.raw))
        l2 = [p for op, p in got if op == 0x1 and p.startswith(b'{"t":"l2"')]
        why = f"read {len(c.raw)} bytes, {len(l2)} l2 frames, last {got[-1:]!r}"
        assert ended, "no EOF after the close: " + why
        assert len(l2) == 3000, why
        assert got[-1] == (0x8, struct.pack(">H", 1000)), why
        assert v.sockets_back_to_base(SOCKETS_S) is not None, f"the gateway kept the socket: {why}"
        assert_no_spin(v, why)
        c.s.close()
    finally:
        log = v.close()
    assert dropped(log) == 0, log


@needs_build
def test_a_reset_with_bytes_buffered_is_closed_with_the_upstream_silent(tmp_path):
    """The gateway holds unsent bytes for a client (under the limit) that resets its
    connection while the upstream is silent: the gateway closes the socket and stays
    idle (it used to keep the socket and wake on POLLERR every pass)."""
    v = Venue(tmp_path, [])
    try:
        c = StalledClient(v.ws)
        v.rest(3000, 30000)
        v.silence()
        held = v.sockets()
        c.reset()
        took = v.sockets_back_to_base(SOCKETS_S)
        why = f"sockets {v.base_sockets} with no client, {held} before the reset"
        assert took is not None, f"the gateway kept the reset socket ({v.sockets()} now): {why}"
        assert_no_spin(v, why)
    finally:
        v.close()


# -- input on a closing connection ----------------------------------------------------
# A closing connection's close frame waits behind UNREAD updates the client has not
# read, with the upstream silent and no close timeout, while the client sends more:
# a ping, a FIN (SHUT_WR), or pings for as long as the check lasts. The gateway reads
# and drops that input, so it stays idle; when the client then reads it gets every
# update, the close echo and EOF, and the gateway's socket is gone.
def closing_with_input(
    v: Venue, then: str
) -> tuple[StalledClient, threading.Event, threading.Thread | None]:
    c = StalledClient(v.ws)
    v.rest(UNREAD, 10000)
    time.sleep(1.0)  # every update is in the gateway's buffer for c
    v.silence()
    c.send_close()
    time.sleep(0.3)  # the gateway has read the close frame and queued its echo
    stop, t = threading.Event(), None
    if then == "ping":
        c.s.sendall(c.ping_frame())
    elif then == "shut_wr":
        c.s.shutdown(socket.SHUT_WR)
    else:
        t = threading.Thread(target=c.keep_sending, args=(stop,), daemon=True)
        t.start()
    time.sleep(0.3)
    return c, stop, t


@needs_build
@pytest.mark.parametrize(
    "then,timeout_ms",
    [("ping", "0"), ("ping", "5000"), ("shut_wr", "0"), ("keeps_sending", "0")],
)
def test_input_after_the_close_leaves_the_gateway_idle_and_the_echo_still_arrives(
    tmp_path, then, timeout_ms
):
    v = Venue(tmp_path, ["--close-timeout-ms", timeout_ms])
    try:
        c, stop, t = closing_with_input(v, then)
        assert_no_spin(v, f"{then} after the close, close timeout {timeout_ms} ms")
        stop.set()
        if t:
            t.join()
        ended = c.read_to_eof(timeout=READ_S)
        got = frames(bytes(c.raw))
        l2 = [p for op, p in got if op == 0x1 and p.startswith(b'{"t":"l2"')]
        why = f"{then}: read {len(c.raw)} bytes, {len(l2)} l2 frames, last {got[-1:]!r}"
        assert ended, "no EOF: " + why
        assert len(l2) == UNREAD, why
        assert got[-1] == (0x8, struct.pack(">H", 1000)), why
        assert v.sockets_back_to_base(SOCKETS_S) is not None, f"the gateway kept the socket: {why}"
        c.s.close()
    finally:
        log = v.close()
    assert timeouts(log) == 0, log


@needs_build
def test_a_reset_after_the_close_is_closed_and_leaves_the_gateway_idle(tmp_path):
    """POLLERR/POLLHUP still close a closing connection whose client resets."""
    v = Venue(tmp_path, ["--close-timeout-ms", "0"])
    try:
        c, _, _ = closing_with_input(v, "ping")
        held = v.sockets()
        c.reset()
        took = v.sockets_back_to_base(SOCKETS_S)
        why = f"sockets {v.base_sockets} with no client, {held} before the reset"
        assert took is not None, f"the gateway kept the reset socket ({v.sockets()} now): {why}"
        assert_no_spin(v, why)
    finally:
        v.close()


@needs_build
def test_a_client_that_keeps_sending_into_a_cut_leaves_the_gateway_idle_and_gets_1009(tmp_path):
    """The cut path: the client is cut at --max-buffer-bytes with the upstream silent,
    keeps sending pings while the 1009 frame waits, then reads: 1009 and EOF. On macOS
    SO_RCVBUF is only a starting size: the client's segments can open its window, the
    17-byte frame goes out and the gateway closes the connection (as it should), and
    the next pings draw a reset that drops what the client had not read; there only
    the idle check applies. On Linux, CI's platform, the client's buffer stays 4 KB, so
    the frame is still waiting after the pings, and the test requires it."""
    v = Venue(tmp_path, ["--max-buffer-bytes", "500000", "--close-timeout-ms", "0"])
    try:
        slow = StalledClient(v.ws)
        v.rest(8000, 10000)
        time.sleep(1.0)
        v.rest(10000, 18000)
        v.silence()
        stop = threading.Event()
        t = threading.Thread(target=slow.keep_sending, args=(stop,), daemon=True)
        t.start()
        time.sleep(0.3)
        assert_no_spin(v, "pings into a cut connection")
        stop.set()
        t.join()
        waiting = v.sockets() == v.base_sockets + 1
        assert waiting or not LINUX, "the gateway closed the cut connection before the read"
        if not waiting:
            print("the 1009 frame went out during the pings: only the idle check applies")
            slow.s.close()
            return
        ended = slow.read_to_eof(timeout=READ_S)
        why = f"read {len(slow.raw)} bytes, ends {bytes(slow.raw[-24:])!r}"
        assert ended, "no EOF after the cut: " + why
        assert bytes(slow.raw).endswith(CLOSE_1009), why
        assert v.sockets_back_to_base(SOCKETS_S) is not None, f"the gateway kept the socket: {why}"
        slow.s.close()
    finally:
        log = v.close()
    assert dropped(log) == 1, log


# -- --close-timeout-ms ---------------------------------------------------------------
# A closing connection whose close frame cannot go out is closed at the close timeout.
# The client's own close frame makes one that cannot drain on purpose: behind it the
# gateway holds UNREAD updates (~0.9 MB, under the 4 MiB --max-buffer-bytes) for a
# client that then never reads. macOS grows a socket's receive buffer past SO_RCVBUF
# (to some hundreds of KB), so fewer would drain into it there. (A slow-consumer
# cut leaves only the 17-byte close frame, which usually gets into the socket once the
# kernel frees a little room, so it cannot make the case deterministic.)
CLOSE_TIMEOUT_MS = 300
TIMEOUT_BOUND_S = 5.0  # 0.3 s plus margin for a slow hosted runner
UNREAD = 15000


def closing_behind_unread_updates(v: Venue) -> StalledClient:
    c = StalledClient(v.ws)
    v.rest(UNREAD, 10000)
    time.sleep(1.0)  # every update is in the gateway's buffer for c
    c.send_close()
    return c


def timeouts(log: str) -> int:
    m = re.search(r"(\d+) closing connection\(s\) closed at the close timeout", log)
    assert m, log
    return int(m.group(1))


@needs_build
def test_a_closing_client_that_never_reads_is_closed_at_the_close_timeout(tmp_path):
    v = Venue(tmp_path, ["--close-timeout-ms", str(CLOSE_TIMEOUT_MS)])
    try:
        c = closing_behind_unread_updates(v)
        took = v.sockets_back_to_base(TIMEOUT_BOUND_S)
        assert took is not None, f"socket still held {TIMEOUT_BOUND_S} s after the close"
        print(f"closed {took:.3f} s after the client's close frame (timeout {CLOSE_TIMEOUT_MS} ms)")
        c.s.close()
    finally:
        log = v.close()
    assert timeouts(log) == 1, log


@needs_build
def test_a_closing_client_that_reads_within_the_timeout_gets_every_frame_and_the_echo(
    tmp_path,
):
    """The clock does not cut short a client that is slow but reads in time."""
    v = Venue(tmp_path, ["--close-timeout-ms", "3000"])
    try:
        c = closing_behind_unread_updates(v)
        time.sleep(0.5)
        ended = c.read_to_eof(timeout=READ_S)
        got = frames(bytes(c.raw))
        l2 = [p for op, p in got if op == 0x1 and p.startswith(b'{"t":"l2"')]
        why = f"read {len(c.raw)} bytes, {len(l2)} l2 frames, last {got[-1:]!r}"
        assert ended, why
        assert len(l2) == UNREAD, why
        assert got[-1] == (0x8, struct.pack(">H", 1000)), why
        c.s.close()
    finally:
        log = v.close()
    assert timeouts(log) == 0, log


@needs_build
def test_close_timeout_0_keeps_a_closing_client_that_never_reads(tmp_path):
    v = Venue(tmp_path, ["--close-timeout-ms", "0"])
    try:
        c = closing_behind_unread_updates(v)
        time.sleep(2.0)
        held = v.sockets()
        assert held == v.base_sockets + 1, (held, v.base_sockets)
        c.s.close()
    finally:
        log = v.close()
    assert timeouts(log) == 0, log


@needs_build
def test_a_slow_open_client_is_not_closed_by_the_close_timeout(tmp_path):
    """The limit is for closing connections only: a client that stops reading for longer
    than the close timeout, under --max-buffer-bytes, then reads, gets every update and
    keeps its connection."""
    v = Venue(tmp_path, ["--close-timeout-ms", str(CLOSE_TIMEOUT_MS)])
    try:
        c = StalledClient(v.ws)
        v.rest(UNREAD, 10000)
        time.sleep(1.5)  # 5x the close timeout with most of ~0.9 MB unsent
        c.s.settimeout(0.5)
        deadline = time.time() + READ_S
        l2: list[bytes] = []
        while time.time() < deadline and len(l2) < UNREAD:
            try:
                b = c.s.recv(1 << 16)
            except TimeoutError:
                continue
            assert b, "the gateway closed an open slow client"
            c.raw += b
            l2 = [p for op, p in frames(bytes(c.raw)) if op == 0x1 and p.startswith(b'{"t":"l2"')]
        assert len(l2) == UNREAD, len(l2)
        assert v.sockets() == v.base_sockets + 1
        c.s.close()
    finally:
        log = v.close()
    assert timeouts(log) == 0 and dropped(log) == 0, log


@pytest.mark.skipif(not GATEWAY.is_file(), reason="needs the gRPC build")
@pytest.mark.parametrize("value", ["-1", "abc", "1.5", "", " 5", "+5", "5ms", "86400001"])
def test_close_timeout_rejects_what_is_not_a_whole_number_of_ms_up_to_a_day(value):
    r = subprocess.run(
        [str(GATEWAY), "--port", "0", "--targets", "127.0.0.1:1", "--close-timeout-ms", value],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert r.returncode == 2 and "--close-timeout-ms" in r.stderr, (r.returncode, r.stderr)


@pytest.mark.skipif(not GATEWAY.is_file(), reason="needs the gRPC build")
def test_help_documents_the_close_timeout():
    r = subprocess.run([str(GATEWAY), "--help"], capture_output=True, text=True, timeout=10)
    assert r.returncode == 0, r
    assert "--close-timeout-ms MS" in r.stdout and "default 5000" in r.stdout, r.stdout
    assert "0 = wait" in r.stdout, r.stdout


# -- shutdown ---------------------------------------------------------------------------
# On SIGTERM the gateway cancels its upstream calls, so it stops whatever the shard is
# doing. Before 2026-12-25 a reader blocked in Read() until its shard sent something:
# with the shard up but silent the gateway never exited (a hosted runner, offload
# 51715593683: not exited 10 s after TERM; flowing 0.16 to 0.21 s; 0.063 s after the
# silence ended). SHUTDOWN_BOUND_S is that flowing time with margin for a slow runner.
SHUTDOWN_BOUND_S = 3.0


@needs_build
@pytest.mark.parametrize("upstream", ["flowing", "silent", "dead", "between-streams"])
def test_the_gateway_stops_on_sigterm_whatever_its_upstream_does(tmp_path, upstream):
    v = Venue(tmp_path, [])
    try:
        c = StalledClient(v.ws)
        v.rest(10, 10000)
        if upstream == "silent":
            v.silence()
        elif upstream in ("dead", "between-streams"):
            v.srv.kill()
            v.srv.wait()
            # between-streams: TERM the moment the reader saw its stream end (it is in the
            # reconnect wait); dead: after several reconnects to a closed port
            deadline = time.monotonic() + SOCKETS_S
            while "ended" not in v.log.read_text() and time.monotonic() < deadline:
                time.sleep(0.01)
            assert "ended" in v.log.read_text(), v.log.read_text()
            if upstream == "dead":
                time.sleep(1.0)
        t0 = time.monotonic()
        v.gw.terminate()
        try:
            rc = v.gw.wait(timeout=SHUTDOWN_BOUND_S)
        except subprocess.TimeoutExpired:
            rc = None
        took = time.monotonic() - t0
        c.s.close()
    finally:
        log = v.close()
    assert rc == 0, f"md_ws_gateway not stopped {SHUTDOWN_BOUND_S} s after SIGTERM ({upstream})"
    assert "updates received" in log, log
    print(f"{upstream}: exited {took:.3f} s after SIGTERM")


def test_no_harness_sets_the_test_hooks():
    """EXCHANGE_TEST_WS_SNDBUF shrinks every client socket's send buffer and
    EXCHANGE_TEST_MD_STALL_FILE stops the shard's market data: a timing run with either
    set would measure something else. Only tests and the code that reads them may name
    them."""
    allowed = {
        "EXCHANGE_TEST_WS_SNDBUF": {REPO / "src/server/md_ws_gateway_main.cpp"},
        "EXCHANGE_TEST_MD_STALL_FILE": {REPO / "src/server/md_publisher.h"},
    }
    roots = ["scripts", "tools/exchange_tools", "sdk/python/exchange_sdk", ".github", "k8s"]
    roots += ["bench", "src", "sdk/cpp", "Dockerfile", "README.md", "DESIGN.md"]
    found = []
    for r in roots:
        top = REPO / r
        paths = [top] if top.is_file() else (top.rglob("*") if top.is_dir() else [])
        for f in paths:
            if not f.is_file() or f.suffix in (".bin", ".gz"):
                continue
            try:
                text = f.read_text(errors="ignore")
            except OSError:
                continue
            for hook, ok in allowed.items():
                if hook in text and f not in ok:
                    found.append(f"{hook} in {f.relative_to(REPO)}")
    assert not found, found
