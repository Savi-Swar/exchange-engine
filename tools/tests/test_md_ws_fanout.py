"""md_fanout --client ws against a real shard and md_ws_gateway: every websocket
subscriber gets every update its orders caused, frames split across reads are
reassembled, and a connection the gateway closes counts as dropped."""

from __future__ import annotations

import contextlib
import json
import os
import socket
import struct
import subprocess
import threading
import time
from pathlib import Path

import pytest

from exchange_tools import procstop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
FANOUT = BUILD / "src" / "server" / "md_fanout"
GATEWAY = BUILD / "src" / "server" / "md_ws_gateway"

pytestmark = pytest.mark.skipif(
    not (SERVER.exists() and FANOUT.exists() and GATEWAY.exists()), reason="needs the gRPC build"
)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int) -> None:
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"port {port} never opened")


class Stack:
    """A shard and a gateway reading it; md_fanout runs against both."""

    def __init__(self, tmp: Path, gateway_args: list[str] | None = None):
        self.gw_log = tmp / "gw.log"
        self.port, self.ws = free_port(), free_port()
        (tmp / "s0").mkdir()
        self.srv = subprocess.Popen(
            [str(SERVER), "--port", str(self.port), "--shards", "1", "--symbols", "4"]
            + ["--log-dir", str(tmp / "s0")],
            stderr=subprocess.DEVNULL,
        )
        wait_port(self.port)
        self.gw = subprocess.Popen(
            [str(GATEWAY), "--port", str(self.ws), "--targets", f"127.0.0.1:{self.port}"]
            + ["--symbols", "4", *(gateway_args or [])],
            stderr=self.gw_log.open("w"),
        )
        wait_port(self.ws)
        time.sleep(0.3)  # the gateway's book has the shard's (empty) snapshot

    def fanout(self, tmp: Path, n: int, extra: list[str], ws_port: int | None = None) -> tuple:
        out = tmp / "f.json"
        p = subprocess.run(
            [str(FANOUT), "--target", f"127.0.0.1:{self.port}", "--subscribers", str(n)]
            + ["--rate", "200", "--seconds", "1", "--client", "ws"]
            + ["--ws", f"127.0.0.1:{ws_port or self.ws}", "--json", str(out), *extra],
            capture_output=True,
            text=True,
            timeout=90,
        )
        return p, json.loads(out.read_text()) if out.is_file() else None

    def close(self) -> list[str]:
        """Stops the gateway, then the shard; a line for each that needed the kill."""
        killed = procstop.stop([("md_ws_gateway", self.gw)], 10)
        return killed + procstop.stop([("exchange_server", self.srv)], 10)


@pytest.mark.parametrize(("threads", "writers"), [(1, 1), (3, 1), (3, 4)])
def test_every_ws_subscriber_gets_every_update(tmp_path, threads, writers):
    st = Stack(tmp_path, ["--writers", str(writers)])
    try:
        p, r = st.fanout(tmp_path, 40, ["--ws-threads", str(threads)])
    finally:
        killed = st.close()
    assert not killed, killed
    assert p.returncode == 0, p.stdout + p.stderr
    assert r["client"] == "ws" and r["ws_threads"] == threads
    assert r["complete"] and r["dropped_subscribers"] == 0 and r["ws_closed"] == 0
    assert r["expected_updates_per_subscriber"] > 0
    assert r["deliveries"] == 40 * r["expected_updates_per_subscriber"]
    # each connection also got its snapshot frames (4 symbols, begin and end each)
    assert r["ws_frames"] >= r["deliveries"] + 40 * 8


def relay_one_byte_at_a_time(listen: socket.socket, upstream: int, stop: threading.Event):
    """A TCP proxy that forwards the gateway's bytes one send() per byte, so frames
    reach md_fanout split across many reads."""

    def pump(src: socket.socket, dst: socket.socket, chunk: int) -> None:
        try:
            while not stop.is_set():
                b = src.recv(65536)
                if not b:
                    break
                for i in range(0, len(b), chunk):
                    dst.sendall(b[i : i + chunk])
        except OSError:
            pass
        finally:
            for s in (src, dst):
                with contextlib.suppress(OSError):
                    s.shutdown(socket.SHUT_RDWR)

    listen.settimeout(0.2)
    while not stop.is_set():
        try:
            c, _ = listen.accept()
        except TimeoutError:
            continue
        c.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        u = socket.create_connection(("127.0.0.1", upstream))
        threading.Thread(target=pump, args=(c, u, 65536), daemon=True).start()
        threading.Thread(target=pump, args=(u, c, 1), daemon=True).start()


def test_frames_split_across_reads_are_reassembled(tmp_path):
    st = Stack(tmp_path)
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(64)
    stop = threading.Event()
    t = threading.Thread(target=relay_one_byte_at_a_time, args=(lsock, st.ws, stop), daemon=True)
    t.start()
    try:
        p, r = st.fanout(tmp_path, 5, [], ws_port=lsock.getsockname()[1])
    finally:
        stop.set()
        t.join(timeout=5)
        lsock.close()
        killed = st.close()
    assert not killed, killed
    assert p.returncode == 0, p.stdout + p.stderr
    assert r["complete"] and r["dropped_subscribers"] == 0
    assert r["deliveries"] == 5 * r["expected_updates_per_subscriber"] > 0


def relay_then_cut(
    listen: socket.socket, upstream: int, stop: threading.Event, after: int, reset: bool = True
):
    """A TCP proxy that ends each client connection once `after` bytes of the
    gateway's stream have gone through, with no close frame. reset=True: SO_LINGER 0,
    then close, so the client's recv fails with ECONNRESET. reset=False: a plain
    close, so the client's recv returns 0 (EOF)."""

    def serve(c: socket.socket) -> None:
        u = socket.create_connection(("127.0.0.1", upstream))
        sent = 0
        try:
            c.settimeout(5)
            u.sendall(c.recv(65536))  # the upgrade request
            while sent < after and not stop.is_set():
                b = u.recv(65536)
                if not b:
                    break
                c.sendall(b)
                sent += len(b)
        except OSError:
            pass
        # Let every forwarded byte reach the client first: a reset sent with data
        # still unacknowledged was ignored by macOS's TCP in about 1 run in 4 here
        # (the client socket stayed open, SO_ERROR 0), so md_fanout never saw it.
        time.sleep(0.2)
        if reset:
            c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        c.close()
        u.close()

    listen.settimeout(0.2)
    while not stop.is_set():
        try:
            c, _ = listen.accept()
        except TimeoutError:
            continue
        threading.Thread(target=serve, args=(c,), daemon=True).start()


@pytest.mark.parametrize("reset", [True, False], ids=["reset", "eof"])
def test_a_connection_cut_without_a_close_frame_is_dropped(tmp_path, reset):
    """ECONNRESET or EOF on a subscriber's socket, with no close frame first,
    counts it dropped."""
    st = Stack(tmp_path)
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(64)
    stop = threading.Event()
    t = threading.Thread(target=relay_then_cut, args=(lsock, st.ws, stop, 2000, reset), daemon=True)
    t.start()
    try:
        p, r = st.fanout(tmp_path, 5, [], ws_port=lsock.getsockname()[1])
    finally:
        stop.set()
        t.join(timeout=5)
        lsock.close()
        killed = st.close()
    assert not killed, killed
    assert p.returncode == 1, p.stdout + p.stderr
    assert r["dropped_subscribers"] == 5 and not r["complete"], json.dumps(r)


def relay_with_long_frames(listen: socket.socket, upstream: int, stop: threading.Event):
    """A TCP proxy that re-frames the gateway's stream: every text payload is padded
    with trailing spaces to 300-399 bytes (still valid JSON) and sent with the 16-bit
    length (126), or on every third frame the 64-bit one (127). The gateway's own
    frames are all under 126 bytes in these tests."""

    def frames(buf: bytearray):
        while len(buf) >= 2:
            n, h = buf[1] & 0x7F, 2
            if n == 126:
                if len(buf) < 4:
                    return
                n, h = struct.unpack(">H", buf[2:4])[0], 4
            elif n == 127:
                if len(buf) < 10:
                    return
                n, h = struct.unpack(">Q", buf[2:10])[0], 10
            if len(buf) < h + n:
                return
            yield buf[0], bytes(buf[h : h + n])
            del buf[: h + n]

    def serve(c: socket.socket) -> None:
        u = socket.create_connection(("127.0.0.1", upstream))
        k = 0
        try:
            c.settimeout(5)
            u.sendall(c.recv(65536))  # the upgrade request
            buf = bytearray()
            while b"\r\n\r\n" not in buf:
                buf += u.recv(65536)
            end = buf.index(b"\r\n\r\n") + 4
            c.sendall(bytes(buf[:end]))
            del buf[:end]
            while not stop.is_set():
                for b0, payload in frames(buf):
                    if b0 & 0x0F == 0x1:
                        payload = payload.ljust(300 + k % 100)
                    n = len(payload)
                    if n < 126:
                        hdr = bytes([b0, n])
                    elif k % 3 == 2:
                        hdr = bytes([b0, 127]) + struct.pack(">Q", n)
                    else:
                        hdr = bytes([b0, 126]) + struct.pack(">H", n)
                    c.sendall(hdr + payload)
                    k += 1
                b = u.recv(65536)
                if not b:
                    break
                buf += b
        except OSError:
            pass
        finally:
            c.close()
            u.close()

    listen.settimeout(0.2)
    while not stop.is_set():
        try:
            c, _ = listen.accept()
        except TimeoutError:
            continue
        threading.Thread(target=serve, args=(c,), daemon=True).start()


def test_frames_with_16_and_64_bit_lengths_are_parsed(tmp_path):
    st = Stack(tmp_path)
    lsock = socket.socket()
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(64)
    stop = threading.Event()
    t = threading.Thread(target=relay_with_long_frames, args=(lsock, st.ws, stop), daemon=True)
    t.start()
    try:
        p, r = st.fanout(tmp_path, 5, [], ws_port=lsock.getsockname()[1])
    finally:
        stop.set()
        t.join(timeout=5)
        lsock.close()
        killed = st.close()
    assert not killed, killed
    assert p.returncode == 0, p.stdout + p.stderr
    assert r["complete"] and r["dropped_subscribers"] == 0, json.dumps(r)
    assert r["deliveries"] == 5 * r["expected_updates_per_subscriber"] > 0


@pytest.mark.parametrize("writers", [1, 3])
def test_a_connection_the_gateway_closes_is_dropped(tmp_path, writers):
    """--max-buffer-bytes 1: the gateway cuts every client off at the first live
    frame with a close frame; md_fanout counts each as dropped and fails the run."""
    st = Stack(tmp_path, ["--max-buffer-bytes", "1", "--writers", str(writers)])
    try:
        p, r = st.fanout(tmp_path, 10, [])
    finally:
        killed = st.close()
    assert not killed, killed
    assert p.returncode == 1, p.stdout + p.stderr
    assert r["ws_closed"] == 10, r
    assert r["dropped_subscribers"] == 10 and not r["complete"], r


def test_a_ws_client_needs_a_gateway_address():
    for argv in (["--client", "ws"], ["--ws", "127.0.0.1:1"], ["--client", "ws", "--ws", "x"]):
        assert subprocess.run([str(FANOUT), *argv], capture_output=True).returncode == 2


def test_a_ws_client_that_cannot_upgrade_fails(tmp_path):
    port = free_port()
    (tmp_path / "s0").mkdir()
    srv = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shards", "1", "--symbols", "4"]
        + ["--log-dir", str(tmp_path / "s0")],
        stderr=subprocess.DEVNULL,
    )
    try:
        wait_port(port)
        # the shard's gRPC port speaks HTTP/2, not a websocket upgrade
        p = subprocess.run(
            [str(FANOUT), "--target", f"127.0.0.1:{port}", "--subscribers", "1"]
            + ["--client", "ws", "--ws", f"127.0.0.1:{port}"],
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        killed = procstop.stop([("exchange_server", srv)], 10)
    assert not killed, killed
    assert p.returncode == 1 and "could not upgrade" in p.stderr, p.stderr


def test_gateway_writers_must_be_1_to_64():
    for k in ("0", "65", "x"):
        p = subprocess.run(
            [str(GATEWAY), "--port", "1", "--targets", "127.0.0.1:1", "--writers", k],
            capture_output=True,
            timeout=10,
        )
        assert p.returncode == 2, k


def test_connections_are_spread_over_the_writers(tmp_path):
    """Connection i goes to writer i mod K: 40 subscribers and the one readiness
    probe that connected (41) over 4 writers is 11, 10, 10, 10."""
    st = Stack(tmp_path, ["--writers", "4"])
    try:
        p, r = st.fanout(tmp_path, 40, ["--ws-threads", "2"])
    finally:
        killed = st.close()
    assert not killed, killed
    assert p.returncode == 0, p.stdout + p.stderr
    line = next(x for x in st.gw_log.read_text().splitlines() if "clients per writer" in x)
    per = sorted(int(x) for x in line.rsplit(":", 1)[1].split(","))
    assert per == [10, 10, 10, 11], line
