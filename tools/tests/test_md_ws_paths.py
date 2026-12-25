"""md_ws_gateway's two opt-in paths (--writer-wait epoll, --write-mode shared) beside
the original (poll, copy): the slow-consumer cutoff, a slow reader whose frames the
gateway writes in pieces, a snapshot larger than the socket buffers, and connections
that close while a batch is being written. Every test runs on every path; epoll
paths are Linux only. Needs the gRPC build."""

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

pytestmark = pytest.mark.skipif(
    not (SERVER.is_file() and GATEWAY.is_file()), reason="needs the gRPC build"
)

LINUX = sys.platform.startswith("linux")
PATHS = [
    pytest.param(("poll", "copy"), id="poll-copy"),
    pytest.param(("poll", "shared"), id="poll-shared"),
    pytest.param(
        ("epoll", "copy"),
        id="epoll-copy",
        marks=pytest.mark.skipif(not LINUX, reason="epoll is Linux only"),
    ),
    pytest.param(
        ("epoll", "shared"),
        id="epoll-shared",
        marks=pytest.mark.skipif(not LINUX, reason="epoll is Linux only"),
    ),
]
CLOSE_1009 = b"\x88\x0f\x03\xf1slow consumer"  # the gateway's slow-consumer close frame


def wait_port(port: int) -> None:
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"port {port} never opened")


class Venue:
    """One shard and a gateway on the given path, with clean environment defaults
    (the flags alone pick the path; path None passes neither flag)."""

    def __init__(self, tmp: Path, path: tuple[str, str] | None, extra: list[str] | None = None):
        self.log = tmp / "gw.log"
        self.port, self.ws = free_port(), free_port()
        (tmp / "s0").mkdir()
        self.srv = subprocess.Popen(
            [str(SERVER), "--port", str(self.port), "--shards", "1", "--symbols", "2"]
            + ["--log-dir", str(tmp / "s0")],
            stderr=subprocess.DEVNULL,
        )
        self.chan = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        grpc.channel_ready_future(self.chan).result(timeout=10)
        self.stub = rpc.ExchangeStub(self.chan)
        env = {
            k: v
            for k, v in os.environ.items()
            if k not in ("EXCHANGE_WS_WRITER_WAIT", "EXCHANGE_WS_WRITE_MODE")
        }
        env["EXCHANGE_TEST_WS_SNDBUF"] = "8192"  # short writes after a few KB unread
        flags = [] if path is None else ["--writer-wait", path[0], "--write-mode", path[1]]
        self.gw = subprocess.Popen(
            [str(GATEWAY), "--port", str(self.ws), "--targets", f"127.0.0.1:{self.port}"]
            + ["--symbols", "2", *flags, *(extra or [])],
            stderr=self.log.open("w"),
            env=env,
        )
        wait_port(self.ws)
        time.sleep(0.3)  # the gateway's book has the shard's (empty) snapshot
        self.next_id = 1

    def rest(self, n: int, price0: int, symbol: int = 0) -> list[int]:
        """n resting buys at distinct prices (no asks: nothing trades), each one L2
        update; pipelined futures, waited for in order. Returns the prices."""
        futs, prices = [], []
        for i in range(n):
            req = pb.OrderRequest(
                kind=pb.OrderRequest.NEW,
                side=pb.OrderRequest.BUY,
                symbol=symbol,
                order_id=self.next_id,
                account=1,
                price=price0 + i,
                qty=10,
            )
            self.next_id += 1
            prices.append(price0 + i)
            futs.append(self.stub.Submit.future(req, timeout=30))
        for f in futs:
            f.result()
        return prices

    def close(self) -> str:
        """Stops the gateway and the shard; returns the gateway's log."""
        killed = procstop.stop([("md_ws_gateway", self.gw)], 10)
        killed += procstop.stop([("exchange_server", self.srv)], 10)
        self.chan.close()
        assert not killed, killed
        assert self.gw.returncode == 0, self.log.read_text()
        return self.log.read_text()


def exit_counts(log: str) -> dict:
    m = re.search(
        r"(\d+) updates received, (\d+) frames sent, (\d+) clients served, (\d+) dropped "
        r"\(slow\), (\d+) writer\(s\), wait (\w+), write (\w+)",
        log,
    )
    assert m, log
    keys = ("updates", "frames", "served", "dropped", "writers")
    out = dict(zip(keys, (int(x) for x in m.groups()[:5]), strict=True))
    out["wait"], out["write"] = m.group(6), m.group(7)
    out["short"] = sum(int(x) for x in re.findall(r"writer \d+ passes .* short (\d+)", log))
    out["passes"] = sum(int(x) for x in re.findall(r"writer \d+ passes (\d+) ", log))
    return out


class RawWs:
    """A websocket client on a plain socket: the upgrade, then the server's bytes as
    they come. rcvbuf (set before connect) keeps the kernel's share of a backlog small."""

    def __init__(self, port: int, query: str = "symbols=0", rcvbuf: int | None = None):
        self.s = socket.socket()
        if rcvbuf:
            self.s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        self.s.connect(("127.0.0.1", port))
        self.s.settimeout(10)  # a gateway that never reads the upgrade fails, not hangs
        key = base64.b64encode(os.urandom(16)).decode()
        self.s.sendall(
            f"GET /?{query} HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\n"
            f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n".encode()
        )
        self.buf = b""
        while b"\r\n\r\n" not in self.buf:
            b = self.s.recv(4096)
            assert b, "closed during the upgrade"
            self.buf += b
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        assert head.startswith(b"HTTP/1.1 101"), head
        self.raw = bytearray(self.buf)  # every byte after the upgrade, for the tail check
        self.frames: list[tuple[int, bytes]] = []
        self.pos = 0  # raw[:pos] is parsed into frames (incremental: a reader keeps up)

    def parse(self) -> list[tuple[int, bytes]]:
        got, self.pos = parse_frames(self.raw, self.pos)
        self.frames += got
        return self.frames

    def read_all(self, until, timeout: float = 30.0) -> tuple[list[tuple[int, bytes]], bool]:
        """Reads until until(frames) is true, EOF or timeout; returns the parsed frames
        and whether the stream ended (EOF or reset). A frame that does not parse ends
        the parse (the bytes stay in self.raw)."""
        self.s.settimeout(0.5)
        deadline = time.time() + timeout
        ended = False
        while time.time() < deadline:
            if until(self.parse()):
                return self.frames, ended
            try:
                b = self.s.recv(1 << 16)
            except TimeoutError:
                continue
            except OSError:
                ended = True
                break
            if not b:
                ended = True
                break
            self.raw += b
        return self.parse(), ended

    def reset(self) -> None:
        """Close with SO_LINGER 0: the gateway's next write to it fails."""
        self.s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        self.s.close()

    def close(self) -> None:
        with contextlib.suppress(OSError):
            self.s.close()


def parse_frames(b: bytes | bytearray, i: int = 0) -> tuple[list[tuple[int, bytes]], int]:
    """Server frames (unmasked) from offset i of b, and the offset after the last whole
    one; stops at a partial frame."""
    out = []
    while i + 2 <= len(b):
        op, n, h = b[i] & 0x0F, b[i + 1] & 0x7F, 2
        if n == 126:
            if i + 4 > len(b):
                break
            n, h = int.from_bytes(b[i + 2 : i + 4], "big"), 4
        elif n == 127:
            if i + 10 > len(b):
                break
            n, h = int.from_bytes(b[i + 2 : i + 10], "big"), 10
        if i + h + n > len(b):
            break
        out.append((op, bytes(b[i + h : i + h + n])))
        i += h + n
    return out, i


def texts(frames: list[tuple[int, bytes]]) -> list[dict]:
    import json

    return [json.loads(p) for op, p in frames if op == 0x1]


def l2(msgs: list[dict]) -> list[dict]:
    return [m for m in msgs if m["t"] == "l2"]


def drain_reader(ws: RawWs, n_l2: int, out: list, timeout: float = 60.0) -> None:
    """Thread body: read continuously until n_l2 l2 frames arrived."""
    frames, _ = ws.read_all(lambda f: count_l2(f) >= n_l2, timeout)
    out.extend(texts(frames))


def count_l2(frames: list[tuple[int, bytes]]) -> int:
    return sum(1 for op, p in frames if op == 0x1 and p.startswith(b'{"t":"l2"'))


def check_stream(msgs: list[dict], prices: list[int]) -> None:
    """Every frame parsed (the caller's parse stopped at no garbage), the l2 frames
    are the orders' levels, once each, in sequence order. The orders are pipelined,
    so the shard may apply them in any order: prices are compared as a set."""
    ls = l2(msgs)
    assert sorted(m["px"] for m in ls) == sorted(prices), (len(ls), len(prices))
    seqs = [m["seq"] for m in ls]
    assert seqs == sorted(seqs) and len(set(seqs)) == len(seqs)


@pytest.mark.parametrize("path", PATHS)
def test_the_exit_line_names_the_path_and_prints_pass_stats(tmp_path, path):
    v = Venue(tmp_path, path, ["--writers", "2"])
    try:
        ws = RawWs(v.ws)
        prices = v.rest(20, 1000)
        frames, _ = ws.read_all(lambda f: count_l2(f) >= 20)
        ws.close()
    finally:
        log = v.close()
    check_stream(texts(frames), prices)
    c = exit_counts(log)
    assert (c["wait"], c["write"], c["writers"]) == (*path, 2)
    assert c["passes"] > 0
    assert len(re.findall(r"writer \d+ passes \d+ sampled \d+ pass_us p50 ", log)) == 2


@pytest.mark.parametrize("path", PATHS)
def test_a_slow_consumer_is_cut_off_and_the_others_get_everything(tmp_path, path):
    """A client that reads nothing while ~500 KB of frames go out is closed with
    1009 once its unsent bytes pass --max-buffer-bytes; a client that reads on gets
    every update. The close frame is the last thing on the slow client's stream.
    (macOS grows a loopback receive buffer past SO_RCVBUF, to ~330 KB here, hence
    the volume; Linux keeps the 4 KB asked for.)"""
    v = Venue(tmp_path, path, ["--max-buffer-bytes", "100000"])
    fast_msgs: list[dict] = []
    try:
        slow = RawWs(v.ws, rcvbuf=4096)
        fast = RawWs(v.ws)
        t = threading.Thread(target=drain_reader, args=(fast, 8000, fast_msgs), daemon=True)
        t.start()
        prices = v.rest(8000, 10000)
        t.join(timeout=60)
        _, ended = slow.read_all(lambda f: False, timeout=20)
        slow.close()
        fast.close()
    finally:
        log = v.close()
    check_stream(fast_msgs, prices)
    why = f"slow client read {len(slow.raw)} bytes; gateway {exit_counts(log)}"
    assert ended, "the gateway never closed the slow client: " + why
    assert bytes(slow.raw).endswith(CLOSE_1009), why
    assert exit_counts(log)["dropped"] == 1, why


@pytest.mark.parametrize("path", PATHS)
def test_a_slow_reader_under_the_limit_gets_every_frame_whole(tmp_path, path):
    """A client that reads nothing while 3,000 updates go out, then reads: the gateway
    wrote its frames in pieces (short writes, counted at exit), and every frame
    arrives whole and in order."""
    v = Venue(tmp_path, path)
    try:
        slow = RawWs(v.ws, rcvbuf=4096)
        prices = v.rest(3000, 20000)
        time.sleep(0.5)
        frames, ended = slow.read_all(lambda f: count_l2(f) >= 3000, timeout=60)
        slow.close()
    finally:
        log = v.close()
    assert not ended
    check_stream(texts(frames), prices)
    assert exit_counts(log)["short"] > 0, "no write stopped short: the test did not test it"


@pytest.mark.parametrize("path", PATHS)
def test_a_snapshot_larger_than_the_socket_buffers_then_live(tmp_path, path):
    """1,500 resting levels, then a slow client joins: its snapshot does not fit the
    socket buffers. Live updates sent while it is still unsent queue behind it. All of
    it arrives: snapshot_begin, every level, snapshot_end, then the live levels."""
    v = Venue(tmp_path, path, ["--depth", "2000"])
    try:
        seeded = v.rest(1500, 30000)
        time.sleep(0.5)  # the gateway's book has every level
        slow = RawWs(v.ws, rcvbuf=4096)
        time.sleep(0.3)
        live = v.rest(200, 40000)
        time.sleep(0.3)
        frames, ended = slow.read_all(lambda f: count_l2(f) >= 200, timeout=60)
        slow.close()
    finally:
        log = v.close()
    assert not ended
    msgs = texts(frames)
    kinds = [m["t"] for m in msgs if m["t"] != "heartbeat"]
    assert kinds[0] == "snapshot_begin" and kinds[1501] == "snapshot_end"
    assert sorted(m["px"] for m in msgs if m["t"] == "snap") == seeded
    snap_seq = msgs[0]["seq"]
    check_stream(msgs, live)
    assert all(m["seq"] > snap_seq for m in l2(msgs))
    assert exit_counts(log)["short"] > 0


@pytest.mark.parametrize("path", PATHS)
def test_connections_that_close_mid_batch_leave_the_rest_whole(tmp_path, path):
    """40 clients reset their connections at staggered times while 2,000 updates go
    out on 2 writers; two clients that stay get every update in order, and the
    gateway serves on and exits cleanly."""
    v = Venue(tmp_path, path, ["--writers", "2"])
    got_a: list[dict] = []
    got_b: list[dict] = []
    try:
        a, b = RawWs(v.ws), RawWs(v.ws)
        quitters = [RawWs(v.ws, rcvbuf=4096) for _ in range(40)]
        ta = threading.Thread(target=drain_reader, args=(a, 2000, got_a), daemon=True)
        tb = threading.Thread(target=drain_reader, args=(b, 2000, got_b), daemon=True)
        ta.start()
        tb.start()

        def quit_slowly() -> None:
            for q in quitters:
                time.sleep(0.02)
                q.reset()

        tq = threading.Thread(target=quit_slowly, daemon=True)
        tq.start()
        prices = v.rest(2000, 50000)
        tq.join(timeout=30)
        ta.join(timeout=60)
        tb.join(timeout=60)
        late = RawWs(v.ws)  # still accepting and serving after the resets
        more = v.rest(5, 60000)
        frames, _ = late.read_all(lambda f: count_l2(f) >= 5)
        for s in (a, b, late):
            s.close()
    finally:
        log = v.close()
    check_stream(got_a, prices)
    assert l2(got_a) == l2(got_b)
    check_stream(texts(frames), more)
    assert exit_counts(log)["served"] >= 43


def test_with_neither_flag_nor_env_the_gateway_takes_poll_and_copy(tmp_path):
    """The defaults: no --writer-wait, no --write-mode, neither environment variable."""
    v = Venue(tmp_path, None)
    try:
        ws = RawWs(v.ws)
        prices = v.rest(10, 1000)
        frames, _ = ws.read_all(lambda f: count_l2(f) >= 10)
        ws.close()
    finally:
        log = v.close()
    check_stream(texts(frames), prices)
    assert "writer(s), wait poll, write copy\n" in log.splitlines(keepends=True)[0], log
    c = exit_counts(log)
    assert (c["wait"], c["write"]) == ("poll", "copy")


LIMIT = 100_000  # --max-buffer-bytes in the two bound tests
# What the kernel holds of a client's backlog on Linux, outside the gateway's buffer:
# EXCHANGE_TEST_WS_SNDBUF=8192 and SO_RCVBUF 4096 (each doubled by the kernel), so about
# 25 KB; the tests allow up to 40 KB. macOS grows a loopback receive buffer past
# SO_RCVBUF (to ~330 KB), so these two run on Linux only.
SLACK = 40_000
linux_only = pytest.mark.skipif(not LINUX, reason="socket slack is bounded on Linux only")


def send_until(v: Venue, fast: RawWs, target: int, price0: int) -> list[int]:
    """Resting orders in blocks of 50 until the fast client, reading on, has `target`
    bytes after its upgrade; a slow client that joined first is offered the same bytes."""
    prices: list[int] = []
    while len(fast.raw) < target:
        prices += v.rest(50, price0 + len(prices))
        fast.read_all(l2_at_least(len(prices)))
    return prices


def l2_at_least(n: int):
    return lambda f: count_l2(f) >= n


@linux_only
@pytest.mark.parametrize("path", PATHS)
def test_a_backlog_between_1x_and_2x_the_limit_is_cut(tmp_path, path):
    """A client that reads nothing is offered 170 KB: at least 130 KB of it (170 KB less
    the slack) waits in the gateway, past the 100 KB limit and under twice it. It gets
    the 1009 close, and what it read before it is within the slack."""
    v = Venue(tmp_path, path, ["--max-buffer-bytes", str(LIMIT)])
    try:
        slow = RawWs(v.ws, rcvbuf=4096)
        fast = RawWs(v.ws)
        send_until(v, fast, 170_000, 10000)
        offered = len(fast.raw)
        time.sleep(1.0)
        _, ended = slow.read_all(lambda f: False, timeout=5)
        slow.close()
        fast.close()
    finally:
        log = v.close()
    assert LIMIT + SLACK < offered < 2 * LIMIT, offered
    why = f"offered {offered} bytes, slow client read {len(slow.raw)}; gateway {exit_counts(log)}"
    assert ended, "the gateway never cut the slow client: " + why
    assert bytes(slow.raw).endswith(CLOSE_1009), why
    assert len(slow.raw) - len(CLOSE_1009) <= SLACK, why
    assert exit_counts(log)["dropped"] == 1, why


@linux_only
@pytest.mark.parametrize("path", PATHS)
def test_a_backlog_under_the_limit_arrives_whole(tmp_path, path):
    """A client that reads nothing is offered 92 KB to 99 KB, under the 100 KB limit even
    counted whole: it is not cut, and then reads every frame. (A cut at half the limit
    would fire: at least 52 KB of it waits in the gateway.)"""
    v = Venue(tmp_path, path, ["--max-buffer-bytes", str(LIMIT)])
    try:
        slow = RawWs(v.ws, rcvbuf=4096)
        fast = RawWs(v.ws)
        prices = send_until(v, fast, 92_000, 10000)
        offered = len(fast.raw)
        time.sleep(1.0)
        frames, ended = slow.read_all(lambda f: count_l2(f) >= len(prices), timeout=30)
        slow.close()
        fast.close()
    finally:
        log = v.close()
    assert offered < LIMIT, offered
    why = f"offered {offered} bytes, slow client read {len(slow.raw)}; gateway {exit_counts(log)}"
    assert not ended, "the gateway closed a client under the limit: " + why
    check_stream(texts(frames), prices)
    assert exit_counts(log)["dropped"] == 0, why


@pytest.mark.parametrize("path", PATHS)
def test_frames_sent_is_every_text_frame_the_clients_got(tmp_path, path):
    """Three clients (symbol 0, symbol 1, both) read until the gateway exits: the exit
    line's frames sent equals the text frames they received in all (snapshot, l2,
    heartbeats), and each got its own symbols' updates."""
    v = Venue(tmp_path, path)
    clients = [RawWs(v.ws, q) for q in ("symbols=0", "symbols=1", "symbols=0,1")]
    got: list[list] = [[], [], []]

    def read_to_eof(i: int) -> None:
        frames, _ = clients[i].read_all(lambda f: False, timeout=60)
        got[i] = frames

    readers = [threading.Thread(target=read_to_eof, args=(i,), daemon=True) for i in range(3)]
    try:
        for t in readers:
            t.start()
        p0 = v.rest(300, 1000, symbol=0)
        p1 = v.rest(200, 5000, symbol=1)
        deadline = time.time() + 30
        while count_l2(clients[2].frames) < 500 and time.time() < deadline:
            time.sleep(0.05)
    finally:
        log = v.close()
    for t in readers:
        t.join(timeout=70)
    for c in clients:
        c.close()
    assert [count_l2(g) for g in got] == [300, 200, 500]
    check_stream(texts(got[0]), p0)
    check_stream(texts(got[1]), p1)
    received = sum(1 for g in got for op, _ in g if op == 0x1)
    assert exit_counts(log)["frames"] == received, (exit_counts(log), received)
