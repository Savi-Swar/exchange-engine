"""Binary order entry (exchange_server --binary-port, EBO1) against a real shard.

The same events as gRPC SubmitStream for the same script; the response bytes are
the shard's own event log; pipelining and frames split across reads; a malformed
frame closes only its connection; a client that never reads cannot block another;
loadgen --mode binary. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import json
import os
import socket
import struct
import subprocess
import threading
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools import binentry as be
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc
from exchange_tools.procstop import stop

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
LOADGEN = BUILD / "src" / "server" / "loadgen"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")


class Venue:
    def __init__(self, root: Path, extra: list[str] | None = None):
        self.logs = root / "s0"
        self.logs.mkdir(parents=True)
        self.port, self.bport = free_port(), free_port()
        self.err = root / "stderr.log"
        self.p = subprocess.Popen(
            [
                str(SERVER),
                "--port",
                str(self.port),
                "--shard",
                "0",
                "--shards",
                "1",
                "--symbols",
                "2",
                "--log-dir",
                str(self.logs),
                "--binary-port",
                str(self.bport),
                *(extra or []),
            ],
            stderr=self.err.open("wb"),
        )
        self.chan = grpc.insecure_channel(f"127.0.0.1:{self.port}")
        try:
            grpc.channel_ready_future(self.chan).result(timeout=10)
        except grpc.FutureTimeoutError:
            self.close()
            raise AssertionError(f"server did not start: {self.err.read_text()[-2000:]}") from None
        self.stub = rpc.ExchangeStub(self.chan)

    def client(self) -> be.Client:
        return be.Client("127.0.0.1", self.bport)

    def close(self) -> str:
        self.chan.close()
        killed = stop([("exchange_server", self.p)], 10)
        assert not killed, killed
        assert self.p.returncode in (0, -15), self.err.read_text()[-2000:]
        return self.err.read_text()


@pytest.fixture
def venue(tmp_path):
    v = Venue(tmp_path)
    yield v
    v.close()


# (kind, symbol, order_id, side, orig, account, price, qty)
def script() -> list[tuple]:
    """Rests on both sides of two symbols, crosses (trades), replaces, cancels (one
    of an unknown id, which is rejected), and asks one Status."""
    out = []
    for k in range(60):
        sym, oid = k % 2, k + 1
        side = be.BUY if k % 3 else be.SELL
        out.append((be.NEW, sym, oid, side, 0, 1 + k % 4, 10_000 + (k % 7) - 3, 1 + k % 5))
        if k % 10 == 9:
            out.append((be.CANCEL, sym, oid - 2, be.BUY, 0, 1 + k % 4, 0, 0))
        if k % 15 == 14:
            out.append((be.REPLACE, sym, 10_000 + k, be.BUY, oid - 1, 1 + k % 4, 9_990, 3))
    # Far from the market, so it rests: a Replace that succeeds.
    out.append((be.NEW, 0, 50_000, be.BUY, 0, 9, 1, 2))
    out.append((be.REPLACE, 0, 50_001, be.BUY, 50_000, 9, 2, 3))
    out.append((be.CANCEL, 0, 999_999, be.BUY, 0, 1, 0, 0))
    out.append((be.STATUS, 1, 2, be.BUY, 0, 0, 0, 0))
    return out


def frames(rows: list[tuple]) -> bytes:
    return b"".join(
        be.request(k, s, o, side=sd, orig_order_id=og, account=a, price=p, qty=q, tag=1_000 + i)
        for i, (k, s, o, sd, og, a, p, q) in enumerate(rows)
    )


def proto(rows: list[tuple]) -> list[pb.OrderRequest]:
    return [
        pb.OrderRequest(
            kind=k,
            symbol=s,
            order_id=o,
            side=sd,
            orig_order_id=og,
            account=a,
            price=p,
            qty=q,
            client_tag=1_000 + i,
        )
        for i, (k, s, o, sd, og, a, p, q) in enumerate(rows)
    ]


def test_binary_gives_the_same_events_as_submit_stream(tmp_path):
    rows = script()
    a, b = Venue(tmp_path / "bin"), Venue(tmp_path / "grpc")
    try:
        c = a.client()
        c.send(frames(rows))
        got_bin = [(t, evs) for t, evs, _ in c.read(len(rows))]
        c.close()
        got_grpc = [
            (
                r.client_tag,
                [
                    be.Event(e.type, e.aux, e.symbol, e.seq, e.id1, e.id2, e.price, e.qty)
                    for e in r.events
                ],
            )
            for r in b.stub.SubmitStream(iter(proto(rows)), timeout=20)
        ]
    finally:
        a.close()
        b.close()
    assert [t for t, _ in got_bin] == [1_000 + i for i in range(len(rows))]
    assert got_bin == got_grpc
    kinds = {e.type for _, evs in got_bin for e in evs}
    assert {0, 1, 2, 3, 4, 5} <= kinds  # accepted, rejected, trade, cancelled, replaced, status


def test_response_bytes_are_the_shard_event_log(tmp_path):
    """Each response body is the engine's 48-byte Events as logged: concatenated in
    order they equal events.bin."""
    rows = script()
    v = Venue(tmp_path)
    c = v.client()
    c.send(frames(rows))
    raw = b"".join(r for _, _, r in c.read(len(rows)))
    c.close()
    v.close()
    assert raw == (v.logs / "events.bin").read_bytes()
    assert len(raw) > 48 * len(rows)


def test_requests_split_one_byte_per_send(venue):
    data = frames(script()[:8])
    s = socket.create_connection(("127.0.0.1", venue.bport), timeout=10)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    for i in range(len(data)):
        s.sendall(data[i : i + 1])
    c = be.Client.__new__(be.Client)
    c.sock, c.buf = s, bytearray()
    assert [t for t, _, _ in c.read(8)] == list(range(1_000, 1_008))
    s.close()


def test_a_malformed_frame_closes_only_its_connection(venue):
    good = frames(script()[:3])
    bad = bytearray(be.request(be.NEW, 0, 77, account=1, price=1, qty=1))
    bad[16] = 9  # kind out of range
    c = venue.client()
    c.send(good + bytes(bad) + good)
    assert [t for t, _, _ in c.read(3)] == [1_000, 1_001, 1_002]  # answered before the close
    with pytest.raises(ConnectionError):
        c.read(1)
    c.close()
    other = venue.client()
    other.send(be.request(be.NEW, 1, 500, side=be.SELL, account=2, price=20_000, qty=1, tag=5))
    assert other.read(1)[0][0] == 5
    other.close()
    assert "1 malformed" in venue.close()
    venue.close = lambda: ""  # already stopped


def test_a_client_that_never_reads_does_not_block_another(venue):
    """200,000 pipelined requests (12.8 MB, about 10 MB of replies) and no reads:
    the server stops reading that connection past 1 MiB unsent and keeps serving."""
    flood = socket.create_connection(("127.0.0.1", venue.bport), timeout=30)
    chunk = b"".join(
        be.request(be.NEW, 0, 100_000 + i, side=be.BUY, account=3, price=5_000, qty=1, tag=i)
        for i in range(10_000)
    )

    def pump():
        try:
            for _ in range(20):
                flood.sendall(chunk)
        except OSError:
            pass

    t = threading.Thread(target=pump, daemon=True)
    t.start()
    time.sleep(1.0)
    c = venue.client()
    t0 = time.monotonic()
    c.send(be.request(be.NEW, 1, 7, side=be.SELL, account=4, price=20_000, qty=1, tag=42))
    assert c.read(1)[0][0] == 42
    assert time.monotonic() - t0 < 2.0
    c.close()
    flood.close()
    t.join(timeout=10)
    log = venue.close()
    venue.close = lambda: ""
    paused = int(log.split(" paused passes")[0].rsplit(" ", 1)[1])
    assert paused > 0, log[-500:]


def test_echo_mode_answers_with_no_events(tmp_path):
    v = Venue(tmp_path, ["--echo"])
    c = v.client()
    c.send(frames(script()[:5]))
    got = c.read(5)
    c.close()
    v.close()
    assert [(t, evs) for t, evs, _ in got] == [(1_000 + i, []) for i in range(5)]


@pytest.mark.parametrize(
    "extra",
    [
        ["--binary-threads", "0"],
        ["--binary-threads", "65"],
        ["--binary-port", "70000"],
        ["--binary-port", "1", "--binary-commit-timeout-ms", "0"],
        ["--binary-port", "1", "--binary-commit-timeout-ms", "60001"],
    ],
    ids=["zero-threads", "too-many-threads", "bad-port", "zero-timeout", "long-timeout"],
)
def test_refused_flags(tmp_path, extra):
    (tmp_path / "s0").mkdir()
    r = subprocess.run(
        [str(SERVER), "--port", str(free_port()), "--log-dir", str(tmp_path / "s0"), *extra],
        capture_output=True,
        timeout=10,
    )
    assert r.returncode == 2, r.stderr.decode()[-1000:]


@pytest.mark.parametrize("client", ["per-symbol", "shared", "tick"])
@pytest.mark.parametrize("threads", [1, 3])
def test_loadgen_binary_mode(tmp_path, threads, client):
    """loadgen --mode binary over the fixture flow: every message answered, in order,
    and the shard's log replays (the e2e check) with the same accepted count."""
    flow = REPO / "fixtures" / "flow_20k.bin"
    v = Venue(tmp_path, ["--binary-threads", str(threads)])
    out = tmp_path / "lg.json"
    r = subprocess.run(
        [
            str(LOADGEN),
            "--targets",
            f"127.0.0.1:{v.bport}",
            "--input",
            str(flow),
            "--count",
            "4000",
            "--mode",
            "binary",
            "--binary-client",
            client,
            "--rate",
            "20000",
            "--json",
            str(out),
        ],
        capture_output=True,
        timeout=60,
    )
    log = v.close()
    assert r.returncode == 0, r.stderr.decode()[-2000:]
    import json

    lg = json.loads(out.read_text())
    assert lg["mode"] == "binary" and lg["binary_client"] == client
    assert lg["errors"] == 0 and lg["messages"] == 4000
    assert lg["rtt"]["count"] == 4000
    assert "4000 requests" in log


def test_loadgen_shared_client_needs_binary_mode(tmp_path):
    r = subprocess.run(
        [
            str(LOADGEN),
            "--targets",
            "127.0.0.1:1",
            "--input",
            str(REPO / "fixtures" / "flow_20k.bin"),
            "--mode",
            "stream",
            "--binary-client",
            "shared",
        ],
        capture_output=True,
        timeout=10,
    )
    assert r.returncode != 0 and b"usage" in r.stderr.lower()


def test_both_binary_clients_give_the_same_shard_log(tmp_path):
    """Every client keeps each symbol's messages in file order, so each symbol's
    events are the same; only the interleaving of symbols (and so the global seq)
    may differ. tick needs a rate: 1M/s sends the 4,000 in about 4 ms of ticks."""
    flow = REPO / "fixtures" / "flow_20k.bin"
    logs = {}
    for client in ("per-symbol", "shared", "tick"):
        v = Venue(tmp_path / client)
        r = subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{v.bport}",
                "--input",
                str(flow),
                "--count",
                "4000",
                "--mode",
                "binary",
                "--binary-client",
                client,
                "--rate",
                "1000000" if client == "tick" else "0",
            ],
            capture_output=True,
            timeout=60,
        )
        v.close()
        assert r.returncode == 0, r.stderr.decode()[-2000:]
        logs[client] = (v.logs / "events.bin").read_bytes()

    def by_symbol(raw: bytes) -> dict[int, list[bytes]]:
        out: dict[int, list[bytes]] = {}
        for k in range(0, len(raw), 48):
            e = raw[k : k + 48]
            out.setdefault(int.from_bytes(e[4:8], "little"), []).append(e[:8] + e[16:])
        return out

    assert len(logs["shared"]) > 48 * 4000
    assert by_symbol(logs["shared"]) == by_symbol(logs["per-symbol"])
    assert by_symbol(logs["tick"]) == by_symbol(logs["per-symbol"])


@pytest.mark.parametrize(
    ("mode", "flags", "expected"),
    [
        ("binary", [], "shared"),
        ("binary", ["--binary-client", "per-symbol"], "per-symbol"),
        ("binary", ["--binary-client", "tick"], "tick"),
        ("stream", [], "none"),
    ],
    ids=["binary-default", "binary-per-symbol", "binary-tick", "stream"],
)
def test_loadgen_records_its_binary_client(tmp_path, mode, flags, expected):
    """shared is the default binary client since 2026-12-12; every run records which
    client it used, and modes other than binary record none."""
    v = Venue(tmp_path)
    out = tmp_path / "lg.json"
    port = v.bport if mode == "binary" else v.port
    r = subprocess.run(
        [
            str(LOADGEN),
            "--targets",
            f"127.0.0.1:{port}",
            "--input",
            str(REPO / "fixtures" / "flow_20k.bin"),
            "--count",
            "500",
            "--mode",
            mode,
            *flags,
            "--rate",
            "5000",
            "--json",
            str(out),
        ],
        capture_output=True,
        timeout=60,
    )
    v.close()
    assert r.returncode == 0, r.stderr.decode()[-2000:]
    lg = json.loads(out.read_text())
    assert lg["binary_client"] == expected and lg["errors"] == 0


class SilentServer:
    """Accepts binary connections and reads every request, but never answers and
    never closes: a server that lost answers."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(64)
        self.port = self.sock.getsockname()[1]
        self.conns: list[socket.socket] = []
        self.stop = False
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while not self.stop:
            try:
                c, _ = self.sock.accept()
            except OSError:
                return
            self.conns.append(c)
            threading.Thread(target=self._drain, args=(c,), daemon=True).start()

    @staticmethod
    def _drain(c):
        try:
            while c.recv(65536):
                pass
        except OSError:
            pass

    def close(self):
        self.stop = True
        self.sock.close()
        for c in self.conns:
            c.close()


@pytest.mark.parametrize("client", ["per-symbol", "shared", "tick"])
def test_loadgen_gives_up_on_a_silent_binary_connection(tmp_path, client):
    """A server that never answers and never closes: loadgen closes the connections
    out after --binary-stall-s, counts every request as an error and every
    connection as stalled, and exits nonzero instead of waiting for ever."""
    srv = SilentServer()
    out = tmp_path / "lg.json"
    try:
        t0 = time.monotonic()
        r = subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{srv.port}",
                "--input",
                str(REPO / "fixtures" / "flow_20k.bin"),
                "--count",
                "2000",
                "--mode",
                "binary",
                "--binary-client",
                client,
                "--rate",
                "20000",
                "--binary-stall-s",
                "1",
                "--json",
                str(out),
            ],
            capture_output=True,
            timeout=30,
        )
        took = time.monotonic() - t0
    finally:
        srv.close()
    assert r.returncode == 1, r.stderr.decode()[-2000:]
    lg = json.loads(out.read_text())
    conns = len(srv.conns)
    assert conns >= 1
    assert lg["binary_stalled_connections"] == conns
    assert lg["errors"] == 2000 and lg["rtt"]["count"] == 0
    assert took < 10, took


class DeafServer(SilentServer):
    """Accepts binary connections and never reads them (a small receive buffer, so a
    client's sends block soon): a server that stopped reading."""

    def __init__(self):
        super().__init__()
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)

    @staticmethod
    def _drain(c):
        pass


@pytest.mark.parametrize("client", ["per-symbol", "shared", "tick"])
def test_loadgen_gives_up_on_a_binary_connection_the_server_stopped_reading(tmp_path, client):
    """A server that never reads: once the socket buffers fill a send moves no bytes.
    loadgen must give up on each connection after --binary-stall-s, name the target
    on stderr, count it as send-stalled and exit 1, not block in send() for ever."""
    # 1M requests (64 MB of frames): far more than the socket buffers hold on Linux,
    # where flow_20k alone (1.3 MB) fit and no send ever blocked
    big = tmp_path / "flow_1m.bin"
    big.write_bytes((REPO / "fixtures" / "flow_20k.bin").read_bytes() * 50)
    srv = DeafServer()
    out = tmp_path / "lg.json"
    try:
        t0 = time.monotonic()
        r = subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{srv.port}",
                "--input",
                str(big),
                "--mode",
                "binary",
                "--binary-client",
                client,
                "--rate",
                "20000000" if client == "tick" else "0",  # tick needs a rate
                "--binary-stall-s",
                "0.5",
                "--json",
                str(out),
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        took = time.monotonic() - t0
    finally:
        srv.close()
    assert r.returncode == 1, r.stderr[-2000:]
    lg = json.loads(out.read_text())
    stalled = lg["binary_send_stalled_connections"]
    assert stalled >= 1, lg  # the sends really blocked: the test is not vacuous
    line = f"send to 127.0.0.1:{srv.port} moved no bytes for 0.500 s"
    assert r.stderr.count(line) == stalled, r.stderr[-2000:]
    assert lg["errors"] > 0 and lg["errors"] + lg["rtt"]["count"] <= 1_000_000, lg
    # every connection gives up within the timeout (the shared client one after the
    # other): far below the test's 60 s, which a blocked send would run into
    assert took < 0.5 * len(srv.conns) + 15, (took, len(srv.conns))


class ResetServer(SilentServer):
    """Reads once from each connection, then closes it with SO_LINGER 0 (a reset)."""

    @staticmethod
    def _drain(c):
        try:
            c.recv(65536)
            c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            c.close()
        except OSError:
            pass


@pytest.mark.parametrize("client", ["per-symbol", "shared", "tick"])
def test_loadgen_names_a_reset_binary_connection_and_does_not_call_it_a_stall(tmp_path, client):
    """A send that fails another way than a timeout (the server reset the connection)
    prints the target and the error, counts no send stall, and exits 1."""
    srv = ResetServer()
    out = tmp_path / "lg.json"
    try:
        r = subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{srv.port}",
                "--input",
                str(REPO / "fixtures" / "flow_20k.bin"),
                "--mode",
                "binary",
                "--binary-client",
                client,
                "--rate",
                "20000",
                "--binary-stall-s",
                "0.5",
                "--json",
                str(out),
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
    finally:
        srv.close()
    assert r.returncode == 1, r.stderr[-2000:]
    assert f"send to 127.0.0.1:{srv.port} failed: " in r.stderr, r.stderr[-2000:]
    assert "moved no bytes" not in r.stderr, r.stderr[-2000:]
    lg = json.loads(out.read_text())
    assert lg["binary_send_stalled_connections"] == 0 and lg["errors"] > 0, lg


@pytest.mark.parametrize("stall", ["0", "0.0005"])
def test_loadgen_refuses_a_binary_stall_under_1ms(stall):
    # 0 would mean no send timeout, and so would anything under 1 us (a zero timeval)
    r = subprocess.run(
        [
            str(LOADGEN),
            "--targets",
            "127.0.0.1:1",
            "--input",
            str(REPO / "fixtures" / "flow_20k.bin"),
            "--mode",
            "binary",
            "--binary-stall-s",
            stall,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert r.returncode == 2, r.stderr[-2000:]


def uneven_flow(path: Path) -> list[tuple[int, int]]:
    """360 resting buys, 300 on symbol 0 and 60 on symbol 1, five of symbol 0 then one
    of symbol 1; returns each message's (symbol, index on its symbol) in file order."""
    from exchange_tools import wire as w

    recs, order, seen = [], [], [0, 0]
    for n in range(360):
        sym = 1 if n % 6 == 5 else 0
        recs.append(w.MSG.pack(w.NEW, w.BUY, w.GTC, 0, sym, n + 1, 0, 7, 0, 100 + n % 50, 1))
        order.append((sym, seen[sym]))
        seen[sym] += 1
    path.write_bytes(b"".join(recs))
    return order


def read_client_trace(path: Path) -> list[tuple[int, int, int]]:
    """loadgen --trace: (sent ns, symbol, index on its connection) per answered request."""
    import struct

    data = path.read_bytes()
    magic, size, n, _warmup = struct.unpack_from("<4Q", data)
    assert magic == 0x31494C4344524F45 and size == 32
    return [
        (sent, sym, seq)
        for sym, _, seq, sent, _got in struct.iter_unpack("<IIQqq", data[32 : 32 + n * size])
    ]


@pytest.mark.parametrize("pace", ["file", "symbol"])
def test_loadgen_pace_file_sends_the_input_in_its_own_order_at_one_rate(tmp_path, pace):
    """--pace file: message n of the file goes out at start + n / rate, so the sends are
    in file order and span the whole input at the total rate. The default paces each
    symbol at rate / symbols: symbol 1's 60 messages go out alongside symbol 0's first
    60, not one in six through the run."""
    flow = tmp_path / "uneven.bin"
    order = uneven_flow(flow)
    v = Venue(tmp_path)
    trace, out = tmp_path / "client.trace", tmp_path / "lg.json"
    rate = 3000
    r = subprocess.run(
        [str(LOADGEN), "--targets", f"127.0.0.1:{v.bport}", "--input", str(flow),
         "--mode", "binary", "--rate", str(rate), "--trace", str(trace), "--json", str(out),
         *(["--pace", pace] if pace == "file" else [])],
        capture_output=True,
        timeout=60,
    )  # fmt: skip
    v.close()
    assert r.returncode == 0, r.stderr.decode()[-2000:]
    lg = json.loads(out.read_text())
    assert lg["pace"] == pace and lg["errors"] == 0 and lg["messages"] == 360
    sends = sorted(read_client_trace(trace))
    assert len(sends) == 360
    sent_order = [(sym, seq) for _, sym, seq in sends]
    span_s = (sends[-1][0] - sends[0][0]) / 1e9
    if pace == "file":
        assert sent_order == order
        # one total rate: never ahead of schedule, and not rate / symbols (twice as long);
        # a late send moves only itself, so the slack covers the last one's lateness
        assert 0.95 * 359 / rate <= span_s < 1.6 * 359 / rate, span_s
    else:
        assert sent_order != order
        # symbol 1 is done after its 60th slot at rate / 2 per symbol
        last_sym1 = max(t for t, sym, _ in sends if sym == 1)
        assert last_sym1 < sends[-1][0]
        assert sum(1 for _, sym, seq in sends[:120] if sym == 1) == 60


@pytest.mark.parametrize(
    "extra",
    [
        ["--mode", "binary", "--binary-client", "per-symbol", "--pace", "file"],
        ["--mode", "stream", "--pace", "file"],
        ["--mode", "binary", "--pace", "input"],
    ],
)
def test_loadgen_pace_file_is_for_the_shared_binary_client_only(extra):
    r = subprocess.run(
        [str(LOADGEN), "--targets", "127.0.0.1:1", "--input",
         str(REPO / "fixtures" / "flow_20k.bin"), *extra],
        capture_output=True,
        timeout=10,
    )  # fmt: skip
    assert r.returncode != 0 and b"usage" in r.stderr.lower()


@pytest.mark.parametrize("client", ["shared", "tick"])
def test_loadgen_tick_client_sends_once_per_connection_per_tick(tmp_path, client):
    """--binary-client tick: every request that came due by a tick goes out in one
    send() per connection. With a 50 ms tick at 20,000/s about 1,000 requests share a
    tick, so a connection's sent times take a handful of values, and a request waits
    for its tick in response_time (from its intended time), not in rtt (from its send).
    shared sends each request alone: one send() per request."""
    flow = REPO / "fixtures" / "flow_20k.bin"
    v = Venue(tmp_path)
    trace, out = tmp_path / "client.trace", tmp_path / "lg.json"
    n, rate, tick_us = 4000, 20000, 50000
    extra = ["--binary-tick-us", str(tick_us)] if client == "tick" else []
    r = subprocess.run(
        [str(LOADGEN), "--targets", f"127.0.0.1:{v.bport}", "--input", str(flow),
         "--count", str(n), "--mode", "binary", "--binary-client", client,
         "--rate", str(rate), "--trace", str(trace), "--json", str(out), *extra],
        capture_output=True,
        timeout=60,
    )  # fmt: skip
    v.close()
    assert r.returncode == 0, r.stderr.decode()[-2000:]
    lg = json.loads(out.read_text())
    assert lg["binary_client"] == client and lg["errors"] == 0 and lg["messages"] == n
    sends = read_client_trace(trace)
    assert len(sends) == n
    conns = len({sym for _, sym, _ in sends})
    span_s = (max(t for t, _, _ in sends) - min(t for t, _, _ in sends)) / 1e9
    if client == "shared":
        assert lg["binary_tick_us"] == 0 and lg["binary_sends"] == n
        return
    assert lg["binary_tick_us"] == tick_us
    # --pace symbol: connection c's requests span len_c * conns / rate, so it is sent in
    # about that / tick + 1 ticks: one send per tick, in every tick (each connection has
    # hundreds of requests due per 50 ms tick), so a sender that skips ticks shows here
    tick_s = tick_us / 1e6
    expect = {
        sym: sum(1 for _, s, _ in sends if s == sym) * conns / rate / tick_s + 1
        for sym in {s for _, s, _ in sends}
    }
    for sym, e in expect.items():
        times = {t for t, s, _ in sends if s == sym}
        assert e - 3 <= len(times) <= e + 2, (sym, len(times), e)
        # the period itself: the median gap between a connection's sends is one tick (a
        # sender ticking at twice the period, or half, shows here whatever the count)
        ts = sorted(times)
        gaps = sorted(ts[k + 1] - ts[k] for k in range(len(ts) - 1))
        assert gaps and 0.6 * tick_us * 1e3 < gaps[len(gaps) // 2] < 1.4 * tick_us * 1e3, (
            sym,
            [g / 1e6 for g in gaps],
        )
    total = sum(expect.values())
    assert total - 3 * conns <= lg["binary_sends"] <= total + 2 * conns, (lg["binary_sends"], total)
    # a request due just after a tick waits for the next one: behind schedule by most of
    # a tick (shared sends each at its time, about 0)
    assert lg["max_behind_schedule_ns"] > 0.5 * tick_us * 1e3, lg["max_behind_schedule_ns"]
    # nothing goes out before it is due: with --pace symbol request i of a connection is
    # due at start + i * conns / rate; start_steady_ns is loadgen's start on the trace's
    # clock, so a late sender never looks early (1 us for the due time's rounding)
    t0 = lg["start_steady_ns"]
    # ... and the first request goes out in the first tick, at the start: a schedule one
    # slot late would miss it and send a tick later. Half a tick of slack for a late
    # wake. On Linux (CI) the first wake is on time, so a slot-late schedule fails here;
    # macOS coalesces loadgen's first sleep (300 ms to the start) by about 10 ms, by
    # which time request 0 is due either way, so there this only bounds the first send
    first = min(t for t, _, _ in sends)
    assert first - t0 < 0.5 * tick_us * 1e3, (first - t0) / 1e6
    early = [(sym, seq) for t, sym, seq in sends if t - t0 < seq * conns / rate * 1e9 - 1e3]
    assert not early, early[:5]
    assert span_s >= (n - 1) / rate - tick_us / 1e6, span_s
    # a request waits half a tick on average for its batch: response_time, not rtt
    wait_ns = lg["response_time"]["p50_ns"] - lg["rtt"]["p50_ns"]
    assert wait_ns > 0.25 * tick_us * 1e3, (wait_ns, lg["rtt"], lg["response_time"])


@pytest.mark.parametrize(
    "extra",
    [
        ["--binary-client", "tick", "--rate", "0"],  # a tick needs intended times
        ["--binary-client", "tick"],  # no --rate at all
        ["--binary-client", "tick", "--rate", "1000", "--binary-tick-us", "0.5"],
        ["--binary-client", "tick", "--rate", "1000", "--binary-tick-us", "2000000"],
        ["--binary-client", "shared", "--rate", "1000", "--binary-tick-us", "50"],
        ["--binary-client", "per-symbol", "--rate", "1000", "--binary-tick-us", "50"],
        ["--binary-client", "tick", "--rate", "1000", "--start-at-unix-ms", "-5"],
    ],
    ids=["rate-0", "no-rate", "tick-0.5us", "tick-2s", "shared", "per-symbol", "start-negative"],
)
def test_loadgen_refuses_a_tick_it_cannot_keep(extra):
    r = subprocess.run(
        [str(LOADGEN), "--targets", "127.0.0.1:1", "--input",
         str(REPO / "fixtures" / "flow_20k.bin"), "--mode", "binary", *extra],
        capture_output=True,
        text=True,
        timeout=10,
    )  # fmt: skip
    assert r.returncode == 2 and "usage" in r.stderr.lower(), r.stderr[-2000:]


def test_loadgen_starts_at_the_wall_clock_instant_it_is_given(tmp_path):
    """--start-at-unix-ms: message 0 is due at that wall-clock instant, not 300 ms after
    connecting; the JSON's start_unix_ns is that instant and end_unix_ns the last answer."""
    v = Venue(tmp_path)
    out = tmp_path / "lg.json"
    at_ms = int(time.time() * 1000) + 1500
    r = subprocess.run(
        [str(LOADGEN), "--targets", f"127.0.0.1:{v.bport}", "--input",
         str(REPO / "fixtures" / "flow_20k.bin"), "--count", "1000", "--mode", "binary",
         "--binary-client", "tick", "--rate", "10000", "--start-at-unix-ms", str(at_ms),
         "--json", str(out)],
        capture_output=True,
        timeout=60,
    )  # fmt: skip
    done_ns = time.time_ns()
    v.close()
    assert r.returncode == 0, r.stderr.decode()[-2000:]
    lg = json.loads(out.read_text())
    assert lg["errors"] == 0 and lg["messages"] == 1000
    # the steady/wall conversion is read once, so the start is the instant to well under 1 ms
    assert abs(lg["start_unix_ns"] - at_ms * 1_000_000) < 1_000_000, lg["start_unix_ns"]
    span = lg["end_unix_ns"] - lg["start_unix_ns"]
    assert abs(span - lg["seconds"] * 1e9) < 1e6, (span, lg["seconds"])
    assert span >= 0.099e9  # 1,000 at 10,000/s: the last is due 99.9 ms in
    assert lg["end_unix_ns"] <= done_ns


@pytest.mark.parametrize("ahead_ms", [-1000, 100])
def test_loadgen_refuses_a_start_it_cannot_make(tmp_path, ahead_ms):
    """A start already past, or under 300 ms away, fails the run instead of starting late."""
    v = Venue(tmp_path)
    at_ms = int(time.time() * 1000) + ahead_ms
    r = subprocess.run(
        [str(LOADGEN), "--targets", f"127.0.0.1:{v.bport}", "--input",
         str(REPO / "fixtures" / "flow_20k.bin"), "--count", "100", "--mode", "binary",
         "--binary-client", "tick", "--rate", "10000", "--start-at-unix-ms", str(at_ms)],
        capture_output=True,
        text=True,
        timeout=60,
    )  # fmt: skip
    v.close()
    assert r.returncode == 1, r.stderr[-2000:]
    assert "under 300 ms away or past" in r.stderr, r.stderr[-2000:]
