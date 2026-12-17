"""loadgen's two stream clients send the same thing (src/server/loadgen_main.cpp).

--stream-client sync gives each symbol a sender and a reader thread; callback drives
the same streams through gRPC's callback API from a few pacer threads. For both:
  * every message reaches its shard once, in its symbol's order (the shards' own
    input logs say so), and every one is answered;
  * a stall in the venue shows in rtt;
  * a send that had to wait (here: for the connection) is late, which shows in
    response_time and max_behind_schedule_ns and not in rtt;
  * with no rate (closed loop) response_time is rtt;
  * every stream has its own connection, or with --stream-channels per-target the
    callback client's streams share one;
  * a stream the venue ends counts every later order as an error, the stream as
    failed, and loadgen exits 1 instead of waiting.
Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from concurrent import futures
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools import wire as w
from exchange_tools.gen_flow import generate, write
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
LOADGEN = BUILD / "src" / "server" / "loadgen"
SERVER = BUILD / "src" / "server" / "exchange_server"

pytestmark = pytest.mark.skipif(
    not (LOADGEN.is_file() and SERVER.is_file()), reason="gRPC build not found"
)

CLIENTS = [
    pytest.param(["--stream-client", "sync"], id="sync"),
    pytest.param(["--stream-client", "callback"], id="callback"),
]
SYMBOLS, SHARDS = 5, 2


def loadgen(targets: list[str], flow: Path, out: Path, *args: str, timeout: float = 60):
    p = subprocess.run(
        [
            str(LOADGEN),
            "--targets",
            ",".join(targets),
            "--input",
            str(flow),
            "--mode",
            "stream",
            "--warmup",
            "0",
            "--json",
            str(out),
            *args,
        ],
        capture_output=True,
        timeout=timeout,
    )
    return p, (json.loads(out.read_text()) if out.is_file() else None)


@pytest.fixture
def shards(tmp_path):
    """Two unreplicated shards of a five-symbol venue (3 symbols on one, 2 on the other)."""
    procs, ports = [], []
    for s in range(SHARDS):
        (tmp_path / f"s{s}").mkdir()
        ports.append(free_port())
        procs.append(
            subprocess.Popen(
                [
                    str(SERVER),
                    "--port",
                    str(ports[-1]),
                    "--shard",
                    str(s),
                    "--shards",
                    str(SHARDS),
                    "--symbols",
                    str(SYMBOLS),
                    "--log-dir",
                    str(tmp_path / f"s{s}"),
                ],
                stderr=(tmp_path / f"s{s}.err").open("wb"),
            )
        )

    def stop() -> None:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                raise AssertionError("a shard was still running 5 s after SIGTERM") from None

    try:
        for port in ports:
            ch = grpc.insecure_channel(f"127.0.0.1:{port}")
            grpc.channel_ready_future(ch).result(timeout=10)
            ch.close()
        yield ports, stop
    finally:
        stop()


def by_symbol(msgs) -> dict[int, list[bytes]]:
    out: dict[int, list[bytes]] = {}
    for m in msgs:
        out.setdefault(m.symbol, []).append(m.pack())
    return out


@pytest.mark.parametrize(
    "args,pacers",
    [
        (["--stream-client", "sync"], 0),
        (["--stream-client", "callback"], SHARDS),  # default: one pacer per target
        (["--stream-client", "callback", "--stream-pacers", "1"], 1),
        (["--stream-client", "callback", "--stream-pacers", "3"], 3),
        (["--stream-client", "callback", "--stream-pacers", "9"], SYMBOLS),  # capped
        (["--stream-client", "callback", "--wait", "sleep"], SHARDS),
        (["--stream-client", "callback", "--stream-channels", "per-target"], SHARDS),
    ],
    ids=[
        "sync",
        "callback",
        "one-pacer",
        "three-pacers",
        "nine-pacers",
        "callback-sleep",
        "callback-per-target",
    ],
)
def test_every_message_reaches_its_shard_once_in_symbol_order(tmp_path, shards, args, pacers):
    ports, stop = shards
    targets = [f"127.0.0.1:{p}" for p in ports]
    msgs = generate(3_000, symbols=SYMBOLS, seed=7)
    write(msgs, str(tmp_path / "in.bin"))
    p, r = loadgen(targets, tmp_path / "in.bin", tmp_path / "lg.json", "--rate", "6000", *args)
    assert p.returncode == 0, p.stderr.decode()[-2000:]
    assert (r["messages"], r["errors"], r["streams_failed"]) == (len(msgs), 0, 0)
    assert r["rtt"]["count"] == r["response_time"]["count"] == len(msgs)
    assert r["stream_client"] == args[1]
    assert r["stream_pacers"] == pacers
    per_target = "per-target" in args
    assert r["stream_channels"] == ("per-target" if per_target else "per-symbol")
    stop()
    want = by_symbol(msgs)
    assert len(want) == SYMBOLS
    seen = 0
    for s in range(SHARDS):
        got = by_symbol(w.iter_messages((tmp_path / f"s{s}" / "input.bin").read_bytes()))
        assert sorted(got) == [sym for sym in range(SYMBOLS) if sym % SHARDS == s]
        for sym, recs in got.items():
            assert recs == want[sym], f"symbol {sym} on shard {s}"
            seen += len(recs)
    assert seen == len(msgs)


N, RATE, SERVICE_S, STALL_AT, STALL_S = 400, 200, 0.0005, 100, 0.3


class FakeVenue(rpc.ExchangeServicer):
    """Answers each stream's requests in order, about 0.5 ms each. stall_at: sleeps
    STALL_S before that request's answer. end_at: ends the stream with UNAVAILABLE
    in place of that request's answer."""

    def __init__(self, stall_at: int = -1, end_at: int = -1):
        self.stall_at, self.end_at = stall_at, end_at
        self.calls = 0
        self.peers: set[str] = set()  # one address per connection a stream came in on
        self.lock = threading.Lock()

    def SubmitStream(self, request_iterator, context):
        with self.lock:
            self.peers.add(context.peer())
        for k, request in enumerate(request_iterator):
            with self.lock:
                self.calls += 1
            if k == self.end_at:
                context.abort(grpc.StatusCode.UNAVAILABLE, "not the leader")
            time.sleep(STALL_S if k == self.stall_at else SERVICE_S)
            yield pb.OrderResponse(
                events=[pb.Event(type=0, symbol=request.symbol, id1=request.order_id)]
            )


def run_fake(
    tmp_path, venue: FakeVenue, n: int, *args: str, listen_after_s: float = 0, symbols: int = 1
):
    """loadgen against the fake venue, one stream per symbol. listen_after_s: the
    venue starts listening that long after loadgen starts."""
    msgs = [w.Message(w.NEW, w.BUY, w.GTC, i % symbols, i + 1, 0, 1, 100, 1) for i in range(n)]
    write(msgs, str(tmp_path / "in.bin"))
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2 * symbols + 2))
    rpc.add_ExchangeServicer_to_server(venue, server)
    port = free_port()
    out = tmp_path / "lg.json"
    cmd = [
        str(LOADGEN),
        "--targets",
        f"127.0.0.1:{port}",
        "--input",
        str(tmp_path / "in.bin"),
        "--mode",
        "stream",
        "--json",
        str(out),
        *(() if "--warmup" in args else ("--warmup", "0")),
        *args,
    ]
    lg = None
    try:
        if listen_after_s:
            lg = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            time.sleep(listen_after_s)
        server.add_insecure_port(f"127.0.0.1:{port}")
        server.start()
        if lg is None:
            lg = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        try:
            _, err = lg.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            lg.kill()
            _, err = lg.communicate()
            raise AssertionError(f"loadgen did not finish: {err.decode()[-2000:]}") from None
        return lg.returncode, err.decode()[-2000:], json.loads(out.read_text())
    finally:
        if lg is not None and lg.poll() is None:
            lg.kill()
            lg.wait()
        server.stop(0)


@pytest.mark.timing
@pytest.mark.parametrize("client", CLIENTS)
def test_a_venue_stall_shows_in_rtt(tmp_path, client):
    venue = FakeVenue(stall_at=STALL_AT)
    rc, err, r = run_fake(tmp_path, venue, N, "--rate", str(RATE), *client)
    assert rc == 0, err
    assert (r["messages"], r["errors"], r["accepted"], venue.calls) == (N, 0, N, N)
    assert r["rtt"]["count"] == r["response_time"]["count"] == N
    # The stalled answer, and the requests that queued in the venue behind it.
    assert r["rtt"]["max_ns"] >= 0.9 * STALL_S * 1e9
    assert r["rtt"]["p50_ns"] < STALL_S * 1e9 / 3
    # response_time is rtt plus how late the send was.
    assert r["response_time"]["max_ns"] >= r["rtt"]["max_ns"]
    assert r["response_time"]["max_ns"] <= r["rtt"]["max_ns"] + r["max_behind_schedule_ns"]
    # Paced, not sent at once: the run lasts about N / RATE seconds.
    assert r["seconds"] >= 0.9 * N / RATE


LISTEN_AFTER_S = 0.8  # loadgen's first intended send is 0.3 s after it starts


@pytest.mark.parametrize("client", CLIENTS)
def test_a_send_that_had_to_wait_is_late_and_its_rtt_starts_when_it_is_sent(tmp_path, client):
    """The venue starts listening 0.8 s after loadgen starts, 0.5 s after the first
    intended send, so the first write waits for the connection and every send due
    meanwhile goes out late. That lateness is in max_behind_schedule_ns and in
    response_time, and not in rtt: a late send's rtt starts when its write starts."""
    venue = FakeVenue()
    rc, err, r = run_fake(
        tmp_path, venue, N, "--rate", str(RATE), *client, listen_after_s=LISTEN_AFTER_S
    )
    assert rc == 0, err
    assert (r["messages"], r["errors"], r["accepted"], venue.calls) == (N, 0, N, N)
    floor_ns = (LISTEN_AFTER_S - 0.3) * 1e9 * 0.8
    assert r["max_behind_schedule_ns"] >= floor_ns
    assert r["response_time"]["max_ns"] >= floor_ns
    # Sends due during the wait: at least 0.4 s x RATE of them, each late by its
    # share of the wait. Their lateness is in the mean response time only.
    late_sum_floor_ns = (0.4 * RATE) * (0.4 * 1e9 / 2) * 0.5
    assert (r["response_time"]["mean_ns"] - r["rtt"]["mean_ns"]) * N >= late_sum_floor_ns


@pytest.mark.parametrize(
    "args,connections",
    [
        (["--stream-client", "sync"], 4),
        (["--stream-client", "callback"], 4),
        (["--stream-client", "callback", "--stream-channels", "per-symbol"], 4),
        (["--stream-client", "callback", "--stream-channels", "per-target"], 1),
    ],
    ids=["sync", "callback", "callback-per-symbol", "callback-per-target"],
)
def test_a_connection_per_stream_or_one_per_target(tmp_path, args, connections):
    venue = FakeVenue()
    rc, err, r = run_fake(tmp_path, venue, 200, "--rate", "400", *args, symbols=4)
    assert rc == 0, err
    assert (r["messages"], r["errors"], r["accepted"], venue.calls) == (200, 0, 200, 200)
    assert r["workers"] == 4
    assert len(venue.peers) == connections, venue.peers
    assert r["stream_channels"] == ("per-target" if connections == 1 else "per-symbol")


@pytest.mark.parametrize("client", CLIENTS)
def test_closed_loop_response_time_is_rtt(tmp_path, client):
    venue = FakeVenue()
    rc, err, r = run_fake(tmp_path, venue, 300, *client)  # no --rate
    assert rc == 0, err
    assert (r["messages"], r["errors"], r["accepted"], venue.calls) == (300, 0, 300, 300)
    # The intended time of a closed-loop send is when it is sent (the sync client
    # reads the clock twice, so within a microsecond).
    for q in ("p50_ns", "p99_ns", "max_ns", "mean_ns"):
        assert abs(r["response_time"][q] - r["rtt"][q]) < 1_000_000, q
    assert r["max_behind_schedule_ns"] < 1_000_000
    assert r["offered_rate"] == 0


@pytest.mark.parametrize("client", CLIENTS)
def test_warmup_answers_are_counted_and_not_timed(tmp_path, client):
    venue = FakeVenue()
    rc, err, r = run_fake(tmp_path, venue, 300, "--rate", "600", "--warmup", "120", *client)
    assert rc == 0, err
    assert (r["messages"], r["errors"], r["accepted"], venue.calls) == (300, 0, 300, 300)
    assert r["rtt"]["count"] == r["response_time"]["count"] == 180


@pytest.mark.parametrize("client", CLIENTS)
def test_a_stream_the_venue_ends_counts_the_rest_as_errors(tmp_path, client):
    end_at = 100
    venue = FakeVenue(end_at=end_at)
    rc, err, r = run_fake(tmp_path, venue, N, "--rate", "2000", *client)
    assert rc == 1, err
    assert r["streams_failed"] == 1
    assert r["errors"] == N - end_at
    assert r["accepted"] == end_at
    assert r["rtt"]["count"] == end_at
    assert end_at <= r["messages"] <= N


@pytest.mark.parametrize(
    "args",
    [
        ["--mode", "unary", "--stream-client", "callback"],
        ["--mode", "binary", "--stream-client", "sync"],
        ["--mode", "stream", "--stream-client", "threads"],
        ["--mode", "stream", "--stream-pacers", "2"],  # sync is the default
        ["--mode", "stream", "--stream-client", "sync", "--stream-pacers", "2"],
        ["--mode", "unary", "--stream-pacers", "2"],
        ["--mode", "stream", "--stream-channels", "per-target"],  # sync is the default
        ["--mode", "stream", "--stream-client", "sync", "--stream-channels", "per-symbol"],
        ["--mode", "stream", "--stream-client", "callback", "--stream-channels", "one"],
        ["--mode", "unary", "--stream-channels", "per-symbol"],
    ],
)
def test_stream_client_flags_are_refused_where_they_mean_nothing(tmp_path, args):
    p = subprocess.run(
        [str(LOADGEN), "--targets", "127.0.0.1:1", "--input", str(tmp_path / "none.bin"), *args],
        capture_output=True,
        timeout=10,
    )
    assert p.returncode == 2
    assert b"usage: loadgen" in p.stderr


def test_other_modes_record_no_stream_client(tmp_path):
    class Unary(rpc.ExchangeServicer):
        def Submit(self, request, context):
            return pb.OrderResponse(events=[pb.Event(type=0, id1=request.order_id)])

    msgs = [w.Message(w.NEW, w.BUY, w.GTC, 0, i + 1, 0, 1, 100, 1) for i in range(20)]
    write(msgs, str(tmp_path / "in.bin"))
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    rpc.add_ExchangeServicer_to_server(Unary(), server)
    port = free_port()
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()
    try:
        out = tmp_path / "lg.json"
        subprocess.run(
            [
                str(LOADGEN),
                "--targets",
                f"127.0.0.1:{port}",
                "--input",
                str(tmp_path / "in.bin"),
                "--json",
                str(out),
            ],
            check=True,
            capture_output=True,
            timeout=30,
        )
    finally:
        server.stop(0)
    r = json.loads(out.read_text())
    assert (r["mode"], r["messages"]) == ("unary", 20)
    assert (r["stream_client"], r["stream_pacers"], r["stream_channels"]) == ("none", 0, "none")
