"""SubmitStream on either server path: `--submit-stream sync` (one gRPC handler thread
per stream) and the callback path (a reactor per stream on gRPC's callback threads),
which an unreplicated shard runs when the flag is not given.
Both answer every request once, in order, with the same events, so a shard's
behaviour does not depend on the flag; a client that cancels mid-stream leaves the
server serving. Skipped unless the gRPC build exists.
"""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

import grpc
import pytest
from exchange_sdk.ports import free_port

from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

MODES = ("sync", "callback")  # explicit; "default" passes no flag (callback, unreplicated)


class Venue:
    def __init__(self, root: Path, mode: str):
        (root / "s0").mkdir(parents=True)
        self.port = free_port()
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
                *([] if mode == "default" else ["--submit-stream", mode]),
                "--log-dir",
                str(root / "s0"),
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

    def close(self) -> None:
        self.chan.close()
        self.p.terminate()
        assert self.p.wait(timeout=10) is not None


@pytest.fixture(params=(*MODES, "default"))
def venue(request, tmp_path):
    v = Venue(tmp_path, request.param)
    yield v
    v.close()
    assert v.p.returncode in (0, -15), v.err.read_text()[-2000:]


def script() -> list[pb.OrderRequest]:
    """Rests on both sides of two symbols, crosses that trade, cancels (one of an
    unknown id, which is rejected), every request tagged with its index."""
    out = []
    for k in range(60):
        sym = k % 2
        oid = k + 1
        side = pb.OrderRequest.BUY if k % 3 else pb.OrderRequest.SELL
        price = 10_000 + (k % 7) - 3
        out.append(
            pb.OrderRequest(
                kind=pb.OrderRequest.NEW,
                side=side,
                symbol=sym,
                order_id=oid,
                account=1 + k % 4,
                price=price,
                qty=1 + k % 5,
            )
        )
        if k % 10 == 9:
            out.append(
                pb.OrderRequest(
                    kind=pb.OrderRequest.CANCEL, symbol=sym, order_id=oid - 2, account=1 + k % 4
                )
            )
    out.append(pb.OrderRequest(kind=pb.OrderRequest.CANCEL, symbol=0, order_id=999_999, account=1))
    for i, r in enumerate(out):
        r.client_tag = 1_000 + i
    return out


def events(resp: pb.OrderResponse) -> list[tuple]:
    return [(e.type, e.aux, e.symbol, e.seq, e.id1, e.id2) for e in resp.events]


def run_script(stub) -> list[tuple[int, list[tuple]]]:
    reqs = script()
    got = [(r.client_tag, events(r)) for r in stub.SubmitStream(iter(reqs), timeout=20)]
    assert [t for t, _ in got] == [r.client_tag for r in reqs]
    return got


def test_every_request_answered_once_in_order(venue):
    got = run_script(venue.stub)
    assert sum(len(e) for _, e in got) > len(got)  # trades as well as acks
    assert any(e and e[0][0] != got[0][1][0][0] for _, e in got)  # more than one event type


def test_both_paths_give_the_same_events(tmp_path):
    out = {}
    for mode in MODES:
        v = Venue(tmp_path / mode, mode)
        try:
            out[mode] = run_script(v.stub)
        finally:
            v.close()
    assert out["sync"] == out["callback"]


def test_a_cancelled_stream_leaves_the_server_serving(venue):
    reqs = script()
    call = venue.stub.SubmitStream(iter(reqs), timeout=20)
    for i, _ in enumerate(call):
        if i == 5:
            call.cancel()
            break
    # Another stream and a unary Submit both still work.
    more = [
        pb.OrderRequest(
            kind=pb.OrderRequest.NEW,
            side=pb.OrderRequest.BUY,
            symbol=1,
            order_id=5_000 + i,
            account=9,
            price=9_000,
            qty=1,
            client_tag=i,
        )
        for i in range(20)
    ]
    assert [r.client_tag for r in venue.stub.SubmitStream(iter(more), timeout=20)] == list(
        range(20)
    )
    r = venue.stub.Submit(
        pb.OrderRequest(
            kind=pb.OrderRequest.NEW,
            side=pb.OrderRequest.SELL,
            symbol=1,
            order_id=6_000,
            account=8,
            price=20_000,
            qty=1,
        ),
        timeout=5,
    )
    assert len(r.events) == 1


@pytest.mark.parametrize(
    "extra",
    [
        ["--submit-stream", "bogus"],
        [
            "--submit-stream",
            "callback",
            "--replicas",
            "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3",
            "--replica-id",
            "0",
        ],
    ],
    ids=["unknown-mode", "callback-with-replicas"],
)
def test_refused_flags(tmp_path, extra):
    (tmp_path / "s0").mkdir()
    r = subprocess.run(
        [str(SERVER), "--port", str(free_port()), "--log-dir", str(tmp_path / "s0"), *extra],
        capture_output=True,
        timeout=10,
    )
    assert r.returncode == 2, r.stderr.decode()[-1000:]


@pytest.mark.skipif(not Path("/proc/self/task").is_dir(), reason="Linux /proc only")
def test_callback_streams_take_no_handler_thread_each(venue):
    """The sync path parks one gRPC handler thread (grpcpp_sync_ser) per open stream;
    the callback path holds none while a stream waits for its next request."""
    import queue
    import threading

    n = 12
    qs = [queue.Queue() for _ in range(n)]
    calls, readers = [], []

    def reqs(q):
        while (r := q.get()) is not None:
            yield r

    for i, q in enumerate(qs):
        q.put(
            pb.OrderRequest(
                kind=pb.OrderRequest.NEW,
                side=pb.OrderRequest.BUY,
                symbol=0,
                order_id=7_000 + i,
                account=3,
                price=8_000,
                qty=1,
                client_tag=i,
            )
        )
        call = venue.stub.SubmitStream(reqs(q), timeout=30)
        calls.append(call)
        first = threading.Event()

        def read(c=call, f=first):
            for _ in c:
                f.set()

        t = threading.Thread(target=read, daemon=True)
        t.start()
        readers.append((t, first))
    try:
        for _, f in readers:
            assert f.wait(10)  # every stream is open and answered once
        handlers = sum(
            (t / "comm").read_text().strip() == "grpcpp_sync_ser"
            for t in Path(f"/proc/{venue.p.pid}/task").iterdir()
        )
        a = venue.p.args
        mode = a[a.index("--submit-stream") + 1] if "--submit-stream" in a else "callback"
        if mode == "sync":
            assert handlers >= n
        else:
            assert handlers < n
    finally:
        for q in qs:
            q.put(None)
        for t, _ in readers:
            t.join(10)


def _startup_line(tmp_path: Path, extra: list[str], port: int) -> str:
    (tmp_path / "s0").mkdir()
    err = tmp_path / "stderr.log"
    p = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--log-dir", str(tmp_path / "s0"), *extra],
        stderr=err.open("wb"),
    )
    try:
        for _ in range(200):
            text = err.read_text(errors="replace")
            if "listening on" in text:
                return next(ln for ln in text.splitlines() if "listening on" in ln)
            assert p.poll() is None, text[-2000:]
            time.sleep(0.05)
        raise AssertionError(f"no startup line: {err.read_text(errors='replace')[-2000:]}")
    finally:
        p.terminate()
        p.wait(timeout=10)


@pytest.mark.parametrize(
    ("case", "want"),
    [("unreplicated", "callback"), ("unreplicated-sync", "sync"), ("replicated", "sync")],
)
def test_the_stream_mode_each_shard_runs(tmp_path, case, want):
    """No flag: callback on an unreplicated shard, sync on a replicated one (whose
    Submit blocks until commit, which a callback thread must not)."""
    port = free_port()
    extra = {
        "unreplicated": [],
        "unreplicated-sync": ["--submit-stream", "sync"],
        "replicated": [
            "--replicas",
            f"127.0.0.1:{port},127.0.0.1:{free_port()},127.0.0.1:{free_port()}",
            "--replica-id",
            "0",
        ],
    }[case]
    assert _startup_line(tmp_path, extra, port).endswith(f"SubmitStream {want}")
