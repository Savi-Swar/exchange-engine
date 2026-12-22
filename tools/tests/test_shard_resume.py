"""exchange_server --resume: a shard restarted on its own log dir continues its history.

A competition day longer than one CI job runs as consecutive jobs that hand the
shard's log dir on (DESIGN.md section 8). The resumed server rebuilds its state by
applying input.bin from empty and checking every event against events.bin
(src/exchange/shard_resume.h; tests/shard_resume_test.cpp covers the check itself).
These tests drive the binary: a matching log resumes with books, risk counts, the
id history and sequence numbers intact, new orders land in the same files, and the
whole log replays identically end to end; a log that does not replay, or flags
that would replay it differently, refuse to start (exit 3) and leave the files as
they were.
"""

from __future__ import annotations

import os
import subprocess
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from exchange_sdk.ports import free_port

from exchange_tools import procstop, wire
from exchange_tools.pb import exchange_pb2 as pb
from exchange_tools.pb import exchange_pb2_grpc as rpc

REPO = Path(__file__).resolve().parents[2]
BUILD = Path(os.environ.get("EXCHANGE_BUILD", REPO / "build"))
SERVER = BUILD / "src" / "server" / "exchange_server"
REPLAY = BUILD / "src" / "replay" / "replay"

pytestmark = pytest.mark.skipif(not SERVER.is_file(), reason="gRPC build not found")

RISK = ("--max-open-orders", "3")
R_OPEN_ORDERS = 11  # risk.h RiskReject::OpenOrders

_started: list[subprocess.Popen] = []


@pytest.fixture(autouse=True)
def _reap() -> Iterator[None]:
    """Kill any server a test started and did not stop (an assert failed midway)."""
    yield
    while _started:
        p = _started.pop()
        if p.poll() is None:
            p.kill()
            p.wait(timeout=10)


def start(port: int, logdir: Path, *extra: str) -> subprocess.Popen:
    logdir.mkdir(parents=True, exist_ok=True)
    err = (logdir / "server.err").open("wb")
    p = subprocess.Popen(
        [str(SERVER), "--port", str(port), "--shard", "0", "--shards", "1", "--symbols", "4",
         "--log-dir", str(logdir), *extra],
        stderr=err,
    )  # fmt: skip
    err.close()
    _started.append(p)
    end = time.time() + 10
    while time.time() < end and p.poll() is None:
        if b"listening on" in (logdir / "server.err").read_bytes():
            return p
        time.sleep(0.05)
    return p


def stop(p: subprocess.Popen) -> list[str]:
    return procstop.stop([("exchange_server", p)], 10)


def new(stub, oid: int, account: int, side: int, price: int, qty: int = 1, sym: int = 0):
    return stub.Submit(
        pb.OrderRequest(
            kind=pb.OrderRequest.NEW, symbol=sym, order_id=oid, account=account, side=side,
            price=price, qty=qty,
        ),
        timeout=5,
    ).events  # fmt: skip


BUY, SELL = pb.OrderRequest.BUY, pb.OrderRequest.SELL


def first_day(d: Path) -> None:
    """Account 7 rests three buys (its open-order limit), one more is refused; account 9
    trades once; a cancel. Then the server stops as a job's end would stop it."""
    import grpc

    port = free_port()
    s = start(port, d, *RISK)
    try:
        assert s.poll() is None, (d / "server.err").read_text()
        with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
            st = rpc.ExchangeStub(ch)
            for oid, px in ((1, 100), (2, 99), (3, 98)):
                assert [e.type for e in new(st, oid, 7, BUY, px)] == [wire.ACCEPTED]
            ev = new(st, 4, 7, BUY, 97)
            assert [(e.type, e.aux) for e in ev] == [(wire.REJECTED, R_OPEN_ORDERS)]
            assert wire.TRADE in [e.type for e in new(st, 10, 9, SELL, 50, sym=2)] + [
                e.type for e in new(st, 11, 8, BUY, 50, sym=2)
            ]
            st.Submit(pb.OrderRequest(kind=pb.OrderRequest.CANCEL, symbol=0, order_id=3), timeout=5)
    finally:
        killed = stop(s)
    assert not killed, killed


def test_a_resumed_shard_continues_its_books_risk_ids_and_log(tmp_path: Path) -> None:
    import grpc

    d = tmp_path / "shard0"
    first_day(d)
    in0, ev0 = (d / "input.bin").read_bytes(), (d / "events.bin").read_bytes()
    assert len(in0) == 7 * 48
    port = free_port()
    s = start(port, d, *RISK, "--resume")
    try:
        assert s.poll() is None, (d / "server.err").read_text()
        err = (d / "server.err").read_text()
        assert f"resumed 7 messages, {len(ev0) // 48} events from {d}" in err, err
        with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
            st = rpc.ExchangeStub(ch)
            info = st.Info(pb.InfoRequest(), timeout=5)
            assert (info.messages, info.events) == (7, len(ev0) // 48)
            # The book: a sell at 100 trades with the buy account 7 rested before the restart.
            ev = new(st, 20, 9, SELL, 100)
            trades = [e for e in ev if e.type == wire.TRADE]
            assert [(t.id1, t.id2, t.price) for t in trades] == [(1, 20, 100)], ev
            # Sequence numbers continue from the last logged event.
            last_seq = wire.EVT.unpack(ev0[-48:])[4]
            assert ev[0].seq == last_seq + 1
            # Risk: account 7 now rests only id 2 (id 1 filled, id 3 cancelled), so two
            # more fit and the next is refused by the open-order limit carried over.
            for oid, px in ((21, 96), (22, 95)):
                assert [e.type for e in new(st, oid, 7, BUY, px)] == [wire.ACCEPTED]
            ev = new(st, 23, 7, BUY, 94)
            assert [(e.type, e.aux) for e in ev] == [(wire.REJECTED, R_OPEN_ORDERS)]
            # The id history: an id used before the restart is a duplicate.
            ev = new(st, 2, 6, SELL, 200)
            assert [(e.type, e.aux) for e in ev] == [(wire.REJECTED, int(wire.R_DUPLICATE))]
    finally:
        killed = stop(s)
    assert not killed, killed
    inp, evs = (d / "input.bin").read_bytes(), (d / "events.bin").read_bytes()
    assert inp[: len(in0)] == in0 and len(inp) == len(in0) + 5 * 48  # same files, appended
    assert evs[: len(ev0)] == ev0 and len(evs) > len(ev0)
    seqs = [e[4] for e in wire.iter_events(evs)]
    assert seqs == list(range(1, len(seqs) + 1))
    # The whole history, both servers' parts, replays from empty to the same events.
    out = tmp_path / "re.bin"
    subprocess.run([str(REPLAY), str(d / "input.bin"), *RISK, "--out", str(out)], check=True,
                   capture_output=True)  # fmt: skip
    assert out.read_bytes() == evs
    # A second resume of the longer log works the same way.
    again = start(free_port(), d, *RISK, "--resume")
    try:
        assert again.poll() is None, (d / "server.err").read_text()
        assert f"resumed 12 messages, {len(evs) // 48} events" in (d / "server.err").read_text()
    finally:
        killed = stop(again)
    assert not killed, killed


def refused(d: Path, *flags: str) -> str:
    """Starts --resume on d, expects exit 3 with the logs untouched; returns stderr."""
    before = {f: (d / f).read_bytes() for f in ("input.bin", "events.bin") if (d / f).exists()}
    p = start(free_port(), d, *flags, "--resume")
    assert p.wait(timeout=10) == 3, (d / "server.err").read_text()
    err = (d / "server.err").read_text()
    assert "--resume refused: the logs in" in err and "do not replay" in err, err
    assert {f: (d / f).read_bytes() for f in before} == before  # nothing truncated or appended
    return err


def test_a_log_that_does_not_replay_is_refused_and_left_alone(tmp_path: Path) -> None:
    d = tmp_path / "shard0"
    first_day(d)
    good = (d / "events.bin").read_bytes()
    bad = bytearray(good)
    bad[2 * 48 + 40] ^= 1  # the third event's qty
    (d / "events.bin").write_bytes(bytes(bad))
    err = refused(d, *RISK)
    assert "message 2, event 2: replay gives" in err, err
    (d / "events.bin").write_bytes(good[:-48])  # the last event missing
    assert "ends after" in refused(d, *RISK)
    (d / "events.bin").write_bytes(good + good[:48])  # one event too many
    assert "has 1 events after" in refused(d, *RISK)
    (d / "events.bin").write_bytes(good)
    # Other risk flags replay the same messages to other events: the third buy is now
    # over the limit. The log must be resumed under the flags it was written with.
    err = refused(d, "--max-open-orders", "2")
    assert "message 2, event 2" in err, err
    (d / "input.bin").write_bytes((d / "input.bin").read_bytes() + b"\0")
    assert "partial message" in refused(d, *RISK)


def test_resume_needs_logs_from_the_beginning(tmp_path: Path) -> None:
    d = tmp_path / "empty"
    d.mkdir()
    assert "nothing to resume" in refused(d, *RISK)
    first_day(tmp_path / "s")
    (tmp_path / "s" / "logs.base").write_bytes(bytes(16))
    assert "not at the beginning" in refused(tmp_path / "s", *RISK)


@pytest.mark.parametrize(
    "flags",
    [
        [],  # no --log-dir
        ["--log-dir", "LOG", "--echo"],
        ["--log-dir", "LOG", "--replicas", "127.0.0.1:1,127.0.0.1:2,127.0.0.1:3",
         "--replica-id", "0"],
    ],
)  # fmt: skip
def test_resume_is_only_for_an_unreplicated_shard(tmp_path: Path, flags: list[str]) -> None:
    flags = [str(tmp_path / "log") if f == "LOG" else f for f in flags]
    r = subprocess.run(
        [str(SERVER), "--port", str(free_port()), *flags, "--resume"],
        capture_output=True,
        timeout=10,
    )
    assert r.returncode == 2 and b"usage" in r.stderr, r.stderr
