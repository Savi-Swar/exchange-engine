"""exchange_server --resume: a shard restarted on its own log dir continues its history.

A competition day longer than one CI job runs as consecutive jobs that hand the
shard's log dir on (DESIGN.md section 8). The resumed server rebuilds its state by
applying input.bin from empty and checking every event against events.bin
(src/exchange/shard_resume.h; tests/shard_resume_test.cpp covers the check itself).
These tests drive the binary. The same scripted orders, sent to one server that
never stops and to servers stopped and resumed at different points, must leave
byte-identical logs and answers; the state that makes them identical (a resting
order, the open-order limit, the id history, the sequence) is asserted on its own.
Anything that does not replay, or flags, layout or id history other than the logs
were written under, refuses to start (exit 3) and leaves the files as they were.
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
B, S = pb.OrderRequest.BUY, pb.OrderRequest.SELL
N, C = pb.OrderRequest.NEW, pb.OrderRequest.CANCEL

# (kind, symbol, order id, account, side, price). The first 7 are "part 1".
ORDERS = [
    (N, 0, 1, 7, B, 100),  # 0  rests
    (N, 0, 2, 7, B, 99),  # 1  rests
    (N, 0, 3, 7, B, 98),  # 2  rests: account 7 is at its limit of 3
    (N, 0, 4, 7, B, 97),  # 3  refused: open orders
    (N, 2, 10, 9, S, 50),  # 4  rests
    (N, 2, 11, 8, B, 50),  # 5  trades with id 10
    (C, 0, 3, 0, 0, 0),  # 6  cancels id 3
    (N, 0, 20, 9, S, 100),  # 7  trades with id 1, resting since order 0
    (N, 0, 21, 7, B, 96),  # 8  rests (account 7: ids 2, 21)
    (N, 0, 22, 7, B, 95),  # 9  rests (2, 21, 22: at the limit)
    (N, 0, 23, 7, B, 94),  # 10 refused: open orders
    (N, 0, 2, 6, S, 200),  # 11 refused: id 2 is in the id history
]
PART1 = 7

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


def stop(p: subprocess.Popen) -> None:
    killed = procstop.stop([("exchange_server", p)], 10)
    assert not killed, killed


def run(d: Path, cuts: tuple[int, ...] = ()) -> list[list[tuple]]:
    """Sends ORDERS to a shard on d, stopping it before each index in `cuts` and
    starting it again with --resume. Returns each order's events."""
    import grpc

    answers: list[list[tuple]] = []
    i = 0
    for part, end in enumerate([*cuts, len(ORDERS)]):
        port = free_port()
        s = start(port, d, *RISK, *(["--resume"] if part else []))
        try:
            assert s.poll() is None, (d / "server.err").read_text()
            with grpc.insecure_channel(f"127.0.0.1:{port}") as ch:
                st = rpc.ExchangeStub(ch)
                if part:
                    # Every message and every event before the cut is counted: exactly the
                    # events answered so far, which is also what events.bin holds (Info and
                    # a state image report this count).
                    info = st.Info(pb.InfoRequest(), timeout=5)
                    n_ev = sum(len(a) for a in answers)
                    assert (info.messages, info.events) == (i, n_ev), (info, i, n_ev)
                    assert n_ev == (d / "events.bin").stat().st_size // 48
                for kind, sym, oid, acct, side, px in ORDERS[i:end]:
                    r = st.Submit(
                        pb.OrderRequest(kind=kind, symbol=sym, order_id=oid, account=acct,
                                        side=side, price=px, qty=1),
                        timeout=5,
                    )  # fmt: skip
                    answers.append(
                        [(e.type, e.aux, e.seq, e.id1, e.id2, e.price, e.qty) for e in r.events]
                    )
                # and the count goes on from there as the shard serves
                info = st.Info(pb.InfoRequest(), timeout=5)
                n_ev = sum(len(a) for a in answers)
                assert (info.messages, info.events) == (end, n_ev), (info, end, n_ev)
            i = end
        finally:
            stop(s)
    return answers


@pytest.mark.parametrize("cuts", [(1,), (PART1,), (len(ORDERS) - 1,), (3, PART1, 9)])
def test_resumed_logs_equal_one_uninterrupted_run(tmp_path: Path, cuts: tuple[int, ...]) -> None:
    single, resumed = tmp_path / "single", tmp_path / "resumed"
    a, b = run(single), run(resumed, cuts)
    assert b == a  # every answer, sequence numbers included
    for f in ("input.bin", "events.bin"):
        assert (resumed / f).read_bytes() == (single / f).read_bytes(), f


def test_the_resumed_state_is_the_real_one(tmp_path: Path) -> None:
    part1 = tmp_path / "p1"
    ans = run(part1, (PART1,))
    err = (part1 / "server.err").read_text()
    n_ev = sum(len(a) for a in ans[:PART1])
    assert f"resumed {PART1} messages, {n_ev} events from {part1}" in err, err
    # The book: the first order after the resume trades with the buy resting since order 0.
    trades = [e for e in ans[PART1] if e[0] == wire.TRADE]
    assert [(t[3], t[4], t[5]) for t in trades] == [(1, 20, 100)], ans[PART1]
    # The sequence continues from part 1's last event.
    assert ans[PART1][0][2] == ans[PART1 - 1][-1][2] + 1
    # Risk: the open-order limit counts part 1's resting orders (2 rests, 1 filled, 3 cancelled).
    assert [e[0] for e in ans[8]] == [wire.ACCEPTED] and [e[0] for e in ans[9]] == [wire.ACCEPTED]
    assert [(e[0], e[1]) for e in ans[10]] == [(wire.REJECTED, R_OPEN_ORDERS)]
    # The id history: id 2, accepted in part 1, is a duplicate after the resume.
    assert [(e[0], e[1]) for e in ans[11]] == [(wire.REJECTED, int(wire.R_DUPLICATE))]
    # The whole log, both servers' parts in one file, replays from empty to the same events.
    out = tmp_path / "re.bin"
    subprocess.run([str(REPLAY), str(part1 / "input.bin"), *RISK, "--out", str(out)], check=True,
                   capture_output=True)  # fmt: skip
    evs = (part1 / "events.bin").read_bytes()
    assert out.read_bytes() == evs
    assert [e[4] for e in wire.iter_events(evs)] == list(range(1, len(evs) // 48 + 1))


def refused(d: Path, *flags: str) -> str:
    """Starts --resume on d, expects exit 3 with the logs untouched; returns stderr."""
    names = ("input.bin", "events.bin", "shard.meta")
    before = {f: (d / f).read_bytes() for f in names if (d / f).exists()}
    p = start(free_port(), d, *flags, "--resume")
    assert p.wait(timeout=10) == 3, (d / "server.err").read_text()
    err = (d / "server.err").read_text()
    assert "exchange_server: --resume refused: " in err, err
    assert {f: (d / f).read_bytes() for f in names if (d / f).exists()} == before
    return err


@pytest.fixture
def part1(tmp_path: Path) -> Path:
    d = tmp_path / "shard0"
    run(d, ())
    # Keep only part 1: cut both logs where a server stopped after order 6 would have.
    ans = run(tmp_path / "ref", (PART1,))
    n_ev = sum(len(a) for a in ans[:PART1])
    for f, n in (("input.bin", PART1), ("events.bin", n_ev)):
        (d / f).write_bytes((d / f).read_bytes()[: n * 48])
    return d


def test_a_changed_event_is_refused(part1: Path) -> None:
    good = (part1 / "events.bin").read_bytes()
    bad = bytearray(good)
    bad[2 * 48 + 40] ^= 1  # the third event's qty
    (part1 / "events.bin").write_bytes(bytes(bad))
    err = refused(part1, *RISK)
    assert "do not replay: message 2, event 2: replay gives" in err, err
    bad = bytearray(good)
    bad[2 * 48 + 32] ^= 1  # the same event's price
    (part1 / "events.bin").write_bytes(bytes(bad))
    assert "message 2, event 2: replay gives" in refused(part1, *RISK)
    bad = bytearray(good)
    bad[2 * 48 + 17] ^= 1  # the same event's order id (id1)
    (part1 / "events.bin").write_bytes(bytes(bad))
    assert "message 2, event 2: replay gives" in refused(part1, *RISK)


def test_a_torn_or_truncated_pair_is_refused(part1: Path) -> None:
    inp, ev = (part1 / "input.bin").read_bytes(), (part1 / "events.bin").read_bytes()
    (part1 / "events.bin").write_bytes(ev[:-48])  # the last event lost
    assert "ends after" in refused(part1, *RISK)
    (part1 / "events.bin").write_bytes(ev + ev[:48])  # an event no message produced
    assert "has 1 events after" in refused(part1, *RISK)
    (part1 / "events.bin").write_bytes(ev)
    (part1 / "input.bin").write_bytes(inp[:-48])  # the last message lost, its events kept
    assert "has 1 events after" in refused(part1, *RISK)
    (part1 / "input.bin").write_bytes(inp + inp[:48])  # a message whose events were not written
    assert f"message {PART1} produced event" in refused(part1, *RISK)
    (part1 / "input.bin").write_bytes(inp + b"\0" * 20)  # a torn last message
    assert "partial message" in refused(part1, *RISK)
    (part1 / "input.bin").write_bytes(inp)
    (part1 / "events.bin").write_bytes(ev + b"\0" * 20)  # a torn last event
    assert "partial event" in refused(part1, *RISK)


def test_other_risk_flags_are_refused(part1: Path) -> None:
    # The same messages under a limit of 2: the third buy is refused, so event 2 differs.
    err = refused(part1, "--max-open-orders", "2")
    assert "message 2, event 2" in err, err
    err = refused(part1)  # no limit: the fourth buy is accepted
    assert "message 3, event 3" in err, err


def test_another_layout_or_id_history_is_refused(part1: Path) -> None:
    err = refused(part1, *RISK, "--shards", "2")
    assert "holds logs of shard 0 of 1, 4 symbols" in err, err
    err = refused(part1, *RISK, "--id-history", str(2 * wire.ID_HISTORY))
    assert "this server is shard 0 of 1, 4 symbols, id history" in err, err
    (part1 / "shard.meta").write_text("not a meta file\n")
    assert "not a valid shard meta file" in refused(part1, *RISK)
    (part1 / "shard.meta").unlink()
    assert "shard.meta does not exist" in refused(part1, *RISK)


def test_without_resume_a_layout_refusal_still_exits_2(part1: Path) -> None:
    """The exit 3 is --resume's: a server started without it on a dir of another
    layout, or with a broken meta, exits 2 as before, without the --resume prefix."""
    names = ("input.bin", "events.bin", "shard.meta")

    def exits_2(*flags: str) -> str:
        before = {f: (part1 / f).read_bytes() for f in names}
        p = start(free_port(), part1, *RISK, *flags)
        assert p.wait(timeout=10) == 2, (part1 / "server.err").read_text()
        err = (part1 / "server.err").read_text()
        assert "--resume refused" not in err, err
        assert {f: (part1 / f).read_bytes() for f in names} == before
        return err

    assert "holds logs of shard 0 of 1, 4 symbols" in exits_2("--shards", "2")
    (part1 / "shard.meta").write_text("not a meta file\n")
    assert "not a valid shard meta file" in exits_2()


def test_resume_needs_logs_from_the_beginning(part1: Path, tmp_path: Path) -> None:
    (part1 / "logs.base").write_bytes(bytes(16))
    assert "not at the beginning" in refused(part1, *RISK)
    empty = tmp_path / "empty"
    empty.mkdir()
    assert "shard.meta does not exist" in refused(empty, *RISK)
    (empty / "shard.meta").write_bytes((part1 / "shard.meta").read_bytes())
    assert "nothing to resume" in refused(empty, *RISK)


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
